# 09 · 从 CLI 运行策略、算法拆单与参数寻优

**整体验收依赖 05、06、08。** 复用可重复的回测作业、账户串行队列、预占、幂等、撤单和熔断。TS 宿主可以先用固定行情夹具验证，再接入纸面撮合与回测。同一份策略定义通过 CLI 在历史作业和已授权的单所会话中启动、调参、暂停和恢复。M4 持有父单预算、活动子单和最终派发权。 [实施总览](README.md) · [策略与回放契约](../design/market-quant.md) · [执行与预算归属](../design/execution.md)

## TS 策略框架最终方案

### 运行边界

| 组件 | 职责 |
| --- | --- |
| `packages/strategy-sdk` | 发布 `@velo/strategy-sdk`，定义策略入口、回调、只读快照、参数和结构化委托意图。价格和数量沿用 NautilusTrader 的精确口径。 |
| `crates/velo-engine/src/bridge.rs` 中的 `VeloStrategyBridge` | 在 Nautilus `LiveNode`（通过 `Controller` 动态热插拔，`BridgeMode::Live`）与 `BacktestEngine`（预挂载，`BridgeMode::Backtest`）中 100% 同构注册，使用 `StrategyCore`、`nautilus_strategy!` 订阅并转发原生行情、订单与仓位事件；历史模式下执行两阶段帧边界 + `NextFrameCommandBuffer` 并在 `on_quote`/`on_trade`/`on_bar` 全部透传 `&Cache`，支持 `MountedHandler::Ready`（子进程）与 `MountedHandler::Factory`（进程内单次 V8 初始化）。 |
| `crates/velo-ts-runtime` | 全仓唯一依赖 V8 的共享库：封装 Oxc（`0.101.0`）转译、`deno_core`（`0.371.0`）V8 执行、`nautilus-indicators`（`0.69.0`）、传输无关 `StrategyHostChannel` 与进程内安全防线 `guard.rs`（RAII 64 MiB Near-Heap-Limit OOM 软中断并跳过 `on_stop` + 单线程复用代际 Watchdog 联动 `stop_flag`）。 |
| `apps/velo-runner` | 全仓唯一链接 V8 的二进制（取代已退役的 `crates/ts-strategy-host`），支持双模式：① `VELO_RUNNER_MODE=strategy-host` 隔离策略子进程（专用本地连接 + `strategy_wire` v1 二进制协议，供 `velod` 的 `mainnet`/`testnet`/`paper`/`replay` 使用）；② 无头全速并行回测 `velo-runner run`（进程内 V8 + `guard.rs`，零 IPC、零 Daemon，由 `velo backtest run` / `velo bt run` 透传）。 |
| `apps/velod/src/strategy_supervisor.rs` | `VeloStrategySupervisor`（零 V8）统一管理 `velo-runner` 策略子进程（优先读取 `VELO_RUNNER`，保留已弃用 `VELO_STRATEGY_HOST` 作为兼容回退）、策略状态（保留最近 32 条已结束记录）、授权与交易派发，在 Live/Paper、Replay 与离线 Paper 夹具三种后端间无缝切换。 |

```text
实时 / Replay：实时适配器或 velo-replay → velod (LiveNode / BacktestEngine · 零 V8) → VeloStrategyBridge ↔ [strategy_wire v1 专用 UDS/NamedPipe] ↔ velo-runner (strategy-host · 64MB V8)
无头回测：velo backtest run → velo-runner run (进程内 BacktestEngine + velo-ts-runtime + guard.rs · 零 IPC · N 核完全并行)
意图执行：TS 策略 → 结构化委托意图 (单笔 / 50腿 batch) → velo-engine::OrderPlanner + RiskAdmissionGate → Nautilus 订单与仓位事件
```

在线与在线 Paper 模式下，每个策略实例作为独立 `VeloStrategyBridge` 经 `nautilus_system::controller::Controller`（`create_strategy` / `remove_strategy`）动态热挂载到运行中的 `LiveNode`，同品种实例共享 `LiveNode` 内的数据客户端连接并隔离各自的 `StrategyId` 与仓位视图；离线 Paper 夹具（`--environment paper --offline`）通过 `paper_sim::offline_paper_fixture_ticks` 驱动确定性 3-tick 回调。[NautilusTrader Rust 策略指南](https://nautilustrader.io/docs/latest/how_to/write_rust_strategy/) · [同构策略桥接](../../crates/velo-engine/src/bridge.rs) · [策略运行时](../../crates/velo-ts-runtime/src/runtime.rs) · [策略监督器](../../apps/velod/src/strategy_supervisor.rs)

### 回调与事件

TS SDK 沿用 NautilusTrader Rust 的回调名称和事件含义。行情支持 `on_quote(QuoteTick)`、`on_trade(TradeTick)`、`on_book_deltas(OrderBookDeltas)` 和 `on_bar(Bar)`。TS 的 `on_start` 在实例绑定品种后、首笔行情和订单回调前执行一次。生命周期由 `on_stop` 结束。[订单和仓位回调用法](../../README.md#订单和仓位回调)

#### 订单与仓位事件

`Cargo.lock` 锁定 NautilusTrader 0.69.0，对应提交 `09d9233f940a52eeba235063367dc3338cd15313`。Rust `nautilus_trading::strategy::Strategy` 继承 `DataActor`。`handle_order_event` 和 `handle_position_event` 在策略运行时分发，先调用该枚举变体对应的具体钩子，再调用通用钩子。`ExecutionEngine` 按事件的 `strategy_id` 发布订单与仓位事件，在应用成交后生成仓位事件并在订单事件之后发布。净额仓位以品种和策略 ID 定位。[Strategy trait](https://github.com/nautechsystems/nautilus_trader/blob/09d9233f940a52eeba235063367dc3338cd15313/crates/trading/src/strategy/mod.rs#L1391) · [ExecutionEngine](https://github.com/nautechsystems/nautilus_trader/blob/09d9233f940a52eeba235063367dc3338cd15313/crates/execution/src/engine/mod.rs#L4318)

实盘（`testnet`/`mainnet` 通过 `velo start --connect` 启用）、在线 `paper` 与 `replay` 均由 Nautilus `ExecutionEngine` 按 `StrategyId` 将原生订单事件（`OrderAccepted`/`OrderCanceled`/`OrderDenied`/`OrderRejected`/`OrderTriggered`/`OrderFilled`）与仓位事件（`PositionOpened`/`PositionChanged`/`PositionClosed`）直接路由至对应的 `VeloStrategyBridge`，再经无界通道通过 `strategy_wire` v1 投递到隔离的 `velo-runner`（`strategy-host`）子进程（永不丢执行事件）；无头回测 `velo-runner run` 则在进程内通过同一 `VeloStrategyBridge` 与 `BacktestStrategyCore` 直接交付相同回调。[私有报告解析](../../vendor/nautilus-hyperliquid/src/websocket/handler.rs) · [同构桥接](../../crates/velo-engine/src/bridge.rs)

Hyperliquid 实盘和测试网的预提交订单意图由 `VeloIntentDatabase`（`crates/velo-engine/src/intent_db.rs`，内置 `rusqlite 0.44.0` / SQLite `3.55.0` WAL，3 张最小表，热路径零写盘，落盘 `<velo_data_dir>/state/velo-<env>[.<namespace_hash>].sqlite3`）经专用后台 FIFO 批量写入线程 + 独立 `PASSIVE` checkpointer 落盘，并通过 `vendor/nautilus-hyperliquid/src/velo.rs` 的故障封闭 `IntentPersistenceFence` / `PersistenceBarrier` 保证每笔委托（含 `NormalTpsl` 括号与 `SubmitOrderList` 批量单）先落盘后发 WS 帧。`RiskAdmissionGate`（`crates/velo-engine/src/risk_gate.rs`）统一执行单笔/品种敞口、按订单腿计数的提交速率限额、买单签名限价上限与严格保守原生 TWAP 因果快照对账。[意图数据库](../../crates/velo-engine/src/intent_db.rs) · [风控闸门](../../crates/velo-engine/src/risk_gate.rs)

每个运行实例通过专属 `StrategyId` 在 Nautilus `Cache` / `Portfolio` 中维护隔离的净额仓位视图。账户外部手工交易或其他策略不触发本实例的仓位事件。暂停期间状态继续更新且历史回放/回测中暂停期间的订单回执会保留并在恢复后结算。[策略监督器](../../apps/velod/src/strategy_supervisor.rs)

TS 策略通过 `on_order_event` 接收接受、触发、成交、取消、提交拒绝和本地拒绝，通过 `on_position_event` 接收仓位打开、变化和关闭。宿主按类别调用一次同步回调，策略通过 `event.type` 区分事件。Hyperliquid 原生 TWAP 和追踪委托没有普通委托的可验证关联。回测与回放作业中的模拟执行通过同一 `VeloStrategyBridge` 交付完整订单和仓位回调，作业结束后保留结果供查询，下次启动时创建独立的账户和执行状态。[支持的宿主事件](../../crates/velo-command/src/strategy.rs) · [回测与回放说明](../../README.md#历史回测backtest与-l2-行情回放replay)

提交前经四道 `OrderGate`（`connection`、`recovery`、开仓所需的 `opening` 及策略依赖的 `market`）校验。队列中的旧请求在任一门控关闭后通过原响应通道返回本地拒绝，宿主先拒绝原 Promise 再投递 `OrderDenied`。共享 WebSocket `ActionWriter`（默认 24 槽，可用 `--ws-action-inflight` 调至 `1..=100`）将委托绑定到原执行连接，避免跨连接重试；原生 TWAP 丢回执后严格保守保留未知敞口，交由操作者通过 `resolve twap` 显式核销。[实时宿主](../../apps/velod/src/live_host.rs) · [Velo 适配钩子](../../vendor/nautilus-hyperliquid/src/velo.rs)

行情载荷沿用 NautilusTrader 的原生类型。`QuoteTick` 包含买一卖一，`TradeTick` 包含市场成交，`OrderBookDeltas` 包含 L2 盘口价位，`Bar` 包含周期、开高低收和成交量。价格、数量、盘口序号、订单 ID 和纳秒时间戳以字符串传给 TS。

同一实例串行消费行情、账户变化、参数变化和定时器。回调读取一个固定版本的输入快照。`strat set` 按预期版本整批校验参数的类型、单位和范围，在两个回调之间生效。策略源码变更产生新版本，先用纸面回放复验。用引擎时钟驱动定时器，回放时注入虚拟时钟，并记录策略内容哈希、运行 ID、回调顺序、输入事件和账户及参数修订，以便复核实际决策。

### 本地传输

| 路径 | 方案 |
| --- | --- |
| CLI 到 `velod` | 复用 Windows 命名管道或 Unix 本地套接字（CLI IPC v7.0），传输启动、状态查询、暂停、恢复、停止与 `DaemonInfo`/`Shutdown` 命令。 |
| `velod` 到 `velo-runner`（`strategy-host`） | 为每个策略子进程绑定一次性当前用户 ACL 本地连接（UDS / NamedPipe）+ 32B 原始 Token 鉴权 + `Stdio::null()`（根除 `stdout` 污染），使用 `strategy_wire` v1 混合二进制协议（8B 帧头、4 MiB 上限；热路径 `Quote` 92B / `OrderBookDelta` 69B / `CompletedEmpty` 8B 手写小端编码；控制路径 `rmp_serde::to_vec_named`；合并写 + 64 KiB `BufReader`，单次空日志回调往返 ≤ 4 次 I/O）。`velod` 侧使用 `AsyncWireReader`/`AsyncWireWriter`，`velo-runner` 侧使用 `ipc::connect_sync` + `SyncWireReader`/`SyncWireWriter` 以兼容 V8 同步 op。 |
| 无头并行回测（`velo-runner run`） | 零 IPC、零序列化：在 `BacktestEngine` 线程内直接运行 `InProcessBacktestStepHandler`（`Rc<RefCell<Cache>>` 零 `unsafe` 同步查询 + `guard.rs` 安全防线）。 |

适配器产生的原生行情按接收顺序进入 Nautilus `DataEngine`。`velo-runner` 策略宿主在启动时通过 `Ready` 帧报告策略定义的行情回调与指标订阅，`VeloStrategyBridge` 在 `LiveNode` 内按需订阅并通过非阻塞 `try_send` 推送至 `VeloStrategySupervisor` 转发给子进程，确保慢消费者绝不阻塞 `LiveNode` 主循环；某实例落后超限时转入 `faulted`，其他实例继续运行。在线行情断开时通过 `market_gate` 及时反映。CLI 的报价与账户查询读取 Nautilus `Cache` 与场所扩展。[同构桥接](../../crates/velo-engine/src/bridge.rs) · [二进制线协议](../../crates/velo-command/src/strategy_wire.rs) · [策略监督器](../../apps/velod/src/strategy_supervisor.rs)

联网服务默认使用 `--book-feed l2`，可显式选择 `--book-feed l2Book`。适配器先取得完整快照，再按到达顺序应用增量，向 `DataEngine` 交付以 `CLEAR` 开始的完整 L2 价位数据。同一毫秒内的多次更新依次生效。时间戳回退、删除索引越界或重连后，需要重新取得基线。增量消息没有可独立校验的连续序号，无法仅凭时间戳排除所有缺帧。

实现 `on_bar` 的策略通过 `strat start` 的 `--candle` 选择主周期，通过 `--bar-source` 选择来源。角色或指标也可以声明周期。外部 LAST 使用交易所 Candle 订阅，内部 LAST 使用逐笔成交，MID、BID、ASK 使用报价。策略收到已收盘的 Bar，`ts_event` 对应该周期的收盘边界。[启动参数和回调用法](../../README.md#策略行情)

### 运行与下单

`strat start/status/pause/resume/stop` 管理运行实例。每次启动分配唯一 Run ID，创建独立的宿主子进程。同名同品种实例可并行，分别接收共享行情并维护独立的回调状态。Run ID 可精确查询和控制活跃实例，`*` 对符合状态条件的实例执行批量控制。首期以只读策略验证启动、查看、暂停、停止和故障状态。接入交易后，策略预热完成且取得运行授权才可提交意图。暂停、超时或宿主退出时，`velod` 使旧运行代次的派单权限失效，继续跟踪已发订单。恢复前核对挂单、未决意图和实际仓位。

委托意图使用类型化 API。身份和账户范围由 `velod` 根据受限会话确定。风控通过后，在派单前原子保存请求 ID、CLOID 和预占。同一账户范围、同一请求 ID 和相同内容的重投返回原结果，内容冲突时报错。策略订单保留来源和运行 ID，账户仓位沿用交易所的品种净仓。回执缺失时查原请求与原单。脚本通过受限 SDK 获取行情、时钟和账户快照，模块加载、文件、网络及子进程权限由宿主和进程配置约束。

### 实施顺序

| 顺序 | 可验收结果 |
| --- | --- |
| 1. 只读宿主 | 从 CLI 启动策略。三组固定 BTC 报价、成交、盘口和 K 线进入 NautilusTrader 并按顺序回放。CLI 退出后策略继续运行，暂停或超时后可查询状态。 |
| 2. 行情通道 | 测试网和主网通过同品种连接接收四种行情，按 NautilusTrader 回调顺序转发到各宿主。验证并行实例、慢消费者、暂停恢复和断线状态。 |
| 3. 纸面交易 | 执行一笔结构化策略意图并收到真实的模拟成交回调。注入重复请求、丢回执、越权品种和暂停后的旧意图，核对实际派发次数。整批参数在两个回调之间切换。 |
| 4. 回放与测试网 | 同一 TS 文件接 NautilusTrader 回放器和测试网执行链。回放使用虚拟时钟与固定输入顺序。测试网运行在命令、身份和风控通过纸面验收后单独授权。 |

## 阶段 09 的扩展范围

宿主和交易闭环通过验收后，由 `crates/smart-orders` 实现计划生成器。M1 注册 `handover`、`opt` 和本地算法命令，`bt` 扩展 08 的同一入口。策略注册自定义命令、算法拆单和参数寻优沿用以下工单。阶段 16 复用控制协议验证宿主连接云端服务。

1. 策略注册的扩展命令逐项检查参数类型、保留字和名称冲突。动态注册的 CLI 命令同样受运行版本与账户授权约束。
2. 为各算法登记 `parent_id, slice_id, deadline, price_bound, run_epoch`。用整数步长分配数量与余数。TWAP 计算下一片到期时刻，恢复后从剩余总量和剩余时间重排。Chase 对旧挂单完成撤单、回补成交后才发替代量；原生改单仅在对应语义经过适配器测试后启用。Scale 把有界价格区间及指定权重映射到阶梯订单。Swarm 用可记录种子产生受约束的时间间隔或切片大小。两者都须满足精度、最小名义额、总预算及截止时间。追价超限、剩余量太小、行情过期时返回具体停止原因。
3. `handover` 先冻结原策略，核对未决单与保护单，再以新运行代次向目标策略交接指定合约。超过账户级管理权或结果未核实时保持暂停。阶段 09 默认连接本地执行域，远程连接和执行域交接在阶段 16 启用。更换宿主连接的目标服务按会话重新授权，账户接管须另行完成执行权交接。
4. 扩展阶段 08 已有 `bt` 的策略加载接口，通过同一 CLI 路由和回测执行器装入 TS 策略。实现 `opt` 的参数笛卡尔积，每个试验使用独立状态和从清单派生的固定种子，按稳定键合并结果。训练、验证和最终留出集按时间切开，最后一段只用于评估已选配置。通过终端读取运行 ID、参数排名、样本外区间、收益净额、费用、最大回撤、样本数及 Sharpe 的采样/年化假设；样本不足或收益波动为零时显示不可估算。候选参数写回运行策略要经纸面复验和显式确认。

## 验收场景

| 输入或中断 | 期望结果 |
| --- | --- |
| 父单预算 0.010 BTC、步长 0.001，等量 TWAP 三份；重复第二个切片，再暂停并送入旧代次第三片 | 采用余数前置规则得到 0.004、0.003、0.003。第二片重试同一客户单号，暂停后旧代次发单数为零；已发子单的迟到成交仍入账 |
| Chase 的 0.010 BTC 挂单先成 0.004，撤单过程中又成 0.002；另跑同种子的 Swarm 两次和接近最小单量的 Scale | 核清后替代量最多 0.004 BTC；Swarm 时间/数量序列一致；过小阶梯显式合并或拒绝，量与价格始终在已批准边界内 |
| 热更新两项参数，其中一项超界；宿主超时后尝试发新意图 | 整批参数均保留旧值，回调不会看到半次更新。超时实例进入 Faulted，账户内其他手动委托仍可查询与撤销 |
| 独立宿主提交意图后丢失回执，随后重连并恢复账户订阅 | 宿主用原请求 ID 查询，在状态未核实时暂停新增意图。按游标接续或获取新快照，已受理的意图继续由 `velod` 跟踪 |
| 用 SDK 的 `registerCommand` 注册依赖 `$atr(14)` 的动作，分别从预热中的实例、已获准的纸面实例和越权账户触发 | 预热未完成时代码可查询状态但派单数为零；预热完成后由 M1 解析参数并交 M4 风控；换用未授权账户被拒。再注册同名内置命令时返回名称冲突，原绑定继续有效 |
| 对 `@fast=5..30:5 @slow=50..200:25` 运行串行与并行寻优 | 各自产生 42 组结果，每组摘要一致。排名仅采用约定训练/验证区间；改变留出集数据不会改变入选参数 |

## 验证与交接

```powershell
cargo build --locked --workspace --bins
cargo test --locked -p velod --test step_02 -- strategy
cargo test --locked -p velo-runner --test strategy_wire_host
cargo test --locked -p velo-runner --test headless_backtest
cargo test --locked -p velo-runner --test perf_benchmarks
```

> 环境变量迁移提示：自定义策略宿主二进制路径请使用 `VELO_RUNNER`（默认自动查找同目录 `velo-runner`）。旧环境变量 `VELO_STRATEGY_HOST` 已弃用，仅在 `velod` 中保留向后兼容回退，原独立包 `crates/ts-strategy-host` 已退役。

只读阶段从真实 CLI 加载 TS 策略，用测试验证四种行情的回调顺序、暂停恢复、停止、重复运行和回调超时后的状态查询。手动运行步骤见 [运行 TypeScript 策略](../../README.md#运行-typescript-策略)。

策略可以在 Hyperliquid 测试网和主网接收指定永续或现货品种的行情。`strat start <strategy> for <symbol>` 优先使用显式品种，省略 `for` 时使用当前 CLI 会话通过 `use` 选中的品种。启动时必须解析出一个品种，运行中持续使用该品种。在线环境以 `--offline` 启动时会拒绝启动策略。

`strat stop` 成功时会等待宿主子进程退出，再从活跃实例注册表中移除该实例。停止回执返回最终的 `stopped` 状态和日志。随后的 `strat status` 列表及按策略名或 Run ID 的查询只返回活跃实例及留存的故障实例。

`velod` 在内存中合计保留最近 32 个已结束实例的记录。已停止记录保存策略名、品种、K 线周期和原 Run ID，故障记录保存状态和诊断日志。可用 `strat start <run-id>` 根据留存记录重新启动。新实例加载当前策略文件并分配新 Run ID，默认沿用原品种和周期，也可用 `for <symbol>` 和 `candle <interval>` 覆盖。

`strat status` 的 `Quotes`、`Trades`、`Books` 和 `Bars` 分别统计实例成功处理的报价、公开成交、盘口更新和 K 线。`Candle Interval` 显示订阅周期。从暂停恢复后，在线实例从下一条新行情开始消费。`paper` 模式让每个实例独立回放三组固定 BTC 数据，并按回调和 K 线周期筛选每组数据。

`on_start`、四种行情回调和 `on_stop` 都是同步回调。在 Live/Paper/Replay 模式下，回调内的 `ctx.query` 通过专用本地连接（`strategy_wire` v1）同步请求 `velod`，查询完成后直接返回结果；等待期间只阻塞该实例的子进程，其他策略和服务可以继续运行。在无头 `velo-runner run` 回测模式下，`ctx.query` 在引擎线程内直接同步借用 `Rc<RefCell<Cache>>` 返回结果（零 IPC、零 `unsafe`）。市场查询默认使用绑定品种，余额、仓位、订单和成交默认按账户查询。每次回调的查询等待总预算为 5 秒，另有 1 秒供策略代码执行和响应。[策略查询方法](../../README.md#策略查询)

`ctx.trade` 可在 `on_start` 和四种行情回调中提交结构化委托并返回 Promise。测试网和主网通过 `velo start --environment <testnet|mainnet> --connect`启用交易，订单沿用当前执行账户、绑定品种、风险限额和委托日志。服务以公开行情模式启动时，策略可以运行、接收行情并使用当前环境可用的查询。Paper、Replay 和无头 Backtest 的交易回执带有模拟标记。

交易请求在回调正常结束后派发，线上单实例默认最多缓冲 128 笔未完成请求，模拟模式默认 8 笔（均可通过 `VELO_STRATEGY_PENDING_TRADES` 调整）。在线和 Paper 模式并发派发就绪请求（含 `ctx.trade.batch` 1–50 腿 `SubmitOrderList`），回测/回放按请求顺序串行派发并缓冲至 `NextFrameCommandBuffer` 留待下一帧撮合。`after` 把后续交易与同一实例中的一笔先前请求关联，等待依赖成功回执后释放（若批量请求存在拒单、未知或 IOC 余量被撤销则判定依赖失败）。仍在等待依赖的交易与其他未派发交易都受暂停和门控约束。[策略交易用法](../../README.md#策略交易)

停止时，`velod` 拒绝仍在队列中的交易并交付全部已派发交易的回执，再调用同步的 `on_stop`。此时 `ctx.trade` 只提供针对指定订单的异步 `cancel`。宿主收到撤单回执并处理 Promise 后退出。撤单失败或超时会作为停止失败报告。

测试须经真实 CLI 启动宿主子进程并加载至少一个实际 TS 文件，验证宿主经本地 IPC 订阅与提交，另以模拟时钟覆盖算法边界。用终端提交和查询本地 TWAP/Chase/Scale/Swarm，验证中途取消、暂停后旧切片失效及父子单关联。用同一终端启动参数寻优并读取报告。将可重跑的命令、策略版本、回调轨迹、父子单映射、参数版本冲突和样本外结果交给 [10 完整 CLI 验收](10-cli-acceptance.md)。跨交易所策略归 15 验证，远程连接与执行权交接归 16 验证。仅测试计划生成器时应标明宿主、账户预占和进程终止仍待联调。
