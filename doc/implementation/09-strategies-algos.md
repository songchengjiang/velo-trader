# 09 · 从 CLI 运行策略、算法拆单与参数寻优

**整体验收依赖 05、06、08。** 复用可重复的回测作业、账户串行队列、预占、幂等、撤单和熔断。TS 宿主可以先用固定行情夹具验证，再接入纸面撮合与回测。同一份策略定义通过 CLI 在历史作业和已授权的单所会话中启动、调参、暂停和恢复。M4 持有父单预算、活动子单和最终派发权。 [实施总览](README.md) · [策略与回放契约](../design/market-quant.md) · [执行与预算归属](../design/execution.md)

## TS 策略框架最终方案

### 运行边界

| 组件 | 职责 |
| --- | --- |
| `packages/strategy-sdk` | 发布 `@velo/strategy-sdk`，定义策略入口、回调、只读快照、参数和结构化委托意图。价格和数量沿用 NautilusTrader 的精确口径。 |
| [VeloStrategyBridge](../../crates/velo-engine-core/src/bridge.rs) | 同一份 Nautilus `Strategy` 和 `DataActor` 实现接收原生行情、订单与仓位事件。宿主在挂载时绑定订阅计划、[StrategyEventSink](../../crates/velo-engine-core/src/execution.rs) 和可选的内部订单调度器 `OrderSchedule`。 |
| [MailboxDriver](../../crates/velo-engine-core/src/execution/mailbox.rs) | 实盘与在线 Paper 通过有界有序队列投递原生事件。[AsyncHost](../../apps/velod/src/strategies/async_host.rs) 实现 `TsExecutionDriver`，通过 [ThreadIsolatedDriver](../../crates/velo-ts-runtime/src/driver.rs) 驱动策略专属线程。 |
| [ReplayDriver](../../crates/velo-backtest/src/execution/driver.rs) | [回测宿主](../../crates/velo-backtest/src/execution/host.rs) 为每个策略建立回放会话，控制预热、帧配对和交易窗口切换。回测与寻优通过 [SyncDirectDriver](../../crates/velo-backtest/src/in_process_ts.rs) 实现的 `TsExecutionDriver` 在引擎线程同步执行策略步骤。 |
| [velo-ts-runtime](../../crates/velo-ts-runtime/src/runtime.rs) | 封装 V8、TS 转译、指标与策略回调。两条执行路径共用 `TsStrategyCore`。 |
| [策略监督器](../../apps/velod/src/strategies/supervisor.rs) | 在 `velod` 内管理在线实例的生命周期、控制请求与故障。 |

[TsExecutionDriver](../../crates/velo-engine-core/src/execution.rs) 只定义 `step`，接收一份 [StrategyStepEnvelope](../../crates/velo-command/src/strategy_step.rs) 并返回 `StrategyStepOutcome` 或错误。两个宿主都通过 [VeloStrategyBridge::step](../../crates/velo-engine-core/src/bridge/step.rs) 调用它。返回结果的运行 ID、代次、序号、时间戳、参数版本和可见状态版本必须与输入逐项相同，宿主才能使用委托和日志。在线宿主在异步任务中等待策略线程响应，Nautilus 回调无需等待。

实盘与在线 Paper 通过 `Controller` 将策略动态挂载到 `LiveNode`。同品种实例共享行情连接，各自使用独立的 `StrategyId`。回测与寻优在第一帧前将策略挂载到 `BacktestEngine`。离线 Paper 使用 [固定行情夹具](../../apps/velod/src/paper_sim.rs)。

### 回调与事件

TS SDK 沿用 NautilusTrader Rust 的回调名称和事件含义。行情支持 `on_quote(QuoteTick)`、`on_trade(TradeTick)`、`on_book_deltas(OrderBookDeltas)` 和 `on_bar(Bar)`。TS 的 `on_start` 在实例绑定品种后、首笔行情和订单回调前执行一次。生命周期由 `on_stop` 结束。[订单和仓位回调用法](../../README.md#订单和仓位回调)

#### 订单与仓位事件

`Cargo.lock` 锁定 NautilusTrader 0.69.0，对应提交 `09d9233f940a52eeba235063367dc3338cd15313`。Rust `nautilus_trading::strategy::Strategy` 继承 `DataActor`。`handle_order_event` 和 `handle_position_event` 在策略运行时分发，先调用该枚举变体对应的具体钩子，再调用通用钩子。`ExecutionEngine` 按事件的 `strategy_id` 发布订单与仓位事件，在应用成交后生成仓位事件并在订单事件之后发布。净额仓位以品种和策略 ID 定位。[Strategy trait](https://github.com/nautechsystems/nautilus_trader/blob/09d9233f940a52eeba235063367dc3338cd15313/crates/trading/src/strategy/mod.rs#L1391) · [ExecutionEngine](https://github.com/nautechsystems/nautilus_trader/blob/09d9233f940a52eeba235063367dc3338cd15313/crates/execution/src/engine/mod.rs#L4318)

[桥接层](../../crates/velo-engine-core/src/bridge.rs) 处理共享风控与订单归属，通过 `StrategyEventSink::on_execution` 按实例投递执行通知。实盘与在线 Paper 的 `MailboxDriver` 把策略订阅的回报与行情放入同一有序队列。需要等待提交、改单或撤单确认的宿主在挂载时调用 [StrategyOrderAcks::bind](../../crates/velo-engine-core/src/execution/mailbox/acks.rs)，传入策略 ID 和事件接收器，取得挂载配置与确认句柄。句柄只对本次挂载有效，即使新实例复用同一策略 ID 也无法沿用。回测与寻优的 `ReplayDriver` 保留待交付的回报，在同步步骤或正常结束时交付。账户与仓位以 Nautilus `Cache` 和 `Portfolio` 为准。

TS 策略通过 `on_order_event` 接收接受、触发、成交、取消、提交拒绝和本地拒绝，通过 `on_position_event` 接收仓位打开、变化和关闭。宿主按类别调用一次同步回调，策略通过 `event.type` 区分事件。Hyperliquid 原生 TWAP 和追踪委托没有普通委托的可验证关联。[支持的宿主事件](../../crates/velo-command/src/strategy.rs)

提交前经四道 `OrderGate`（`connection`、`recovery`、开仓所需的 `opening` 及策略依赖的 `market`）校验。门控关闭后，宿主拒绝不再满足条件的请求并向策略投递 `OrderDenied`。共享 WebSocket `ActionWriter`（默认 24 槽，可用 `--ws-action-inflight` 调至 `1..=100`）将委托绑定到原执行连接，避免跨连接重试。原生 TWAP 丢回执后严格保守保留未知敞口，交由操作者通过 `resolve twap` 显式核销。[实时宿主](../../apps/velod/src/live_host.rs) · [Velo 适配钩子](../../vendor/nautilus-hyperliquid/src/velo.rs)

行情载荷沿用 NautilusTrader 的原生类型。`QuoteTick` 包含买一卖一，`TradeTick` 包含市场成交，`OrderBookDeltas` 包含 L2 盘口价位，`Bar` 包含周期、开高低收和成交量。价格、数量、盘口序号、订单 ID 和纳秒时间戳以字符串传给 TS。

同一实例串行消费行情、账户变化、参数变化和定时器。回调读取一个固定版本的输入快照。`strat set` 按预期版本整批校验参数的类型、单位和范围，在两个回调之间生效。策略源码变更产生新版本，先用纸面回放复验。用引擎时钟驱动定时器，回放时注入虚拟时钟，并记录策略内容哈希、运行 ID、回调顺序、输入事件和账户及参数修订，以便复核实际决策。

### 事件投递

CLI 通过本地 IPC 向 `velod` 提交启动、状态查询和控制命令。策略运行在服务进程内。`VeloStrategyBridge` 按[订阅计划](../../crates/velo-engine-core/src/bridge/subscriptions.rs) 接收原生行情，调用 `StrategyEventSink::on_market` 交付带有回调选择信息的 `MarketEvent` 及 `DriverContext`。回调与撮合顺序见[行情选择与模拟撮合](../design/market-data-and-execution.md)。

[实时队列](../../crates/velo-engine-core/src/execution/mailbox.rs) 默认严格保序。队列满或队头过期会使该实例的运行代次失效。只有显式启用 `conflate_quotes` 才可合并同品种、同连接代次、同状态版本的相邻报价。

联网服务默认使用 `--book-feed l2`，可显式选择 `--book-feed l2Book`。适配器先取得完整快照，再按到达顺序应用增量，向 `DataEngine` 交付以 `CLEAR` 开始的完整 L2 价位数据。同一毫秒内的多次更新依次生效。时间戳回退、删除索引越界或重连后，需要重新取得基线。增量消息没有可独立校验的连续序号，无法仅凭时间戳排除所有缺帧。

实现 `on_bar` 的策略通过 `strat start` 的 `--candle` 选择主周期，通过 `--bar-source` 选择来源。角色或指标也可以声明周期。外部 LAST 使用交易所 Candle 订阅，内部 LAST 使用逐笔成交，MID、BID、ASK 使用报价。策略收到已收盘的 Bar，`ts_event` 对应该周期的收盘边界。[启动参数和回调用法](../../README.md#策略行情)

### 运行与下单

`strat start/status/pause/resume/stop` 管理运行实例。每次启动分配唯一 Run ID，为在线实例创建独立的策略线程。同名同品种实例可并行，分别接收共享行情并维护独立的回调状态。Run ID 可精确查询和控制活跃实例，`*` 对符合状态条件的实例执行批量控制。首期以只读策略验证启动、查看、暂停、停止和故障状态。接入交易后，策略预热完成且取得运行授权才可提交意图。暂停、超时或宿主退出时，`velod` 使旧运行代次的派单权限失效，继续跟踪已发订单。恢复前核对挂单、未决意图和实际仓位。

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
cargo test --locked -p velo-engine-core --lib
cargo test --locked -p velod --test step_02 -- strategy
cargo test --locked -p velod --test phase3_controller_bridge
cargo test --locked -p velod --test phase4_paper_node
cargo test --locked -p velo-backtest --no-default-features --test phase4_backtest_engine
cargo test --locked -p velo-backtest --test strategy_thread
cargo test --locked -p velo-backtest --test headless_backtest
```

只读阶段从真实 CLI 加载 TS 策略，用测试验证四种行情的回调顺序、暂停恢复、停止、重复运行和回调超时后的状态查询。手动运行步骤见 [运行 TypeScript 策略](../../README.md#运行-typescript-策略)。

策略可以在 Hyperliquid 测试网和主网接收指定永续或现货品种的行情。`strat start <strategy> for <symbol>` 优先使用显式品种，省略 `for` 时使用当前 CLI 会话通过 `use` 选中的品种。启动时必须解析出一个品种，运行中持续使用该品种。在线环境以 `--offline` 启动时会拒绝启动策略。

`strat stop` 成功时会完成实例停止清理，再从活跃实例注册表中移除该实例。停止回执返回最终的 `stopped` 状态和日志。随后的 `strat status` 列表及按策略名或 Run ID 的查询只返回活跃实例及留存的故障实例。

`velod` 在内存中合计保留最近 32 个已结束实例的记录。已停止记录保存策略名、品种、K 线周期和原 Run ID，故障记录保存状态和诊断日志。可用 `strat start <run-id>` 根据留存记录重新启动。新实例加载当前策略文件并分配新 Run ID，默认沿用原品种和周期，也可用 `for <symbol>` 和 `candle <interval>` 覆盖。

`strat status` 的 `Quotes`、`Trades`、`Books` 和 `Bars` 分别统计实例成功处理的报价、公开成交、盘口更新和 K 线。`Candle Interval` 显示订阅周期。从暂停恢复后，在线实例从下一条新行情开始消费。离线 `paper` 夹具让每个实例独立回放三组固定 BTC 数据，并按回调和 K 线周期筛选每组数据。

`on_start`、行情回调与 `on_stop` 都在策略内同步执行。实盘与在线 Paper 的行情查询读取策略线程已收到的快照，账户查询限时读取节点缓存并核对可见版本。回测与寻优在引擎线程内读取当前步骤可见的缓存。[策略查询说明](../../README.md#运行-typescript-策略)

策略通过 `ctx.trade` 发出结构化委托，后续订单事件反映处理结果。实盘与在线 Paper 在回调完成后派发就绪请求。回测与寻优由 `ReplayDriver` 缓冲指令，等待满足延迟和价格条件的后续行情。[策略交易用法](../../README.md#运行-typescript-策略)

正常停止时，`on_stop` 只允许撤单。回测结束时，`ReplayDriver` 释放未发指令的风险预占，最后一帧产生的待发订单不会在停止时补发。

测试须经真实 CLI 向 `velod` 提交至少一个实际 TS 文件，验证策略订阅与委托派发，另以模拟时钟覆盖算法边界。用终端提交和查询本地 TWAP/Chase/Scale/Swarm，验证中途取消、暂停后旧切片失效及父子单关联。用同一终端启动参数寻优并读取报告。将可重跑的命令、策略版本、回调轨迹、父子单映射、参数版本冲突和样本外结果交给 [10 完整 CLI 验收](10-cli-acceptance.md)。跨交易所策略归 15 验证，远程连接与执行权交接归 16 验证。仅测试计划生成器时应标明宿主、账户预占和实例停止仍待联调。
