# Velo 技术方案与模块划分

Velo 划分为 **10 个逻辑模块**。第一个独立交付物是单场所本地命令行工具，采用**三二进制 + 两共享库**的解耦拓扑：`velo`（`apps/cli`，唯一面向用户的终端入口，零 V8）、`velod`（`apps/velod`，零 V8 的实盘与预演单例守护进程，直接集成锁定版本 NautilusTrader `0.69.0` `high-precision` 的 `LiveNode` 与 `BacktestEngine`）与 `velo-runner`（`apps/velo-runner`，全仓唯一链接 V8 的二进制，承担隔离策略子进程宿主与无头全速并行回测两项职责），配合共享引擎库 `crates/velo-engine`、共享 TS 运行时 `crates/velo-ts-runtime` 与交易所插件隔离层 `crates/velo-venues`（原 `crates/engine-dylib` 与 `crates/ts-strategy-host` 均已退役），在 `Live`、`Paper`、`Replay` 与无头 `Backtest` 四种模式下提供 100% 同构的执行与策略桥接。NautilusTrader 提供行情、订单生命周期、基础风控、组合状态与模拟执行；M1～M7 和 M9 在这套引擎上提供命令受理、意图落盘与异步持久化栅栏、风控闸门、策略宿主、历史管线与恢复对账。CLI 验收通过后开发 M8 桌面工作台，工作台通过单所验收后再扩展 M2 的多交易所插件与 M10 的云端执行。同一个 `apps/velod` 服务可部署在本机或云服务器，CLI、桌面壳和策略宿主通过共同的命令与订阅协议连接当前执行域。

单场所基线覆盖 Hyperliquid 测试网与主网多市场（标准永续、HIP-3 永续、现货与结果市场）、独立 `paper`（在线公开行情 + 本地 `SimulatedExchange`）、交互式 `replay`（免 `--execute`、隔离策略子进程）以及无头多核并行 `backtest`（`velo backtest run` / `velo-runner run`）。各里程碑按实际运行证据签收，桌面工作台、多所插件与云端执行各有独立启用条件。[产品目标、DSL、VeloUI Schema 与原型约束](../velo_v2_0.md)

从空仓库实施时，按[AI 分步开发手册](../implementation/README.md)选择工单。每份工单给出前置依赖、实现顺序和独立验收入口；当前完成情况见[实施进度](../implementation/progress.md)。

## 模块职责与交付边界

| 模块 | 负责的决策与数据 | 对其他模块交付什么 | 当前落点与交付边界 |
| --- | --- | --- | --- |
| M1 命令与会话 | 解析 DSL、编解码 IPC v7.0 与 `strategy_wire` v1、维护统一 `<velo_data_dir>`、工作区策略/指标发现与命令帮助 | 类型化 `CompiledCommand`、结构化 `Request`/`Reply`（含 `DaemonInfo`/`Shutdown`）及二进制策略宿主协议 | 已落地于 `crates/velo-command` 与 `apps/cli`；`velo` 单入口托管 `paper`/`testnet`/`mainnet`/`replay` 单例 `velod` 并透传 `velo backtest run` / `velo bt run` |
| M2 交易所适配与签名 | 隔离场所插件注册、凭据分区、共享 WS 动作窗口、四道 `OrderGate` 与场所扩展操作 | `VenueRegistry`、`VenuePlugin`、`VenueExtension`、`CredentialsStore` 与一致的 `SimulatedVenueConfig` | 已落地于 `crates/velo-venues` 与 `vendor/nautilus-hyperliquid/src/velo.rs`（当前内置 Hyperliquid，多所待 M15 扩展） |
| M3 合约与行情 | 使用 Nautilus `DataEngine`、`Cache` 和场所 `DataClient` 维护品种目录、L2 盘口与行情新鲜度门控 | 品种规格、`QuoteTick`/`TradeTick`/`OrderBookDeltas`/`Bar` 与 `market_gate` | 已落地于 Nautilus `DataEngine` + `velo-venues` + `velod::live_host` / `paper_sim` |
| M4 风控与订单执行 | 无场所耦合的订单编排、单笔/品种敞口与腿数速率限额、账户 `halt`/`resume` 熔断、统一手动与策略执行入口 | `OrderPlanner`、`RiskAdmissionGate`、`VeloManualDesk`、`SubmitOrder`/`SubmitOrderList` | 已落地于共享库 `crates/velo-engine/src/{order_planner,risk_gate,manual_desk}.rs` 与 `apps/velod/src/live_host.rs` |
| M5 账户账本与对账 | 极简 SQLite WAL 预提交意图持久化（落盘 `<velo_data_dir>/state/`）、异步持久化栅栏、重启 CLOID 与原生 TWAP 因果快照对账 | `VeloIntentDatabase`（3 张最小表，热路径零写盘）、`IntentPersistenceFence` / `PersistenceBarrier`、恢复状态 | 已落地于 `crates/velo-engine/src/{intent_db,risk_gate}.rs`、`apps/velod/src/live_host.rs` 与 `nautilus-hyperliquid::velo` |
| M6 策略与算法 | 共享 V8（`deno_core`）+ Oxc 策略/指标运行时（含 64MB OOM 软中断与代际 Watchdog）、`velo-runner` 隔离策略子进程与进程内回测执行、`strategy_wire` v1 专用二进制专线 | `VeloStrategyBridge`（`Controller` 热插拔 / `BacktestStepHandlerFactory` 单次 V8 初始化）、`VeloStrategySupervisor`、`@velo/strategy-sdk` | 已落地于 `crates/velo-ts-runtime`、`apps/velo-runner`（取代已退役的 `crates/ts-strategy-host`）、`packages/strategy-sdk`、`crates/velo-engine/src/{bridge,backtest_strategy_core,strategy_staging}.rs` 与 `apps/velod/src/strategy_supervisor.rs`；本地 `smart-orders` 规划后续扩展 |
| M7 历史数据、回放与回测 | 三层流式 Parquet 管线、Nautilus `BacktestEngine` 两阶段帧边界与 `NextFrameCommandBuffer` 下一帧撮合 | 无头全速并行 `velo backtest run` / `velo-runner run`（含 `BacktestSummary`）与 `velod` 托管的倍速交互 `replay` | 已落地于 `crates/replay`（`velo-replay`）、`crates/velo-engine/src/backtest_host.rs`、`apps/velo-runner/src/{backtest_cli,in_process_ts}.rs` 与 `apps/velod/src/replay_manager.rs` |
| M8 桌面与 VeloUI | 编译布局、绑定组件和订阅、展示状态，接收用户操作 | 经 M1 授权的交互命令、行情图、订单和持仓工作台 | **规划中（未启动）**：阶段 10 签收后进入 11～14 开发 |
| M9 本地运行、存储与可观测性 | `velo` 先连后启单例 `velod` 托管（`start`/`stop`/`status`）、单线程 `LocalSet` 生命周期、统一 `<velo_data_dir>` 与日志轮转、非阻塞 JSON 报告、SQLite WAL 后台写入与 checkpoint | `velo` 自动托管 + `velod` 进程宿主、后台写入/checkpoint 线程、优雅停机排空 | 已落地于 `apps/cli/src/daemon.rs`、`apps/velod/src/{main,local,reporting}.rs` 与 `crates/velo-command/src/data_dir.rs` |
| M10 云端执行与商业云 | 云端 `velod` 接管获授权账户的执行权；商业云独立负责身份、模板同步与费用结算 | 可远程 TLS 连接的执行域及独立商业服务接口 | **规划中（未启动）**：阶段 14 单所 UI 签收后进入 16～17 开发 |

三份详细设计覆盖上述十个模块。做账户写入时从交易执行篇开始，做数据或桌面时可直接进入对应分册；`strategy-runtime-v2` 架构升级文档与 PR 5 实测基准另列如下：

- [交易执行、事务与对账（M2、M4、M5）](execution.md)
- [行情、策略与历史回测（M3、M6、M7）](market-quant.md)
- [命令、桌面、本地运行与云服务（M1、M8、M9、M10）](workspace-runtime.md)
- [策略运行时、回测解耦与单入口托管架构设计（已全面落地，PR 1–5）](strategy-runtime-v2.md)（已完成实施与全链路 `--release` 基准验收：共享库 `velo-engine`/`velo-ts-runtime`、`strategy_wire` v1 二进制专线、`velo-runner` 双模式与 `velo` 单入口多客户端托管）
- [精简与中高频化重构执行规格书（最新目标架构，Phase 0–5）](lean-hft-refactor-spec.md)（可直接交接执行的完整重构规范：去 SQLite / Smart Orders / DSL / 外部取证、O(1) 风控、双队列执行底座、TS/V8 热路径升级与实盘同构 Replay）

## 进程与依赖

下图表示当前三二进制 + 两共享库架构的运行时调用与数据流。用户本地统一通过 `velo` 入口操作：对实时与预演域（`paper`/`testnet`/`mainnet`/`replay`），`velo` 按“先连后启、单环境单例”自动托管后台 detached `velod`（零 V8），多个 `velo` 窗口并发共享同一 `velod`；实盘与在线 `paper` 在单线程 `tokio::task::LocalSet` 上由 `LiveNodeHost` 托管 Nautilus `LiveNode`（`NodeRunMode::Hosted`），`replay` 在独立 OS 线程运行 `BacktestHost` + `ReplayJobManager`，策略均由独立 `velo-runner`（`VELO_RUNNER_MODE=strategy-host`）子进程经专用 UDS/NamedPipe + `strategy_wire` v1 二进制协议强隔离执行。离线回测则经 `velo backtest run`（或直接调用 `velo-runner run`）在无头进程内直接驱动 `BacktestEngine` + 进程内 V8（`velo-ts-runtime` + `guard.rs`），零 IPC、零 Daemon、原生多核完全并行。[SQLite WAL 语义](https://www.sqlite.org/wal.html)

```mermaid
flowchart LR
    CLI["apps/cli (velo · 零 V8)\n单入口 · 自动托管 velod / 多窗口共享"] <-->|"CLI IPC v7.0\n(Named Pipe / UDS)"| IPC["apps/velod (零 V8)\nlocal + command"]
    UI["M8 桌面壳 (规划中)"] -.->|"同一协议"| IPC
    RUNNER_H["apps/velo-runner (strategy-host · 含 V8)\nvelo-ts-runtime (V8 + Oxc + Indicators)"] <-->|"专用 UDS/NamedPipe\nstrategy_wire v1 二进制"| SUP["velod::strategy_supervisor"]

    subgraph LivePath["Live / Paper (velod LocalSet · LiveNodeHost)"]
        IPC --> PLAN["velo-engine::order_planner\n+ risk_gate (RiskAdmissionGate)"]
        SUP <-->|"Controller 动态热插拔"| BR_L["velo-engine::VeloStrategyBridge (Live)"]
        PLAN --> DESK["velo-engine::VeloManualDesk"]
        DESK --> N_LIVE["Nautilus LiveNode\nDataEngine / RiskEngine / ExecEngine / Cache / Portfolio"]
        BR_L <--> N_LIVE
        N_LIVE -->|"CacheDatabaseAdapter (热路径零写盘)"| IDB["velo-engine::intent_db\n<velo_data_dir>/state/velo-<env>.sqlite3"]
        IDB -.->|"IntentPersistenceFence\n(WAL Commit 与 EIP-712 重叠)"| VEN
        N_LIVE <-->|"DataClient / ExecClient / OrderGates"| VEN["crates/velo-venues\nVenueRegistry / HyperliquidPlugin + Extension"]
        N_LIVE <-->|"Paper: add_simulated_exec_client"| PSIM["velod::paper_sim\nVeloPaperExecClientFactory"]
    end

    subgraph ReplayPath["Replay (velod 独立 OS 线程 · 免 --execute)"]
        RPL["crates/replay (velo-replay)\nreader -> decode -> batch"] -->|"Data::Deltas + Data::Quote"| N_RP["Nautilus BacktestEngine\n(SimulatedExchange · L2_MBP)"]
        N_RP <-->|"两阶段帧边界 + NextFrameCommandBuffer"| BR_RP["velo-engine::VeloStrategyBridge (Backtest)"]
        IPC --> RPM["velod::replay_manager"] --> N_RP
        SUP <-->|"SubprocessBacktestStepHandler"| BR_RP
    end

    subgraph HeadlessBT["Headless Backtest (独立于 velod · N 核完全并行)"]
        CLI_BT["velo backtest run / velo bt run\n(透传至 velo-runner run)"] --> RUNNER_BT["apps/velo-runner (run · 唯一含 V8)\nvelo-replay + velo-engine::BacktestHost\n+ InProcessBacktestStepHandlerFactory\n(进程内 V8 + guard.rs · 零 IPC)"]
    end

    VEN <-->|"HTTP / WebSocket (共享 ActionWriter)"| EX["Hyperliquid Testnet / Mainnet"]
```

| 部署单元 | 包含的逻辑与故障影响 |
| --- | --- |
| `velo` CLI（`apps/cli`，零 V8） | 唯一面向用户的本地终端入口：对 `paper`/`testnet`/`mainnet`/`replay` 执行“先连后启”自动拉起并共享单例 detached `velod`，提供 `velo start|stop|status` 顶层托管控制、交互 REPL、本地别名与 `--watch` 全屏监看；对离线回测通过 `velo backtest run` / `velo bt run` 透传至 `velo-runner run`。后续 Tauri 桌面壳沿用同一 IPC v7.0 协议。 |
| 本机或云端 `velod`（`apps/velod`，零 V8） | 专注实时交易与预演域（`mainnet`/`testnet`/`paper`/`replay`），零 V8 依赖、零新增用户 CLI 参数；基于 `crates/velo-engine` 与 NautilusTrader `0.69.0`（`high-precision`）装配 `live_host`、`paper_sim`、`replay_manager`、`strategy_supervisor`、`local`、`command`、`reporting`，并通过 `velo-venues` 接入交易所插件。既可由 `velo` 自动后台托管，也可直接由 systemd / 云端 / Tauri 独立监督运行。实盘 Intent DB 统一落盘至 `<velo_data_dir>/state/velo-<env>[.<namespace>].sqlite3`。 |
| `velo-runner`（`apps/velo-runner`，全仓唯一含 V8） | 取代原 `crates/ts-strategy-host`，依赖 `crates/velo-engine` 与 `crates/velo-ts-runtime`（V8 `deno_core` + `oxc` + `nautilus-indicators` + `guard.rs`），承担两种纯粹模式：① 由 `velod` 以 `env_clear()` + `VELO_RUNNER_MODE=strategy-host` 拉起的强隔离策略子进程（专用本地连接 + `strategy_wire` v1 二进制协议，64MB V8 堆）；② 无头全速并行回测 `velo-runner run`（进程内 V8、零 IPC、零 Daemon、跑完即退释放内存）。 |
| `edge-executor` 与 `cloud-api`（规划中） | 阶段 16～17 规划：`edge-executor` 辅助云端 `velod` 部署与监管，`cloud-api` 独立提供商业服务，执行权切换遵循显式交接流程。 |

当前本地控制面使用 `crates/velo-command` 定义的 CLI IPC v7.0（8 字节定长头 + 最大 64 KiB JSON 帧，向后兼容扩展 `DaemonInfo` 与防死锁 `Shutdown`），按当前 OS 用户与 `--environment`（`paper`/`testnet`/`mainnet`/`replay` 及可选 `VELO_IPC_NAMESPACE`）隔离 Windows named pipe 或 Unix domain socket；`velod` 与 `velo-runner`（`strategy-host`）之间的策略数据面采用独立 `strategy_wire` v1 混合二进制协议（8 字节帧头、4 MiB 上限、热路径紧凑小端二进制 + 控制路径具名 MessagePack、合并写 + 64 KiB `BufReader`，单次空日志往返 ≤ 4 次 I/O）。阶段 16 规划在 TCP 上接入 TLS 1.3，沿用同样的有界分帧与协议模型。[命令与运行设计](workspace-runtime.md) · [云端执行验收](../implementation/16-edge-execution.md)

`velod`、`velo-engine`、`velo-runner` 与 `velo-venues` 直接通过 Cargo 依赖锁定版本的 NautilusTrader `=0.69.0`（`high-precision`），通过 `[patch.crates-io]` 引入 `vendor/nautilus-hyperliquid`（Velo 生产钩子集中于 `src/velo.rs`）。交易标识、价格、数量、金额与品种规则统一复用 `nautilus-model`。历史阶段 01 曾通过 `crates/engine-dylib` 验证独立动态库边界（PR #4 退役），早期通过 `crates/ts-strategy-host` 运行 JSON stdio 策略子进程（PR #9 / `strategy-runtime-v2` 退役并由 `crates/velo-ts-runtime` + `apps/velo-runner` 取代）。对外分发时的上游源码与许可边界见[总体设计第 6.1 节](../velo_v2_0.md#61-nautilustrader-内核集成与分发)。

模块映射上，核心运行层（`apps/velod`、`apps/cli`、`apps/velo-runner`、`crates/velo-command`、`crates/velo-engine`、`crates/velo-ts-runtime`）均**零直接依赖 Hyperliquid**，所有交易所能力均经 `crates/velo-venues` 的 `VenueRegistry`、`VenuePlugin`、`VenueExtension` 注入；`crates/replay` 保持纯流式 Parquet 解码与分块；全仓仅 `crates/velo-ts-runtime` → `apps/velo-runner` 链接唯一一份 V8（`velod` 与 `velo-cli` 依赖树零 V8）。

## 跨模块契约

| 交接点 | 双方必须约定的语义 | 失败时由谁处理 |
| --- | --- | --- |
| M1 → M4 提交订单 | `scope=(environment, venue, account)`、`owner_epoch`、`request_id`、截止时间、类型化意图和确认依据。受信界面把需人工确认的单次操作绑定到该请求 ID、意图、账户、会话和代次；M4 受理时原子消费确认。 | M1 拒绝越权，M4 拒绝过期、旧代次或超限。同 ID 不同意图报冲突；客户端断线后按原 ID 查询。 |
| M3 → M4 预演与风控 | 传入合约和盘口版本、有效性、时间与精确定点数，同时读取 M5 已提交的账户视图。提交时在账户执行器中重新求值。 | 报价或规则不完整时 M4 阻止依赖该数据的开仓。预演无写入副作用；基于订单标识的撤单保留独立入口。 |
| M4 → M2 发单 | 每笔单关联已持久化的意图、稳定的 `client_order_id` 和发送尝试，签名前再核对执行权与期限。环境绑定端点与凭据。 | 确定拒绝与发送结果未知分别处理。结果未知时保留风险预占并查单，避免网络超时触发第二笔委托。 |
| M2 → 账户执行器 → M4/M5 | 私有回报区分委托变化、成交、费用与资金事件。按场所事实的唯一键去重，更新订单、余额/仓位及风险预占并提交。 | 对账负责处理迟到、缺失和冲突。查不到成交依据时记录差异，恢复过程保留未核实敞口。 |
| M5 → M8/M6 账户订阅 | 首次返回带 `account_revision` 的一致快照，其后按修订号发布一批已提交变化。订阅绑定账户范围和执行代次。 | 游标越界或断档时获取快照，旧代次丢弃。窗口消费过慢只影响展示，提交后的交易记录仍可查询。 |

**版本分别管理。** 命令与订阅协议主版本控制本地和远程客户端兼容性。合约元数据版本决定如何解释价格和数量，`owner_epoch` 标识谁有权发单，`account_revision` 标识账户状态变化，行情订阅代次标识一条数据流。前端切币只改变行情订阅，不应使已受理订单失效。账户恢复到旧备份则需更换执行代次，即使备份中的修订号与旧窗口碰巧相同，也须重新取得快照。

## 用一笔部分成交单检查模块边界

以下是纸面测试夹具。设账户期初 BTC 仓位为零，合约乘数为 1，一次限价买入 0.010 BTC，限价 50,000，名义金额为 500 个计价币单位。随后以 50,000 成交 0.004 BTC，用户撤销余量。

1. **预演。** CLI 或桌面经 M1 提交相同意图。M4 从 M3 取价格规则和盘口，从 M5 取账户快照，返回估算值、价格保护边界和有效期。此时订单数与预占均不变。
2. **受理。** 用户确认后，M4 在账户队列中重新校验。一次事务写入命令、订单标识和预占；持久化发送尝试后，M2 才向纸面场所发送。客户端此时可以看到“已受理”，实际成交量仍为零。
3. **成交与撤单。** M2 可先收到成交、再收到委托确认。M5 将 BTC 永续的净仓位增加至 0.004 BTC，在结算资产分录记录实际费用；M4 更新累计成交量和预占。重复成交去重，撤单核清后释放未成交的 0.006 BTC 对应额度。开仓成交额 200 只用于计量名义敞口。
4. **恢复与观察。** 在发送与回报之间终止服务，再用同一请求重连。原客户单号应能查回，预期只存在一笔场所委托、一笔成交，最终持仓为 0.004 BTC，活动挂单和本单剩余预占均为零。仓位名义金额与实际保证金、手续费分别核对。对账仍有缺口时，客户端应显示“待核实”。

## 实施顺序与发布决策

| 阶段 | 工作范围 | 阶段结束时应拿出的证据 |
| --- | --- | --- |
| 01～10 · 单所完整 CLI | 01～07 完成会话、行情、交易、账本、恢复和测试网联调。08～09 完成历史、策略、算法、回放、回测和寻优。10 使用独立 CLI 和无头服务签收。 | 在无图形桌面的环境完成配对和确认，查询行情、余额、持仓、委托和审计，复现部分成交、撤余、熔断与重启对账；真实运行本地策略，重复回测得到相同摘要。针对测试网分别留存适配能力和原始回执证据。 |
| 11～14 · 单所 UI | 10 通过后依次开发 VeloUI Schema 与模板、桌面组件、工作台扩展，再验证安装、升级和设备表现。UI 复用 CLI 已验证的协议和风控。 | 两个客户端查到同一账户修订；草稿预览零发单，慢窗口可恢复。14 的候选包在声明支持的设备和场所范围内具备可重放证据。 |
| 15～18 · 多场所、云端执行与综合交付 | 14 通过后，15 的多交易所和 16 的云端连接及执行权交接可分别推进。17 在 15 后验租户、模板同步和费用结算，18 汇总已验收能力。 | 分场所列出能力与对账结果。在 Linux 云服务器上验证三类客户端的连接与重连，并核对本地和云端交接时的单一写入权。收费核对到授权与成交。18 用同一版本重跑跨模块剧本。 |

CLI 阶段在目标 OS 的命令行验证 Nautilus 原生引擎集成、交易所能力、终端预演、风控对账与策略/回测闭环。桌面设备的刷新、渲染和安装体验留到阶段 11～14 测量。90 天可作工期复盘窗口，是否进入下一阶段取决于 10 和 14 的签收结果。[交易执行设计](execution.md) · [路线图与验收指标](../velo_v2_0.md)
