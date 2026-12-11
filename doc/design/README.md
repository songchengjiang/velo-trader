# Velo 技术方案与模块划分

Velo 划分为 **10 个逻辑模块**。第一个独立交付物是单场所本地 CLI。`velod` 是无头 Rust 服务，直接集成锁定版本 NautilusTrader `0.69.0`（`high-precision`）的 `LiveNode` 与 `BacktestEngine`（原 `crates/engine-dylib` 动态库包装层已在 PR #4 架构重构中退役），通过 `crates/velo-venues` 隔离交易所插件，并在 `Live`、`Paper`、`Backtest`、`Replay` 四种模式下提供 100% 同构的执行与策略桥接。NautilusTrader 提供行情、订单生命周期、基础风控、组合状态与模拟执行；M1～M7 和 M9 在这套引擎上提供命令受理、意图落盘与异步持久化栅栏、风控闸门、策略宿主、历史管线与恢复对账。CLI 验收通过后开发 M8 桌面工作台，工作台通过单所验收后再扩展 M2 的多交易所插件与 M10 的云端执行。同一个 `apps/velod` 服务可部署在本机或云服务器，CLI、桌面壳和策略宿主通过共同的命令与订阅协议连接当前执行域。

单场所基线覆盖 Hyperliquid 测试网与主网多市场（标准永续、HIP-3 永续、现货与结果市场）、独立 `paper`（在线公开行情 + 本地 `SimulatedExchange`）以及 `backtest` / `replay` 历史引擎。各里程碑按实际运行证据签收，桌面工作台、多所插件与云端执行各有独立启用条件。[产品目标、DSL、VeloUI Schema 与原型约束](../velo_v2_0.md)

从空仓库实施时，按[AI 分步开发手册](../implementation/README.md)选择工单。每份工单给出前置依赖、实现顺序和独立验收入口；当前完成情况见[实施进度](../implementation/progress.md)。

## 模块职责与交付边界

| 模块 | 负责的决策与数据 | 对其他模块交付什么 | 当前落点与交付边界 |
| --- | --- | --- | --- |
| M1 命令与会话 | 解析 DSL、编解码 IPC v7.0、维护工作区策略/指标发现与命令帮助 | 类型化 `CompiledCommand`、结构化 `Request`/`Reply` 及策略宿主协议 | 已落地于 `crates/velo-command` 与 `apps/cli`；支持 `paper`/`testnet`/`mainnet`/`replay`/`backtest` 五环境 |
| M2 交易所适配与签名 | 隔离场所插件注册、凭据分区、共享 WS 动作窗口、四道 `OrderGate` 与场所扩展操作 | `VenueRegistry`、`VenuePlugin`、`VenueExtension`、`CredentialsStore` 与一致的 `SimulatedVenueConfig` | 已落地于 `crates/velo-venues` 与 `vendor/nautilus-hyperliquid/src/velo.rs`（当前内置 Hyperliquid，多所待 M15 扩展） |
| M3 合约与行情 | 使用 Nautilus `DataEngine`、`Cache` 和场所 `DataClient` 维护品种目录、L2 盘口与行情新鲜度门控 | 品种规格、`QuoteTick`/`TradeTick`/`OrderBookDeltas`/`Bar` 与 `market_gate` | 已落地于 Nautilus `DataEngine` + `velo-venues` + `velod::live_host` / `paper_sim` |
| M4 风控与订单执行 | 无场所耦合的订单编排、单笔/品种敞口与腿数速率限额、账户 `halt`/`resume` 熔断、统一手动与策略执行入口 | `OrderPlanner`、`RiskAdmissionGate`、`VeloManualDesk`、`SubmitOrder`/`SubmitOrderList` | 已落地于 `apps/velod/src/{order_planner,risk_gate,manual_desk,live_host}.rs` |
| M5 账户账本与对账 | 极简 SQLite WAL 预提交意图持久化、异步持久化栅栏、重启 CLOID 与原生 TWAP 因果快照对账 | `VeloIntentDatabase`（3 张最小表，热路径零写盘）、`IntentPersistenceFence` / `PersistenceBarrier`、恢复状态 | 已落地于 `apps/velod/src/{intent_db,live_host,risk_gate}.rs` 与 `nautilus-hyperliquid::velo` |
| M6 策略与算法 | 独立 V8（`deno_core`）+ Oxc 策略/指标宿主、Nautilus 原生指标、同步查询与异步批量交易 | `VeloStrategyBridge`（`Controller` 热插拔 / `BacktestEngine` 预挂载）、`VeloStrategySupervisor`、`@velo/strategy-sdk` | 已落地于 `crates/ts-strategy-host`、`packages/strategy-sdk`、`apps/velod/src/{bridge,strategy_supervisor}.rs`；本地 `smart-orders` 规划后续扩展 |
| M7 历史数据、回放与回测 | 三层流式 Parquet 管线、Nautilus `BacktestEngine` 两阶段帧边界与 `NextFrameCommandBuffer` 下一帧撮合 | 全速 `backtest`（含 `BacktestSummary`）与倍速交互 `replay` | 已落地于 `crates/replay`（`velo-replay`）与 `apps/velod/src/{backtest_host,backtest_manager}.rs` |
| M8 桌面与 VeloUI | 编译布局、绑定组件和订阅、展示状态，接收用户操作 | 经 M1 授权的交互命令、行情图、订单和持仓工作台 | **规划中（未启动）**：阶段 10 签收后进入 11～14 开发 |
| M9 本地运行、存储与可观测性 | 单线程 `LocalSet` 托管生命周期、IPC 端点隔离、非阻塞 JSON 报告、SQLite WAL 后台写入与 checkpoint | `velod` 进程宿主、后台写入/checkpoint 线程、优雅停机排空 | 已落地于 `apps/velod/src/{main,local,reporting,intent_db}.rs` |
| M10 云端执行与商业云 | 云端 `velod` 接管获授权账户的执行权；商业云独立负责身份、模板同步与费用结算 | 可远程 TLS 连接的执行域及独立商业服务接口 | **规划中（未启动）**：阶段 14 单所 UI 签收后进入 16～17 开发 |

三份详细设计覆盖上述十个模块。做账户写入时从交易执行篇开始，做数据或桌面时可直接进入对应分册；已定稿的中期架构演进与开发实施文档另列如下：

- [交易执行、事务与对账（M2、M4、M5）](execution.md)
- [行情、策略与历史回测（M3、M6、M7）](market-quant.md)
- [命令、桌面、本地运行与云服务（M1、M8、M9、M10）](workspace-runtime.md)
- [策略运行时、回测解耦与单入口托管中期架构设计（已定稿）](strategy-runtime-v2.md)（已定稿的中期演进与开发实施文档：策略运行时二进制专线、独立 `velo-runner` 回测解耦与 `velo` 单入口多客户端托管）

## 进程与依赖

下图表示当前 `velod` 架构的运行时调用与数据流。实盘（`testnet`/`mainnet`）与在线 `paper` 在单线程 `tokio::task::LocalSet` 上由 `LiveNodeHost` 托管 Nautilus `LiveNode`（`NodeRunMode::Hosted`），`VeloManualDesk` 与通过 `Controller` 动态热插拔的 `VeloStrategyBridge` 走完全一致的 `OrderPlanner` → `RiskAdmissionGate` → `RiskEngine` → `ExecutionEngine` 链路；历史 `backtest` 与 `replay` 在独立 OS 线程由 `BacktestHost` 托管 Nautilus `BacktestEngine`，共用 `velo-replay` 三层流式管线与相同的 `VeloManualDesk` / `VeloStrategyBridge`。[SQLite WAL 语义](https://www.sqlite.org/wal.html)

```mermaid
flowchart LR
    CLI["apps/cli (velo)"] <-->|"IPC v7.0 (Named Pipe / Unix Socket)"| IPC["velod::local + command"]
    UI["M8 桌面壳 (规划中)"] -.->|"同一协议"| IPC
    TS["crates/ts-strategy-host\nV8 (deno_core) + Oxc + Indicators"] <-->|"子进程管道 (framed JSON)"| SUP["velod::strategy_supervisor"]

    subgraph LivePath["Live / Paper (LocalSet · LiveNodeHost)"]
        IPC --> PLAN["velod::order_planner\n+ risk_gate (RiskAdmissionGate)"]
        SUP <-->|"Controller 动态热插拔"| BR_L["VeloStrategyBridge (Live)"]
        PLAN --> DESK["VeloManualDesk (VELO-MANUAL-001)"]
        DESK --> N_LIVE["Nautilus LiveNode\nDataEngine / RiskEngine / ExecEngine / Cache / Portfolio"]
        BR_L <--> N_LIVE
        N_LIVE -->|"CacheDatabaseAdapter (热路径零写盘)"| IDB["velod::intent_db\n后台 FIFO 批量写入 + WAL Checkpointer"]
        IDB -.->|"IntentPersistenceFence\n(WAL Commit 与 EIP-712 重叠)"| VEN
        N_LIVE <-->|"DataClient / ExecClient / OrderGates"| VEN["crates/velo-venues\nVenueRegistry / HyperliquidPlugin + Extension\n(vendor/nautilus-hyperliquid/src/velo.rs)"]
        N_LIVE <-->|"Paper: add_simulated_exec_client"| PSIM["velod::paper_sim\nVeloPaperExecClientFactory (SimulatedExchange)"]
    end

    subgraph HistPath["Backtest / Replay (独立 OS 线程 · BacktestHost)"]
        RPL["crates/replay (velo-replay)\nreader -> decode -> batch"] -->|"Data::Deltas + Data::Quote"| N_BT["Nautilus BacktestEngine\n(SimulatedExchange · L2_MBP)"]
        N_BT <-->|"两阶段帧边界 + NextFrameCommandBuffer"| BR_BT["VeloStrategyBridge (Backtest)"]
        IPC --> BTM["velod::backtest_manager"] --> N_BT
        SUP <-->|"同步步进 TsBacktestStepHandler"| BR_BT
    end

    VEN <-->|"HTTP / WebSocket (共享 ActionWriter)"| EX["Hyperliquid Testnet / Mainnet"]
```

| 部署单元 | 包含的逻辑与故障影响 |
| --- | --- |
| 本机或云端 `velod` | 直接集成 NautilusTrader `0.69.0`（`high-precision`）的 `LiveNode` 与 `BacktestEngine`，装配 `live_host`、`paper_sim`、`backtest_host`、`backtest_manager`、`bridge`、`strategy_supervisor`、`manual_desk`、`order_planner`、`risk_gate`、`intent_db`、`local`、`command`、`reporting`，并通过 `velo-venues` 接入交易所插件。实盘与在线 Paper 运行在单线程 `LocalSet`（`DISPATCHES_PER_YIELD = 64` 防止高频行情饿死 IPC），历史回测/回放运行在独立 OS 线程。服务退出后，场所仍可能有活动单，重启通过 SQLite `order_intents` 与 `native_order_attempts` 对账恢复。 |
| `velo` CLI（及规划中的 M8 桌面壳） | `apps/cli` 通过显式 `--environment` 连接对应本地 IPC 端点，支持交互 REPL、本地别名、单次脚本调用与 `--watch` 全屏监看。后续 Tauri 桌面壳沿用同一协议。 |
| `ts-strategy-host` 策略子进程 | `crates/ts-strategy-host` 为每个运行实例提供独立的 V8 + Oxc 沙箱与 `nautilus-indicators`，通过 `packages/strategy-sdk`（`@velo/strategy-sdk`）暴露同步查询、指标与异步交易 API（含 `ctx.trade.batch`），与 `velod` 进程及交易凭据严格隔离。 |
| `edge-executor` 与 `cloud-api`（规划中） | 阶段 16～17 规划：`edge-executor` 辅助云端 `velod` 部署与监管，`cloud-api` 独立提供商业服务，执行权切换遵循显式交接流程。 |

当前本地通信使用 `crates/velo-command` 定义的 IPC v7.0（8 字节定长头 + 最大 64 KiB JSON 帧），按当前 OS 用户与 `--environment`（及可选 `VELO_IPC_NAMESPACE`）隔离 Windows named pipe 或 Unix domain socket。阶段 16 规划在 TCP 上接入 TLS 1.3，沿用同样的有界分帧与协议模型。[命令与运行设计](workspace-runtime.md) · [云端执行验收](../implementation/16-edge-execution.md)

`velod` 与 `velo-venues` 直接通过 Cargo 依赖锁定版本的 NautilusTrader `=0.69.0`（`high-precision`），通过 `[patch.crates-io]` 引入 `vendor/nautilus-hyperliquid`（Velo 生产钩子集中于 `src/velo.rs`）。交易标识、价格、数量、金额与品种规则统一复用 `nautilus-model`。历史阶段 01 曾通过 `crates/engine-dylib` 验证独立动态库边界；PR #4 将引擎整合进 `velod` + `velo-venues` 原生依赖并退役 `engine-dylib`，大幅简化构建、调试并消除跨 dylib 胶水层。对外分发时的上游源码与许可边界见[总体设计第 6.1 节](../velo_v2_0.md#61-nautilustrader-内核集成与分发)。

模块映射上，核心运行层（`apps/velod`、`apps/cli`、`crates/velo-command`、`crates/ts-strategy-host`）均**零直接依赖 Hyperliquid**，所有交易所能力均经 `crates/velo-venues` 的 `VenueRegistry`、`VenuePlugin`、`VenueExtension` 注入；`crates/replay` 保持纯流式 Parquet 解码与分块，不耦合任何具体执行线程。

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
