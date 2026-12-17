> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# 行情、策略与回测详细设计

Velo 在命令行完整覆盖 Hyperliquid 市场目录查询、四类行情订阅、基于 `crates/velo-ts-runtime` 与 `apps/velo-runner` 的 TypeScript 策略与指标运行时，以及基于共享 `crates/velo-engine` 与 Nautilus `BacktestEngine` 的无头多核并行回测（`velo backtest run` / `velo-runner run`）与 `velod` 托管的倍速交互回放（`replay`）。[模块总览](README.md) · [运行时升级设计](strategy-runtime-v2.md) · [原架构与范围](../velo_v2_0.md)

## M3 合约与行情

| 契约 | 主要字段与口径 | 使用方 |
| --- | --- | --- |
| `InstrumentAny` / `InstrumentInfo` | 直接复用 NautilusTrader `0.69.0`（`high-precision`）品种模型提供 `InstrumentId`、合约类型（永续、HIP-3、现货、结果市场）、乘数、计价/结算币、步长、最小约束及 `info["maxLeverage"]` | `velo-venues` 加载并注册进 Nautilus `Cache`，`OrderPlanner` 与 CLI `query instruments` 统一消费 |
| 原生行情事件 | `QuoteTick`、`TradeTick`、`OrderBookDeltas`、`Bar`，统一携带 `InstrumentId`、`UnixNanos` 时间戳与精确十进制 `Price`/`Quantity` | Nautilus `DataEngine` 分发至 `VeloStrategyBridge`（Live/Paper）或 `BacktestEngine`（Backtest/Replay） |
| 盘口与新鲜度门控 | `BookFeedMode` 支持 `l2Book` 全量快照与 `l2` 紧凑增量；`HyperliquidDataGates` 维护全局 `market_gate` 与按品种粒度的 `instrument_market_gate` | 断线或过期关闭门控，立即拦截依赖新鲜行情的开仓与策略提交，恢复收到新鲜数据后重新放行 |

价格、数量与币种按 NautilusTrader 品种和适配器规则校验。Hyperliquid 的验收覆盖有效数字、小数位和整数价例外。在线 `paper` 默认复用 Hyperliquid 测试网公开 `DataClient` + 本地 `SimulatedExchange`；`--offline` 使用 `paper_sim` 内置的离线 3-tick 确定性夹具或 `FixtureDataClientFactory`。[Hyperliquid 价格与数量规则](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/tick-and-lot-size)

首次订阅为 `Syncing`。`l2Book` 与 `l2` 均在适配器层归一化为以 `CLEAR` 起始的完整 L2 价位增量并送入 `DataEngine`。断线或数据过期时关闭对应 `OrderGate`，恢复连接并收到新数据后重新打开。账户回报由执行客户端经 `ExecutionEngine` 独立驱动，不因慢策略行情消费受阻。[Hyperliquid 行情订阅](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)

**指标与多周期输入。** `crates/velo-ts-runtime`（由唯一含 V8 的二进制 `apps/velo-runner` 链接）内置 `nautilus-indicators = "=0.69.0"` 原生指标与用户自定义 `VeloIndicator`（支持 `bar`/`quote`/`trade`/`book_deltas` 单路与多路具名输入），运行时在调用策略回调前自动更新指标并检查预热状态；多实例共享同品种同周期订阅。

## M6 策略与算法

**同构桥接与双形态运行（`crates/velo-engine::VeloStrategyBridge` + `apps/velo-runner`）。**
- 共享 TS 运行时 `crates/velo-ts-runtime`（`deno_core = "=0.371.0"` V8 + `oxc = "=0.101.0"` TS 转译 + `nautilus-indicators` + `guard.rs`）通过 `@velo/strategy-sdk` 提供同步 `ctx.query.*`、原生/自定义 `ctx.indicators.*`、同步回调（`on_start`、`on_quote`、`on_trade`、`on_book_deltas`、`on_bar`、`on_order_event`、`on_position_event`、`on_stop`）以及异步 `ctx.trade.*`（含 `market`/`limit`/`stop`/`take`/`scale`/`batch`/`twap`/`trailing`/`amend`/`cancel`/`cancelAll`/`cancelTwap`/`close`/`protect`，支持 `after` 依赖链）。策略运行时抽象 `StrategyHostChannel` 让同一套逻辑无缝运行于两种执行形态：
- **Live / Paper / Replay 强隔离策略子进程（`velo-runner` `VELO_RUNNER_MODE=strategy-host` + `strategy_wire` v1）**：
  - `velod`（零 V8）为每个策略实例以 `env_clear()`（显式白名单透传 `PATH`/系统路径与 Unix `XDG_RUNTIME_DIR`）与 `Stdio::null()` 拉起独立 `velo-runner` 子进程（独立 PID 与 64 MiB V8 堆限制，取代已退役的 `crates/ts-strategy-host`），通过一次性当前用户 ACL 本地连接（UDS / NamedPipe + 32B 随机 Token）与 **`strategy_wire` v1** 混合二进制协议通信（8B 帧头、4 MiB 上限；热路径 `Quote` 92B / `OrderBookDelta` 69B / `CompletedEmpty` 8B 手写小端编码；控制路径 `rmp_serde::to_vec_named`；写端合并缓冲 + 读端 64 KiB `BufReader`，单次空日志回调往返 ≤ 4 次 I/O）。
  - **Live / Paper（`BridgeMode::Live`）**：通过 `nautilus_system::controller::Controller`（`create_strategy` / `remove_strategy`）在运行中的 `LiveNode` 上动态热插拔挂载；每个实例拥有独立 `StrategyId` 与隔离仓位视图；行情事件经非阻塞 `try_send` 推送防止慢 TS 阻塞 `LiveNode`，原生订单与仓位回调经无界通道投递确保不丢执行事件。
  - **Replay（`BridgeMode::Backtest` + `MountedHandler::Ready`）**：通过 `BacktestEngine::add_strategy` 在首帧前预挂载 `SubprocessBacktestStepHandler`（零漏帧，保留并结算 `on_start` 指令，支持回放暂停期间挂载及回执缓冲；本地 `replay` 无资金风险，免 `--execute`）。
- **离线无头并行回测（`velo-runner run` + `BridgeMode::Backtest` + `MountedHandler::Factory`）**：
  - 通过 `BacktestStepHandlerFactory::build_on_engine_thread` 在 `BacktestEngine` 线程内一次构造 `!Send` `JsRuntime`、加载策略并执行 `on_start`，直接借用 `Rc<RefCell<Cache>>` 实现零 `unsafe` 同步 `ctx.query.*` 与零 IPC / 零序列化执行；并由 `velo-ts-runtime/src/guard.rs` 提供 RAII 64 MiB OOM 软中断（跳过 `on_stop`）、单线程复用代际 Watchdog（单回调 1s / `on_start` 5s）及 `stop_flag` 外部取消防线。
- **状态机**：`starting → running → paused / faulted / stopped`。回调执行与响应设有界超时（1 秒）及查询总预算（5 秒），超限即转 `faulted` 并隔离故障；`velod` 内存保留最近 32 条已结束实例记录供 `strat start <run-id>` 重启。
- **批量提交（`ctx.trade.batch`）**：单次打包 1–50 笔独立订单（`market`/`limit`/`stop`/`take`）经 `OrderPlanner` 编译为一条 Nautilus `SubmitOrderList`，在 Live/Paper/Backtest/Replay 端到端生效，支持独立每腿 `slippage_bps` 上限、`after` 依赖传播与真实逐腿回执统计（`accepted`/`filled`/`canceled`/`denied`/`rejected`/`unknown`）。

> 注：本地父单算法调度器（`crates/smart-orders` 的 Chase/Swarm/本地 TWAP）、热调参（`strat set`）与 `handover` / 参数寻优（`opt`）保留为阶段 09 后续扩展目标。

## M7 历史数据、回放与回测

**共享三层流式历史管线（`crates/replay` / `velo-replay`）：**
1. **`reader`（`ReplayReader`）**：流式 `ParquetRecordBatchReader`（`BATCH_SIZE = 1024`），严格按 `[from, to)` 左闭右开窗口与源行顺序读取。
2. **`decode`（`HistoricalDataDecoder`）**：插件化解码接口与默认 `HyperliquidL2ParquetDecoder`（由 `default_decoder_for_venue` 按场所解析）。
3. **`batch`（`StreamingDataBatcher`）**：按块（`DEFAULT_CHUNK_FRAMES`）生成 Nautilus 原生 `Data::Deltas` 与 `Data::Quote` 送入 `BacktestEngine`。

**共享 Nautilus `BacktestEngine` 宿主（`crates/velo-engine/src/{backtest_host,backtest_strategy_core,bridge}.rs`）：**
- 彻底取代早期自研 `SimVenue`，运行在独立 OS 线程（独占线程本地 `ACTOR_REGISTRY` 与 `MessageBus`），通过 `VenueRegistry::build_simulated_venue` 配置 `BookType::L2_MBP`、`OmsType::Netting`、`AccountType::Margin` 与 1.5 bps Maker / 5.0 bps Taker 费率模型（默认起始余额 `10000 USDC`）。
- 共享同一核心引擎服务两种边界清晰的历史运行形态：
  - **无头全速并行回测（`velo backtest run` / `velo bt run` → `velo-runner run`，`BacktestRunMode::Batch { chunk_frames }`）**：完全无状态、零 IPC、独立于 `velod`，在进程内直接用 V8 驱动 `BacktestEngine`（支持多 `--strategy` 共享 `RiskAdmissionGate`、风控限额与固定 `--json` 输出 `{ status, summary, strategies }`），跑完即退释放全部内存，天然支持 N 核 N 进程完全并行化（原交互式 `Environment::Backtest` 与 `backtest input/account/start/stop/status` DSL 已在 `strategy-runtime-v2` 中移除）。
  - **倍速交互回放（`velod --environment replay` / `apps/velod/src/replay_manager.rs`，`BacktestRunMode::Replay { speed }`）**：按倍速节流的单帧流式回放，由 `velo start --environment replay` 自动托管单例 `velod`（免 `--execute`），支持 `pause`/`resume`/`stop`、交互式手工委托与隔离 `velo-runner` 子进程策略挂载，保持与线上运行形态一致。
- **两阶段帧边界 + `NextFrameCommandBuffer` 确定性撮合协议**：
  - **Phase A（`on_book_deltas`）**：将上一帧（或满足可选 `latency_ms` 延迟）缓存的指令提交给刚应用完帧 `k` L2 盘口的 `SimulatedExchange` 撮合，并缓存 `deltas_k`；
  - **Phase B（`on_quote`）**：向 TS 策略同步交付 Phase A 的订单/仓位事件与 `deltas_k`、`quote_k`，并在 `on_quote`/`on_trade`/`on_bar` 全部回调统一透传只读 `&Cache`（保证进程内与子进程模式 100% 差分一致），将帧 `k` 新产生的指令写入 `NextFrameCommandBuffer`（并在 `RiskAdmissionGate` 预占敞口）留待帧 `k+1` 撮合；
  - **期末边界**：数据流结束后，仍停留在 `NextFrameCommandBuffer` 中的末帧指令绝不虚构成交，对应风险预占自动释放，TS 策略收到明确失败回执并在 `BacktestSummary::pending_unsubmitted_commands` 中计入。

## 验收样例

| 场景 | 可核对的结果 |
| --- | --- |
| 旧订阅最后一帧迟于重连后的新快照到达，同时让一个展示窗口停止消费 | 盘口保留新代次；该窗口恢复后取得完整快照；M4 获取的行情与持续消费的对照组一致 |
| 纸面买入 0.020 BTC，限价 60,000；决策后的首个合格快照卖盘仅有 0.006 BTC @ 59,999 和 0.010 BTC @ 60,000，后续档位更贵 | 当次共成交 0.016 BTC，剩余 0.004 BTC。决策所在的快照不能回填；同一清单以 1 倍和 10 倍速重放所得成交与账本摘要相同 |
| 算法开启后重复投递一个切片，再暂停策略并投递迟到的下一片 | 重复切片只对应一组已受理子单；旧运行授权的新切片被拒。M5 仍能记录暂停前委托的迟到成交 |
