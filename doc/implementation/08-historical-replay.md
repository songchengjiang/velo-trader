# 08 · 历史数据、确定性回放与命令行研究报告

**前置阶段 06。** 当前已全面切换为 NautilusTrader `0.69.0` 原生 `BacktestEngine` 与 `strategy-runtime-v2` 共享引擎架构（彻底取代早期自研 `SimVenue`）：`crates/replay`（`velo-replay`）提供三层流式 Parquet 管线（`reader` → `decode` → `batch`），`crates/velo-engine` 提供共享 `backtest_host.rs`、`backtest_strategy_core.rs` 与 `bridge.rs`（含 `BacktestStepHandlerFactory` 单次 V8 初始化与全回调 `&Cache` 透传），分别服务两种历史运行形态：① **无头全速并行回测**由 `velo backtest run` / `velo bt run` 透传至 `apps/velo-runner`（`velo-runner run`，进程内 V8、零 IPC、零 Daemon、原生多核并行，输出 `BacktestSummary` 与策略状态，取代原交互式 `velod --environment backtest`）；② **倍速交互回放**由 `apps/velod/src/replay_manager.rs`（`velod --environment replay`，免 `--execute`，通过 `velo start --environment replay` 自动托管）搭配独立 `velo-runner`（`strategy-host` + `strategy_wire` v1）子进程执行。数据集版本清单仓库与 DuckDB 分析视图保留为下文后续扩展计划。[实施总览](README.md) · [运行时升级设计](../design/strategy-runtime-v2.md) · [行情、虚拟时钟与回测契约](../design/market-quant.md) · [账本口径](../design/execution.md)

## Nautilus `BacktestEngine` 历史路径与在线路径对照

| 环节 | 共用计算和模型 | 输入或执行边界 |
| --- | --- | --- |
| 行情与盘口 | 历史路径由 `crates/replay` 三层流式管线（`ReplayReader` `BATCH_SIZE = 1024`、`HistoricalDataDecoder` / `HyperliquidL2ParquetDecoder`、`StreamingDataBatcher`）产生标准 Nautilus `Data::Deltas` 与 `Data::Quote`，送入 `BacktestEngine`（`BookType::L2_MBP`）。 | 在线经 `LiveNode` + `velo-venues` 接收 WS BBO/L2/成交/K 线；历史 Parquet 包含 L2 全量快照，按 `[from, to)` 半开区间与源行序流式喂入。 |
| 时钟与策略同构 | 实盘/纸面、交互 `replay` 与无头 `backtest` 100% 共用 `crates/velo-engine` 的 `VeloStrategyBridge`、`VeloManualDesk`、`BacktestStrategyCore` 以及 `crates/velo-ts-runtime` 指标、指令编译和 `after` 依赖链。 | 在线模式在 `LocalSet` 上由 `Controller` 热插拔挂载（`BridgeMode::Live`）；`replay` 通过 `BacktestEngine::add_strategy` + `MountedHandler::Ready` 挂载强隔离 `velo-runner` 子进程（`strategy_wire` v1）；无头 `velo-runner run` 通过 `BacktestStepHandlerFactory`（`MountedHandler::Factory`）在引擎线程内单次初始化 V8 与零 `unsafe` 借用 `Rc<RefCell<Cache>>`（`on_quote`/`on_trade`/`on_bar` 全部透传 `&Cache`），严格执行两阶段帧边界 + `NextFrameCommandBuffer` 下一帧撮合协议。 |
| 指令与风控 | 共用无场所耦合的 `OrderPlanner`（含单笔、条件触发单、50 腿 `SubmitOrderList` 批量单与每腿 `slippage_bps`）与 `RiskAdmissionGate`（`max_order_notional`、`max_market_exposure`、`halt`/`resume`）。 | 在线经 `VeloIntentDatabase` + `IntentPersistenceFence` 异步落盘并与交易所对账；无头回测通过 `--max-order-notional`/`--max-market-exposure` 在多 `--strategy` 间共享内存 `RiskAdmissionGate`，对 `NextFrameCommandBuffer` 缓冲指令实时预占敞口，期末释放未提交末帧指令预占并明确返回失败，绝不虚构成交。 |
| 委托、成交与回调 | 历史与在线均由 Nautilus `ExecutionEngine` / `Cache` / `Portfolio` 驱动，原样经 `VeloStrategyBridge` 向 TS 投递 `OrderAccepted`/`OrderFilled`/`OrderCanceled`/`OrderRejected`/`OrderDenied` 与 `PositionOpened`/`PositionChanged`/`PositionClosed`。 | 历史撮合由 Nautilus `SimulatedExchange` + `MakerTakerFeeModel`（经 `VenueRegistry::build_simulated_venue` 配置 1.5 bps Maker / 5.0 bps Taker、`OmsType::Netting`、`AccountType::Margin`）驱动；`replay` 暂停期间的回执会被缓冲，恢复后继续结算。 |
| 账户、摘要与查询 | CLI 与 TS 共用 `AccountState`、`OrderStatusReport`、`FillReport`、`PositionStatusReport`。 | 默认初始余额 `10000 USDC`（无头回测用 `--balance <usdc>`、回放用 `replay account balance <金额>` 覆盖）；`velo backtest run` / `velo-runner run` 输出人类可读或 `--json` 固定结构 `{ status, summary, strategies }`（含完整 `BacktestSummary`）。 |

历史架构与端到端回归测试覆盖于 `crates/replay/tests/step_08.rs`、`apps/velod/tests/phase4_backtest_engine.rs`、`apps/velod/tests/phase4_e2e_backtest_replay_paper.rs`、`apps/velo-runner/tests/headless_backtest.rs` 与 `apps/velo-runner/tests/perf_benchmarks.rs`。下文保留后续数据集清单管理与 DuckDB 历史分析的扩展规划。[NautilusTrader 0.69.0 回测源码](https://docs.rs/crate/nautilus-backtest/0.69.0/source/src/)

## 路径与数据契约

在 `crates/replay` 建立包 `velo-replay`，在 `local-storage` 复用文件写入、校验、临时目录与原子发布机制。`DatasetManifest` 至少含数据源及使用范围、环境、场所、品种、UTC 覆盖区间、分区路径、行数、内容哈希、规则版本、会话顺序与缺口。`RunSpec` 引用清单哈希、初始资金、策略版本、费率与资金费、撮合模型、传输延迟、时钟规则和种子。任务输出运行 ID、摘要和可分页的事件明细。

## 逐步实施

1. 将阶段 04 的事件原样录入不可变 Parquet 分区，记录小数位、场所时间和本机接收顺序 `ingress_seq`。先写临时文件，核对记录数与哈希后发布清单；重试同一内容只引用一次。远程归档按已授权来源和版本导入，经同一校验流程发布。损坏、缺期和仅有交易所时间的分区写明覆盖局限。DuckDB 只读历史快照，交互 SQL 的权限隔离在阶段 13 实现。
2. 给每次研究作业创建独立纸面账户、事务库和时钟，关闭交易签名。虚拟时钟前进到下一输入或定时器的较早时刻。同刻先按记录顺序消费行情，再按注册序号触发定时器；新意图最早在决策事件之后且满足模拟延迟的下一合格事件上成交。运行使用接收顺序和当时可见的修订，延迟到达的 K 线修正不能改写早先决策。
3. 配置 NautilusTrader 回测撮合，验证 L2 主动单按价格优先、限价边界和可见数量撮合，一帧的流动性供所有待撮合订单共享。部分成交、撤单和费用均进入 M4/M5。被动队列、仅有 K 线、缺失资金费等各自声明模型或标出无模型。严格模式遇到影响策略输入的缺口终止，并给出最后可信序号。
4. 接入 CLI 的 `replay`（倍速仅影响投递节奏，由 `velo start --environment replay` 托管单例 `velod` 执行）和无头并行回测 `velo backtest run` / `velo bt run`（透传至 `velo-runner run`）。通过终端列出/校验数据清单，选择时间区间、模型及策略，查看作业进度或直接读取 `--json` 输出的成交摘要与策略状态。规范化摘要将随机标识按首次出现映射为稳定序号，保留请求、订单和成交的关联，排除进程 ID、真实墙钟和临时路径。比较两次运行的事件顺序、经济字段、费用、仓位和权益。
5. 计算净收益、最大回撤、手续费和成交笔数。注明权益由抵押余额及标记价未实现盈亏构成，区分资金进出与交易收益。最大回撤取历次峰值至后续低点的最大跌幅；缺标记价、零起始权益或缺历史时明确列出未计算项。给阶段 09 提供可指定采样周期、年化频率与无风险收益口径的指标接口。

## 可复现验收

| 输入与操作 | 期望结果 |
| --- | --- |
| 用录制的意图在 50,000 买入 0.010 BTC，下一合格事件可成交 0.004，随后撤余量；以 51,000 平 0.004，两次费用各 0.10 USDC | 期初 1,000 USDC、期末 1,003.80、期末仓位 0、总费 0.20、成交 2 笔、净收益 0.38%。1 倍和 10 倍的规范化摘要相同 |
| 独立权益序列为 1,000 → 1,100 → 990 → 1,050；两笔买单同时竞争某一帧仅有的 0.010 BTC 卖盘 | 最大回撤为 10%；该帧分摊的总成交量最多为 0.010 BTC，同一输入总有相同的委托优先顺序 |
| 篡改一个已登记分区的内容；另造一次写盘中断或事件缺口 | 前者在模拟前报告哈希不匹配；中断后旧版清单继续可读；严格回测能定位缺口，不输出无标记的完整期业绩 |

## 验证与交接

```text
cargo test --locked -p velo-replay --test step_08
```

测试应在未启动桌面壳的环境从已落盘分区重新打开数据，从真实 `velo` 子进程提交回放和回测，使用另一个 CLI 查询运行结果，覆盖时间区间选择、空区间和重复运行。保存输入清单、完整命令、模型参数、校验和、两份规范化摘要与样例报告，交给 09 和 10。外部归档的真实覆盖率及下载成本待接入数据源后单独测量。
