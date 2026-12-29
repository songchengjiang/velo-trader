# 08 · 历史数据、确定性回放与命令行研究报告

**前置阶段 06。** `velo strat bt run` 和 `velo strat bt opt` 通过本地 IPC 向 `velod --environment backtest` 提交作业。[历史数据层](../../crates/velo-backtest/src/data/mod.rs)读取 Parquet、验证目录并按可见时间归并行情。[回放层](../../crates/velo-backtest/src/replay/stream.rs)按批次交付单文件、目录或寻优缓存中的数据。[回测宿主](../../crates/velo-backtest/src/execution/host.rs) 在 Nautilus `BacktestEngine` 上挂载策略，按虚拟时钟推进回放。[实施总览](README.md) · [行情选择与模拟撮合](../design/market-data-and-execution.md) · [账本口径](../design/execution.md)

## Nautilus `BacktestEngine` 历史路径与在线路径对照

| 环节 | 共用计算和模型 | 输入或执行边界 |
| --- | --- | --- |
| 行情与盘口 | Nautilus `DataEngine` 按订阅计划处理深度、报价、成交和 Bar。 | 在线经 `LiveNode` 接收推送。历史数据按 `[from, to)` 窗口和可见时间回放，L2 快照产生配对的深度与报价。 |
| 时钟与策略 | `StrategyEventSink` 接收原生行情和执行通知。[VeloStrategyBridge::step](../../crates/velo-engine-core/src/bridge/step.rs) 通过 [TsExecutionDriver::step](../../crates/velo-engine-core/src/execution.rs) 执行策略步骤并校验返回结果的完整标识。 | 在线由 `Controller` 动态挂载策略，`MailboxDriver` 顺序投递。[回测宿主](../../crates/velo-backtest/src/execution/host.rs) 在首帧前为每个策略挂载独立的 `ReplayDriver` 会话，通过弱引用控制预热、交易窗口切换和 L2 帧配对。回测和寻优在引擎线程同步执行 `SyncDirectDriver`。 |
| 指令与风控 | 共享 `VeloRiskGuard` 和原生 `Strategy` 的订单操作。 | [回放会话](../../crates/velo-backtest/src/execution/driver.rs) 通过内部 `OrderSchedule` 调度延迟指令。[调度模块](../../crates/velo-backtest/src/execution/driver/schedule.rs) 在决策时预占风险额度，在目标品种后续合格行情上交给桥接层复核。停止时释放未发送指令的预占。 |
| 成交与回调 | Nautilus `ExecutionEngine` 按 `StrategyId` 路由订单和仓位事件。`Cache` 和 `Portfolio` 维护交易状态。 | 在线由策略线程按序处理回报，历史撮合由原生 `SimulatedExchange` 驱动，回报随同步策略步骤交付。 |
| 策略查询 | 查询限于策略可见的状态版本。 | 在线行情查询读取策略线程的本地视图。回测由 [SyncDirectDriver](../../crates/velo-backtest/src/in_process_ts.rs) 在引擎线程访问当前版本的 `Cache`。 |

相关用例见 [Parquet 回放](../../crates/velo-backtest/tests/step_08.rs)、[原生回测引擎](../../crates/velo-backtest/tests/phase4_backtest_engine.rs)、[Paper 与回测](../../apps/velod/tests/phase4_e2e_backtest_paper.rs) 和 [TS 回测](../../crates/velo-backtest/tests/headless_backtest.rs)。下文保留数据集清单与 DuckDB 分析的扩展规划。

## 批次与执行边界

[单文件](../../crates/velo-backtest/src/replay/source.rs)与[多源目录](../../crates/velo-backtest/src/replay/dataset.rs)通过同一个 `BacktestDataStream` 交付 [DataBatch](../../crates/velo-backtest/src/replay/batch.rs)。每个 L2 帧先写入盘口变更，再写入配对报价，同时记录品种和序号。目录回放保持同一时间戳的事件顺序，并在交易窗口入口分开预热批次。寻优缓存共享不可变窗口，每次模拟向 Nautilus 交付独立批次。

默认的 `ts` 特性提供 TS 执行、作业入口和[参数寻优](../../crates/velo-backtest/src/optimization/mod.rs)。关闭默认特性后，原生回测、历史读取和批次测试均可独立运行。[资金费结算](../../crates/velo-venues-core/src/funding.rs)由 Paper 与回测共用。

## 路径与数据契约

扩展规划沿用 `velo-backtest` 的历史数据层，复用文件写入、校验、临时目录与原子发布机制。`DatasetManifest` 至少含数据源及使用范围、环境、场所、品种、UTC 覆盖区间、分区路径、行数、内容哈希、规则版本、会话顺序与缺口。`RunSpec` 引用清单哈希、初始资金、策略版本、费率与资金费、撮合模型、传输延迟、时钟规则和种子。任务输出运行 ID、摘要和可分页的事件明细。

## 逐步实施

1. 将阶段 04 的事件原样录入不可变 Parquet 分区，记录小数位、场所时间和本机接收顺序 `ingress_seq`。先写临时文件，核对记录数与哈希后发布清单；重试同一内容只引用一次。远程归档按已授权来源和版本导入，经同一校验流程发布。损坏、缺期和仅有交易所时间的分区写明覆盖局限。DuckDB 只读历史快照，交互 SQL 的权限隔离在阶段 13 实现。
2. 给每次研究作业创建独立纸面账户、事务库和时钟，关闭交易签名。虚拟时钟前进到下一输入或定时器的较早时刻。同刻先按记录顺序消费行情，再按注册序号触发定时器；新意图最早在决策事件之后且满足模拟延迟的下一合格事件上成交。运行使用接收顺序和当时可见的修订，延迟到达的 K 线修正不能改写早先决策。
3. 配置 NautilusTrader 回测撮合，验证 L2 主动单按价格优先、限价边界和可见数量撮合，一帧的流动性供所有待撮合订单共享。部分成交、撤单和费用均进入 M4/M5。被动队列、仅有 K 线、缺失资金费等各自声明模型或标出无模型。严格模式遇到影响策略输入的缺口终止，并给出最后可信序号。
4. 用 `velo strat bt run` 和 `velo strat bt opt` 提交回测与寻优作业。通过终端列出/校验数据清单，选择时间区间、模型及策略，查看作业进度或直接读取 `--json` 输出的成交摘要与策略状态。规范化摘要将随机标识按首次出现映射为稳定序号，保留请求、订单和成交的关联，排除进程 ID、真实墙钟和临时路径。比较两次运行的事件顺序、经济字段、费用、仓位和权益。
5. 计算净收益、最大回撤、手续费和成交笔数。注明权益由抵押余额及标记价未实现盈亏构成，区分资金进出与交易收益。最大回撤取历次峰值至后续低点的最大跌幅；缺标记价、零起始权益或缺历史时明确列出未计算项。给阶段 09 提供可指定采样周期、年化频率与无风险收益口径的指标接口。

## 可复现验收

| 输入与操作 | 期望结果 |
| --- | --- |
| 用录制的意图在 50,000 买入 0.010 BTC，下一合格事件可成交 0.004，随后撤余量；以 51,000 平 0.004，两次费用各 0.10 USDC | 期初 1,000 USDC、期末 1,003.80、期末仓位 0、总费 0.20、成交 2 笔、净收益 0.38%。1 倍和 10 倍的规范化摘要相同 |
| 独立权益序列为 1,000 → 1,100 → 990 → 1,050；两笔买单同时竞争某一帧仅有的 0.010 BTC 卖盘 | 最大回撤为 10%；该帧分摊的总成交量最多为 0.010 BTC，同一输入总有相同的委托优先顺序 |
| 篡改一个已登记分区的内容；另造一次写盘中断或事件缺口 | 前者在模拟前报告哈希不匹配；中断后旧版清单继续可读；严格回测能定位缺口，不输出无标记的完整期业绩 |

## 验证与交接

```text
cargo test --locked -p velo-backtest --no-default-features
cargo build --locked -p velo-cli -p velod --bins
cargo test --locked -p velo-backtest --test headless_backtest
```

测试应在未启动桌面壳的环境从已落盘分区重新打开数据，从真实 `velo` 子进程提交回测和寻优作业，使用另一个 CLI 查询运行结果，覆盖时间区间选择、空区间和重复运行。保存输入清单、完整命令、模型参数、校验和、两份规范化摘要与样例报告，交给 09 和 10。外部归档的真实覆盖率及下载成本待接入数据源后单独测量。
