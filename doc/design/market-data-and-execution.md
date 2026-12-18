# 行情选择、Bar 聚合与模拟撮合

本设计遵循[引擎架构规格](nautilus-native-hft-ts-engine-spec.md)。实盘和在线 Paper 使用 LiveNode，历史回测与寻优使用 BacktestEngine。两条路径都由 Nautilus DataEngine 负责内部聚合，通过同一份 VeloStrategyBridge 交付事件。策略只需要处理自己关心的回调。交易状态仍属于原生 Cache、Portfolio 与交易所模型。

## 先确定原始输入，再决定策略可以收到哪些事件

[Dataset](../../crates/velo-backtest/src/replay/dataset.rs) 收集绑定品种的原始数据。目录模式下，`--data` 是原始流的选择器，`--bars` 是策略需要的周期与价格口径。文件模式下原始输入固定为 L2。两种模式都可声明 Bar。回测与寻优从同样的参数或清单生成计划。

1. 目录默认使用可用的行情。有 L2 和独立 BBO 时默认用 L2 派生的报价。显式同时选择 `l2,quotes` 会报错，避免混用两个报价时钟。选 `quotes` 可独立测试真实 BBO。
2. [每个品种的计划](../../crates/velo-backtest/src/replay/market.rs) 按周期解析 Bar。使用 `auto` 时，已选择的外部 LAST 优先。没有匹配的外部 Bar 时，LAST 对应 TradeTick，BID、ASK、MID 对应 QuoteTick。对 `1m` 这样的简写，只有报价可供聚合时采用 MID。显式的 `1m:last` 不能用报价代替。
3. `external` 禁止内部合成，`internal` 禁止同周期外部 Bar 进入回放。未显式指定周期时，已选择的 Bar 分片可提供周期列表。角色和指标声明的周期也在挂载时解析。只提供原始 Tick 且没有声明周期时，`on_bar` 保持静默。
4. [订阅计划](../../crates/velo-engine-core/src/bridge/subscriptions.rs) 分开处理缓存、撮合和策略回调。策略没有订阅的内部 Bar 不会启动计时器。内部读取的逐笔或报价不要求 TS 实现对应回调。角色的 Bar 与依赖检查使用相同的品种、周期、价格和来源。
5. 明确缺少的原始流、聚合输入、指标依赖或排队模型数据会在启动时报告。运行中不切换来源。目录结果中的 `manifest.market_data`、`bar_plan` 和 `execution_data` 分别列出原始输入、BarType 和参与撮合的输入。寻优只共享只读原始数据，时间窗口与试验之间不共享聚合器。

每个品种的同一周期只能绑定一个价格口径。可选 `1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`8h`、`12h`、`1d`、`3d`、`1w`。策略从事件的 `bar_type` 读取完整类型，例如 `BTC-USD-PERP.HYPERLIQUID-1-MINUTE-MID-INTERNAL`。

## 报价文件与时间语义

独立报价的目录分片使用 `"source": "quotes"`，时间单位为 `ms`，不设置 `interval_ms`。Parquet 必需列如下。

| 列 | Arrow 类型 | 含义 |
| --- | --- | --- |
| `time` | Int64 | UTC 毫秒，用于事件时间与可见时间 |
| `bid_px`、`ask_px` | Utf8 | 买一、卖一价格的十进制字符串 |
| `bid_sz`、`ask_sz` | Utf8 | 两侧挂量的十进制字符串 |

L2 每帧生成一组配对的深度和顶档报价。独立报价只生成 QuoteTick。各流按可见时间稳定合并，同刻顺序为 L2、独立报价、逐笔、外部 Bar，同一时刻的所有输入保持在同一批次中。显式回测时间不能超出任一选中流的覆盖范围。自动时间窗口取外部覆盖范围的交集，再为预热留出时间。资金费结算的独立校验保持不变。

内部聚合使用 Nautilus 的左开右闭区间，整分钟的成交计入刚收盘的 Bar。同刻原始数据交付完毕后触发收盘。没有更新的区间不生成平盘 Bar。报价 Bar 使用报价挂量，MID 取两侧挂量的平均值，均不代表真实成交量。外部 Bar 按文件标注的收盘时间和可见时间交付。交易所提供的外部 Bar 与本地 Tick 聚合可能因为区间边界、接收时间和数据缺失而不同。

历史窗口为 `[from,to)`。预热按同一条原生事件流更新指标，保留跨越 `from` 的未收盘周期。最后一条 Tick 后仍会把虚拟时钟推到窗口结束之前，只交付窗口内的已收盘 Bar，不会伪造末尾行情。若从周期中途开始，首根 Bar 只包含实际收到的样本，可用预热窗口补足。

## 决策与执行

[VeloStrategyBridge](../../crates/velo-engine-core/src/bridge.rs) 按订阅计划接收 Nautilus 原生事件。宿主在挂载时提供 [StrategyBinding](../../crates/velo-engine-core/src/execution.rs)，其中的 `StrategyEventSink` 分别通过 `on_market` 和 `on_execution` 接收行情和执行通知。实盘与在线 Paper 使用 [MailboxDriver](../../crates/velo-engine-core/src/execution/mailbox.rs) 有序投递事件，Nautilus 回调无需等待策略线程。

回测与寻优还为每个[回放会话](../../crates/velo-backtest/src/execution/driver.rs) 绑定引擎内部的 `OrderSchedule`。行情交付前，调度器可用预热事件更新指标，或选出当前行情可执行的到期指令。[订单执行层](../../crates/velo-engine-core/src/bridge/orders.rs) 逐笔复核并通过 Nautilus `Strategy` 派发，再交付当前行情。同步产生的回报在这一步已可见。

两条路径通过 [VeloStrategyBridge::step](../../crates/velo-engine-core/src/bridge/step.rs) 调用 `TsExecutionDriver` 唯一的 `step` 方法。每步接收一份 `StrategyStepEnvelope`。桥接层核对返回结果的运行 ID、代次、序号、时间戳、参数版本和可见状态版本。任一字段与输入不符，宿主就收不到该结果中的委托和日志。

| 选中的行情 | 价格保护和订单执行 |
| --- | --- |
| L2 | L2_MBP。沿用顶档双边价格、逐笔成交开关和可选排队模型 |
| 独立报价 | L1_MBP。用真实买卖价保护并在合格的后续报价下发。可同时回放逐笔 |
| 无报价，仅逐笔或逐笔与 Bar | L1_MBP。最新可见逐笔价格提供单价保护，逐笔驱动交易 |
| 只有外部 Bar | L1_MBP。用最短周期的可见收盘价保护，原生 Bar 路径模拟撮合 |

内部 Bar 只驱动策略与指标，不增加可成交流动性。订单按决策可见时间加延迟排队，至少延后 1 纳秒。只在目标品种后续符合条件的原始行情下发，迟到的旧收盘不能成交新订单。没有后续行情时保留未发状态。单价保护采用零点差假设，不向 Cache 写入虚构报价。实盘风控继续要求有效的双边价格。

外部 Bar 成交使用模拟路径，无法还原真实点差、排队和盘中先后顺序。没有收盘流动性时待发指令继续等待。锁定版本的 Nautilus 在同一场所共用盘口类型与撮合开关。跨品种同时要求 L2 和 L1，或某品种要求 Bar 撮合且另一品种会重复消耗外部 Bar 流动性时会在启动时拒绝。账户和持仓始终共用同一账本。

## 实盘与在线 Paper

`strat start alpha --symbol BTC --candle 1m` 默认订阅 Hyperliquid 外部 Candle。使用 `--bar-source internal` 后由 Nautilus 订阅逐笔成交并创建计时器。`--candle 1m:mid` 指定报价聚合。重启同一个运行 ID 时继承其周期和来源，显式传入参数可覆盖。离线 Paper 的短时夹具不会把预制 Bar 标成内部聚合结果。

测试覆盖[独立报价](../../crates/velo-backtest/tests/quotes.rs)、[聚合与窗口](../../apps/velod/tests/phase4/multi_instrument/aggregation.rs)、[回调路由](../../apps/velod/tests/phase4/multi_instrument/callbacks.rs)、[订单执行](../../apps/velod/tests/phase4/multi_instrument/execution.rs)和[在线订阅](../../apps/velod/tests/candle_burst_observability.rs)。
