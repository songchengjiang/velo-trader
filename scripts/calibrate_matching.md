# 离线比较撮合结果

`calibrate_matching.py` 使用 Python 3.10+ 标准库读取一份 Velo 审计 JSONL，与任意多组 Paper 审计或 `bt run` 成功报告作比较。脚本只读命令指定的本地文件。它不会查找账户日志、连接交易所、下单或修改撮合参数。

## 验证和使用

运行合成数据测试。测试在临时目录生成审计、回测 JSON 和成交 CSV，并通过命令行同时比较 Paper 和回测两组结果。

```powershell
python -B scripts/test_calibrate_matching.py -v
```

做实际比较时，准备同一合约、同一策略及同一市场时段的数据，尽量让各组使用相同的订单意图、行情、参数及资金约束。审计文件须包含订单从提交到结束的完整过程。脚本按合约过滤审计，将该合约的所有策略一起统计。若要研究单一策略，请先准备独立的审计样本。回测统计覆盖整次运行，请勿使用多合约回测。

将 `velo strat bt run --json` 的完整单行输出保存为 JSON 文件，同时用 `--export-trades` 导出成交明细。脚本先检查 `ok` 严格为 `true`，再读取 `data` 中的报告。失败或取消时，即使有部分报告也会拒绝比较。

也可以直接传入 `--report-dir` 下的 `summary.json` 或 `--export-json` 文件。两者都是独立的 analytics v1 报告，运行状态和合约绑定在 `provenance` 中。配套成交文件可用同目录的 `trades.csv`。独立报告没有订单事件账本，无法据此计算提交时延。旧版裸回测 JSON 仍可读取。

下面的示例比较两组回测和一次 Paper 审计，路径替换为对应文件。每个 `--sim` 的首个参数是唯一组名。

```powershell
python -B scripts/calibrate_matching.py --instrument BTC-USD-PERP.HYPERLIQUID --audit observed.jsonl --sim baseline baseline.json baseline.csv --sim queued queued.json queued.csv --sim paper paper.jsonl
```

输出到标准输出的 JSON 包含 `reference`、`simulations` 及每组的 `simulation_minus_audit`。差值为仿真减去观测值，比例用 0 到 1 的小数表示。数量和比例以十进制字符串保留精度。缺少证据时返回 `null`，请同时查看 `warnings` 和各时延分布的 `n`。

## 指标口径

| 字段 | 计算方法与限制 |
| --- | --- |
| `order_fill_rate` | 至少成交一次的唯一订单数除以订单数。审计分母为 `order_submitted` 数量，回测分母为 `summary.order_count`。拒单和未结束订单可能造成口径差异。 |
| `fill_count`、`filled_qty` | 每笔部分成交单独计数，数量为全部 `last_qty` 或 CSV 的 `qty` 绝对数量之和，买卖不抵销。审计中没有对应提交的成交会被排除并计入告警。 |
| `qty_fill_rate` | 审计成交数量除以提交时的原始数量之和。改单可能改变数量，审计未保留完整改单轨迹。原始数量缺失时不计算。 |
| `maker_fill_share` | 被标记为 maker 的成交笔数占全部成交笔数的比例，口径按笔数。 |
| `submit_to_ack_ms`、`submit_to_first_fill_ms` | 审计中同一 `client_order_id` 首次接受、首次成交的 `ts_ms` 减去提交时间，统计有效样本量及最近秩 p50、p95。它们包含本机接收和处理时间，无法单独推算交易所内部延迟。 |

回测报告带有订单账本时，工具按策略和账本订单编号归组，从 Submitted、Accepted 和 Filled 事件读取模拟时间、唯一成交订单数及成交数量。模拟时钟和实盘本机接收时钟的含义不同，时延差只能用于诊断。账本没有原始下单量，数量成交率会留空。没有账本时，可用 CSV 统计成交数量和唯一订单数，提交延迟仍留空。跨运行的订单 ID 配对需要 CSV，不能用账本的内部编号配对。

仅当各组明确复用了同一批订单标识时，才添加 `--pair-by-client-id`。该选项只比较双方都有成交、方向相同且 `client_order_id` 完全一致的订单，输出配对数、每单平均绝对成交量误差和每单平均绝对 VWAP 相对误差（基点）。未配对订单仍计入各自的汇总指标。无可配对记录时给出原因，脚本不会根据接近的价格或时间猜测配对关系。只研究双边均成交的子集会有选择偏差，请结合整体成交率及覆盖情况判断。
