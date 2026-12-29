# Hyperliquid 线性永续的离线小时资金费

`velo strat bt run` 和 `velo strat bt opt` 默认使用 `funding=required`。例如下面的命令让同一策略的两个独立实例共用一个 USDC 账户。

```sh
velo strat bt run --data-dir ./history --symbols BTC,ETH --strategy ./pair --from 3598000 --to 3600016 --return-bucket-ms 3600000 --json
```

使用 `--manifest run.json` 时只在文件内写 `"funding":"required"` 或省略。只有 `bt run` 支持显式实验 `--funding disabled` 或 `"funding":"disabled"`。输出的 `summary.funding_disabled` 会标识该实验。`bt opt` 拒绝实验配置与标为禁用的结果。交互式 Replay 保留原控制时钟。

单文件行情可用 `--funding-catalog` 显式指定存放 `catalog.json` 的目录。例如下列两次运行都只读 `btc.parquet` 的行情。

```sh
velo strat bt run --parquet ./btc.parquet --funding-catalog ./evidence --from 3600001 --to 3600007 --strategy ./pair --json
velo strat bt opt --parquet ./btc.parquet --funding-catalog ./evidence --from 3600001 --to 3600007 --strategy ./pair --param qty=0.01,0.02 --json
```

该选项要求 `--parquet`，不能与 `--data-dir`、`--manifest` 混用。各分窗按解码器确定的场所、规范品种和精度核对目录，只载入相关期次的资金费证据。行情、策略、绑定、账户、窗口和运行配置仍由原入口指定。省略该选项时不会搜索同目录文件。即使整个窗口短于一小时，持仓期间仍可能遇到尚未证实的结算时点，正式运行会失败。

单文件补证的 JSON 在 `summary.funding_catalog` 中返回 `manifest`、`ledger`、`attribution`。其中 `manifest.funding_catalog_sha256` 是包含各分片摘要的规范目录摘要。Opt 在各分窗的相同三个字段中保留这些信息。补证目录可以仅含资金费分片和对应的品种规格。例如 `crates/velo-backtest/tests/fixtures/short-funding` 中的合成费率事件证明 1704081600000 期次在 1704083260000 开窗前已经结算，无须为该期提供价格。

## 离线输入

在 v1 `catalog.json` 各品种的 `shards` 中，除 L2 之外增加 `funding` 和 `settlement_oracle` 两种来源。沿用 `time_unit` 为 `ms`、半开区间 `from` 与 `to`、目录内相对 `path`、原始文件字节的 `sha256`。同类分片仅在覆盖及内容完全相同的重放场景允许重叠。以下为合成示例，尖括号内替换为实际摘要。完整可执行夹具见 [funding.rs](../../apps/velod/tests/phase4/funding.rs)。

```json
[
  {"source":"funding","time_unit":"ms","from":3597000,"to":3600016,"path":"btc-rates.json","sha256":"<64 hex>"},
  {"source":"settlement_oracle","time_unit":"ms","from":3597000,"to":3600016,"path":"btc-index.json","sha256":"<64 hex>"}
]
```

`btc-rates.json` 保存[官方 fundingHistory](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals) 的单市场响应数组，原件按字节校验。费率为实际小时十进制比值。例中 0.001 即该小时 0.1%。

```json
[{"coin":"BTC","time":3600006,"fundingRate":"0.001","premium":"0"}]
```

`btc-index.json` 是独立结算价表。使用每小时 UTC 起点作期号，以该期实际交易所事件时间结算。原件的纳秒时间截到毫秒后须与费率时间和索引完全相等。可见时间分别记录预言机和费率的已知可用时刻，不得早于事件，策略不订阅这两类结算证据。

```json
[{"period_ms":3600000,"event_ms":3600006,"visible_ms":3600106,"rate_visible_ms":3600206,
  "basis":"settlement_event","source":"https://synthetic.invalid/BTC-3600006.json",
  "path":"BTC-3600006.json","sha256":"<64 hex>"}]
```

`BTC-3600006.json` 是单个结算事件原件，需可追溯至该次清算实际采用的 USD 预言机价格。来源地址仅用于追溯，文件从目录内读取。下例的区块、价格及来源均为合成值。

```json
{"instrument":"BTC-USD-PERP.HYPERLIQUID","block":3601006,"event_ns":3600006505249,
 "settlement_oracle_price":"51000","currency":"USD"}
```

载入器校验文件完整性、字段、标的、精度、时间和结算依据。数据提供方须事先核实原件真实性和清算采用值。文件摘要本身无法证明发布方身份。只接受直接绑定结算事件的 `settlement_event`，不能把邻近快照、标记价、投票、[清算处理前的价格提交](https://www.dwellir.com/docs/hyperliquid/price-concepts) 或账户付款倒推结果填入该字段。离线回测和 CI 均不联网采集数据。

## 对账

- 以场所、规范品种和结算期为键。同证据重复只入账一次，冲突失败。Hyperliquid 各品种共享同一期的实际事件毫秒，时点冲突会失败。每个有净仓的品种都必须有自己的费率和价格。真实零费率保留记录。预热窗不交易、不计费、不计分。
- 按实际结算时点检查撮合前净仓。例中 3600002 成交的仓位计入 3600006 的结算，3600006 的开平仓不影响本期。结算时点落在 `[from,to)` 内即处理，即使名义整点早于 `from`。包括开窗所在的首个部分小时在内，每期若没有可信时点，持续检查该期与窗口交集里可能的结算前净仓，直到期末或窗末。中途开平、无行情尾段也会检查。若最后一毫秒才首次成交，则已无本窗可能计费的时点。
- 对起止两端所在的期次，分片查找分别覆盖整期。已校验的官方费率事件可独立证明本期在窗外结算，无须读取该次扣款的价格原件。只有价表时，必须核对结算依据、来源、可见时间、原件摘要、品种、区块、币种和事件时间。未经验证的索引不能排除结算。窗外数据不产生现金流或评分。
- 按[小时资金费规则](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/funding)，单品种现金流为 `-结算前有符号基础币净仓 × 结算预言机价 × 实际小时费率`，多仓为正，入账为正。使用十进制，按品种净仓计算一次后转为 USDC 账户精度。成交与手续费或返佣由模拟场所入账，不能再次从权益扣除。
- 同刻先结束上一组估值，再结算所有品种，随后执行原有撮合和决策。无行情时也按小时推进，流末结算到截止时间之前。行情帧数和行情起止时间不包含资金费事件。
- 目录运行的 JSON 中，`ledger` 保留成交、费用和分品种资金费证据。`attribution.by_instrument` 与 `attribution.by_binding` 分别归集数量和费用。有唯一净仓归属时计入该绑定，多个绑定抵销且无法唯一分配时留在 `account_residual`。两个视图都不回写账户。
- `summary.final_balance` 为现金总额，`final_available_balance` 为可用余额，`final_equity` 含未实现盈亏。`total_fees` 为有符号手续费，`funding_cashflow` 为独立资金费现金流。回撤、分桶收益和 Opt 目标采用同一账户权益。上述示例配合测试策略，BTC 多 0.01 和 ETH 空 0.01，资金费合计 −0.448，手续费 0.265，未实现盈亏 −0.04，初始 10,000 时净权益为 9,999.247 USDC。
