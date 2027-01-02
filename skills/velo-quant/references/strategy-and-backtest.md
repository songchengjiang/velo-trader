# 从策略工程到可复现回测

## 工程和 SDK

系统终端只有五个策略入口。下例在工程外执行，先初始化，再编辑源码和测试，再构建与验证。

```sh
velo strat init ./demo --template basic --json
velo strat build ./demo --json
velo strat test ./demo --json
velo strat test ./demo/tests/strategy.test.ts --filter momentum --timeout-ms 1000 --bail --json
```

- 一个工程一个策略。`velo.strategy.json` 的 `schema_version` 为 1，`name` 使用 1 至 64 个 ASCII 字母、数字、下划线或连字符，`version` 非空，`entry` 默认 `src/index.ts`。`indicators_dir` 默认 `indicators`。禁止嵌套工程或用链接越界。
- 在工程外向空目录初始化，`--name` 可覆盖目录名。`--force` 会重新生成模板，仍拒绝覆盖非空 src。`--template multi-role` 生成多角色示例。
- 工程根或子目录内，build、test 可省略目录，回测可省略 `--strategy`。工程外显式指定工程根，不能传源码、产物或任意子目录。test 也接受工程内的单个 `*.test.ts` 文件。批量测试从 tests 目录发现用例，`--timeout-ms` 范围 1 至 60000。
- init 和 build 按需同步 SDK。**仅以当前工程的 `.velo/sdk/index.ts` 和 `.velo/sdk/testing.ts` 为类型真相源**。有疑问就重新 build 并读这两份文件，不手改镜像。记录 `data.bundle_sha256`、tier、SDK 版本与 `warnings`。
- 默认按源码准备并缓存。`--prebuilt` 加载已核验的构建产物，校验名称、层级、SDK、元数据和摘要等。修改源码后要重建，不能由旧产物推断新源码已生效。

| 导入 | 常用导出 |
| --- | --- |
| `@velo/strategy-sdk` | `defineStrategy` `VeloStrategy` `StrategyModule` `StrategyContext` `StrategyRole` `StrategyParamSpec` `Indicators` `IndicatorHandle` `IndicatorDeclaration` `VeloIndicator` `QuoteTick` `TradeTick` `Bar` `OrderEvent` `PositionEvent` `MarkFundingEvent` |
| `@velo/strategy-sdk/testing` | `describe` `test` `assert` `createTestHarness` |

默认导出 `defineStrategy({...})`。用 `on_start` 初始化，在 `on_quote`、`on_trade`、`on_book_deltas`、`on_bar` 或 `on_timer` 更新状态。通过 `ctx.query` 读取快照，通过 `ctx.trade` 提交意图，用 `on_order_event`、`on_position_event` 对账。`on_param_change` 处理参数版本切换。不要把提交当作成交。

- 行情与执行事件的 `ts_event` 均为毫秒数。持仓的 `ts_opened`、`ts_closed`、`duration_ms` 也以毫秒为单位。手续费和盈亏均用十进制字符串，单独读取 `currency`。查询成交的手续费币种为 `commission_currency`。
- 行情回调的价格和数量是数字。`ctx.query.quote()` 返回 `QuoteSnapshot`，使用十进制字符串和 `ts_event_ms`。`ctx.query.order(id)` 找不到订单时返回 `null`，成交状态为 `status === "filled"`。
- 用 `bar.instrument_id` 和 `bar.timeframe` 区分品种和周期，`bar_type` 保留用于路由。常规盘口读取优先使用 `ctx.book(instrument?, depth?)`，`on_book_deltas` 是实验性回调。
- Form A 不声明 roles，绑定单标的。Form B 为每个角色声明 name、permission 和 inputs。角色绑定不同标的，observe 只观察，trade 才可交易。用 `ctx.roles` 解析，依赖写入 `depends_on`。回测目录模式用 `--bind leader=BTC,maker=ETH` 替代 `--symbols`，确保各标的时间窗相交。
- 原生 `Indicators.*` 在 indicators 中按别名声明，如 `Indicators.ema({period: 20})`。核对 input、timeframe 和多角色的 instrument。用 `ctx.indicators.fast.read()` 读别名 fast，预热返回 undefined 时跳过信号。
- 自定义指标放在 `indicators/<name>.ts`，从 `@velo/indicators/<name>` 静态导入。用 `VeloIndicator` 声明输入，指标定义对象的 `create` 方法同步返回有 update 方法的对象。单输入接收事件，多输入接收别名和事件。每实例独立保存状态。
- OXC 打包并审查模块。使用工程内静态导入和 SDK。保持同步和确定性，避免 async、Promise、动态导入、eval、文件网络、系统时钟与随机数。`sandbox.deterministic_clock` 只允许 deny。时间取自事件。构建后另做单测，打包通过不能证明逻辑正确。
- 测试用一次性 velot，每文件独立 V8 isolate。`createTestHarness` 传 instrument 或 roles，驱动事件并检查交易意图、日志、参数和异常。至少覆盖预热、相反方向、重复事件、无行情和拒单。检查 `data.tests`，无匹配也算失败。

| bundle.tier | 产物上限 | V8 堆 / 缓冲 | 实时 / 回测启动超时 |
| --- | --- | --- | --- |
| `standard`（默认） | 1 MiB，超过 512 KiB 警告 | 64 / 16 MiB | 4 / 5 秒 |
| `extended` | 4 MiB | 128 / 32 MiB | 6 / 8 秒 |

## 审计输入

已有可信本地目录可跳过下载。联网拉取需指定获准的数据源（`--source` 或预配置的 `VELO_DATA_URL`）。下例的 URL 和 UTC 毫秒窗口由调用者填入。

```sh
velo data ls --source "$URL" --symbol BTC --json
velo data pull --source "$URL" --symbols BTC --from "$FROM" --to "$TO" --streams l2,trades,funding --out ./market-data --concurrency 4 --json
```

1. ls 省略 `--symbol` 得到总清单。逐标的审计 `data.continuous_segments`、`data.gaps`、`data.unreported_gaps` 和 day_revisions。取覆盖全部所需流的连续交集，避开开放及未登记缺口。不要只看首尾时间。
2. pull 也可用 `--last 24h` 替代起止，按服务端最新数据回推。支持逗号分隔标的和并发 1 至 8。`--live-only` 排除回补的非资金费分片，使用后再查连续性。`--allow-insecure-http` 仅用于受控测试，切勿发送凭据。检查下载与缓存计数、`data.instruments` 内区间和缺口，保留哈希校验后的 catalog.json 和数据版本。
3. 行情连续不能证明资金费完整。默认 `--funding required`。核对每个标的、所需小时的真实 fundingHistory 费率、对应结算事件的预言机价格凭据、时间、可见时间和 SHA-256。缺证据就补数或缩窗，不能用行情中价或零值填补。单 Parquet 输入用 `--parquet`，需要独立结算目录时配 `--funding-catalog`。
4. `--funding disabled` 仅供 run 做未计资金费的实验，要标明局限。opt 拒绝以此排名。`--manifest` 指向作业清单，路径相对该清单解析，避免混传清单已定义的窗口、标的和策略选项。

## 回放、寻优与复盘

固定数据版本、`[from,to)` 毫秒窗口、产物和撮合参数。先创建父目录 `./reports`，确保 `r1` 不存在或为空。第二条例子假设策略已声明整数参数 period，基础模板需先加入该参数及使用它的逻辑。

```sh
velo strat bt run --strategy ./demo --prebuilt --data-dir ./market-data --symbols BTC --from "$FROM" --to "$TO" --report-dir ./reports/r1 --export-logs ./reports/r1/logs.jsonl --json
velo strat bt opt --strategy ./demo --prebuilt --data-dir ./market-data --symbols BTC --from "$FROM" --to "$TO" --param period=10,20,30 --max-trials 3 --split 60/20/20 --metric sharpe --jobs 1 --top 1 --json
```

- 先查 `data.summary.frames`、策略异常、费用与成交合理性。检查 `data.analytics.performance` 的分桶方法和样本长度、costs 的费用与滑点、drawdown 的峰谷。金额及精确比率按十进制字符串处理。
- opt 用 `--param KEY=SPEC` 定义候选，限制笛卡尔积。`--split` 按时间分训练/验证或训练/验证/留出，按验证窗口排名，留出只评估选出的前 K 组。核对 `selection_window`、`windows`、`failed_trials`、`top_trials`、`holdout_failed_trials` 及每个候选的 `holdout_status` 和 `holdout_error`。即便成功也要检查失败的试验。不要用留出结果反复调参。
- 固定候选后用 run 的 `--param period=20` 等单值复查，换未使用过的区间验证，保留失败记录。进入 Paper 前比对相同构建摘要、绑定、费用、延迟和参数。

run 的 `--report-dir` 要用新目录或空目录。单项导出与目录导出互斥，各自用不同文件路径。日志 `--export-logs` 是额外 JSONL，可与目录同用。

| 文件 | 单项选项 | 排查用途 |
| --- | --- | --- |
| `summary.json` | `--export-json` | 原生 analytics v1，核对 summary、analytics、equity_curve、closed_positions 和 provenance |
| `equity.csv` | `--export-equity` | 定位回撤时段和资金曲线跳变 |
| `trades.csv` | `--export-trades` | 回查成交时间、价格、数量与手续费 |
| `positions.csv` | `--export-positions` | 按闭合持仓周期核对净损益和胜率 |
| `report.html` | `--export-html` | 离线浏览，明细回原始文件复核 |

使用独立资金费目录时，终端可见 `data.summary.funding_catalog`，导出文件在 `provenance.funding_catalog_sha256` 记录其摘要。逐项核对来源和指标，避免假定两个 summary 逐字段相同。

按运行 ID、时间和标的关联日志与成交。若报告缺失，先按 [JSON 契约](cli-json-contract.md)区分参数失败、运行失败与中断，再决定修正输入还是代码。

## 部署与决策复核

核对目标和交易环境后再发布。标准档代码上限 1 MiB，扩展档上限 4 MiB。代码与源码映射合计、序列化后的整帧各自不得超过 4 MiB。接近上限时在工程清单设 `"sourcemap": false` 后重新构建。

```sh
velo strat deploy ./demo --prebuilt -p period=20 --json
velo strat logs demo-1 --source runtime --grep step_decision --tail 500 --json
velo audit logs --event strategy_deployed --tail 50 --json
velo strat bt run --strategy ./demo --prebuilt --data-dir ./market-data --symbols BTC --from "$FROM" --to "$TO" --decision-log all --decision-sample 1 --export-logs ./replay.jsonl --json
```

启动和回测可选择 `--decision-log off`（默认）、`--decision-log actions`（有动作或拒单）或 `--decision-log all`。从第 0 帧起按 `--decision-sample` 指定的正整数间隔采样。完整验真选 all 和 1，固定同一产物、参数、绑定和行情窗口，逐帧检查 `actions_sha256`。日志含业务信息，按需开启并妥善保管。
