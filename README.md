# Velo

Velo 是一个面向 Hyperliquid 的极简、低延迟中高频（HFT）终端交易、实盘同构模拟与 TypeScript/V8 策略回测平台。

## 架构概览

- **`velo`（`apps/cli`）** 负责命令行、交互会话和策略监看。回测与寻优通过本地 IPC 提交给独立的回测服务。
- **`velod`（`apps/velod`）** 按环境启动独立进程。实盘与 Paper 通过 Nautilus `LiveNode` 驱动，TS 策略各用独立的 V8 线程。账户持仓以交易所对账结果更新原生缓存，`VeloRiskGuard` 从缓存派生敞口并独立维护订单预占。
- **`crates/velo-backtest`** 统一历史数据读取、行情回放、模拟执行和参数寻优。默认开启 `ts`，关闭默认特性后可独立使用历史数据管线和原生回测，无需 V8。
- **轻量持久化（`crates/velo-storage`）**：无 SQLite、零热路径写盘；仅落盘 `risk-<env>.json` 与有界异步（8,192 槽非阻塞丢弃计数）`audit-<env>-YYYYMMDD.jsonl`（UTC 零点自动轮转）。

## 快速上手（离线 Paper）

```sh
cargo build --locked --workspace --bins
./target/debug/velo start --environment paper --offline
```

在 `velo[paper]>` 提示符下输入类型化命令（支持 `help` / `help <subcmd>`）：

```text
query instruments
use BTC
query quote
query book
limit buy 0.010 50000 --post-only
query orders
risk status
exit
```

使用 `./target/debug/velo status --environment paper` 查看状态，`./target/debug/velo stop --environment paper` 停止后台守护进程。

## 运行 TypeScript 策略

策略使用 `@velo/strategy-sdk`（`defineStrategy`），支持单/多品种角色绑定（`--bind`）、确定性 `on_timer`、本地盘口快照 `ctx.book()`、实时 `mark_price`/`funding_rate` 回调、原生 `normalTpsl`（`sl`/`tp`）以及 Fire-and-Forget 异步下单/改单（`amend`、`batchModify`、`ttl_ms`）。

示例策略位于 `examples/strategies/`（含多品种做市示例 `multi_mm.ts`、`order_preview.ts`、`sma_crossover.ts`、`observe_btc.ts`）。

Live 和 Paper 中，`ctx.query.quote()`、`ctx.query.instrument()`、`ctx.query.book()` 和 `ctx.book()` 只读取当前策略线程已收到的行情和绑定信息。缺少新鲜行情时，策略需等待下一次更新。账户查询限时读取本节点缓存，可见版本已变化时返回 `state_version_unavailable`。策略查询不会向交易所补拉历史。成交查询最多扫描 16,384 条订单与事件并返回 512 条成交，超限报错。资金费支付历史和杠杆设置缺少本地快照时返回 `unsupported_query`。

策略默认按顺序接收事件。显式声明 `conflate_quotes: true` 后，Live 和 Paper 可以合并同一标的、同一行情连接代次和同一状态版本的相邻报价。每次合并都先将边界送入审计队列。审计队列满时保留两条报价，策略输入队列满或过期时封禁该实例。L2 增量、执行回报、定时器和改参不会被合并。回测与寻优始终按原始顺序处理。

```sh
./target/debug/velo start --environment paper --workdir examples --instrument BTC
```

```text
strat list
strat start observe_btc --symbol BTC
strat status
strat pause <run-id>
strat resume <run-id>
strat stop <run-id>
```

### 策略行情

Live 与在线 Paper 通过 `strat start alpha --symbol BTC --candle 1m` 订阅交易所的成交价 K 线。加上 `--bar-source internal` 后，Nautilus 用逐笔成交聚合。报价 K 线可用 `--candle 1m:mid`、`1m:bid` 或 `1m:ask`。多品种策略在角色中声明周期。只订阅 Bar 时，聚合所需的原始 Tick 不会额外触发策略的逐笔回调。

## 高速回测与共享内存参数寻优

### 单次回测（支持真实撮合/延迟/负 Maker 返佣与 CSV 导出）

```sh
./target/debug/velo bt run \
  --parquet apps/cli/tests/fixtures/opt_l2.parquet \
  --from 1704083260000 --to 1704083290000 \
  --funding disabled \
  --strategy examples/strategies/order_preview.ts \
  --prob-fill-on-limit 0.9 --submit-latency-ms 5 --maker-fee -0.0002 \
  --export-trades trades.csv --json
```

### 选择行情和 Bar 来源

`bt run` 和 `bt opt` 共用行情参数。目录中用 `catalog.json` 记录 Parquet 分片。单文件 `--parquet` 仍读 L2，可以加 `--bars 1m:mid` 从顶档报价聚合。用 `--verify-hash` 校验选中分片的内容。

```sh
velo bt run --data-dir ./history --symbols BTC --data trades --bars 1m,5m --strategy ./alpha.ts --json
velo bt run --data-dir ./history --symbols BTC --data l2,trades --bars 1m:last,5m:mid --bar-source internal --strategy ./alpha.ts --json
velo bt run --data-dir ./history --symbols BTC --data quotes --bars 1m:bid --strategy ./alpha.ts --json
velo bt run --data-dir ./history --symbols BTC --data bar:1m --bar-source external --strategy ./alpha.ts --json
```

- `--data` 筛选原始行情。省略时使用绑定品种可用的流。L2 已含顶档报价，目录同时提供独立报价时默认用 L2，单独选 `quotes` 可改用独立报价。
- `--bars` 指定所需周期和可选的价格口径，同一周期只能选一种口径。省略时可接收选中的外部 Bar。仅实现 `on_bar` 且未给出周期、目录也没有 Bar 时，不会猜测聚合周期。指标和角色中声明的周期也可触发聚合。
- `--bar-source auto` 默认优先使用已选的同口径外部 Bar，否则聚合 Tick。`external` 要求有对应 Bar，`internal` 强制在引擎内聚合。来源在启动时确定，运行中不切换。
- 逐笔成交可聚合 LAST，报价或 L2 顶档可聚合 MID、BID、ASK。仅有报价时未指定口径默认 MID。显式要求 LAST 却没有成交或对应的外部 Bar 会报错。报价 Bar 的量来自报价挂量，不能当作成交量。
- `--manifest` 文件中的对应字段为 `"market_data":["l2","trades"]`、`"bars":["1m:last","5m:mid"]` 和 `"bar_source":"internal"`。资金费结算仍独立校验，单次实验可显式使用 `--funding disabled`。

| 选中的原始行情 | 可触发的原始回调 | 可用的 Bar |
| --- | --- | --- |
| `l2` | `on_book_deltas`、`on_quote` | 顶档 BID、ASK、MID |
| `quotes` | `on_quote` | BID、ASK、MID |
| `trades` | `on_trade` | LAST |
| `bar:1m` 等 | 无逐笔或盘口回调 | 对应周期的外部 LAST |

策略只接收已实现且有输入的回调。内部聚合的 Bar 用于 `on_bar` 和指标，不参与二次撮合。使用场景、时间窗口和报价文件格式见[多源行情与 Bar 聚合](doc/design/market-data-and-execution.md)。

### 共享内存进程内寻优（`velo bt opt`）

每个时间窗口只解码一次 Parquet 到只读共享内存，多核线程直接零 I/O 并发执行所有参数组合，严格隔离 `train / validate / holdout`：

```sh
./target/debug/velo bt opt \
  --funding-catalog crates/velo-backtest/tests/fixtures/short-funding \
  --parquet apps/cli/tests/fixtures/opt_l2.parquet \
  --from 1704083260000 --to 1704083290000 \
  --strategy my_strat.ts \
  --param spread=0.01..0.05:0.01 \
  --split 60/20/20 --metric sharpe --json
```

## 独立回测服务

`velo bt run` 和 `velo bt opt` 会在本机自动启动 `velod --environment backtest`。服务仅处理历史作业，默认空闲 300 秒后退出。CLI 接收并校验分块结果，成功后原子替换 `--export-trades` 指定的 CSV。回测服务不加载交易凭据。按 Ctrl+C 可请求取消当前作业。

同一回测服务中的作业共享 CPU 和内存预算。启动时按可用内存的一半设置预算，最多 8 GiB，无法探测时按 512 MiB 计算。缓存最多占预算的四分之一且不超过 512 MiB。窗口被移出缓存后，仍在使用它的作业会继续占用预算。解码、并行引擎与 V8、参数网格、交易记录和结果输出都需要预留内存。自动并发会根据剩余预算下调，预留失败时作业报错。预算按估算值控制任务准入，进程实际内存还受原生库和分配器影响。

```sh
./target/debug/velo status --environment backtest
./target/debug/velo stop --environment backtest
```

## Hyperliquid 测试网 / 主网实盘

配置 `.env`（测试网 `HYPERLIQUID_TESTNET_PK` / `HYPERLIQUID_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_TESTNET_VAULT`）或 `.env.mainnet`（主网 `HYPERLIQUID_PK` / `HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_VAULT`）。默认只读，加 `--live` 启用交易。Paper 模式加 `--mainnet-data` 可使用主网只读公共行情。

测试网和主网的账户级定时撤单（DMS）默认关闭。省略 `--dms-timeout-secs` 或设为 `0` 时，进程退出或断线后挂单可能继续成交。设置至少 15 秒（例如 `--dms-timeout-secs 30`）会强制启用 DMS，未确认或过期时禁止开仓。已启用的 DMS 到期会撤销同一账户的全部挂单，包括其他客户端的挂单。通过 `velo status` 查看运行中的配置，修改配置需重启服务。

[测试网自动验收](doc/implementation/07-hyperliquid-testnet.md#当前版本在线验收)使用独立服务和专用测试账户，默认只读行情。手动启动测试网交易服务可运行以下命令。

```sh
./target/debug/velo start --environment testnet --live
```

### 交互终端的实时行情

在联网的交互终端或 `--stdin` 会话中，`use BTC` 会自动订阅 BTC 的最优买卖报价、L2 盘口和标记价格。WebSocket 推送直接更新本地缓存。`query quote` 读取缓存中时间较新的最优报价或盘口买一卖一，`query book` 读取缓存盘口。没有可用数据时最多等待 6 秒，超时可重试。启用交易后，若行情连接未就绪或报价订阅未确认，`query quote` 会在原 6 秒内立即并行尝试一次 HTTP 盘口查询。已确认的健康订阅只等待推送。只有通过新鲜度和双侧价格、数量校验的结果才会返回，且仅供本次查询显示，不写入交易缓存。两次查询之间如果没有新推送，结果可能相同。

新启动的联网服务默认使用 `--book-feed l2`，从初始快照和后续增量重建盘口。BBO 仍独立驱动 `on_quote`。如果 BBO 比深度新，或同一时间的顶档不一致，`query book` 和策略可能暂时只看到一档。需要多档的策略应检查两侧档数。可用 `velo status --environment mainnet` 查看当前的 `book_feed`。已有服务沿用原设置，显式指定不同来源时会提示冲突。需要完整快照订阅时，在启动服务时传入 `--book-feed l2Book`。

`strat status <run-id>` 显示[本机行情和策略时延](doc/implementation/live-risk-replay.md)。`quote_receive_to_step` 和 `book_receive_to_step` 分别从本机收到报价或盘口帧算到准备执行策略，`receive_to_step_done` 包含策略线程处理和返回，单位为微秒。

启用交易后，`query positions` 从本地账户缓存读取持仓，所选品种的标记价格和未实现盈亏随标记价格推送更新。行情推送正常时，报价、盘口和持仓查询均使用本地缓存。

切换到 `use ETH`、执行 `use --clear` 或退出会话会释放当前会话对 BTC 的订阅。其他终端仍在使用 BTC 时，行情会继续更新。

### 启动和断线重连后的账户检查

`velo start` 最多等待 25 秒让服务就绪。若出现 `Daemon probe timed out`，后台进程可能仍在启动。用 `./target/debug/velo status --environment mainnet` 检查主网服务，测试网则把 `mainnet` 换成 `testnet`。确认服务已运行且模式和配置符合预期后，重复原来的 `start` 命令即可接入，无需先停止服务。

在已启用交易的交互终端中，用 `query status` 查看连接和对账状态，用 `query risk` 检查当前是否暂停开仓。

| 终端输出 | 含义与处理 |
| --- | --- |
| `state=WaitingForReconciliation` | 即使 `execution_connected=true`，开仓仍受限。查看 `last_error`，检查账户对账进度和 DMS 状态。 |
| `recovery_in_progress` | 账户数据尚未核实。等待后台重试后再查余额、挂单和持仓，不能把查询失败当作空仓。 |
| `state=Ready` 且 `paused=true` | 对账已完成，开仓仍暂停。若执行过 `nuke`，先检查 `last_nuke` 并按[紧急停止](#紧急停止)中的步骤复核。 |

对账期间若收到更新的账户报告，余额、保证金和权益等数据一致时会保留较新的报告。即使权益未变，只要默认 DEX 的 WebSocket 持仓与账户快照冲突，服务也会继续阻止开仓并重试。

更多操作示例见[实盘风控、运行指标与离线回放](doc/implementation/live-risk-replay.md)，包括跨重启水位、策略级熔断、强平缓冲、地址额度和排队模型。

### 限定永续合约 DEX 范围

测试网和主网默认覆盖全部永续 DEX。交易所列出超过 800 个 builder DEX 时，服务拒绝自动选择，并提示 `perp_dex_scope_required`。可用 `velo start --environment testnet --live --perp-dexes default` 仅启用默认 DEX，或传入 `--perp-dexes default,xyz` 同时启用已上市的 `xyz`。默认 DEX 始终包含在内。命令行优先于 `VELO_PERP_DEXES`，纸面交易、离线和回测环境不接受此配置。

用 `velo status --environment testnet` 核对 `perp_dexes`。修改名单需要重启守护进程。名单外的开仓请求会返回 `dex_out_of_scope`。服务仍监视全网仓位，并把有保证金的 DEX 纳入挂单检查。出现 `out_of_scope_dex_position` 时，账户暂停开仓。请核对该仓位的来源，外部清仓并通过完整对账后才可恢复。重启不会使已有仓位获得本会话的平仓授权。

### 止盈止损、杠杆与风控

- `limit` 和 `market` 可带 `--sl` 或 `--tp`。独立的 `stop` 和 `take` 都需要先用 `use BTC` 选择品种，或在命令中指定 `-s BTC`。
- `leverage` 省略 `--mode` 时沿用当前保证金模式，读取失败则中止修改。成功回执中的 `observed` 是交易所回读值。若缺少该值或与请求不符，先查询对应品种的实际设置，例如 `query leverage -s BTC`。
- 用 `risk set` 修改其他风控参数不会重置下单或撤单额度。调整速率时保留剩余额度，并按新上限封顶。`risk reset-drawdown` 将日内亏损和峰值回撤的计算基准重置为当前权益。

### 紧急停止

`nuke` 暂停整个账户的新开仓、冻结全部策略，并撤销普通委托、触发单和原生 TWAP。已有仓位会保留。`nuke --force` 在确认撤单并重新核对仓位后，按原归属提交只减仓平仓单。`-s BTC` 只限定撤单和平仓范围，其他品种同样会暂停开仓。

用 `query status` 查看 `last_nuke`。终端中的 `Canceling` 表示仍在等待撤单确认，此时 `resume` 会返回 `nuke_in_progress`。账户对账尚未完成时，`resume` 会返回 `reconciliation_required`。`CompletedLatched` 记录上次任务完成时的状态，当前是否暂停以 `latched` 或 `query risk` 中的 `paused` 为准。

**出现 `HaltedForManualReview` 或 `Unverified` 时，请保持暂停。** 即使 `reported_residuals=0`，也不能据此确认空仓。等待账户恢复后，在交互终端清除当前品种筛选，再复核整个账户。

```text
use --clear
query orders
query twap
query positions
```

TWAP 终止后仍可能出现迟到成交，无法确认归属的仓位需要人工处理。核实后再用 `resume` 恢复开仓，已冻结的策略不会自动重启。`nuke` 的暂停只在当前服务进程内生效，需要跨重启保持暂停时另行执行 `halt`。

### 原生 TWAP

连接已启用交易的 Hyperliquid 测试网服务后，用 `twap buy` 或 `twap sell` 提交计划。下面的买入命令会实际下测试网订单。查询和撤销请使用回执中的计划编号。

```sh
./target/debug/velo --environment testnet twap buy '108$' --minutes 5 --randomize -s BTC
./target/debug/velo --environment testnet query twap -s BTC
./target/debug/velo --environment testnet query twap <TWAP_ID> -s BTC
./target/debug/velo --environment testnet twap cancel <TWAP_ID> -s BTC
```

时长为 5 至 10080 分钟。可传固定数量，或用 `$` 金额按提交时买入卖一价、卖出买一价换算并向下取整，取整后至少 100 美元。永续合约可加 `--reduce-only`。交易所负责切片，实际成交金额随行情变化。

暂停开仓、退出 CLI 或关闭服务后，已受理的计划仍可能继续成交。若 `query status` 显示 `native_unconfirmed`，先用 `query twap` 和 `query positions` 核实计划与持仓，避免重复提交。普通 `cancel-all` 针对常规委托，紧急 `nuke` 同时检查范围内的原生计划。撤销后也要复核计划终态与实际持仓。

## 性能基准与验证

[架构复核与回归记录](doc/implementation/nautilus-compliance-audit.md)列出了本地通过的用例、尚待验证的场景和规模指标。使用 `python scripts/production_loc.py HEAD --worktree` 可以分别统计提交和当前工作区的生产 Rust 行数。

回测和寻优使用 `--latency-ms` 作为默认发单延迟，`--submit-latency-ms` 可覆盖它。未指定撤单延迟时继承发单延迟，未指定改单延迟时继承撤单延迟。显式传入 `0` 表示该动作无附加延迟。发单缓冲已经计时的订单不会在模拟交易所重复计时。

```sh
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked -p velo-backtest --no-default-features
cargo test --locked --workspace
cargo build --release --locked --workspace --bins
cargo test --release --locked -p velo-backtest --test perf_benchmarks -- --ignored --nocapture --test-threads=1
```
