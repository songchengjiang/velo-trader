# Velo

Velo 是一个面向 Hyperliquid 的极简、低延迟中高频（HFT）终端交易、实盘同构模拟与 TypeScript/V8 策略回测平台。

## 架构概览

- **`velo`（`apps/cli`）** 负责命令行、交互会话和策略监看。回测与寻优通过本地 IPC 提交给独立的回测服务。
- **`velod`（`apps/velod`）** 按环境启动独立进程。实盘与 Paper 通过 Nautilus `LiveNode` 驱动，TS 策略各用独立的 V8 线程。账户持仓以交易所对账结果更新原生缓存，`VeloRiskGuard` 从缓存派生敞口并独立维护订单预占。
- **`crates/velo-backtest`** 是回测服务使用的库。单次回测与参数寻优都在工作线程中读取历史数据和运行策略。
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

正式多品种或含 K 线（`on_bar`）的跨小时回测请使用 `--data-dir <dir>`（或 `--manifest run.json`），默认单遍增量 Parquet 解码并跳过磁盘哈希（需要校验时加 `--verify-hash`）。

### 共享内存进程内寻优（`velo bt opt`）

每个时间窗口只解码一次 Parquet 到只读共享内存，多核线程直接零 I/O 并发执行所有参数组合，严格隔离 `train / validate / holdout`：

```sh
./target/debug/velo bt opt \
  --funding-catalog crates/replay/tests/fixtures/short-funding \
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

配置 `.env`（测试网 `HYPERLIQUID_TESTNET_PK` / `HYPERLIQUID_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_TESTNET_VAULT`）或 `.env.mainnet`（主网 `HYPERLIQUID_PK` / `HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_VAULT`）。默认只读，加 `--live` 启用交易。

测试网和主网的账户级定时撤单（DMS）默认关闭。省略 `--dms-timeout-secs` 或设为 `0` 时，进程退出或断线后挂单可能继续成交。设置至少 15 秒（例如 `--dms-timeout-secs 30`）会强制启用 DMS，未确认或过期时禁止开仓。已启用的 DMS 到期会撤销同一账户的全部挂单，包括其他客户端的挂单。通过 `velo status` 查看运行中的配置，修改配置需重启服务。

[测试网自动验收](doc/implementation/07-hyperliquid-testnet.md#当前版本在线验收)使用独立服务和专用测试账户，默认只读行情。手动启动测试网交易服务可运行以下命令。

```sh
./target/debug/velo start --environment testnet --live
```

支持手工止盈止损挂单（`limit` / `market` 加 `--sl` / `--tp` 或独立 `stop` / `take`）、日内亏损/峰值回撤水位线重置（`risk reset-drawdown`），以及紧急 `nuke`（一键熔断风控、冻结全部策略并批量撤单）或 `nuke --force`（撤单后市价只减仓平仓并回报残留仓位）。Paper 模式加 `--mainnet-data` 可直连主网只读公共盘口。

### 紧急停止

`nuke` 暂停整个账户的新开仓、冻结全部策略，并撤销普通委托、触发单和原生 TWAP。已有仓位会保留。`nuke --force` 在确认撤单并重新核对仓位后，按原归属提交只减仓平仓单。`-s BTC` 只限定撤单和平仓范围，其他品种同样会暂停开仓。

用 `query status` 查看任务状态。`canceling` 表示还在等待撤单确认。`halted_for_manual_review` 时应保持暂停，用 `query orders`、`query twap` 和 `query positions` 复核。TWAP 终止后仍可能出现迟到成交，无法确认归属的仓位需要人工处理。核实后再 `resume`，已冻结的策略不会自动重启。`nuke` 的暂停只在当前会话生效，需要跨重启保持暂停时另行执行 `halt`。

### 原生 TWAP

连接已启用交易的 Hyperliquid 测试网服务后，用 `twap buy` 或 `twap sell` 提交计划。下面的买入命令会实际下测试网订单。查询和撤销请使用回执中的计划编号。

```sh
./target/debug/velo --environment testnet twap buy '108$' --minutes 5 --randomize -s BTC
./target/debug/velo --environment testnet query twap -s BTC
./target/debug/velo --environment testnet query twap <TWAP_ID> -s BTC
./target/debug/velo --environment testnet twap cancel <TWAP_ID> -s BTC
```

时长为 5 至 10080 分钟。可传固定数量，或用 `$` 金额按提交时买入卖一价、卖出买一价换算并向下取整，取整后至少 100 美元。永续合约可加 `--reduce-only`。交易所负责切片，实际成交金额随行情变化。暂停开仓、退出 CLI 或关闭服务后，已受理的计划仍可能继续成交。撤销后用 `query twap` 和 `query positions` 核实终态与持仓。普通 `cancel-all` 针对常规委托，紧急 `nuke` 同时检查范围内的原生计划。

## 性能基准与验证

[架构复核与回归记录](doc/implementation/nautilus-compliance-audit.md)列出了本地通过的用例、尚待验证的场景和规模指标。使用 `python scripts/production_loc.py HEAD --worktree` 可以分别统计提交和当前工作区的生产 Rust 行数。

回测和寻优使用 `--latency-ms` 作为默认发单延迟，`--submit-latency-ms` 可覆盖它。未指定撤单延迟时继承发单延迟，未指定改单延迟时继承撤单延迟。显式传入 `0` 表示该动作无附加延迟。发单缓冲已经计时的订单不会在模拟交易所重复计时。

```sh
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --release --locked --workspace --bins
cargo test --release --locked -p velo-backtest --test perf_benchmarks -- --ignored --nocapture --test-threads=1
```
