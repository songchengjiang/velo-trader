# Velo

Velo 是一个面向 Hyperliquid 的极简、低延迟中高频（HFT）终端交易、实盘同构模拟与 TypeScript/V8 策略回测平台。

## 架构概览

- **`velo`（`apps/cli`，零 V8）**：唯一终端入口，自动托管单环境单例 `velod`，内置 `clap` 类型化交易命令、交互 REPL、`--watch` 监看与离线回测/寻优透传（`velo bt run` / `velo bt opt`）。
- **`velod`（`apps/velod`，零 V8）**：实盘（`testnet`/`mainnet`）、纸面（`paper`）与实盘同构交互回放（`replay`）守护进程。基于锁定版本 NautilusTrader `=0.69.0`（`high-precision`），内置增量风控闸门（`RiskAdmissionGate`）、优先级双队列执行底座（`ActionWriter`）、断线重连自动退避恢复、账户级 Dead-Man's Switch（`scheduleCancel`）与无状态一键熔断清仓（`nuke`）。
- **`velo-runner`（`apps/velo-runner`，全仓唯一含 V8）**：基于 `deno_core`（V8）+ Oxc 的隔离 TypeScript 策略执行宿主（`strategy_wire` v3 二进制事件与查询传输），以及无头多核回测与共享内存进程内参数寻优引擎（`velo-runner run` / `velo-runner opt`）。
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

### 共享内存进程内寻优（`velo bt opt` / `velo-runner opt`）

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

## 实盘同构交互回放（Replay）

Replay 模式支持手动下单/改单/撤单/平仓/风控/Nuke、动态启停/暂停/恢复策略、直读 Nautilus `Cache` 零逐帧快照开销，以及与回测同构的小时级资金费率结算：

```sh
./target/debug/velo start --environment replay
```

```text
replay load "apps/cli/tests/fixtures/opt_l2.parquet" --from 1704083260000 --to 1704083290000 --speed 1
replay start
query book
limit buy 0.01 49900
amend <order-id> --price 49950
replay pause
replay resume
replay stop
```

## Hyperliquid 测试网 / 主网实盘

配置 `.env`（测试网 `HYPERLIQUID_TESTNET_PK` / `HYPERLIQUID_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_TESTNET_VAULT`）或 `.env.mainnet`（主网 `HYPERLIQUID_PK` / `HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS`，可选 `HYPERLIQUID_VAULT`）。默认只读，加 `--live` 启用交易。

测试网和主网的账户级定时撤单（DMS）默认关闭。省略 `--dms-timeout-secs` 或设为 `0` 时，进程退出或断线后挂单可能继续成交。设置至少 15 秒（例如 `--dms-timeout-secs 30`）会强制启用 DMS，未确认或过期时禁止开仓。已启用的 DMS 到期会撤销同一账户的全部挂单，包括其他客户端的挂单。通过 `velo status` 查看运行中的配置，修改配置需重启服务。

[测试网自动验收](doc/implementation/07-hyperliquid-testnet.md#当前版本在线验收)使用独立服务和专用测试账户，默认只读行情。手动启动测试网交易服务可运行以下命令。

```sh
./target/debug/velo start --environment testnet --live
```

支持手工止盈止损挂单（`limit` / `market` 加 `--sl` / `--tp` 或独立 `stop` / `take`）、日内亏损/峰值回撤水位线重置（`risk reset-drawdown`），以及紧急 `nuke`（一键熔断风控、冻结全部策略并批量撤单）或 `nuke --force`（撤单后市价只减仓平仓并回报残留仓位）。Paper 模式加 `--mainnet-data` 可直连主网只读公共盘口。

## 性能基准与验证

[本轮验收记录](doc/implementation/lean-hft-validation.md)列出了本地通过的用例、待验证的跨进程行为和未达标的指标。策略线协议更新后须同时更新守护进程和策略宿主。旧布局在握手阶段被拒绝。

回测和寻优使用 `--latency-ms` 作为默认发单延迟，`--submit-latency-ms` 可覆盖它。未指定撤单延迟时继承发单延迟，未指定改单延迟时继承撤单延迟。显式传入 `0` 表示该动作无附加延迟。Replay 和批量回测在发单前保留可撤回的订单，由模拟交易所处理已挂订单的改撤延迟。每种动作只计一次。

```sh
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo test --release --locked -p velo-runner --test perf_benchmarks -- --ignored --nocapture
```
