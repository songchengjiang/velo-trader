# Velo

Velo 是面向 Hyperliquid 的低延迟量化交易终端。你可以在命令行查看行情、下单和管理风险，也可以用同一份 TypeScript 策略做历史回测、模拟交易和实盘交易。

- [`velo`](apps/cli) 提供命令行和交互终端。
- [`velod`](apps/velod) 在后台接收行情、运行策略并执行订单。
- [`velo-backtest`](crates/velo-backtest) 负责历史回放、模拟撮合和参数寻优。

## 快速上手

使用[仓库指定的 Rust 工具链](rust-toolchain.toml)，在仓库根目录编译并启动离线 Paper。无需交易账户。

```sh
cargo build --locked --workspace --bins
./target/debug/velo start --environment paper --offline --workdir examples
```

在 `velo[paper]>` 下查看品种，选择 BTC 并预览一笔名义价值 500 USDC 的限价单。离线模式不会向交易所发单。

```text
query instruments
use BTC
limit buy 0.01 50000 --post-only
```

## 运行 TypeScript 策略

在同一会话中启动 [observe_btc.ts](examples/strategies/observe_btc.ts)。它只记录行情，不下单。

```text
strat list
strat start observe_btc --symbol BTC
strat status
```

将 `strat status` 显示的运行 ID 填入 `strat stop <run-id>` 即可停止策略。

`exit` 只退出会话。要停止后台服务，在系统终端执行 `./target/debug/velo stop --environment paper`。

### 策略行情

离线 Paper 使用内置样本。要改用实时行情，先停止离线服务，再去掉 `--offline` 启动 Paper。此时可在 `strat start` 命令末尾加 `--candle 1m` 订阅 1 分钟 K 线。

## 历史回测

用仓库自带的盘口数据回测同一策略。本例关闭资金费结算，回测摘要应显示 `Frames 30`。

```sh
./target/debug/velo bt run \
  --parquet apps/cli/tests/fixtures/opt_l2.parquet \
  --from 1704083260000 --to 1704083290000 \
  --strategy examples/strategies/observe_btc.ts --funding disabled
```

在 PowerShell 中运行时，去掉行末的 `\` 并将命令合为一行。参数寻优选项见 `./target/debug/velo bt opt --help`。

## Hyperliquid 测试网与主网

在系统终端选择一个环境。新服务默认为 `mode=read-only`，接入已有服务时请核对实际模式。

| 环境 | 启动命令 | 启用交易时所需的本地配置 |
| --- | --- | --- |
| 测试网 | `./target/debug/velo start --environment testnet` | `.env`<br>`HYPERLIQUID_TESTNET_PK`<br>`HYPERLIQUID_ACCOUNT_ADDRESS` |
| 主网 | `./target/debug/velo start --environment mainnet` | `.env.mainnet`<br>`HYPERLIQUID_PK`<br>`HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS` |

- **查看行情**　输入 `use BTC`，再用 `query quote` 看报价、`query book` 看盘口。用 `help query` 查看全部查询命令。
- **启用交易**　配置凭据后，在启动新服务时加 `--live`。用 `query orders`、`query positions` 和 `query risk` 检查挂单、持仓和风控状态。

**主网 `--live` 模式下的订单会发往交易所，退出终端不会自动撤单。**

## 详细文档

[架构概览](doc/design/README.md) · [策略回调](doc/implementation/09-strategies-algos.md#回调与事件) · [行情聚合与模拟撮合](doc/design/market-data-and-execution.md) · [测试网验收](doc/implementation/07-hyperliquid-testnet.md#当前版本在线验收) · [实盘风控与恢复](doc/implementation/live-risk-replay.md)
