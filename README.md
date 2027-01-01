# Velo

Velo 是面向 Hyperliquid 的低延迟量化交易终端。你可以在命令行查看行情、下单和管理风险，也可以用同一份 TypeScript 策略做历史回测、模拟交易和实盘交易。

- [`velo`](apps/cli) 提供命令行和交互终端。
- [`velot`](apps/velot) 在本机运行策略单测、历史回测和参数寻优。
- [`velod`](apps/velod) 在后台接收行情、运行策略并执行订单。
- [`velo-collector`](tools/velo-collector) 采集 Hyperliquid 实时行情，通过只读 HTTP 接口分发历史数据。
- [`velo-backtest`](crates/velo-backtest) 负责历史回放、模拟撮合和参数寻优。

## 快速上手

使用[仓库指定的 Rust 工具链](rust-toolchain.toml)，在仓库根目录编译并启动离线 Paper。无需交易账户。

```sh
cargo build --locked --workspace --bins
./target/debug/velo start --environment paper --offline
```

在 `velo[paper]>` 下查看品种，选择 BTC 并预览一笔名义价值 500 USDC 的限价单。离线模式不会向交易所发单。

```text
query instruments
use BTC
limit buy 0.01 50000 --post-only
```

## 脚本与 Agent

[官方 velo-quant Skill](skills/velo-quant/SKILL.md) 覆盖离线研发与回测、Paper、Testnet 和 Mainnet。使用时保留整个 [skills/velo-quant/](skills/velo-quant/) 目录。实盘变更前按[运行手册](skills/velo-quant/references/paper-testnet-mainnet-ops.md)只读核验并取得人类显式确认。

```sh
./target/debug/velo --json status --environment paper
echo "strat status --all" | ./target/debug/velo --environment paper --no-autostart --stdin --json
```

`--json` 可前置或后置。每条命令在 stdout 返回一行 `CliEnvelope`。检查 `schema_version: 1`、`command` 和 `ok`，成功读 `data`，失败读 `error` 和可能共存的 `data`。退出码为 0（成功）、1（执行或部分失败）、2（用法错误）、130（中断）。帮助和版本标志仍输出文本。

`--stdin --json` 每条命令对应一个信封，跳过空行和注释行，`exit`、`quit` 结束且无输出。`--no-autostart` 只附着已有服务。详见 [JSON 契约](skills/velo-quant/references/cli-json-contract.md)。

## 运行 TypeScript 策略

策略运行和控制命令只在 `velo start` 交互会话或 `velo --stdin` 管道会话里使用。在同一会话中启动 [observe-btc](examples/strategies/observe-btc)。它只记录行情，不下单。

```text
strat list examples/strategies
strat start examples/strategies/observe-btc --symbol BTC
strat status
```

`strat list [目录]` 列出本地工程，`strat status [--watch]` 查看运行实例。等实例进入 `running` 后，用运行 ID 执行 `strat pause <run-id>`、`strat resume <run-id>` 或 `strat stop <run-id>`。支持热改参的策略可用 `strat set <run-id> -p key=value` 更新参数。

脚本也可向同一 Paper 服务逐行发送命令。以下示例在系统终端中执行。

```sh
echo "strat status --all" | ./target/debug/velo --environment paper --stdin
```

`exit` 只退出会话。要停止后台服务，在系统终端执行 `./target/debug/velo stop --environment paper`。

### 策略行情

离线 Paper 使用内置样本。要改用实时行情，先停止离线服务，再去掉 `--offline` 启动 Paper。此时可在 `strat start` 命令末尾加 `--candle 1m` 订阅 1 分钟 K 线。

## 独立策略工程

每个工程用 `velo.strategy.json` 指定唯一入口。系统终端的 `velo strat` 只提供 `init`、`test`、`build`、`bt run` 和 `bt opt`。初始化和构建时会按需同步 `.velo/sdk`，缺失或过期的文件会自动修复。测试用一次性 `velot test` 进程和内置 SDK 运行，无需启动服务或安装 Node。

```sh
./target/debug/velo strat init my-strategy
./target/debug/velo strat test my-strategy --json
./target/debug/velo strat build my-strategy
```

在 `velo start` 打开的会话里运行刚构建的策略。

```text
strat start my-strategy --prebuilt -s BTC
```

在工程根目录和子目录内可省略工程路径及回测的 `--strategy`。默认按源码构建并缓存，`--prebuilt` 只加载通过校验的 dist 产物。自定义指标放在工程内的 `indicators/`。用 `strat status --all` 查看全部实例，同一工程有多个活跃实例时请按运行 ID 操作。

### 策略日志

策略可调用 `ctx.log("signal", {price, side})`，或使用 `ctx.log.debug`、`info`、`warn`、`error`。默认记录 info 及以上级别。每次回调最多 16 条，每条最多 8 个简单字段。避免在日志中记录凭证或私密参数。

在策略工程目录下打开会话，输入以下命令。跟踪时输入 `q` 并回车即可返回会话。

```text
strat start -s BTC --log-level debug
strat logs -f --level warn --since 5m
strat logs '*' --tail 50 --source strategy --grep signal --json
strat logs <run-id> --offline
```

在工程内可省略目标，目录外需指定运行 ID、策略名或 `*`。默认显示最近 100 条，单次查询可用 `--tail` 指定 0 到 10,000 条。JSON 模式每次查询只输出一个 `strat.logs` 信封，日志在 `data.entries`，即使为空也返回游标。保持目标与过滤条件不变，将 `data.next_seq` 原样传给 `--after-seq` 续读，按 `data.has_more` 判断后页。`-f` 和状态监看的 `--watch` 仅限文本会话。

`--offline` 只读本地日志。守护进程退出后，可在工程目录下执行 `echo "strat logs --offline" | velo --environment paper --stdin`，不会重启守护进程。日志按环境和 IPC 命名空间存放在数据目录的 `logs/strategies/`，每次运行保留两个各 10 MiB 的文件，最多保留 32 个已结束实例。

回测 `velo strat bt run` 支持 `--log-level debug --export-logs run.jsonl`，可与 `--export-trades` 同用。传 `--log-level off` 关闭策略日志。参数寻优默认关闭日志。

## 历史回测

`velo strat bt run` 和 `velo strat bt opt` 会按需启动同目录的 `velot serve`。默认空闲 300 秒后自动退出。可用 `VELO_VELOT_BIN` 指定程序路径，或手动运行 `velot serve --help` 查看并发作业数和内存预算的设置方法。

用 `velo status --environment backtest` 查看本地回测服务和作业数（`active_jobs` 含排队作业）。如果引擎协议或 SDK 不兼容，CLI 会在服务空闲且本机有替换程序时尝试重启一次。服务忙时，请等作业完成后重试。`velo stop --environment backtest` 会主动停止服务并取消未完成作业。

也可以直接执行 `velot run` 或 `velot opt`，参数分别见 `velot run --help` 和 `velot opt --help`。直接运行时 `--json` 输出引擎报告，省去 CLI 信封。寻优的 `--report-dir` 会发布包含全部试验和排名的 `summary.json`，也可用 `--export-json` 指定文件名。

### 离线验证

用仓库自带的盘口数据离线回测同一策略，摘要应显示 `Frames 30`。本节示例均用 `--funding disabled` 关闭资金费结算。

```sh
./target/debug/velo strat bt run \
  --parquet crates/velo-backtest/tests/fixtures/opt_l2.parquet \
  --from 1704083260000 --to 1704083290000 \
  --strategy examples/strategies/observe-btc --funding disabled
```

在 PowerShell 中运行时，去掉行末的 `\` 并将命令合为一行。参数寻优选项见 `./target/debug/velo strat bt opt --help`。

### 分析与离线报告

在上面的回测命令末尾添加 `--report-dir ./report --json`。回测成功、全部流的 SHA-256 校验通过后，客户端在新目录或空目录中发布 `summary.json`、`equity.csv`、`trades.csv`、`positions.csv` 和 `report.html`。直接用现代浏览器打开 HTML 可离线缩放、筛选与打印。可同时传 `--export-logs ./report/run.jsonl`。单独选文件时省略 `--report-dir`，按需组合 `--export-json`、`--export-equity`、`--export-trades`、`--export-positions`、`--export-html`，每项指定不同的文件路径。目录外传工程根目录，目录内可省略 `--strategy`，均支持 `--prebuilt`。

`--json` 成功时从 `data.summary` 和 `data.analytics` 读取回测结果，`data.analytics.schema_version` 为 1。`summary.json` 与 `--export-json` 的独立 JSON 包不带 CLI 信封，包含 `analytics_version: 1`、摘要、指标、资金曲线、闭合周期和溯源。金额和精确比率使用十进制字符串，时间戳为 UTC 毫秒。胜率按已扣手续费的闭合持仓周期计算，平手中断连盈连亏。持仓收益基点按净盈亏除以开仓均价与峰值数量的乘积计算。滑点相对于提交时对手一档，成交或 K 线单一行情分别用最新成交价或收盘价。未取得基准时不推算。

收益默认按 1 小时分桶，`--return-bucket-ms` 可修改。年化按全年 365 天计算，短于一天时报告会提示。导出曲线的采样间隔可用 `--equity-sample-ms` 设置，最多 100,000 点，超限时自动合并采样并保留最大回撤峰谷。HTML 使用 M4 降采样，每张表最多内嵌前 5,000 行，文件体积达到 500 KiB 上限时优先保留峰谷与溯源。完整序列见 CSV 和 JSON。

### 拉取主网行情（`velo data`）

公开只读行情源 `https://data.velod.ai/v1` 无需 Token。服务端滚动保留 30 天的 Hyperliquid 主网永续行情，覆盖 `BTC`、`ETH`、`SOL`、`HYPE`。

先查看 BTC 的连续区间（`segment`）和缺口（`gap`），再拉取行情，把下载目录传给 `velo strat bt run`。

```sh
./target/debug/velo data ls --source https://data.velod.ai/v1 --symbol BTC
./target/debug/velo data pull --source https://data.velod.ai/v1 --symbols BTC --last 45m --out ./market-data
./target/debug/velo strat bt run --data-dir ./market-data --symbols BTC --strategy examples/strategies/observe-btc --funding disabled
```

- `--last` 从服务端最新数据往前取，支持正整数加 `m`、`h` 或 `d`。客户端不设天数上限，超出已有历史时自动从最早的分片开始。
- 也可改用 `--from` 和 `--to`（UTC 毫秒或 RFC3339）。省略所有时间参数时，拉取所选品种的全部可用历史。
- 用 `--streams` 选择数据流，默认拉取盘口、成交和资金费率（`l2,trades,funding`）。

`pull` 用 SHA-256 校验分片，生成或合并本地 `catalog.json`。向同一目录增量拉取时会跳过校验通过的分片。

若遇缺口或没有盘口，去掉 `--last 45m`，在 `data pull` 和 `bt run` 中都加上 `--from` 和 `--to`，填入同一段 `segment` 的起止毫秒值。

使用自建 `velo-collector` 时，用 `--source` 指定地址，或设置 `VELO_DATA_URL` 后省略 `--source`。开启鉴权时再设置 `VELO_DATA_TOKEN`。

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

[开发者指南](scripts/README.md)介绍如何导出独立的 `velot` 源码树，以及如何打包和安装本地客户端与引擎。

[量化工作流总览](skills/velo-quant/SKILL.md) · [策略开发与回测指南](skills/velo-quant/references/strategy-and-backtest.md) · [守护进程与实盘运行手册](skills/velo-quant/references/paper-testnet-mainnet-ops.md) · [CLI JSON 契约](skills/velo-quant/references/cli-json-contract.md) · [策略示例集](examples/strategies)
