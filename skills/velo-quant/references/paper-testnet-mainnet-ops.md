# 守护进程、交易和策略运行手册

## 先确认目标

用 `velo profile ls --json` 与 `velo profile show --json` 核对当前目标、租户和端点。实时命令按 `--target <local|cloud>`、`--profile <NAME>`、激活配置、本机的顺序选择目标。切换目标后重新核验。回测、单测及数据下载始终本机执行。
用户可在自己的终端执行 `printf '%s\n' "$HL_AGENT_KEY" | velo auth check-agent --account-address "$HL_ACCOUNT" --offline --json`，仅从标准输入读取交易代理私钥。离线模式只检查地址与密钥，授权状态为 `not_checked`。移除 `--offline` 可核验主网授权，测试网请在 `auth` 前加 `--environment testnet`。切勿提供主钱包私钥。

由用户在自己的终端运行 `velo auth login --device --profile cloud-default`。可用 `--endpoint`、`--auth-endpoint`、`--tenant-id`、`--ca-cert` 指定服务，`--no-activate` 仅保存。自动化登录使用受保护的 `--token-stdin` 或环境变量 `VELO_CLOUD_TOKEN`。不要让 Agent 接收或打印凭据。
`velo auth status --json` 只查本地状态。用 `velo auth logout --all` 清除所有保存的凭据，并单独移除环境变量。用 `velo profile use local-dev` 恢复本机默认值。
`velo --target cloud status --json`、停止命令和 `--no-autostart` 都不会唤醒已停实例。远程写入结果未知时必须先查单与对账，禁止自动重试。

## 先确定环境

`velo` 是客户端。每个环境按 IPC 命名空间连接对应的 velod。所有示例都要先确认目标，交易语法块是独立示例，禁止整块提交。系统终端使用 `velo`，会话行不带此前缀。

- Offline / Backtest 用[策略与回测指南](strategy-and-backtest.md)的本地工具。回测自动托管独立服务，可用 `velo status --environment backtest --json` 查看。该服务不接受实时交易。向 `velo --environment backtest --no-autostart --stdin --json` 输入 `strat list` 或 `strat logs * --offline` 可读本地工程或该环境存档。作业日志另用 `--export-logs`。
- `start` 启动或附着，`--detach` 启动后退出客户端。文本交互会话可用 `exit` 离开。`stop` 关闭指定服务，先查运行中的策略、挂单和风险，不能假定停止服务将撤单或平仓。切换配置前不要擅停现有进程。

两组 Paper 示例各用一个独占的 `VELO_IPC_NAMESPACE`（1 至 64 位 ASCII 字母、数字、下划线、连字符），同组终端沿用同一值。先查 `status`，仅在 `data.running` 为 `false` 时启动。核对启动响应中的 `data.mode` 和 `data.pid`，只停止本次启动的实例。

### 离线 Paper

启动后确认 `data.mode` 为 `offline`。只有内置 BTC 合约夹具（`BTC-USD-PERP.HYPERLIQUID`）。选品用 `query instruments`、`query instrument BTC` 或会话里的 `use BTC`，核对 `data.exchange`。非减仓、非百分比数量的 `limit` 可做规格试算，读 `data.limit`，不产生撮合结果。

```sh
velo status --environment paper --json
velo start --environment paper --offline --detach --json
velo --environment paper --no-autostart --json query instruments
velo --environment paper --no-autostart --json query instrument BTC
velo --environment paper --no-autostart --json limit buy 0.01 50000 -s BTC
velo stop --environment paper --json
```

离线查 BTC 的 `query quote` 退出 1，错误码为 `market_data_unavailable`。`query book`、账户查询（balance、positions、orders、order、fills、funding、leverage）、`query risk`、`query status`、`risk status` 即使返回 `ok: true`，`data` 也只有 `command` 和 `simulated: true`。**严禁将缺少 `data.exchange` 的命令回显当作有效盘口、空仓位、账户余额或风控状态。**

### 在线 Paper

完整模拟撮合、账户、风控与策略演练使用在线 Paper。默认用 `velo start --environment paper --detach --json`，下例用 `--mainnet-data` 切换到主网公开行情。该选项与 `--offline` 互斥。启动后确认 `data.mode` 为 `simulated`，等行情就绪再查报价和盘口。

```sh
velo status --environment paper --json
velo start --environment paper --mainnet-data --detach --json
velo --environment paper --instrument BTC --no-autostart --json query quote
velo --environment paper --no-autostart --json query book BTC --depth 10
velo stop --environment paper --json
```

### Testnet 与 Mainnet 只读监控

**先查 `status`，不要靠发单探测模式。** 已有服务可能是 `live`。Testnet 的 `--live` 操作测试网账户，Mainnet 的 `--live` 会动用真实资金。新服务默认只读，用 `velo start --environment testnet --detach --json` 或 `velo start --environment mainnet --detach --json`，核对 `data.mode` 为 `read_only`。

- 两者均可查公开行情（instruments、instrument、quote、book），拒绝账户操作。非减仓、非百分比数量的 `limit` 规格试算返回 `data.limit`。
- 仅 Testnet 只读态在有新鲜报价时支持非减仓、非百分比数量的 `market` 市价估算（含 `buy`、`sell`），返回 `data.quote` 和 `data.market_estimate`。Mainnet 只读态对此返回 `mainnet_account_not_configured`，退出 1。

## 实盘变更必须先核验

**凭据禁区**。严禁读取、搜索、打印、复制或提交 `.env*`、私钥、`HYPERLIQUID_*PK*`、Token、`VELO_DATA_TOKEN`。禁止转储进程环境或让人类将秘密贴入对话。只由人类在本机配置，交给服务端加载。保留审计记录、钱包隔离的风险检查点及恢复标记。

适用于 Testnet 和 Mainnet 的每项实盘写入，包含启停、订单、改撤、杠杆、TWAP、策略部署与改参、风控变更、恢复和紧急操作。
将下例的 `ENV` 固定为目标 testnet 或 mainnet。逐条使用 `--no-autostart --json`，核对每条信封和实际账户范围，缺失或矛盾时停止。

```sh
velo --environment "$ENV" --no-autostart --json status
velo --environment "$ENV" --no-autostart --json query status
velo --environment "$ENV" --no-autostart --json risk status
velo --environment "$ENV" --no-autostart --json query positions
velo --environment "$ENV" --no-autostart --json query orders
```

1. `status` 核对 environment、running、pid、mode、execute_enabled 和 dms_timeout_secs，按下表核实 `data.perp_dexes`。检查期间实例变化就重新开始。
2. `query status` 查看 `data.exchange.data`。要求 state 为 `ready`，account_configured、execution_connected 均为真，无未解决对账项、故障订单或 `nuke_task` 锁存。检查 execution_health 内的连接代次、账户快照及 DMS 确认。
3. `risk status` 核实单笔、市场及账户硬限额已配置，检查敞口、暂停、恢复、损失和策略限制。缺限额、异常暂停或无法核实则报告人类处理，禁止自行放宽。
4. `query positions`、`query orders` 检查全部仓位和挂单。按需加查 `query balance`、`query fills`、`query twap`、`strat status --all`。按实际标的和未决委托核实本次风险变化。

运行中的 Testnet / Mainnet 服务按下表解释 `status --json`。命令行优先于 `VELO_PERP_DEXES`。

| DEX 配置 | `data.perp_dexes` | 范围 |
| --- | --- | --- |
| 未传 `--perp-dexes` 且未设 `VELO_PERP_DEXES` | 省略字段 | 自动全覆盖（`AutoAll`） |
| `--perp-dexes default` | 空数组 `"perp_dexes": []` | 仅默认 DEX |
| 用逗号列出获准的 builder DEX | 非空字符串数组，只列 builder DEX 名 | 默认 DEX 始终包含，另加所列 DEX |

Paper 或 `--offline` 模式也省略该字段。**字段省略不能证明已核实账户范围。** 若无法独立核实作用域与可见仓位一致，必须停止并交人类处理。

**展示确认摘要**。列明环境、实例与 DEX、目标标的、方向、数量、名义金额与计算依据、价格或滑点、减仓属性、有效期、订单或计划 ID、策略运行 ID、`bundle_sha256`、参数版本、限额变化、最坏影响及拟执行命令。不适用项明确标注，有疑义停止。
**获得人类针对该次操作的显式确认**后，复核状态未变才能执行一项操作。拒绝跨环境、跨批次复用确认。变更后立即重新查询，报告实际成交、剩余敞口和未确认结果。

**首次启用**。同样先走四步，缺服务或只读时账户检查无法通过。`--no-autostart` 与 `start` 冲突。列明未通过项、启动参数、账户风险和拟用硬限额，请人类明确确认并亲自完成启动或切换。Agent 不得为补检查自行启用交易。启动后重新完成全部四步，另行确认每次写入。

- 给操作员核对的启动形式为 `velo start --environment testnet --live --detach --json` 或 `velo start --environment mainnet --live --detach --json`。结合批准的 `--max-order-notional`、`--max-market-exposure`、`--max-account-exposure` 设定硬限额。不要把示例当作完整风险配置。
- `--dms-timeout-secs` 默认 0 关闭，启用须 >= 15 秒。每次重连核对本代确认及到期时间。DMS 定时撤单影响同账户全部挂单，不保证平仓或终止 TWAP。禁用时不能假定崩溃会撤单。

## 查询与会话

`velo --environment paper --stdin --json` 对在线命令可自动拉起服务。只附着时用 `velo --environment paper --no-autostart --stdin --json`，实盘监控始终替换为明确环境并保留此限制。
逐行读[响应](cli-json-contract.md)，普通失败不会终止余下输入。交易和查询也可单发，例如在**在线 Paper** 查盘口用 `velo --environment paper --no-autostart --json query book BTC`。

在线服务可用以下会话行查询公开行情。`use` 选择会话标的，`use --clear` 清除。单发时用全局 `--instrument` 或命令内 `-s`（`--symbol`），防止选错市场。

```text
query instruments --page 1
query instrument BTC
query quote -s BTC
query book BTC --depth 10
use BTC
use --clear
```

账户与执行状态按模式和服务能力返回。订单可按交易所或客户端 ID 查询。核对全账户时不带标的过滤，原生计划需单查。

```text
query balance
query positions
query orders
query order 123
query fills -s BTC
query funding -s BTC
query leverage -s BTC
query risk
query status
query twap 7 -s BTC
```

## 订单与计划

以下只展示语法，价格、数量、ID 和方向须替换。数量可用正的基础币数量或以 $ 结尾的美元名义金额。百分比按命令和持仓语义使用。核对精度、限价、滑点和 `--reduce-only`，不要省略标的。买卖简写是带滑点保护的市价 IOC。

```text
limit buy 0.01 50000 -s BTC --post-only --ttl-ms 5000
market sell 0.01 -s BTC --slippage-bps 20 --reduce-only
buy 100$ -s BTC
sell 0.01 -s BTC --reduce-only
stop sell 48000 -s BTC --amount 0.01 --reduce-only
take sell 52000 -s BTC --amount 0.01 --limit 51900 --reduce-only
amend 123 -s BTC --price 49000 --amount 0.005
cancel 123 -s BTC
cancel-all -s BTC
close 25% -s BTC
close --all
leverage 2 --mode isolated -s BTC
```

会话里的 `stop` 是触发单。系统终端的 `velo stop` 管理服务。`cancel-all` 不带标的和 `close --all` 都可能影响多个市场，须逐项列出范围。

Hyperliquid 原生 TWAP 仅用于 Live。总量用基础数量或美元金额，不接受百分比。时长为 5 至 10080 整分钟。确认整笔预占和计划结束时间。用交易所 twap_id 查询或撤销，撤销只停止未来切片，已成交仓位仍在。

```text
twap buy 108$ --minutes 5 -s BTC
twap sell 0.01 --minutes 30 --randomize --reduce-only -s BTC
query twap
twap cancel 7 -s BTC
```

## 风控与应急

以下是分开的变更示例。先读后写，再读回验证。`risk set` 可按账户或 `--strategy` 设置。策略级暂停需指定策略，清除时明确范围。`risk reset-drawdown` 重置日损与峰值水位，不能用来绕过熔断。

```text
risk status
risk set --max-order-notional 100 --max-market-exposure 500 --max-account-exposure 1000
risk set --strategy demo --strategy-paused true
risk clear --strategy demo
risk reset-drawdown
halt
resume
nuke
nuke --force
```

`halt` 阻止新开仓，保留撤单和减仓路径。`resume` 前确认原因已消除、恢复完成。`nuke` 熔断、冻结策略、撤单并核验，`--force` 还尝试强平。核对锁存、计划、成交、残余仓位与验证时间。锁存未解除交人类处理，不自动恢复。

## 策略会话

`strat list` 在工程内列当前工程，在外扫描直接子目录，指定目录则扫描其直接子目录。
下面列出独立示例。用实际部署返回的标识替换示例摘要。远程按工程启动时，客户端本地计算标识，目标上须先部署匹配的版本。显式标识可在工程外使用，启动参数覆盖部署快照。云端日志不能用 `--offline`，最后一行仅适用于本机存档。

启动默认按源码构建，`--prebuilt` 只用验证过的产物。多角色传 `--bind`。下例中的 demo-1 代表从状态取回的真实 run_id。先核对 param_schema 再用 `-p` 改参。

```text
strat list
strat deploy ./demo --prebuilt -p period=20
audit logs --event strategy_deployed --tail 20
strat start --artifact demo@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa -s BTC --decision-log all
strat start ./demo --prebuilt -s BTC --log-level info
strat start ./pair --bind leader=BTC,maker=ETH
strat status --all
strat pause demo-1
strat set demo-1 -p period=20
strat resume demo-1
strat logs demo-1 --after-seq 0 --tail 50 --level info --source strategy --since 5m --grep signal
strat stop demo-1
strat logs demo-1 --offline
```

工程内可省略启动路径和操作目标，按工程名解析。工程外明确指定路径或目标。`strat status` 在工程内默认限本工程，在外显示所有实例。多实例用 `strat status --all` 找唯一 run_id，禁止猜测或用通配符消歧。关注 state、last_error、丢弃事件和 param_version。日志分页见 [CLI JSON 契约](cli-json-contract.md)。

**结果未知时立即停止写入**。遇 `execution_incomplete`、`retryable: false`、断连、超时或未知 ACK，严禁盲目重试。用原环境和只附着选项重新查服务、订单、成交、TWAP、仓位或策略状态和参数版本。保留原始错误和部分结果，向人类报告已确认与未知项，重新核验并获确认前不重提。
