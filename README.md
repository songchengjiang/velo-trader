# Velo

Velo 的首个交付目标是单交易所的本地命令行工具。`velod` 是无头 Rust 服务，在构建时动态链接 `engine-dylib`，由独立的 Rust 动态库提供 NautilusTrader 内核。开发顺序、分发方式和当前实现状态分别见 [分步开发手册](doc/implementation/README.md)、[总体设计第 6.1 节](doc/velo_v2_0.md#61-nautilustrader-内核rust-动态链接与分发) 和 [开发进度](doc/implementation/progress.md)。

阶段 02 通过本地 IPC 将 CLI 命令发给 `velod`，由服务终端输出模拟结果。阶段 16 将同一 `velod` 服务部署到 Linux 云主机，验收 CLI、桌面和独立策略宿主通过 TLS 接入，以及本机与云端之间的账户执行权交接。[云端部署工单](doc/implementation/16-edge-execution.md)

## 构建和检查

在仓库根目录运行。Rustup 通过 `rust-toolchain.toml` 使用 Rust 1.100.1。Windows 构建需要 MSVC C++ 工具和 Windows SDK。交易类型、数值范围和品种规则沿用 NautilusTrader 0.69.0 的高精度 Rust 模型。

```powershell
cargo build --locked -p velo-cli
cargo build --locked -p engine-dylib -p velod
cargo fmt --all -- --check
cargo test --locked --workspace
cargo run --locked -p velo-cli -- --help
cargo run --locked -p velod -- --help
```

## 本地运行

在仓库根目录打开两个 PowerShell 窗口。第一个窗口启动服务。离线 NautilusTrader 内核初始化且 IPC 端点就绪后，服务会输出 `process_ready`。

```powershell
cargo run --locked -p velod
```

第二个窗口启动交互 CLI。

```powershell
cargo run --locked -p velo-cli
```

CLI 启动后在 `velo>` 提示符等待输入。用 `query instruments` 查看可用品种，用 `use <symbol>` 选中品种后再下单或查询当前品种。离线模拟可选择 `BTC` 永续。

```text
velo> help
velo> help limit
velo> query instruments
velo> use BTC
velo[BTC]> limit buy 500$ at 50000
velo[BTC]> limit sell 500$ at 50000
velo[BTC]> limit buy 500$ at $click
velo[BTC]> exit
```

`help` 在 CLI 窗口列出命令、语法和示例。用 `help limit` 查询单个命令。服务尚未启动时也可以查询。

命令缺少参数时，按回车即可看到该命令的语法和示例。输入 `query` 会列出查询选项，输入 `query order` 会提示订单编号，输入 `limit buy` 会显示完整的限价单写法。CLI 显示诊断和帮助后继续等待输入。服务未启动时，CLI 根据本地语法提供同样的帮助。

```powershell
cargo run --locked -p velo-cli -- help
```

收到成功回复后，CLI 输出包含模拟状态和原命令的确认日志，并用表格显示可用的结果。两条数值限价的结果表展示固定 BTC 永续合约、数量 `0.010 BTC`、限价 `50000` 和名义金额 `500.00000000 USDC`。`velod` 在第一个窗口输出完整的 `command_result` JSON，带 `$click` 的限价在 `result.command` 中保留表达式及其依赖。命令出错时，CLI 将诊断写入标准错误并继续等待输入。输入 `exit`、按 `Ctrl+C` 或发送 EOF 可结束 CLI。在第一个窗口按 `Ctrl+C` 停止服务。[更多买卖示例](doc/implementation/02-command-session.md#买卖命令示例)

脚本可用 `--instrument <symbol>` 指定品种，并将命令写在启动参数中。CLI 收到回复并输出结果后退出。单次调用缺少参数时也会显示相关帮助，并返回非零退出码。PowerShell 中用单引号包住 `500$`。

```powershell
cargo run --locked -p velo-cli -- --instrument BTC limit buy '500$' at 50000
```

两个入口默认选用离线的 `paper`。Windows 以当前用户和环境选择命名管道，Unix 使用当前用户的私有运行时 socket。进程监督器可在启动服务时传入 `--shutdown-on-stdin-eof`，通过关闭标准输入停机。[阶段 02 工单](doc/implementation/02-command-session.md)

多市场命令使用 IPC v4。升级后请同时停止旧的 CLI 和 `velod`，用同一构建版本重新启动两端。

## Hyperliquid 测试网行情模拟

在第一个窗口启动测试网服务。NautilusTrader 0.69.0 适配器通过测试网公开 HTTP API 加载可用市场及其规格。服务通过 WebSocket 持续订阅 BTC 永续的最优买卖报价，其他市场在需要报价时读取公共盘口。公开行情无需账户。[NautilusTrader 适配器](https://nautilustrader.io/docs/latest/integrations/hyperliquid/) · [Hyperliquid WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket)

```powershell
cargo run --locked -p velod -- --environment testnet
```

服务先输出 `process_ready`，收到可用 BTC 报价后输出 `market_data_ready`。在第二个窗口启动同一环境的 CLI。

```powershell
cargo run --locked -p velo-cli -- --environment testnet
```

```text
velo> use BTC
velo[BTC]> query quote
velo[BTC]> buy 500$
velo[BTC]> sell 0.01
```

`query quote` 在 CLI 用表格显示品种、买一和卖一的价格与数量，以及行情时间戳。上述市价买卖显示估算结果，使用买入卖一价、卖出买一价及测试网合约规格。`velod` 将报价和估算分别记录为 `result.quote` 和 `result.market_estimate`。连接失败或已有报价失效时留意 `market_data_unavailable`，待新鲜报价恢复后重试。要在 `testnet` 的本地端点运行离线模拟，在 `velod` 启动命令后加 `--offline`。[测试网行为与验证](doc/implementation/07-hyperliquid-testnet.md#公开行情模拟)

### 选择测试网市场

测试网行情模拟和下单共用市场目录。CLI 默认以未选品种的状态启动，可以先用 `query instruments [页码]` 列出品种，也可以用 `query instrument <symbol>` 按名称查看价格和数量的最小步长。品种名称忽略大小写。列表把标准永续和 HIP-3 永续排在现货前面，每页最多 50 项，默认第 1 页。下单或查询当前品种前，用 `use <symbol>` 选中品种。每个 CLI 窗口独立记住自己的选择。

```text
velo> query instruments
velo> query instrument bTc
velo> use ETH
velo[ETH]> query instrument
velo[ETH]> query quote
```

上例使用目录中可用的 `ETH`。也可在启动时用 `--instrument <symbol>` 选择品种，交互和单次命令均支持。离线 `paper` 及 `testnet --offline` 只提供 BTC 永续。[测试网市场语义](doc/implementation/07-hyperliquid-testnet.md#选择市场)

```powershell
cargo run --locked -p velo-cli -- --environment testnet --instrument ETH query quote
```

## Hyperliquid 测试网下单

在仓库根目录的 `.env` 中填写已授权的测试网 API 钱包私钥和实际交易账户的公开地址。这份本地文件已加入 Git 忽略规则。

```dotenv
HYPERLIQUID_TESTNET_PK=<测试网 API 钱包私钥>
HYPERLIQUID_ACCOUNT_ADDRESS=<交易账户的公开地址>
```

从仓库根目录启动服务。`velod` 每次启动测试网下单模式时读取当前目录的 `.env`。已设置的同名进程环境变量优先。

```powershell
cargo run --locked -p velod -- --environment testnet --execute
```

如果启动日志显示测试网 `/info` 返回 `HTTP 403`，可用不带钱包信息的公开请求核对当前连接。账户校验成功后才启用下单通道。 [官方测试网 API](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api)

```powershell
Invoke-RestMethod -Method Post -Uri 'https://api.hyperliquid-testnet.xyz/info' -ContentType 'application/json' -Body '{"type":"meta"}'
```

在另一个窗口直接运行 `cargo run --locked -p velo-cli -- --environment testnet`。用 `use <symbol>` 选中品种，然后用 `query balance`、`query positions` 和 `query orders` 核对账户。CLI 以 `ok (testnet)` 确认测试网回复，并用表格显示订单回执或查询结果。查询没有记录时，CLI 会显示提示。市价、限价和显式数量止损单的命令示例见阶段 07。[测试网委托与查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

`cancel <OID>` 或 `cancel <0xCLOID>` 撤销当前市场的一笔委托。CLI 收到场所成功回执才显示 `CANCELED`。撤单被拒或结果未知时，在原市场用 `query order <原订单编号>` 核对。`query fills` 按时间从新到旧显示当前市场最多 50 笔近期成交，含价格、数量和手续费。[撤单与成交查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

带 `$` 的下单金额按所选品种的报价币种计算。例如 BTC 永续的 `500$` 表示 500 USDC 的名义金额。永续的保证金和结算币种以交易所规格为准。`query balance` 在永续市场查看对应的保证金账户或抵押品余额，在现货和结果市场查看现金账户余额及持有量。`close`、`protect`、只减仓、随单保护、杠杆和保证金操作适用于永续。现货和结果资产的持有量通过买卖调整。

以下委托价格和数量以选中 BTC 永续为例。

| 操作 | 命令示例 |
| --- | --- |
| 限价单执行方式 | `limit buy 0.01 at 50000 tif alo` 只挂单。也可指定 `tif ioc` 或 `tif gtc`，省略时默认 GTC |
| 市价单滑点 | `buy 500$ slippage 0.5%` 或 `market sell 0.01 slippage 50bps` |
| 触发单 | `stop sell 0.01 at 49000 limit 48990 reduce` 是止损限价；`take sell 0.01 at 53000 limit 52990 reduce` 是止盈限价。省略 `limit <价格>` 时，触发后按市价执行 |
| 阶梯限价 | `scale buy 0.03 into 3 from 45000 to 47000` 通过交易所批量接口同时提交三个 GTC 限价单。支持 2 至 20 档，价格端点须为符合交易所精度的正数，永续可加 `reduce` |
| 原生 TWAP | `twap buy 0.03 over 10 randomize` 提交由 Hyperliquid 执行的 10 分钟 TWAP。可选 `randomize`，永续可加 `reduce` |
| 追踪止损 | `trailing sell 0.01 by 1.5% activate 52500 reduce` 提交永续只减仓追踪止损。回撤可用百分比或绝对价差，激活价可省略 |
| 订单历史 | `query history` 查询当前测试网账户在所选市场最近最多 50 条委托 |

阶梯限价按数量步长分配合约数量。填写报价币名义金额（如 `300$`）时，预算先按档数均分，再按各档价格和数量步长向下取整。CLI 逐档显示成交量、拒单或未确认状态。遇到未确认项，可在所选市场用 `query order <CLOID>` 核对。[阶梯限价规则](doc/implementation/07-hyperliquid-testnet.md#阶梯限价与-twap-管理)

原生 TWAP 回执返回 TWAP ID。用 `query twap` 查询所选市场的 TWAP，用 `cancel twap <TWAP ID>` 撤销。追踪止损回执返回普通订单号，可用 `query order <OID>` 和 `cancel <OID>` 管理。两种委托都接受显式数量或报价币金额。金额在提交时按买一或卖一换算为固定数量，实际成交额随执行价格变化。[原生 TWAP 与追踪止损](doc/implementation/07-hyperliquid-testnet.md#阶梯限价原生-twap-与追踪止损)

| 操作 | 命令与结果 |
| --- | --- |
| 批量撤单 | `cancel all` 撤销当前账户快照中所选市场的挂单，显示确认、拒绝、未知和未发送的数量。 |
| 限价改单 | `amend <OID或CLOID> at <价格> size <数量>`。只改价格或只改数量也可以，`size` 指修改后的剩余数量。CLI 返回新 CLOID 供查单。 |
| 全仓保护 | `protect sl 5% tp 10%` 创建或更新随所选永续净仓变化的全仓保护。 |
| 固定数量保护 | `protect 0.01 sl 5% tp 10%` 或 `protect 25% sl 5% tp 10%` 每次新增一组固定数量的只减仓止盈止损单。 |
| 随单保护 | 在市价或限价开仓命令末尾加 `sl <止损价>`、`tp <止盈价>`，可单独指定任一项。 |
| 收益率保护 | `protect sl 5% tp 10%` 或在开仓命令末尾加 `sl 5% tp 10%`。`sl`、`tp` 后的百分比按 Gain／Loss 收益率换算成触发价。 |

`protect` 的仓位百分比必须大于 `0%` 且至多为 `100%`。服务按提交时所选永续的净仓计算数量，并按合约步长向下取整。取整为零时拒绝命令。填写 `100%` 会新增一组固定为当时净仓数量的保护单。

省略数量的 `protect` 只更新全仓保护单。固定数量保护和随开仓单保护各自保留。需要换单时，服务先等待原单的撤单确认，新单可能使用不同的订单号。[仓位保护规则](doc/implementation/07-hyperliquid-testnet.md#批撤改单与仓位保护)

`buy 500$ sl <止损价> tp <止盈价>` 按确认成交数量提交保护单。`limit sell 0.01 at <限价> sl <止损价> tp <止盈价>` 提交交易所原生随单保护，CLI 标记等待成交的保护单。[随开仓单设置止盈止损](doc/implementation/07-hyperliquid-testnet.md#随开仓单设置止盈止损)

服务输出 `testnet_execution_ready` 后可以查询账户。市价单和平仓需要所选市场的有效报价。`close` 提交全仓只减仓 IOC 市价单，`close 0.001` 指定所选合约的数量，`close 25%` 按当前净仓的 25% 换算并向下取整到合约步长。输入 `query positions` 核对成交后的剩余仓位。[平仓规则](doc/implementation/07-hyperliquid-testnet.md#平仓)

| 仓位和账户操作 | 命令示例 |
| --- | --- |
| 查看仓位 | `query positions` 显示所选永续的数量、开仓均价、标记价、未实现盈亏、强平价、保证金方式、杠杆和已用保证金 |
| 查看和设置杠杆 | `query leverage`、`leverage 10`、`leverage 10 isolated`。省略方式时沿用所选永续当前全仓或逐仓设置 |
| 切换保证金方式 | `margin cross`、`margin isolated`。沿用所选永续当前杠杆 |
| 增减逐仓保证金 | `margin add 50$`、`margin remove 50$`。适用于以 USDC 抵押的永续，金额单位为 USDC |
| 按时间查成交和资金费 | `query fills from 1767225600000 to 1767312000000`、`query funding from 1767225600000`。起止时间用 Unix 毫秒；省略 `to` 时查询到当前。无参数的资金费查询使用最近 7 天 |

变更杠杆或保证金方式后，CLI 分别显示请求值和从交易所回读的值。回执显示 `Pending` 时，可用 `query leverage` 核对。[仓位和账户操作](doc/implementation/07-hyperliquid-testnet.md#仓位和账户操作)

测试网下单模式会在启动目录建立 `.velo-testnet.sqlite3`，按账户保存订单与成交。服务重启和下单 WebSocket 重连后按原 CLOID 查询未决委托，查到状态变化时输出 `order_recovered`。收到结果未知的回执时，回到该委托的市场，用返回的 CLOID 执行 `query order <0xCLOID>`。自动恢复只查询原单。[恢复行为](doc/implementation/07-hyperliquid-testnet.md#恢复未决委托)

`query status` 显示执行 WebSocket、对账状态及未确认数量。`query pending` 列出当前账户尚无明确场所受理或拒单回执的请求，最多显示 50 条。这两条命令在选品前就可用。普通委托可按原 CLOID 核对。原生 TWAP 和追踪止损在场所返回 ID 前使用本地请求编号，可按所列品种查询 `query twap` 或 `query history` 核对。[丢回执与重启验收](doc/implementation/06-recovery-halt.md#测试网订单恢复切片)

## Windows 引擎替换验收

`velod.exe` 在启动时加载 `engine_dylib.dll` 和锁定工具链的 Rust 标准库 DLL。`cargo run` 会配置开发环境的库搜索路径。直接启动构建产物时，将其所需的 DLL 放在同一目录。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify-step-01-engine.ps1
```

脚本在带空格的临时路径运行服务，以相同工具链和锁文件独立构建一个带新标识的引擎，再用原服务验证替换、缺库和无效库。脚本输出包含产物哈希、动态依赖、服务输出和退出码的验收记录。依赖已缓存时可加 `-Offline`。各平台的实测结果见[开发进度](doc/implementation/progress.md)。
