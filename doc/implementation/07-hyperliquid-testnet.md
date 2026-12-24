# 07 · 交易所插件隔离与 Hyperliquid 测试网接入

**前置：06。** 在同一条命令、风控和账本路径下，通过 `crates/velo-venues`（`VenueRegistry` / `VenuePlugin` / `VenueExtension` / `CredentialsStore`）与 `vendor/nautilus-hyperliquid/src/velo.rs` 接入 Hyperliquid，确保测试网委托可按原 CLOID 从重启中恢复、原生 TWAP 遵循严格保守对账。仅连接已有授权的测试网账户，主网实盘交易另用独立的 `.env.mainnet` 凭据。依赖项见[实施总表](README.md)、[交易适配契约](../design/execution.md)和[引擎及凭据边界](../velo_v2_0.md)第六章。

> 演进说明：原基于 `crates/engine-dylib` 动态库包装的接线方式已于 PR #4 退役；当前直接由 `apps/velod` + `crates/velo-venues` 集成锁定版 NautilusTrader `0.69.0`（`high-precision`）。

当前在线测试请直接使用[当前版本在线验收](#当前版本在线验收)。下方旧版接线和交易语法记录仅供历史对照。

## [历史归档] 公开行情模拟

`velod --environment testnet` 使用 NautilusTrader 0.69.0 的 Hyperliquid 适配器，通过测试网公开 HTTP API 加载市场目录和规格，并通过官方 WebSocket 订阅 BTC 永续的最优买卖报价。`process_ready` 表示本地命令端点已就绪，`market_data_ready` 表示已收到可用 BTC 报价。连接失败时服务输出 `market_data_unavailable` 并重试。WebSocket 适配器处理重连与重订阅，BTC 报价收到后保留 30 秒。其他品种在行情查询或市价委托需要报价时读取公共盘口，BTC 缓存报价不可用时也可读取该盘口。[测试网 WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket) · [BBO 订阅规则](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)

在同一环境的 CLI 中用 `use BTC` 选中 BTC 永续，再运行 `query quote`。行情表显示品种、买卖报价及数量和纳秒级行情时间戳。`buy 500$` 和 `sell 0.01` 显示市价估算表，采用买入卖一价或卖出买一价估算数量和名义金额。`velod` 将报价和估算分别记录为 JSON 的 `result.quote` 和 `result.market_estimate`。行情缺失时，这些命令返回 `market_data_unavailable`。市价估算在本地完成，也无需账户凭据。[启动命令及示例](../../README.md#hyperliquid-测试网行情模拟)

## [历史归档] 选择市场

下表对照[当前命令定义](../../crates/velo-command/src/command.rs)。表后保留旧版行为和示例，仅供追溯。

| 旧写法 | 现行 CLI | 用途 |
| --- | --- | --- |
| `query instruments 1` | `query instruments --page <N>` | 页码从 1 开始，省略 `--page` 查看首页 |
| `for <symbol>` | `--symbol <SYMBOL>` 或 `-s <SYMBOL>` | 仅用于支持品种筛选的命令，如 `query positions -s BTC` |
| `cancel all for ETH` | `cancel-all -s ETH` | 撤销指定品种的挂单 |

测试网目录以 Hyperliquid 当时发布的数据为准。`query instruments [页码]` 将标准永续和 HIP-3 永续排在现货前面，默认查看第 1 页，每页最多 50 项。表格中的 `Symbol` 是交易所原生代码，例如标准永续 `BTC`、HIP-3 的 `dex:coin` 或部分现货的 `@编号`。使用实际列出的代码，场所没有发布的市场会返回不可用。[Hyperliquid 资产 ID](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/asset-ids)

CLI 默认以未选品种的状态启动。这时可以运行 `query instruments [页码]`，也可以用 `query instrument bTc` 按名称查询 BTC 永续及价格、数量最小步长。品种名称忽略大小写。用 `use <symbol>` 选中品种后，再运行下单命令及针对当前品种的查询，包括省略品种的 `query instrument`。未选品种时，这些命令会提示先选择品种。交互启动或运行单次命令时，可以在命令前传入 `--instrument <symbol>` 指定品种。`paper` 和 `velod --environment testnet --offline` 只提供 BTC 永续。升级时从同一构建版本重新启动 CLI 和 `velod`。

买卖、平仓、保护、撤单和改单可用 `for <symbol>` 为本条命令指定品种，例如 `buy 100$ for BTC` 或 `cancel all for ETH`。显式品种优先于会话默认品种，执行后会话仍沿用默认品种。资金费及杠杆查询使用所选品种。`query balance`、`query positions`、`query orders`、`query history`、`query fills` 和 `query order <ID>` 在未选品种时按账户查询，选中后按所选品种查询。加 `for <symbol>` 可为本次查询指定品种。按品种查单时，OID 或 CLOID 必须属于该品种。`cancel all` 的范围是命令指定或会话默认市场的挂单。下单金额的 `$` 表示品种报价币种的名义金额，永续的保证金和结算币种由交易所规格决定。BTC 永续的 `500$` 表示 500 USDC 的名义金额。

未选品种时，`query balance` 返回账户余额概览。选中品种或用 `for <symbol>` 指定品种时，现货和结果市场显示钱包币种余额，永续市场显示相应的保证金或抵押品余额。HIP-3 的余额来源也取决于账户的抵押模式。现货和结果资产的持有量通过买卖调整。`close`、`protect`、`reduce`、随单保护、杠杆、保证金操作及资金费查询适用于永续市场。

## [历史归档] 测试网委托与查询

| 旧写法 | 现行 CLI | 适用范围 |
| --- | --- | --- |
| `velod --environment testnet --execute` | `velo start --environment testnet` 默认只读，仅在获准交易时追加 `--live` | [服务启动参数](../../apps/velod/src/main.rs)已移除 `--execute`。下文 Node.js 验收脚本仍有独立的 `--execute` 开关 |
| `query history` | `query fills` 查询最近成交，`query orders` 查询当前挂单，`query order <ORDER_ID>` 按 OID 或 CLOID 查单 | 没有等价的全部委托历史命令 |
| `query history for BTC` | `query fills -s BTC` 或 `query orders -s BTC` | 按品种查成交或挂单，单笔查单只接受订单号 |

在仓库根目录的本地 `.env` 中填写已获授权的测试网 API 钱包私钥 `HYPERLIQUID_TESTNET_PK` 和实际交易账户的公开地址 `HYPERLIQUID_ACCOUNT_ADDRESS`。从该目录通过 `velod --environment testnet --execute` 开启测试网委托。服务每次启动都会读取当前目录的 `.env`，已设置的同名进程环境变量优先。CLI 用 `--environment testnet` 连接服务。普通 `testnet` 和 `paper` 启动方式执行模拟。[启动步骤](../../README.md#hyperliquid-测试网下单) · [Hyperliquid API 钱包](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

委托和撤单由 NautilusTrader 适配器签名后经已连接的 WebSocket 发送至官方测试网。账户查询使用 HTTP `/info` 读取快照。CLI 显示 `ok (testnet)` 和结果表，覆盖订单与撤单回执、订单、成交、仓位、余额和保证金查询。查询没有记录时，CLI 会显示提示。`velod` 输出完整 JSON，成交以回执及查单状态为准。[官方 WebSocket 请求](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/post-requests) · [官方订单查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid)

执行模式启动时加载测试网市场目录并验证交易账户，下单 WebSocket 握手超时为 17 秒。`testnet_execution_ready` 表示执行通道和本地交易记录已就绪。市价单和平仓还需要所选市场的有效报价。以下委托价格和数量以 BTC 永续为例。

| 动作 | 命令示例和行为 |
| --- | --- |
| 市价买卖 | `buy 500$`、`sell 0.01`、`market buy 0.01 slippage 0.5%`。适配器使用最新买卖报价生成带价格边界的 IOC 委托。滑点也可写为 `50bps` |
| 限价买卖 | `limit buy 0.01 at 40000 tif alo`。可选择 GTC、IOC 或 ALO（Post Only）；默认 GTC |
| 独立止损与止盈 | `stop sell 0.01 at 40000 reduce` 或 `take sell 0.01 at 53000 limit 52990 reduce`。使用显式品种数量和绝对触发价。填写限价时，触发后按该限价委托。省略限价时按市价执行 |
| 阶梯限价 | `scale buy 0.03 into 3 from 45000 to 47000`。按价格区间生成 2 至 20 个 GTC 限价单，通过交易所批量接口一次提交 |
| 原生 TWAP | `twap buy 0.03 over 10 randomize`。交易所执行切片，返回原生 TWAP ID |
| TWAP 管理 | `query twap` 查看所选市场的原生 TWAP 历史。用 `cancel twap <TWAP ID>` 撤销指定的原生 TWAP |
| 追踪止损 | `trailing sell 0.01 by 1.5% activate 52500 reduce`。永续回撤触发使交易所按市价执行，返回普通订单号 |
| 平仓 | `close` 或 `close 0.001`。从所选永续的仓位决定买卖方向，提交只减仓 IOC 市价单 |
| 行情与账户 | `query quote` 查看所选品种。`query orders`、`query positions` 和 `query balance` 随会话选择确定范围。用 `query positions for BTC` 可直接查 BTC 仓位 |
| 单笔订单 | `query order <OID>` 或 `query order <0xCLOID>` 可查询包括已结束在内的委托。可用 `for <symbol>` 指定品种 |
| 委托历史 | `query history` 在当前查询范围内按最后更新时间从新到旧显示最近最多 50 条委托。`query history for BTC` 指定 BTC |
| 单笔撤单 | `cancel <OID>` 或 `cancel <0xCLOID>`。撤销所选市场内的单笔委托，场所确认后显示 `CANCELED` |
| 批量撤单 | `cancel all`。批量撤销当前账户在所选市场的活动委托，包含触发单。逐单区分已撤、拒绝、未知和未发送 |
| 限价改单 | `amend <OID或CLOID> at <价格> size <数量>`。可只改价格或只改数量，`size` 指换单后的剩余数量。回执提供新 CLOID |
| 仓位止盈止损 | `protect [合约数量或仓位百分比] sl <止损价或百分比> tp <止盈价或百分比>`。省略数量时创建或更新随净仓变化的全仓保护，填写数量或仓位百分比时每次新增一组固定数量保护 |
| 随单止盈止损 | `buy 500$ sl <止损价> tp <止盈价>` 或 `limit sell 0.01 at <限价> sl <止损价> tp <止盈价>`。可单独指定任一项 |
| 成交明细 | `query fills` 在当前查询范围内按时间从新到旧列出最多 50 笔近期成交。`query fills for BTC` 指定 BTC。价格、数量和手续费保留上游类型的精度，空结果显示 `No fills` |

支持的永续买卖命令可加 `reduce`。指定切片数的本地 `twap ... into ...`、追价、阶梯单的 `cubic` 权重、条件、`risk`、旧 `stop` 后缀、`--edge`、买卖命令中的百分比委托数量和符号表达式在执行模式返回诊断。独立止损和止盈单均需要显式品种数量。下单结果不确定时，用回执中的 CLOID 执行 `query order <0xCLOID>` 核对。撤单被拒或结果未知时，按原 OID 或 CLOID 查单确认状态。

在获授权的测试账户中提交预算内的 BTC 永续限价单，从 `query orders` 取得该单的 OID。输入 `cancel <OID>` 后执行 `query order <OID>` 核对终态，再用 `query fills` 检查成交明细。若撤单前已有成交，按成交记录核对数量和手续费。[官方撤单接口](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#cancel-order-s) · [官方成交查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#retrieve-a-users-fills)

委托校验并写入本地交易记录后，通过已连接的 WebSocket 提交。服务的 JSON 由独立线程写入终端。输出持续阻塞且队列已满时，服务丢弃超出队列容量的终端日志，恢复后以 `output_dropped` 报告次数。CLI 仍根据交易所回执显示结果。

### 阶梯限价、原生 TWAP 与追踪止损

`scale buy 0.03 into 3 from 45000 to 47000` 在所选市场一次提交 3 笔 GTC 限价买单。两端价格须填写符合场所报价精度的正数，范围内必须能生成 2 至 20 个不同价位。填写合约数量时，按数量步长均分，多出的最小单位从第一档起分配。填写报价币名义金额（如 `300$`）时，按各档均分的预算、各档价格和数量步长向下换算。永续可加 `reduce`。每档使用独立 CLOID，CLI 逐档显示订单状态及成交数量。部分档位被拒绝或未确认时，其他档位仍可能在场或已成交。对未确认项，用 `query order <CLOID>` 核对实际状态。[Hyperliquid 阶梯单与限价单](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/order-types) · [原生批量委托格式](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#place-an-order)

`twap <buy|sell> <数量或金额$> over <分钟> [randomize] [reduce]` 提交原生 TWAP。期限为 5 到 10080 分钟，切片由 Hyperliquid 调度。加入 `randomize` 随机调整切片数量。回执确认后显示 TWAP ID。用 `query twap` 查看当前账户在所选市场最近最多 50 条记录，用 `cancel twap <TWAP ID>` 撤销。[原生 TWAP 提交](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#place-a-twap-order) · [原生 TWAP 撤销](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#cancel-a-twap-order)

`trailing <buy|sell> <数量或金额$> by <百分比或价差> [activate <激活价>] [reduce]` 提交永续追踪止损。回撤百分比基于交易所标记价格。绝对回撤值使用该合约的报价单位。交易所触发后以市价执行。按回执订单号运行 `query order <OID>` 或 `cancel <OID>`。[追踪止损接口](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#place-a-trailing-stop-order)

这两种原生委托提交固定合约数量。使用报价币金额时，买入按卖一换算、卖出按买一换算，向下取整到数量步长。交易所执行价格决定实际成交金额。适配器沿用 NautilusTrader 0.69.0 的签名和 WebSocket 通道，两种动作的协议补丁随项目固定。若提交回执未确认，用 TWAP 历史或当前挂单核对后再决定是否重试。

### 平仓

`close` 先查询所选永续仓位，再使用有效报价提交只减仓 IOC 市价单。省略数量时按当前仓位数量提交。指定合约数量时须符合最小数量步长，且至多等于当前仓位。`close 25%` 按当前仓位的 25% 换算并向下取整到合约数量步长。百分比大于 0% 且不超过 100%，取整为零时提示修改参数。通过回执和 `query positions` 核对实际成交以及剩余仓位。

`close all` 使用显式品种、会话默认品种或账户范围，依次按这些范围选择。账户范围只读取永续仓位，逐品种提交只减仓 IOC 并汇报回执。实盘的 `close`、`close all` 和 `query positions` 均从 Nautilus 的内存缓存读取账户净仓。同一合约下多个策略的持仓按方向相抵，净仓为零时不发平仓单。

启动时，Nautilus 的 Hyperliquid 执行客户端用当前挂单和持仓生成一份 `ExecutionMassStatus`。默认市场和所有具名 DEX 都在覆盖范围内，WebSocket 快照缺项时只补查缺项。启动对账不回放历史成交。对于部分成交的挂单，已成交量只计入订单，持仓数量和均价以交易所持仓快照为准。LiveNode 应用报告后，Velo 按账户和交易场所从 Nautilus Cache 初始化风控，按剩余挂单量预留额度。

重连时，适配器先补齐断线期间的订单和成交，再用当前快照校验恢复结果。连接切换、快照不完整或缓存仍有差异时，开仓继续受限，后台重试。运行中由私有交易事件更新余额、挂单和持仓。`query balance`、`query orders`、`query order <ID>` 和 `query positions` 仅读取引擎内存。单笔查单只覆盖引擎已知的订单。断线或对账尚未完成时，当前账户查询和依赖仓位的平仓请求返回 `recovery_in_progress`。

实盘平仓收到受理回执后，最多再等一秒接收成交或撤销事件。只成交一部分、余量已撤的 IOC 会保留实际成交量，订单显示 `CANCELED` 并从挂单列表移除。`INCOMPLETE` 表示尚未确认请求数量全部成交，程序不会自动补单。`query orders` 显示本地订单状态，核对剩余仓位请使用 `query positions for BTC`（替换为目标品种）。结果未知时，结合 `query pending` 和交易所订单、成交记录核对后再决定是否重试。

### 仓位和账户操作

- 用 `query positions for BTC` 查询指定永续。持仓详情使用 Nautilus 缓存和 Portfolio 提供的价格、盈亏及保证金数据。引擎未提供的字段（如强平价、全仓或逐仓方式）显示为 `-`，不会为补齐字段额外请求交易所。
- `query leverage` 查询所选永续当前杠杆和保证金方式，空仓也可用。`leverage 10` 沿用当前方式，`leverage 10 isolated` 同时指定逐仓。`margin cross` 和 `margin isolated` 切换方式并沿用当前杠杆。成功回执展示请求值与回读值。[更新杠杆](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#update-leverage)
- `margin add 50$` 和 `margin remove 50$` 适用于以 USDC 抵押的永续，金额最多精确到六位 USDC 小数。CLI 显示交易所确认的调整额及查询到的已用保证金。结果未知时，用 `query positions` 核对。[调整逐仓保证金](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#update-isolated-margin)
- `query fills from <Unix毫秒> [to <Unix毫秒>]` 按时间查询成交。`for <symbol>` 可写在时间范围前或后，用来指定品种。`query funding from <Unix毫秒> [to <Unix毫秒>]` 查询所选永续的资金费。CLI 显示交易所响应范围内最近最多 50 条。无参数的 `query fills` 沿用近期成交，`query funding` 默认查最近 7 天。[成交查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#retrieve-a-users-fills-by-time) · [资金费查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint/perpetuals)

### 批撤、改单与仓位保护

`cancel all` 使用按账户和所选市场筛选的挂单快照，最多每 100 笔发送一组原生撤单请求。CLI 保留完整计数，最多显示 100 笔明细并优先展示失败和未决项。通过 `query orders` 核对撤单后的挂单。[原生批量撤单](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#cancel-order-s)

`amend` 支持在场且无随单保护的 GTC 或 post-only 限价单。省略价格时沿用旧限价，省略 `size` 时使用查询到的剩余数量。改后单号和实际生效属性以新 CLOID 的查单结果为准。[原生改单](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#modify-an-order)

`protect sl 5% tp 10%` 创建或更新 Hyperliquid 的全仓保护，目标数量随所选永续的净仓变化。更新只针对现有全仓保护单。服务保留匹配的市价触发单，并按订单号撤销需要变更的委托。确认撤单后，服务重新查询活动委托和仓位，再补齐缺少的全仓保护单。替换后的保护单可能有新的订单号。固定数量保护和随开仓单保护各自保留。仓位保护使用交易所标记价格触发。[仓位止盈止损](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/take-profit-and-stop-loss-orders-tp-sl)

填写合约数量或仓位百分比时，每次执行都会新增一组固定数量的只减仓止损单和止盈单。数量须符合合约步长，且至多等于当前净仓。仓位百分比须大于 `0%` 且至多为 `100%`，按提交时的净仓和合约数量步长向下取整，取整为零时拒绝命令。填写 `100%` 会新增一组固定为当时净仓数量的保护单。`sl` 和 `tp` 可以是绝对触发价，也可以是按 Gain／Loss 收益率换算的百分比。

若当前净仓为 `0.04 BTC`，且两次提交之间仓位保持不变，以下命令分别新增 `0.01 BTC` 和 `0.02 BTC` 的固定保护。两组委托都作用于同一个 BTC 净仓。委托触发后的成交及剩余委托状态以交易所回执为准。

```text
protect 25% sl 5% tp 10%
protect 50% sl 8% tp 15%
```

测试网 CLI 最长等待 32 秒接收 `protect` 的回复。用 `query orders` 核对活动保护单，也可按回执提供的 OID 或 CLOID 查询单笔委托。

### 随开仓单设置止盈止损

在普通的 `buy`、`sell`、`market` 或 `limit` 开仓命令后，可用 `sl`、`tp` 指定一项或两项保护，顺序任意。适用于空仓或同方向加仓。直接填数字表示绝对触发价，带 `%` 时按收益率换算。多单止损低于入场参考价，止盈高于入场参考价，做空时相反。CLI 分别显示开仓和各条保护单的 CLOID 与状态。

- **市价或 IOC 限价开仓**按确认的实际成交数量提交只减仓保护单。两次发送分别确认。开仓没有确认成交量时，保护单状态为 `NOT PLACED`。若开仓成交后保护请求失败或进程中断，可按 CLOID 核对仓位和活动保护单，再用 `protect` 补挂。
- **GTC 或 ALO 限价开仓**把开仓单和保护单一起作为交易所原生随单保护提交。保护单等待父单成交时显示 `WAITING FOR FILL`。如果父单部分成交后手动撤销余量，交易所会同时撤掉子保护单，剩余仓位可用 `protect` 设置保护。[Hyperliquid 随单保护规则](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/take-profit-and-stop-loss-orders-tp-sl#tp-sl-associated-with-a-parent-order-a-k-a-one-cancels-other-oco)

### Gain 和 Loss 百分比

`sl 5% tp 10%` 可以跟在市价开仓、限价开仓或 `protect` 后面。带 `%` 时，`sl` 使用 Hyperliquid 的 Loss 口径，`tp` 使用 Gain 口径。触发价相对基准价的变动幅度等于设定百分比除以所选永续的当前杠杆。市价开仓使用下单时的买一卖一中间价，限价开仓使用委托价，已有仓位使用按成交量加权的开仓均价。CLI 显示按交易所精度向下取整后的触发价格。[Hyperliquid 价格精度](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/tick-and-lot-size) · [开仓均价](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/entry-price-and-pnl)

在 10 倍杠杆、参考价 `50000` 的多仓示例里，`tp 10%` 对应止盈触发价 `50500`，`sl 5%` 对应止损触发价 `49750`。做空时方向相反。直接输入数字时使用绝对触发价，可与百分比混用，例如 `protect sl 49000 tp 10%`。实际成交价与费用以交易所回执为准。

### 恢复未决委托

执行模式通过 `VeloIntentDatabase`（内置 `rusqlite 0.44.0` / SQLite `3.55.0` WAL，仅 3 张极简表：`order_intents`、`account_risk_settings`、`native_order_attempts`）在启动目录的 `.velo-testnet.sqlite3`（主网为 `.velo-mainnet.sqlite3`）按 `account_id` 持久化预提交意图与原生扩展尝试。后台 FIFO 批量写入线程 + 独立 `PASSIVE` checkpointer 线程执行落盘，配合 `IntentPersistenceFence` / `PersistenceBarrier` 保证每笔委托（含 `NormalTpsl` 随单括号与 `SubmitOrderList` 批量单）在发往 WebSocket 前已完成 WAL 提交。服务启动、下单 WebSocket 重连或撤单后，按统一派生的 128 位 `cloid` 跨市场对账未决委托并补查近期成交，查到新状态时输出 `order_recovered`。回执超时且暂时查不到时，保留未决记录以便继续查询，自动恢复始终使用原单号查单。原生 TWAP 丢回执后在 `query pending` 显示为 `TWAP-UNKNOWN-<seq>`，由操作者对照 `query twap` 后以 `resolve twap <seq> <twap-id|none>` 显式处置。

## 构建与接线

1. **通过 `crates/velo-venues` 隔离场所插件。** `HyperliquidPlugin` 与 `HyperliquidExtension` 封装锁定版本 NautilusTrader `0.69.0`（`high-precision`）及 `[patch.crates-io]` `vendor/nautilus-hyperliquid`（集中于 `src/velo.rs` 的生产钩子：共享 WS `ActionWriter` 默认 24 槽可调 `1..=100`、四道 `OrderGate`、`IntentPersistenceFence`、买单签名限价上限、全仓 `PositionTpsl` 与原生 `TrailingStop`），向 `LiveNodeHost` 暴露零场所耦合的 `VenueLiveRegistration` 与 `VenueExtension`。[上游适配器说明](https://nautilustrader.io/docs/latest/integrations/hyperliquid/) · [官方网络地址](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api) · [按客户单号查单](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid)
2. **凭据分区与签名边界。** `CredentialsStore` 按 `(Venue, VenueEnvironment, AccountProfile)` 隔离 `.env`（测试网）与 `.env.mainnet`（主网），测试网与主网端点和签名域不可混用。客户单号由 `velo_venues::derive_cloid_hex` 确定性派生 16 字节十六进制编码。将确定拒单、限频、已受理、结果未知映射为不同事件；测试网请求在固定版本的序列化测试中验证 builder 字段省略。[API 钱包与 nonce](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets) · [上游 Builder 归属](https://nautilustrader.io/docs/latest/integrations/hyperliquid/#builder-code-attribution)
3. **契约与集成测试。** `crates/velo-venues/tests/hyperliquid_phase1.rs` 与 `apps/velod/tests/phase2_live_node.rs` 覆盖合约规格解析、四道 `OrderGate`、共享 WS 窗口、异步持久化栅栏、全单型签发、重启对账与严格保守 TWAP 恢复。日志、崩溃报告、样本和命令行均排除私钥及可重放签名。

## 当前版本在线验收

使用 Node.js 22.13 或以上和同一次构建的 `velo`、`velod`。脚本默认只读行情，不加载交易凭据。完整流程只在显式指定 `--execute` 后连接 Hyperliquid Testnet，拒绝主网交易。主网行情用 `--environment mainnet --read-only`。

```powershell
cargo build --locked -p velo-cli -p velod
.\target\debug\velod.exe --build-info
node --test scripts/acceptance-hyperliquid-smoke.test.mjs scripts/acceptance-hyperliquid-testnet.test.mjs
node scripts/acceptance-hyperliquid-testnet.mjs --read-only
```

在线验收使用独立于 CI 的终端。只要编译时定义了 `VELO_CI_LOOPBACK_ONLY`（包括值为 `0`），适配器就只连接本机回环地址。仅在运行时清除变量不能改变已有二进制。在本机新终端中确认该变量未定义，按上面的命令重新构建，确认 `--build-info` 输出的 `hyperliquid_loopback_only` 为 `false`。在线脚本会在读取账户配置前检查实际使用的 `velod`。后续若要同时保留两种构建，可在 CI 测试终端使用独立的 `CARGO_TARGET_DIR`。

脚本以独立的 IPC 命名空间启动并管理 `velod`，调用 `velo` 时指定 `--no-autostart`。连接失败时会报告命令错误，CLI 不会另外拉起服务。若出现 `no usable metadata`，请先看同一条错误中合约元数据请求失败的具体原因。

执行测试网交易前，准备独立账户，至少保留 30 测试 USDC 可用余额。运行期间不要使用其他客户端操作该账户。脚本检查永续仓位、挂单和 TWAP。行情过期或账户对账未就绪时不允许开仓。账户已有委托或持仓时退出，请勿为测试清空正在使用的账户。

脚本和服务的 DMS 默认关闭（`off`），进程崩溃后挂单可能留在交易所。传入 `--dms-timeout-secs 30` 可强制开启（`required`，最小 15 秒）。此时必须收到交易所确认才允许开仓，过期后再次阻止开仓，不自动降级。每次验收的 `dms_config` 事件记录实际请求的模式，重启沿用该设置。

测试账户在本机 `.env` 中配置 `HYPERLIQUID_TESTNET_PK` 和 `HYPERLIQUID_ACCOUNT_ADDRESS`。测试入口不支持 Vault。用 `--env-file <path>` 明确指定文件时仅使用该文件中的测试网配置。未指定时读取仓库根目录文件或进程环境变量。用 `--bin-dir <dir>` 指定二进制目录，默认使用 `CARGO_TARGET_DIR` 或本仓库 `target` 下的 `debug` 目录。

```powershell
node scripts/acceptance-hyperliquid-testnet.mjs --execute --case all
```

| 场景 | 检查内容 |
| --- | --- |
| `preflight` | 检查账户对账、连接与风控配置，执行 `query orders` 和 `query positions` 确认无挂单、无持仓，不提交买卖单。显式启用 DMS 时还会请求账户级定时撤单并检查确认结果。 |
| `lifecycle` | 仅指定 `--execute` 时运行。BTC 永续只挂单买入，改单、重启、核对 OID 与 CLOID，按准确订单号撤单。挂单在撤销前仍可能成交。 |
| `risk` | 在上述流程中额外验证单笔和品种超限拒单、手动暂停、重启后仍暂停、拒绝开仓、允许撤单和恢复。 |
| `roundtrip` | 以限价 IOC 尝试买入 BTC 永续，核对场所回报、成交和持仓后暂停开仓，按实际数量只减仓平仓，再复查空仓。 |
| `all` | 依次执行 `risk` 和 `roundtrip`。 |
| `twap` | 单独启用。提交 5 分钟 BTC 原生计划，验证立即撤销、错品种拒绝、重启恢复、部分成交后暂停和撤销、完整买入、暂停期间只减仓卖出及最终空仓。 |

常规验收的目标名义额为 12 测试 USDC，按最小数量取整后须小于 15。单笔、品种、账户限额分别为 20、22、24 测试 USDC。风控用例会构造超过 20 的只挂单指令来验证拒单。若风控有缺陷，超限指令也可能到达场所。因此只能使用专用测试账户。

原生 TWAP 验收每次按 108 测试 USDC 估算买入数量。三项准入限额均为 125 测试 USDC，要求可用余额至少为 125。仅使用专用空账户。该用例会产生真实测试网成交，需等待两轮计划运行。

```powershell
node scripts/acceptance-hyperliquid-testnet.mjs --execute --case twap
```

当前 CLI 使用 `twap buy 108$ --minutes 5 --randomize -s BTC`、`twap sell <数量> --minutes 5 --reduce-only -s BTC` 和 `twap cancel <ID> -s BTC`，也接受旧版 `over 5 randomize reduce` 和 `cancel twap <ID>`。用 `query twap [ID] [-s BTC]` 查看最近计划。已终止计划也可能有迟到成交。查询取历史执行量与近期去重切片成交量中的较大值，避免重复累加。长计划可能超出近期成交窗口，平仓前还要核对实际持仓。

提交时按当前参考价加 3% 预占整笔开仓计划。撤销确认后保留预占，直到交易所确认终态且账户完成对账。提交回执不明时保留本进程的预占并阻止重复提交 TWAP。先核对交易所计划和持仓，必要时按 ID 撤销，再重启服务从场所重建预占。当前版本不使用历史设计中的 SQLite 意图库或 `resolve twap`。

每次验收单独设置数据目录和 IPC 命名空间。启动时直接传入 `velod --environment testnet --live`。不创建订单意图数据库，不做脚本状态恢复。重启后交叉检查 `query orders` 和交易所 `orderStatus`。只撤本次已确认编号的订单。回执丢失时不重发，不按价格或数量猜测订单归属。未确认清理完成时请先在测试网核对挂单和持仓，再考虑重试。

脚本将结果和二进制摘要写入本次的 `target/hl-acceptance-*/acceptance.json`。成功退出码为 0，失败为非零。可以单独复核成功的交易记录，复核只查询公开账户数据。

```powershell
node scripts/acceptance-hyperliquid-testnet.mjs --verify-evidence <acceptance.json>
```

当前脚本不再调用已移除的 `--connect`、`query pending` 或旧版订单日志。保护单、跨品种、主网高级场景不在本次自动验收范围内。此前的验收记录仅用于历史对照。

### [历史归档] 2026-12-17 紧急停止测试网验收

通过隔离的测试网服务和真实 CLI 验证。所有轮次共复核 27 个常规订单编号、5 个 TWAP 计划和 24 笔成交。最终 BTC、ETH 均空仓，无挂单、触发单或活动 TWAP。原始回执和只读复核结果见本地 `target/hl-nuke/`，这些用例单独执行，未加入默认验收。

| 场景 | 交易所和服务端结果 |
| --- | --- |
| 空仓、重复停止、恢复、重启 | 只读策略被冻结。重复停止没有产生平仓单。显式恢复开仓不会重启策略。未另行设定持久暂停时，重启后不再保留本次暂停。 |
| 按品种停止 | `nuke -s BTC` 撤销 BTC 委托，保留 ETH 委托及 BTC 仓位。BTC 和 ETH 新开仓均被拒绝。全局停止再撤销 ETH 委托。 |
| 指定品种只减仓 | `nuke --force -s BTC` 撤销止损单 `67328358998` 和止盈单 `67328359886`，平掉 0.00026 BTC，保留 ETH 仓位与委托。随后对 ETH 执行同样操作并核实空仓。 |
| 全局强制停止 | 两轮均撤单、冻结策略并平掉 BTC 和 ETH。第二轮 BTC 策略开仓单 `67328437446` 和平仓单 `67328450025` 对应同一策略，手工 ETH 仓位由 `67328450024` 平仓。两轮从触发到核验结束分别耗时 14.28 秒和 13.09 秒。 |
| 部分成交与归属保护 | `21538` 在账户对账期间终止，`21539` 在对账完成后终止。前者未能验证账户快照，后者无法证明仓位归属。均保持暂停，核实后各用只减仓单平掉 0.00025 BTC。 |
| 迟到回执与切片成交 | `21540` 和 `21541` 在 TWAP 提交与受理之间触发停止，回执到达后自动补撤。`21542` 与 ETH 挂单、两个策略一起停止。`21540` 和 `21542` 的历史执行量均为零，切片各成交 0.00026 BTC，均已复核并单独平仓。 |

全账户挂单发现复用对账的 WebSocket 快照，REST 补查缺失市场。撤单确认和账户快照读取分别计时。紧急停止返回的成交量反映当时已知的情况，不能据此认定已经空仓。收到 `halted_for_manual_review` 后先查成交、实际持仓和活动计划。

### [历史归档] 2026-12-17 原生 TWAP CLI 测试网验收

通过 CLI 在 BTC 永续上提交四个 5 分钟计划。每笔买入按 108 测试 USDC 换算，卖出按实际持仓数量执行。

| 计划 ID | 验收操作 | 交易所终态 | 成交量（BTC） |
| --- | --- | --- | ---: |
| `21533` | 随机切片，立即撤销 | `terminated` | 0 |
| `21534` | 拒绝用 ETH 撤销，重启恢复预占，首笔成交后暂停开仓并撤销 | `terminated` | 0.00026 |
| `21535` | 完整买入 | `finished` | 0.00235 |
| `21536` | 暂停开仓期间只减仓卖出 | `finished` | 0.00235 |

计划 `21534` 的成交部分由只减仓订单 `67326869287` 平仓。共核对 20 笔成交，最终无持仓、挂单或活动计划。交易所记录与四个计划和一笔平仓单均匹配。本地回执与独立复核结果保存在 `target/hl-acceptance-1RjZvP/` 下的 `acceptance.json` 和 `verification.json`。

### [历史归档] 2026-12-06 测试网闭环结果

- BTC 永续限价单 `66618119380` 挂单后重启 `velod`，按原 CLOID 查回同一 OID，随后确认撤销。
- 原生 TWAP `21191` 获场所受理，随后撤销。历史状态为 `terminated`，成交量为 0 BTC。
- 原生随单保护主单 `66618151743` 成交 0.00027 BTC。止盈单 `66618151744` 随自然行情触发并成交，止损单 `66618151745` 返回 `siblingFilledCanceled`。
- 三个场景结束后，BTC 仓位、挂单和活动 TWAP 均为零。脱敏证据见本地 `target/hl-acceptance-Bz3BIo/acceptance.json`，官方接口独立核对见同目录的 `verification.json`。
