# 07 · 交易所插件隔离与 Hyperliquid 测试网接入

**前置：06。** 在同一条命令、风控和账本路径下，通过 `crates/velo-venues`（`VenueRegistry` / `VenuePlugin` / `VenueExtension` / `CredentialsStore`）与 `vendor/nautilus-hyperliquid/src/velo.rs` 接入 Hyperliquid，确保测试网委托可按原 CLOID 从重启中恢复、原生 TWAP 遵循严格保守对账。仅连接已有授权的测试网账户，主网实盘交易另用独立的 `.env.mainnet` 凭据。依赖项见[实施总表](README.md)、[交易适配契约](../design/execution.md)和[引擎及凭据边界](../velo_v2_0.md)第六章。

> 演进说明：原基于 `crates/engine-dylib` 动态库包装的接线方式已于 PR #4 退役；当前直接由 `apps/velod` + `crates/velo-venues` 集成锁定版 NautilusTrader `0.69.0`（`high-precision`）。

## 公开行情模拟

`velod --environment testnet` 使用 NautilusTrader 0.69.0 的 Hyperliquid 适配器，通过测试网公开 HTTP API 加载市场目录和规格，并通过官方 WebSocket 订阅 BTC 永续的最优买卖报价。`process_ready` 表示本地命令端点已就绪，`market_data_ready` 表示已收到可用 BTC 报价。连接失败时服务输出 `market_data_unavailable` 并重试。WebSocket 适配器处理重连与重订阅，BTC 报价收到后保留 30 秒。其他品种在行情查询或市价委托需要报价时读取公共盘口，BTC 缓存报价不可用时也可读取该盘口。[测试网 WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket) · [BBO 订阅规则](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)

在同一环境的 CLI 中用 `use BTC` 选中 BTC 永续，再运行 `query quote`。行情表显示品种、买卖报价及数量和纳秒级行情时间戳。`buy 500$` 和 `sell 0.01` 显示市价估算表，采用买入卖一价或卖出买一价估算数量和名义金额。`velod` 将报价和估算分别记录为 JSON 的 `result.quote` 和 `result.market_estimate`。行情缺失时，这些命令返回 `market_data_unavailable`。市价估算在本地完成，也无需账户凭据。[启动命令及示例](../../README.md#hyperliquid-测试网行情模拟)

## 选择市场

测试网目录以 Hyperliquid 当时发布的数据为准。`query instruments [页码]` 将标准永续和 HIP-3 永续排在现货前面，默认查看第 1 页，每页最多 50 项。表格中的 `Symbol` 是交易所原生代码，例如标准永续 `BTC`、HIP-3 的 `dex:coin` 或部分现货的 `@编号`。使用实际列出的代码，场所没有发布的市场会返回不可用。[Hyperliquid 资产 ID](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/asset-ids)

CLI 默认以未选品种的状态启动。这时可以运行 `query instruments [页码]`，也可以用 `query instrument bTc` 按名称查询 BTC 永续及价格、数量最小步长。品种名称忽略大小写。用 `use <symbol>` 选中品种后，再运行下单命令及针对当前品种的查询，包括省略品种的 `query instrument`。未选品种时，这些命令会提示先选择品种。交互启动或运行单次命令时，可以在命令前传入 `--instrument <symbol>` 指定品种。`paper` 和 `velod --environment testnet --offline` 只提供 BTC 永续。升级时从同一构建版本重新启动 CLI 和 `velod`。

买卖、平仓、保护、撤单和改单可用 `for <symbol>` 为本条命令指定品种，例如 `buy 100$ for BTC` 或 `cancel all for ETH`。显式品种优先于会话默认品种，执行后会话仍沿用默认品种。资金费及杠杆查询使用所选品种。`query balance`、`query positions`、`query orders`、`query history`、`query fills` 和 `query order <ID>` 在未选品种时按账户查询，选中后按所选品种查询。加 `for <symbol>` 可为本次查询指定品种。按品种查单时，OID 或 CLOID 必须属于该品种。`cancel all` 的范围是命令指定或会话默认市场的挂单。下单金额的 `$` 表示品种报价币种的名义金额，永续的保证金和结算币种由交易所规格决定。BTC 永续的 `500$` 表示 500 USDC 的名义金额。

未选品种时，`query balance` 返回账户余额概览。选中品种或用 `for <symbol>` 指定品种时，现货和结果市场显示钱包币种余额，永续市场显示相应的保证金或抵押品余额。HIP-3 的余额来源也取决于账户的抵押模式。现货和结果资产的持有量通过买卖调整。`close`、`protect`、`reduce`、随单保护、杠杆、保证金操作及资金费查询适用于永续市场。

## 测试网委托与查询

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

`close all` 使用显式品种、会话默认品种或账户范围，依次按这些范围选择。账户范围只读取永续仓位，逐品种提交只减仓 IOC 并汇报回执。实盘的 `close`、`close all` 和 `query positions` 都向交易所查询当前仓位。查询失败或超时会报错，平仓命令不会按缓存数量发单。交易所返回空仓时，`close all` 不发单。

实盘平仓收到受理回执后，最多再等一秒接收成交或撤销事件。只成交一部分、余量已撤的 IOC 会保留实际成交量，订单显示 `CANCELED` 并从挂单列表移除。`INCOMPLETE` 表示尚未确认请求数量全部成交，程序不会自动补单。`query orders` 显示本地订单状态，核对剩余仓位请使用 `query positions for BTC`（替换为目标品种）。结果未知时，结合 `query pending` 和交易所订单、成交记录核对后再决定是否重试。

### 仓位和账户操作

- 未选品种时，`query positions` 显示账户的永续仓位与现货持有量。选中永续时，`query positions` 显示开仓均价、标记价、未实现盈亏、强平价、全仓或逐仓方式、杠杆和已用保证金。也可用 `query positions for BTC` 查询指定永续。交易所暂时没有提供的字段显示为 `-`。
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

## 两条验收路径

离线回归包含在工作区测试中。在线验收使用 Node.js 22.13 或以上版本，从仓库根目录运行独立脚本。脚本通过实际 `velo` 与 `velod` 二进制执行命令，使用现有测试网凭据启动隔离 IPC 端点及订单日志。

```powershell
cargo build --locked --workspace
cargo test --locked --workspace
node scripts/acceptance-hyperliquid-testnet.mjs --execute --bin-dir target/debug
```

并行开展验收时，可将同一次构建的 `velo`（`velo.exe`）、`velod`（`velod.exe`）与 `velo-runner`（`velo-runner.exe`）放到独立目录，并把该路径传给 `--bin-dir`（无需额外 `engine_dylib.dll`）。

在线验收先确认 BTC 永续空仓、无挂单、无活动或未确认 TWAP，并检查测试 USDC 余额。常规委托和保护单用例按委托价计算的开仓名义额各限于 30 USDC，TWAP 按提交前报价估算的名义额限于 125 USDC。只用专用测试账户，验收期间保持该账户的 BTC 订单和仓位由脚本独占管理。脚本按本次订单编号撤单，并以成交记录核对剩余仓位。只有本次订单的成交净额与仓位相符时才发送只减仓平仓单。缺少归属证据或清理失败时，脚本记录已知编号并返回失败。

默认依次运行限价挂单及重启、原生 TWAP、开仓与原生保护联动。可用 `--case lifecycle`、`--case twap` 或 `--case protection` 复跑单个场景。保护单默认等待自然行情 180 秒，可用 `--protection-wait-seconds` 设置等待时长。观察到一腿成交及另一腿以 `siblingFilledCanceled` 联动取消才算通过。未观察到这两个终态时，脚本保留最后一次查询和清理结果并返回状态码 `2`。任何运行或核对失败返回 `1`，全部选定场景通过返回 `0`。[Hyperliquid 订单终态](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid)

独立运行 `--case risk` 验收开仓风控。它使用隔离订单日志记录单笔和品种限额，核对被拒委托的日志及交易所订单历史，重启服务后确认 `halt` 和限额仍生效。暂停时按原单号查单和撤单，`resume` 后再验证一次委托和撤单。最后用最多 16 USDC 的 IOC 委托建立测试仓位，核对本次成交与仓位，再在暂停期间按实际持仓数量执行 `close`，确认 BTC 仓位、挂单和活动 TWAP 均为零。

用 `--case market --instrument <symbol>` 验收一个标准永续或 USDC 现货品种。用例在干净的品种状态下挂一笔最多 15 USDC 的 ALO 委托，交叉核对 OID 和 CLOID 后撤销。永续用例核对最终仓位、挂单和 TWAP，现货用例核对挂单和对应币种余额。

脚本启动时打印脱敏证据文件 `target/hl-acceptance-*/acceptance.json`。证据包含源码修订、工作树状态、二进制 SHA-256、委托编号、场所状态和最终敞口，可在 Hyperliquid 测试网界面用相同编号核对。原始凭据只传给验收用的 `velod` 进程。订单日志留在隔离目录，用于核对丢失回执后的 CLOID。

可用已生成的证据独立查询 Hyperliquid 测试网公开接口，核对委托号、终态、数量以及当前 BTC 仓位和活动委托。该入口只使用公开账户地址。

```powershell
node scripts/acceptance-hyperliquid-testnet.mjs --verify-evidence <acceptance.json>
```

| 路径 | 操作与通过条件 |
| --- | --- |
| 离线插件契约与架构集成 | `cargo test --locked -p velo-venues --test hyperliquid_phase1` 与 `cargo test --locked -p velod --test phase2_live_node` 通过，验证插件注册、四道 `OrderGate`、共享 WS 窗口、异步持久化栅栏与保守 TWAP 恢复 |
| 离线领域转换与权限 | 最小正单位、负费用及整数系数超过 JS 安全整数但仍在模型范围内的值，用 NautilusTrader 类型精确回读。模型范围外的数值明确拒绝。测试网端点与其他环境凭据组合在发送前被拒 |
| 离线异步语义 | 重放场所已受理但丢回执、成交先于委托确认、同一成交经流和查询重复到达、查询暂未找到。复用 06 的断言验证原单号、风险预占、计费与暂停条件 |
| 在线前置 | 操作者预先选择独立测试账户，设测试名义额上限与超时，核对授权和模拟资产。须取得新鲜合约规则、盘口及期初仓位/挂单，隔离并记录本次生成的请求 ID |
| 在线委托、重启、撤单 | 按当前最小约束选取预算内的限价和数量，用 post-only 下单；确认场所已收并按原客户单号查回，重启服务，再对该单撤余和验证终态。等待期间可能成交，应照实补记成交、费用和仓位；在预算内核对可用的只减仓路径，记录最终在场单和敞口 |
| 独立在线只减仓 | 在专用测试账户中，核对可处置的实际单向仓位。初始为空时，使用操作者为此用例指定的测试名义额、价格边界和超时建立一笔可验证的仓位。按真实可减量、最小下单约束提交独立客户单号的 `reduce-only` 限价单，核对场所标志、成交、费用和净仓变化；从开仓到平仓的每一步都走 05/06。完成条件为场所证明仓位按预期减少且未反向，无未决挂单，最后余额和仓位一致。未得测试额度或缺少成交则记为未验证，保持对应能力关闭 |

**随单保护单独验能力。** 使用 `--case protection` 核对原生 GTC 主单成交、两腿状态、保护成交和联动撤销。场所未在等待窗口内触发时，在在线证据中保留已验证的主单与子单状态。将纸面或模拟适配器已覆盖的部分成交、断线恢复和保护计算与测试网结果分开记录。

在线请求如果已发送但终态未知，保留原请求号、单号和未决清单，先查单并恢复。测试网未出现部分成交时，把现场观察与离线乱序样本的通过结果分别列出。若运行以全成或拒单告终，记录该路径并将尚未观察到的撤单回路列为待验；仅在上次已核清时用新的独立用例补测。若产生仓位，只在操作者已授权的测试账户限额内处理剩余测试仓位。

使用 CLI 显式选择测试网 profile、绑定系统凭据引用、查询会话与场所能力，分别通过实际终端发单、查单、撤单并检查重启后仓位与余额。主钱包如需签署 Agent 授权，由用户通过已有的钱包完成；Velo 只接收交易凭据的受控引用、签名地址与授权状态。交接锁定版本、真实端点、终端运行记录、最后对账结果和未覆盖能力。若缺少可用测试账户，可并行做已就绪的 08、09；测试网必测项列为待验证，补齐证据后进入 10 的完整 CLI 验收。

### 2026-12-06 测试网闭环结果

- BTC 永续限价单 `66618119380` 挂单后重启 `velod`，按原 CLOID 查回同一 OID，随后确认撤销。
- 原生 TWAP `21191` 获场所受理，随后撤销。历史状态为 `terminated`，成交量为 0 BTC。
- 原生随单保护主单 `66618151743` 成交 0.00027 BTC。止盈单 `66618151744` 随自然行情触发并成交，止损单 `66618151745` 返回 `siblingFilledCanceled`。
- 三个场景结束后，BTC 仓位、挂单和活动 TWAP 均为零。脱敏证据见本地 `target/hl-acceptance-Bz3BIo/acceptance.json`，官方接口独立核对见同目录的 `verification.json`。
