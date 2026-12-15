# Velo

Velo 是一个在终端查看 Hyperliquid 行情、练习模拟交易和回测 TypeScript 策略的工具。

## 离线快速上手

获取本仓库源码后，安装 Rustup，在仓库根目录打开系统终端。Windows 还需要 MSVC C++ 构建工具和 Windows SDK。以下命令使用仓库指定的 Rust 工具链构建，并启动离线模拟环境。Windows 也可以将 `./target/debug/velo` 写成 `.\target\debug\velo.exe`。

```sh
cargo build --locked --workspace --bins
./target/debug/velo start --environment paper --offline
```

看到 `velo[paper]>` 提示符后，逐行输入以下交互命令。离线模式可用 BTC 永续品种，无需联网或配置交易账户。限价单只显示预览，`500$` 表示 500 USDC 的名义金额。

```text
query instruments
use BTC
limit buy 500$ at 50000
exit
```

回到系统终端后运行 `./target/debug/velo status --environment paper` 查看后台状态。用 `./target/debug/velo stop --environment paper` 停掉本次启动的后台服务。同一环境的会话共享服务，`exit` 只结束当前会话。`start` 加 `-d` 可只启动后台服务。

四种环境都用 `velo start` 进入交互会话。省略 `start` 的旧启动方式会报错，例如 `velo --environment paper`。脚本仍可用 `velo --environment paper query instruments` 执行单条命令。若标准输入或输出重定向，`start` 在后台服务就绪后退出。

## 用公开行情练习模拟成交

结束离线练习后，在系统终端运行 `./target/debug/velo start --environment paper`。此模式使用公开行情和模拟资金，可练习下单、撤单并查看成交。若同一环境仍在离线运行，先退出正在使用它的窗口并停止该环境，再重新启动。

在交互提示符下，选择 BTC 永续，查看报价并提交一笔模拟限价单。

```text
use BTC
query quote
limit buy 0.010 at 50000
query orders
```

这里 `0.010` 是 BTC 数量。仍有挂单时，用 `cancel <订单编号>` 撤销该单，将整个 `<订单编号>` 换成委托回执里的 `Order ID`。用 `query fills` 查看成交，`query positions` 查看持仓，`query balance` 查看余额。练习结束时，可以用 `close` 平掉当前品种的模拟仓位。

`use BTC` 只改变当前会话的默认品种。`query orders for BTC` 可只为本次查询指定品种，`use --clear` 可清除默认品种，恢复账户范围的查询。在交互窗口输入 `help` 或 `help limit` 查看语法，也可以在系统终端运行 `./target/debug/velo help query`。

## 运行示例策略

从仓库根目录在系统终端打开策略会话。如果 `paper` 服务正以离线模式运行，请在命令中加上 `--offline`。

```sh
./target/debug/velo start --environment paper --workdir examples --instrument BTC
```

`--workdir examples` 让 Velo 从 `examples/strategies/` 查找策略。`--instrument BTC` 设置会话的初始品种。仓库自带的 [observe_btc](examples/strategies/observe_btc.ts) 只记录行情。进入交互窗口后运行以下命令。

```text
strat list
strat start observe_btc for BTC
strat status
```

`strat status <Run ID>` 可看单个实例的日志。用 `strat pause <Run ID>`、`strat resume <Run ID>` 或 `strat stop <Run ID>` 控制实例。将整个 `<Run ID>` 换成状态表中的运行编号。退出会话前可先停止自己的策略。

## 回测和回放历史行情

从仓库根目录在系统终端运行以下命令，用仓库自带的 [BTC L2 行情样本](apps/cli/tests/fixtures/opt_l2.parquet) 和 `observe_btc` 做一次离线回测。命令打印结果后退出。

```sh
./target/debug/velo backtest run --parquet apps/cli/tests/fixtures/opt_l2.parquet --from 1704083260000 --to 1704083290000 --strategy examples/strategies/observe_btc.ts
```

换用自己的数据时，`--parquet` 指向 Velo 支持的历史 L2 盘口 Parquet 文件，`--strategy` 指向策略 `.ts` 文件。起止时间用 Unix 毫秒，包含起点，截止时间不计入。用 `./target/debug/velo backtest run --help` 查看其他选项。

跨小时持仓的正式回测和寻优需要[离线资金费与结算预言机价表](doc/implementation/hourly-funding.md)。用 `--data-dir` 和 `--symbols BTC,ETH` 或 `--manifest` 提供目录。单个 L2 文件不包含结算证据。仅做免资金费实验时，可给 `bt run` 加 `--funding disabled`，该模式不能参加 `bt opt` 排名。

想边播边看时，在系统终端运行 `./target/debug/velo start --environment replay`，然后在交互窗口输入以下命令。

```text
replay input "apps/cli/tests/fixtures/opt_l2.parquet" from 1704083260000 to 1704083290000 speed 1
replay start
replay status
```

`speed 1` 为原速。回放中可用 `replay pause` 暂停、`replay resume` 继续，或用 `replay stop` 提前结束。输入 `exit` 退出会话，再在系统终端运行 `./target/debug/velo stop --environment replay` 停止回放服务。

## 查看测试网或主网行情

在系统终端用 `./target/debug/velo start --environment testnet` 打开 Hyperliquid 测试网。用 `--environment mainnet` 切到主网。新服务默认以只读（`ro`）模式启动，查看公开行情无需账户。重新打开窗口时会沿用该环境当前的连接状态，请先检查提示符。

只在需要启用对应网络的账户查询和交易时配置凭据。启动服务的目录下，测试网用 `.env` 中的 `HYPERLIQUID_TESTNET_PK` 和 `HYPERLIQUID_ACCOUNT_ADDRESS`，主网用 `.env.mainnet` 中的 `HYPERLIQUID_PK` 和 `HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS`。分别填 API 钱包私钥和交易账户的公开地址，同名环境变量优先。保管好私钥，避免将它提交到仓库。

可以先进入交互会话，再连接当前网络的账户。以下命令在系统终端运行，主网用 `mainnet` 替换 `testnet`。

```sh
./target/debug/velo start --environment testnet
```

看到 `velo[testnet:ro]>` 后输入 `connect`。连接和对账成功后，提示符变为 `velo[testnet:LIVE]>`，当前品种和工作目录不变。以下三行演示在同一会话中连接、切回只读和再次连接。

```text
connect
disconnect
connect
```

也可以在系统终端加上 `--connect`，启动时就连接账户，确认成功后进入交互会话。

```sh
./target/debug/velo start --environment testnet --connect
```

两种方式都复用同环境的服务。若服务已处于 `LIVE`，会沿用当前连接。服务正在切换时，连接会返回错误，可用 `velo status --environment <网络>` 查询状态。`paper`、`replay` 和 `--offline` 均不支持连接交易账户。`connect` 只在交互提示符下直接输入，不带参数。用 `--connect -d` 可在连接成功后直接返回系统终端。显式提供 `--instrument` 时，即使分离启动或重定向输入输出，Velo 也会在连接前核对品种。

同一 Hyperliquid 账户可以在 Velo、网页端和手机端同时使用。连接后用 `query status` 查看对账状态。`LIVE` 表示已启用交易连接，`Recovery State` 变成 `Ready` 才表示启动对账完成。Velo 会在连接和重连时核对余额、持仓、挂单及原生 TWAP。收到订单或成交推送后会合并短时间内的变化并提前刷新，空闲时每轮结束约 20 秒后再核对一次。

用 `use --clear` 清除品种筛选，再用 `query orders` 查看全账户挂单。所有客户端共用同一份挂单列表。对账成功后，Velo 用交易所快照更新本地账户数据，保留快照请求期间到达的更新。风控按交易所净持仓及非只减仓挂单的剩余金额计算敞口。刚发生的交易可能有同步延迟。

`query balance`、`query positions`、`query order <订单号>`、`query history` 和 `query fills` 在实盘连接下直接查询交易所。订单历史和成交记录受交易所返回范围限制。`query pending` 只显示 Velo 尚未确认的提交。账户同步不会重发订单或改变策略归属。

要核对本进程收到的订单事件，可用 `query ledger order <订单号>`、`query ledger history` 或 `query ledger fills`。交易所与本地账本可能在不同时间看到成交。若交易所已报终态，本地仍有同一委托的待确认意图且无法核实成交，查询会保留交易所记录并显示 `Submitted` 和 `execution_unverified`。此时已确认成交量为零，实际成交量仍待核实。只减仓 IOC 的原始委托量无法确认时，结果会标记 `original_quantity_unknown`，不能据此认定已全部成交。

核对其他客户端提交的只减仓 IOC 时，即使订单显示已撤且成交为零，Velo 也会核对同一订单时段的历史和逐笔成交。若整个账户的最近成交达到 2,000 条，Velo 会按订单时段补查成交并去重。订单和各笔成交中提供的非空客户订单号（CLOID）必须一致。十六进制 CLOID 不区分大小写，只有已核实本地绑定时才接受对应的本地订单号。缺失的 CLOID 不用于认领订单。普通限价 IOC 的每笔买入成交价不得高于限价，每笔卖出成交价不得低于限价。触发价不作为成交限价。证据缺失或冲突时，订单和历史查询会报错。`query fills` 仍按交易所的逐笔成交返回，保留未绑定成交的原始身份和价格。这些查询不会将外部成交写入本地账本。按时间查询成交时，如果同一毫秒占满交易所的一页（2,000 条），时间游标无法安全推进，查询会明确报错。

订单和历史查询都按账户、合约、订单号及交易所记录的有效时段核对证据。核实只减仓 IOC 的成交时，单查会在当前查询超时内补读一次历史，只取对应合约和订单号。多次通报同一终态时，展示时间可以更新，允许成交的末刻仍取第一次终态，恰在该毫秒的成交有效。终态的身份、累计量或限价相互矛盾时查询会报错。明确生效的改价按更新时刻分段核对，先后不明的同毫秒成交必须同时满足两侧限价。只有终态价格不同而无生效更新记录时，无法确认改价。若交易所只返回一份一致的限价记录，查询仅能按该记录核验，无法发现交易所未提供的历史改价。

同号订单在先前订单结束后重新接受时，两段分别核算。只有本地账户、合约、方向和双向编号索引一致，且交易所记录在对应时段提供匹配的客户订单号，才会显示本地别名。重启恢复优先使用对账接受事件中的交易所时间。逐笔查询仅在可能需要核对本地别名时补读一次历史，仍按成交记录展示交易所价格、数量和时间。无法关联的成交保留原始身份，同一成交出现无法证明等价的不同身份时查询报错。

成交补查会核对最近窗口与分页交界处的重叠记录。重复成交只有在经济字段一致且非空身份一致或有可信双向绑定时才计一次。历史接口只覆盖交易所返回的记录，不能据此还原窗口外的订单或变更。

新版 CLI 在请求中声明支持分帧。历史和成交响应超过 64 KiB 时，新版 velod 会在同一条 IPC 连接上按字节分帧，CLI 收齐后才显示结果。单次响应最多 16 MiB，中断或超限会报错。旧 CLI 未声明支持时仍使用单帧，超过 64 KiB 会收到 `response_too_large` 和升级提示。旧版单帧 velod 仍按原有上限处理请求。

账户快照缺失、挂单无法识别或无法估值时，Velo 会限制开仓并重试。数据库恢复和紧急清仓后的人工复核仍保留严格限制。

主网委托会动用真实资金。先停止运行的策略和撤销仍在运行的算法单，再用 `disconnect` 切回只读。退出会话或停掉本地服务后，交易所已有的委托和持仓需要另行处理。
