# 07 · 引擎动态链接与 Hyperliquid 测试网接入

**前置：06。** 沿用 01 的 Rust 原生动态链接。在同一条命令、风控和账本路径下接入 Hyperliquid，先验证候选发布物可以替换引擎库，再证明测试网委托可按原单号从重启中恢复。仅连接已有授权的测试网账户，主网交易、充值转账与真实收费另有发布条件。依赖项见[实施总表](README.md)、[交易适配契约](../design/execution.md)和[引擎及凭据边界](../velo_v2_0.md)第六章。

## 公开行情模拟

`velod --environment testnet` 使用 NautilusTrader 0.69.0 的 Hyperliquid 适配器，通过测试网公开 HTTP API 获取 BTC 永续合约规格，再通过官方 WebSocket 订阅该合约的最优买卖报价。`process_ready` 表示本地命令端点已就绪，`market_data_ready` 表示已收到可用报价。连接失败时服务输出 `market_data_unavailable` 并重试。WebSocket 适配器处理重连与重订阅，服务会丢弃已失效的报价并等待下一笔更新。测试网仅在最优报价变化时推送，报价收到后保留 30 秒。[测试网 WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket) · [BBO 订阅规则](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions)

在同一环境的 CLI 中运行 `query quote`，可在行情表中查看品种、买卖报价及数量和纳秒级行情时间戳。`buy 500$` 和 `sell 0.01` 显示市价估算表，采用买入卖一价或卖出买一价估算数量和名义金额。`velod` 将报价和估算分别记录为 JSON 的 `result.quote` 和 `result.market_estimate`。行情缺失时，这些命令返回 `market_data_unavailable`。市价估算在本地完成，也无需账户凭据。[启动命令及示例](../../README.md#hyperliquid-测试网行情模拟)

## 测试网委托与查询

在仓库根目录的本地 `.env` 中填写已获授权的测试网 API 钱包私钥 `HYPERLIQUID_TESTNET_PK` 和实际交易账户的公开地址 `HYPERLIQUID_ACCOUNT_ADDRESS`。从该目录通过 `velod --environment testnet --execute` 开启测试网委托。服务每次启动都会读取当前目录的 `.env`，已设置的同名进程环境变量优先。CLI 用 `--environment testnet` 连接服务。普通 `testnet` 和 `paper` 启动方式执行模拟。[启动步骤](../../README.md#hyperliquid-测试网下单) · [Hyperliquid API 钱包](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

委托和撤单由 NautilusTrader 适配器签名后经已连接的 WebSocket 发送至官方测试网。报价走 WebSocket，账户查询通过同一适配器的 HTTP `/info` 读取快照。CLI 显示 `ok (testnet)` 和结果表，覆盖订单与撤单回执、订单、成交、仓位、余额和保证金查询。查询没有记录时，CLI 会显示提示。`velod` 输出完整 JSON，成交以回执及查单状态为准。[官方 WebSocket 请求](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/post-requests) · [官方订单查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid)

执行模式启动时，账户认证和 BTC 合约规格加载各有 12 秒超时，下单 WebSocket 握手超时为 17 秒。`testnet_execution_ready` 表示执行通道和本地交易记录已就绪。市价单和平仓还需要可用报价，以 `market_data_ready` 确认行情已开始接收。

| 动作 | 命令示例和行为 |
| --- | --- |
| 市价买卖 | `buy 500$`、`sell 0.01`、`market buy 0.01`。适配器使用最新买卖报价生成带价格边界的 IOC 委托 |
| 限价买卖 | `limit buy 0.01 at 40000`、`limit sell 500$ at 50000`。数值限价使用 GTC |
| 止损 | `stop sell 0.01 at 40000 reduce`。使用显式 BTC 数量和数值触发价，触发后执行市价止损 |
| 平仓 | `close` 或 `close 0.001`。从 BTC 仓位决定买卖方向，提交只减仓 IOC 市价单 |
| 行情与账户 | `query quote`、`query orders`、`query positions`、`query balance`。挂单和仓位查询限于 BTC 永续 |
| 单笔订单 | `query order <OID>` 或 `query order <0xCLOID>`。支持查询已结束的委托 |
| 单笔撤单 | `cancel <OID>` 或 `cancel <0xCLOID>`。只针对 BTC 永续委托，场所确认撤单后显示 `CANCELED` |
| 成交明细 | `query fills`。从近期成交中筛选 BTC 永续，按时间从新到旧列出最多 50 笔。价格、数量和手续费保留上游类型的精度，空结果显示 `No fills` |

支持的买卖命令可加 `reduce`。拆单、条件、`risk`、随单止损、`--edge`、百分比和符号表达式在执行模式返回诊断。独立止损单需要显式数量。下单结果不确定时，用回执中的 CLOID 执行 `query order <0xCLOID>` 核对原委托。撤单被拒或结果未知时，按原 OID 或 CLOID 查单确认实际状态。

在获授权的测试账户中提交预算内的 BTC 永续限价单，从 `query orders` 取得该单的 OID。输入 `cancel <OID>` 后执行 `query order <OID>` 核对终态，再用 `query fills` 检查成交明细。若撤单前已有成交，按成交记录核对数量和手续费。[官方撤单接口](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#cancel-order-s) · [官方成交查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#retrieve-a-users-fills)

委托校验并写入本地交易记录后，通过已连接的 WebSocket 提交。服务的 JSON 由独立线程写入终端。输出持续阻塞且队列已满时，服务丢弃超出队列容量的终端日志，恢复后以 `output_dropped` 报告次数。CLI 仍根据交易所回执显示结果。

### 平仓

`close` 先查询当前 BTC 永续仓位，再使用有效报价提交只减仓 IOC 市价单。省略数量时按当前仓位数量提交。指定数量时须符合最小数量步长，且至多等于当前仓位。通过回执和 `query positions` 核对实际成交以及剩余仓位。

### 恢复未决委托

执行模式在启动目录打开 Git 忽略的 `.velo-testnet.sqlite3`，按账户隔离记录。下单发送前先记录原 CLOID，之后保存下单回执及对账结果。服务启动、下单 WebSocket 重连或撤单后，通过 HTTP 按原 CLOID 对账未决委托并补查近期成交。查询到新状态时，服务输出 `order_recovered`。回执超时且暂时查不到时，保留未决记录以便继续查询，自动恢复始终使用原单号查单。

## 构建与接线

1. **复验候选发布物的动态依赖。** 在 `crates/engine-dylib/` 沿用 01 锁定的 NautilusTrader 版本。记录 `rustc -Vv`、目标三元组、`Cargo.lock`、启用特性（包含 `high-precision`）、构建配置与链接参数。检查候选 `velod` 的动态依赖，确认操作系统实际装载 `engine-dylib`。按拟交付的源码和构建说明独立重建一份兼容库，在库内部加入诊断可见的变更。停机替换后，用原候选 `velod` 启动并观察该变更，再跑同一纸面用例。保留替换前后的库哈希和同一 `velod` 的哈希。[Rust 链接规则](https://doc.rust-lang.org/reference/linkage.html) · [LGPL v3 第 4 条](https://github.com/nautechsystems/nautilus_trader/blob/v2.0.0rc10/LICENSE)
2. **接入上游 Hyperliquid 适配器。** 在 `engine-dylib` 内装配 NautilusTrader `LiveNode`，注册 Hyperliquid 数据与执行客户端，接通 M2 端口。`instrument_metadata` 和公开订阅驱动 04。按客户单号查单、查询在场委托、成交流水及仓位余额驱动 06。解析测试网端点并绑定网络标识，生产配置和签名域不能混用。客户单号保存 16 字节与场所编码。账户查询使用获授权的账户地址，签名使用专属 Agent。配置中仅持有系统凭据库引用，从注册表发现的权限和环境与会话一起复核。[上游适配器说明](https://nautilustrader.io/docs/latest/integrations/hyperliquid/) · [官方网络地址](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api) · [按客户单号查单](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid)
3. 每个签名方共享一个持久化的 nonce 高水位分配器，挂接 05 的发送尝试事务。实际签名配置使用正式客户单号生成器。将确定拒单、限频、已受理、结果未知映射为不同事件。时钟异常、权限撤销、未知回执沿 06 的恢复流程对账。测试网请求在固定版本的序列化测试中验证 builder 字段省略；主网模式归属开关只构造离线载荷，不触发签名或发送。[API 钱包与 nonce](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets) · [上游 Builder 归属](https://nautilustrader.io/docs/latest/integrations/hyperliquid/#builder-code-attribution)
4. 录制并脱敏真实协议的最小样本，包括合约规则、L2 双边快照、活动及撤销状态、查无单号、乱序和重复成交、手续费、拒绝、未知枚举。独立测试真实载荷解析及引擎与 Velo 领域类型之间的转换。错误码和字段路径可见。日志、崩溃报告、样本和命令行均排除私钥及可重放签名。

## 两条验收路径

在 `apps/velod/tests/step_07.rs` 创建离线用例，并把在线测试标记为 `#[ignore]`。下列命令为实现后的验收入口；CI 默认执行前两条。在线测试发现账户未配置、不可到达或限额不足时，应明确记录待验的具体步骤。

```sh
cargo build --locked --release -p engine-dylib -p velod
cargo test --locked --release -p velod --test step_07
cargo test --locked --release -p velod --test step_07 testnet_order_lifecycle -- --ignored --exact
cargo test --locked --release -p velod --test step_07 testnet_reduce_only -- --ignored --exact
```

| 路径 | 操作与通过条件 |
| --- | --- |
| 离线动态加载与替换 | 原候选 `velod` 装载独立重建的兼容库，启动诊断可见修改标记，纸面委托与查询结果符合预期。库缺失或出现可检测的链接不兼容时，服务未就绪，记录可见的操作系统加载错误或启动诊断，包括发生在应用入口之前的失败 |
| 离线领域转换与权限 | 最小正单位、负费用及整数系数超过 JS 安全整数但仍在模型范围内的值，用 NautilusTrader 类型精确回读。模型范围外的数值明确拒绝。测试网端点与其他环境凭据组合在发送前被拒 |
| 离线异步语义 | 重放场所已受理但丢回执、成交先于委托确认、同一成交经流和查询重复到达、查询暂未找到。复用 06 的断言验证原单号、风险预占、计费与暂停条件 |
| 在线前置 | 操作者预先选择独立测试账户，设测试名义额上限与超时，核对授权和模拟资产。须取得新鲜合约规则、盘口及期初仓位/挂单，隔离并记录本次生成的请求 ID |
| 在线委托、重启、撤单 | 按当前最小约束选取预算内的限价和数量，用 post-only 下单；确认场所已收并按原客户单号查回，重启服务，再对该单撤余和验证终态。等待期间可能成交，应照实补记成交、费用和仓位；在预算内核对可用的只减仓路径，记录最终在场单和敞口 |
| 独立在线只减仓 | 在专用测试账户中，核对可处置的实际单向仓位。初始为空时，使用操作者为此用例指定的测试名义额、价格边界和超时建立一笔可验证的仓位。按真实可减量、最小下单约束提交独立客户单号的 `reduce-only` 限价单，核对场所标志、成交、费用和净仓变化；从开仓到平仓的每一步都走 05/06。完成条件为场所证明仓位按预期减少且未反向，无未决挂单，最后余额和仓位一致。未得测试额度或缺少成交则记为未验证，保持对应能力关闭 |

**随单保护单独验能力。** 在纸面适配器验证保护数量随开仓部分成交变化、断线后恢复和 `risk` 的计算；测试网适配器还需用锁定版本证明场所支持原生随单保护、触发语义、保护覆盖量和撤余后的终态。只有具备该能力的适配器才登记单独的在线测试 `testnet_attached_protection`，显式运行 `cargo test --locked --release -p velod --test step_07 testnet_attached_protection -- --ignored --exact`，并核对实际执行用例数及场所回报。普通挂撤或只减仓通过不能开启这项能力。若场所不支持或暂时无法验证，限价交易仍可按其证据交付，带原生止损的风险意图返回明确的能力缺失。

在线请求如果已发送但终态未知，保留原请求号、单号和未决清单，先查单并恢复。测试网未出现部分成交时，把现场观察与离线乱序样本的通过结果分别列出。若运行以全成或拒单告终，记录该路径并将尚未观察到的撤单回路列为待验；仅在上次已核清时用新的独立用例补测。若产生仓位，只在操作者已授权的测试账户限额内处理剩余测试仓位。

使用 CLI 显式选择测试网 profile、绑定系统凭据引用、查询会话与场所能力，分别通过实际终端发单、查单、撤单并检查重启后仓位与余额。主钱包如需签署 Agent 授权，由用户通过已有的钱包完成；Velo 只接收交易凭据的受控引用、签名地址与授权状态。交接锁定版本、真实端点、终端运行记录、最后对账结果和未覆盖能力。若缺少可用测试账户，可并行做已就绪的 08、09；测试网必测项列为待验证，补齐证据后进入 10 的完整 CLI 验收。
