> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# 交易执行、账户账本与对账

Velo 直接基于 NautilusTrader `0.69.0`（`high-precision`）的 `LiveNode`、`BacktestEngine`、`RiskEngine`、`ExecutionEngine`、`Cache` 与 `Portfolio` 构建统一执行链路，使实盘（Hyperliquid 测试网/主网）、在线 `paper`（真实公开行情 + `SimulatedExchange`）与历史 `backtest`/`replay` 共用同一套 `OrderPlanner`、`RiskAdmissionGate`、`VeloManualDesk` 与 `VeloStrategyBridge`。部署位置和其他模块见[模块总览](README.md)，风控和授权原则见[总体设计](../velo_v2_0.md)。

## 模块接口

账户作用域 `scope = (environment, venue, account)`。在 `velod` 中：
- **实时与纸面路径（`live_host.rs`）**：运行在单线程 `tokio::task::LocalSet` 上（`NodeRunMode::Hosted`），所有手动 CLI 命令经永久挂载的 `VeloManualDesk`（`VELO-MANUAL-001`）提交，TS 策略通过 `Controller` 动态热插拔挂载 `VeloStrategyBridge`，两者共用同一条 Nautilus `RiskEngine` → `ExecutionEngine` → `Cache` / `Portfolio` 流水线。
- **零场所耦合边界（`crates/velo-venues`）**：核心运行层通过 `VenueRegistry`、`VenuePlugin`、`VenueExtension` 与 `CredentialsStore` 访问交易所。所有 Hyperliquid 生产钩子集中于 `vendor/nautilus-hyperliquid/src/velo.rs`（共享 WS `ActionWriter` 默认 24 槽、可调 `1..=100`；四道 `OrderGate`：`connection`/`recovery`/`opening`/`market`；`IntentPersistenceFence` 异步落盘栅栏；买单签名限价上限 `PARAMS_ORDER_LIMIT_PRICE_CAP`；全仓 `PositionTpsl` 与原生 `TrailingStop`）。[NautilusTrader 执行架构](https://nautilustrader.io/docs/latest/concepts/execution/)

| 模块 | 实际代码落点与拥有的数据 | 输入、输出及调用方 |
| --- | --- | --- |
| M2 交易所适配与签名 | `crates/velo-venues` + `vendor/nautilus-hyperliquid/src/velo.rs`：凭据分区（`Venue × VenueEnvironment × AccountProfile`）、共享 WS `ActionWriter`、`OrderGate`、扩展操作与全清算所（含 HIP-3）快照 | 注册 Nautilus `DataClient`/`ExecutionClient`；接收标准 `SubmitOrder`/`SubmitOrderList`/`CancelOrder`/`ModifyOrder` 与 `VenueExtension` 扩展操作（杠杆、逐仓保证金、原生 TWAP、资金费与全仓保护查询），区分明确拒单与结果未知 |
| M4 风控与订单执行 | `apps/velod/src/{order_planner,risk_gate,manual_desk}.rs`：`OrderPlanner`、`RiskAdmissionGate`、`VeloManualDesk`、`ManualDeskWaiters` | 将 DSL `CompiledCommand` 与 TS `StrategyBatchOrder` 规划为 `OrderAny` / `SubmitOrderList`（`scale` 至多 20 档、`batch` 至多 50 腿）；校验 `max_order_notional`、`max_market_exposure`、`halt`/`resume`（同步切换 `opening_gate` 与 `RiskEngine::TradingState::Reducing/Active`）与按订单腿计数的提交/改单速率限额 |
| M5 意图持久化与对账 | `apps/velod/src/{intent_db,live_host,risk_gate}.rs`：`VeloIntentDatabase`（实现 `CacheDatabaseAdapter`）、后台 FIFO 批量写入线程与 `PASSIVE` WAL checkpointer、启动/重连对账协调 | 维护 `.velo-testnet.sqlite3` / `.velo-mainnet.sqlite3` 中按 `account_id` 分区的 3 张极简 WAL 表（`order_intents`、`account_risk_settings`、`native_order_attempts`）；热路径状态更新零写盘，通过 `IntentPersistenceFence` / `PersistenceBarrier` 保证预提交意图先落盘再发 WS 帧 |

M2 通过 `CredentialsStore` 隔离 `.env`（测试网）与 `.env.mainnet`（主网）凭据，查询使用获授权账户地址，签名使用专用 API 钱包。客户单号由 `ClientOrderId` 经统一函数 `velo_venues::derive_cloid_hex` 确定性派生 128 位十六进制 `cloid`，保证重启恢复与线上线缆格式 100% 一致。纸面环境通过 `LiveNodeBuilder::add_simulated_exec_client` 挂载 `VeloPaperExecClientFactory`（内置 Nautilus `SimulatedExchange` + `BacktestExecutionClient`），无需签名凭据。[Hyperliquid 账户查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid) · [API 钱包及 nonce](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

## 预提交意图持久化与异步栅栏（生产不变量）

为兼顾高频低延迟与崩溃安全，当前执行链路采用**异步落盘 + 故障封闭栅栏（fail-closed）**机制：

1. **热路径零阻塞**：`VeloIntentDatabase` 实现 Nautilus `CacheDatabaseAdapter`，仅 `add_order`（预提交意图入库）、`delete_order`（终态清理）及启动时的 `load_orders` 触及 SQLite `order_intents`；所有热路径状态刷新（`update_order`、账户、仓位、报价、成交、K 线、盘口快照）均为纯内存 No-op。
2. **后台 FIFO 批量写入与独立 Checkpoint**：所有写命令发往专用后台写入线程（内置 `rusqlite = "=0.44.0"` / SQLite `3.55.0`，修复 WAL 重置缺陷），按 FIFO 严格保序每批最多合并 64 条操作，`AddOrderList`（`NormalTpsl` 随单括号与批量 `SubmitOrderList`）作为不可分割消息原子入队提交；关闭自动 checkpoint（`PRAGMA wal_autocheckpoint = 0`），由独立后台线程按周期（250 ms 或累计 256 次提交）执行非阻塞 `PRAGMA wal_checkpoint(PASSIVE)`。
3. **异步持久化栅栏（`IntentPersistenceFence` / `PersistenceBarrier`）**：订单在 `LocalSet` 入队落盘时分配单调 `seq` 并绑定 `ClientOrderId`，多线程 Tokio 执行器在签发 EIP-712 的同时等待对应 `PersistenceBarrier::wait()`，使 SQLite WAL commit 与密码学签名重叠执行。栅栏严格遵循故障封闭原则：
   - 任何缺失或被淘汰的 `ClientOrderId` 映射均返回 `MissingIdentity` 并拒绝发单，绝不借用其他订单的已提交水位；
   - 瞬时 SQLite 写入失败按精确 `start_seq..=end_seq` 区间隔离，只拒绝受影响订单/批次，不污染后续已恢复订单（包括 `reduce-only` 平仓单）；
   - 验证通过的 `PersistenceBarrier` 锁存不可淘汰的 `verified = true` 证明，防止括号单/重试路径重复校验误拒。
4. **风险预算与买单签名上限**：`RiskAdmissionGate` 对市价单、止损市价单与止盈市价单在规划阶段注入 `PARAMS_ORDER_LIMIT_PRICE_CAP`，确保即使签名前盘口剧烈跳动，最终发出的买单签名限价也不会突破风控批准的名义敞口上限。提交速率按**订单腿数**统一计数（单笔、`close`、`close all` 逐仓平仓、原生 `twap` 均计 1 腿，`SubmitOrderList` 批量单按 N 腿计入），避免批下单绕过 `RiskEngine` 速率限制。

## 一笔委托的事务与状态边界

1. **受理与风控预占。** 订单经 `OrderPlanner` 规范化后由 `RiskAdmissionGate` 校验：检查 `halt` 暂停状态、单笔名义限额（同步推入 Nautilus `RiskEngine` 兜底）、市场总敞口（`Cache 已观测仓位与挂单 + 活跃原生 TWAP / 未知 TWAP / 启动仓位滞后预留 + 在途/回测缓冲预占 + 本次拟提交 <= max_market_exposure`）以及按腿数计数的提交速率上限。
2. **先入队落盘再经门控发送。** 意图进入 `VeloIntentDatabase` 分配 `seq`，经 `Nautilus` 执行链到达 `HyperliquidExecutionClient`。发送前依次通过四道 `OrderGate`（`connection`、`recovery`、开仓所需的 `opening` 及策略依赖的 `market`）并等待 `PersistenceBarrier` 确认 WAL 提交成功，再通过共享 WS `ActionWriter` 发出签名动作；网络 I/O 全程在事务外执行。
3. **回报与状态更新。** 私有流、同步回执与对账结果进入 `LiveNode` 事件循环，更新 Nautilus `Cache` / `Portfolio` 并按 `StrategyId` 路由给 `VeloManualDesk`（唤醒 `ManualDeskWaiters`）或对应 `VeloStrategyBridge`（无界通道投递 `StrategyExecutionEvent`）。终态后由 `delete_order` 清理 `order_intents` 并释放对应敞口预占。
4. **查回结果与未知处置。** 丢回执或传输超时返回 `order_outcome_unknown` 并保留原 `cloid` 与风险预占；重启和重连后按 `cloid` 主动查询场所状态并补查成交，绝不盲目重发第二笔委托。

## 原生 TWAP 严格保守对账与 `resolve twap`

Hyperliquid 原生 TWAP 在线缆上不携带 `cloid`，且撤单 ACK 不含已成交量。为杜绝重启或丢回执后的敞口低估，`RiskAdmissionGate` 与 `LiveNodeHost` 实施严格保守状态机：

- **活跃与撤单中**：已确认的开仓原生 TWAP 处于 `Running` 或 `CancelRequested` 期间，始终按全额 `reserved_qty × 实时参考价` 占用市场敞口；撤单 ACK 绝不提前释放预占。
- **终态与因果仓位同步（`TerminalAwaitingPositionSync`）**：仅当权威 `twapHistory` 确认终态（`Finished`/`Terminated`/`Error`）且 `executed_qty > 0` 时，保持 `executed_qty × 实时参考价` 预留，直到在终态之后发起的一次权威全清算所仓位快照（`VenueExtension::query_all_position_snapshots`，覆盖默认永续与全部 HIP-3 dex 清算所，失败清算所绝不误判为空仓）证实本地 `Cache` 仓位已追平，并通过单调 `(target, state_version)` 防止旧快照误释新状态。启动阶段若发现权威仓位领先本地 `Cache`，同样登记 `StartupPositionLag` 直到后续静默快照追平。
- **未知 TWAP 故障封闭（`UnknownNativeTwap`）**：提交返回 `OutcomeUnknown` 或重启载入未确认的 `native_order_attempts` 行时，服务保守锁定未知敞口，**严禁启发式自动认领或篡改 SQLite**；操作者对照 `query twap` 人工核对后，通过 `resolve twap <attempt-seq> <venue-twap-id>` 显式绑定真实 TWAP ID，或通过 `resolve twap <attempt-seq> none` 确认场所未受理后核销预留。

## 状态与持久化键

当前落盘表结构（`apps/velod/src/intent_db.rs`，按 `account_id` 分区）：

| SQLite WAL 表 | 关键键与字段 | 恢复与风控用途 |
| --- | --- | --- |
| `order_intents` | `(account_id, client_order_id)` + `cloid`、`instrument_id`、`side`、`qty`、`price`、`order_type`、`reduce_only`、`order_json` | 预提交意图持久化；启动/重连按 `cloid` 查询场所并恢复在途挂单与敞口预占；终态由 `delete_order` 清理 |
| `account_risk_settings` | `account_id` + `paused`、`max_order_notional`、`max_market_exposure` | 跨重启保持 `halt`/`resume` 暂停状态与单笔/品种名义限额 |
| `native_order_attempts` | `sequence` + `account_id`、`instrument_id`、`intent`、`venue_order_id`、`rejection`、`created_at_ms` | 追踪原生 TWAP 等扩展动作提交尝试与未确认记录，支撑 `query pending` 与 `resolve twap` |

> 注：下表保留目标全功能账本模型（阶段 03/05/06/16 规划中的完整 `commands`/`venue_facts`/`ledger_entries`/`account_changes` 修订投影与 `owner_epoch` 交接演进），供后续云端与桌面多客户端订阅扩展对齐。

| 规划扩展数据 | 主键或唯一键 | 演进用途 |
| --- | --- | --- |
| `commands`、`send_attempts`、`risk_holds` | `scope + request_id`、`scope + operation_id + attempt_no`、`scope + hold_id` | 跨客户端完整幂等重放、多代次 `owner_epoch` 控制与父子算法预算分配 |
| `venue_facts`、`ledger_entries`、`account_changes` | `scope + fact_kind + source_key`、`fact_id + entry_no`、`scope + account_revision` | 全量分录账本、增量游标订阅与多窗口修订同步（M8/M10） |

Hyperliquid 成交回报中的 `fee` 已包含 `builderFee`。按 `feeToken` 记一笔 `-fee` 余额变化，界面可展示其中的 builder 分项。用两条录制格式的测试样例验证：总费 0.30 USDC、其中 builder 费 0.10 时扣 0.30 USDC，负费率返还 `fee=-0.02` 时增加 0.02 USDC。[Hyperliquid 成交回报字段](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions#data-type-definitions)

**永续仓位与抵押余额分别核算。** M5 根据 NautilusTrader 的 `Position` 和 `Portfolio` 投影仓位方向、数量、开仓均价及损益。标记价变化重估未实现盈亏与权益视图。抵押余额按已核实的已实现损益、手续费、资金费和外部流水更新，并按场所字段定义核对保证金、可用余额及权益，避免重复入账。[NautilusTrader 仓位模型](https://nautilustrader.io/docs/latest/concepts/positions/) · [Hyperliquid 永续仓位与盈亏口径](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/entry-price-and-pnl)

沿用总览夹具，若随后以 51,000 卖出余下的 0.004 BTC，合约乘数为 1、结算单位为 USDC，平仓毛收益为 `(51,000 − 50,000) × 0.004 = 4 USDC`，最终仓位为零。若开、平仓费用均为 0.10 USDC，期间无其他流水，抵押余额净增 3.80 USDC。适配器归一化前先区分场所回报的损益字段是否已经包含费用。

## 恢复、熔断与验收

M5 启动即进入“恢复中”。先缓冲私有事件，再拉取带观察时间的快照及重叠历史页，按场所事实键去重。时间戳相同的多条记录均需覆盖。若分页停滞、历史被截断或缓冲区溢出，登记缺口并重新同步。核对逐单累计成交、分合约仓位和分资产余额，记录外部交易来源，避免将期初余额再作为新流水。只有当前风险和在途订单均已核清时才能放开增险。受控还原旧备份必须更换执行代次、锁存账户并使旧授权失效。

熔断分为“已锁存 → 撤单中 → 只减仓平仓中 → 核验中 → 已完成且锁存”。持久化锁存与撤销未派发许可在同一账户序列完成，已交给场所的请求列为在途。一旦失联、有剩余敞口或账户存在归属争议，返回待处理对象和原因；已恢复连接后从上一步继续。复位须独立授权。

| 故障注入 | 通过条件 |
| --- | --- |
| 同一账户剩余可增仓 0.05 BTC，两个独立 CLI 客户端各提交 0.03 BTC；桌面阶段从两窗口复测 | 仅一笔受理。重试成功请求沿用同一单号，预占保持 0.03 BTC |
| 收单后丢回执并重启；同笔 0.01 BTC 成交分别从私有流和查询返回 | 场所新增委托为零，成交与费用各记一次；对账后该订单、仓位及预占一致 |
| 卖单部分成交时熔断，撤单期间又有一笔成交 | 平仓按补回成交后的实际净仓取量。无活动或未决单且场所核验净仓为零时，才显示熔断完成 |
| 在发送前的事务制造磁盘满；恢复旧备份后重放原请求 | 事务失败期间签发新单次数为零，恢复后旧代次无法发单；用户能查看未决意图和缺口 |
