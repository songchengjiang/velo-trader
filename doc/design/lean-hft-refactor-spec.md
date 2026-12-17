> [!NOTE]
> **Archived Prior Design Document**: This specification has been superseded by the approved Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current authoritative specification.

# Velo Trader 精简与中高频化重构执行规格书（AI Hand-Off Spec）

> **本文档定位**：这是一份**可直接交给编码 AI 独立执行的零歧义工程规格书**。执行 AI 无需依赖任何额外对话上下文，只需严格遵守本文档的**架构红线、接口契约、逐 Phase 文件清单与验收命令**即可无偏差落地。
>
> **目标结果**：保持三二进制（`velo` CLI / `velod` 守护进程 / `velo-runner` V8 策略宿主与无头回测）+ NautilusTrader `=0.69.0` + Hyperliquid 核心骨架，将全仓生产代码从 **~83,000 LOC 压缩至 ~24,000–26,000 LOC（-70%）**，同时完成 **TS/V8 策略热路径、Hyperliquid 执行通道、O(1) 风控、Backtest 真实仿真与 Replay 实盘同构训练** 的全面升级。

---

## 0. 执行 AI 必须严格遵守的 10 条红线（Anti-Drift Guardrails）

1. **禁止回流防御编程**：严禁重新引入 SQLite、`rusqlite`、`IntentPersistenceFence`、`AccountMirror`、外部客户端 IOC 事后取证、多 DEX 临时短命 WS、策略热交接（`handover`）、本地 Smart Orders（`Chase/Swarm/LocalTwap`）或表达式编译器 DSL。
2. **禁止妥协 Replay 训练能力**：`Replay` 的定位是**与实盘操作 100% 一致的交易训练场**——必须保留回放运行/暂停时的手工下单/改撤/平仓/风控/Nuke 与随时启停策略，严禁把 Replay 退化成纯只读播放器。
3. **专注打磨 TS/V8，不新增 Rust 原生策略 Trait**：所有实盘/回测/回放策略统一跑在 TS/V8 运行时，保证 100% 同构。
4. **保持既有 Crate 隔离红线**：
   - `apps/cli` 与 `apps/velod` **禁止**依赖 `velo-ts-runtime`、`deno_core` 或任何 V8 crate。
   - `apps/velo-runner` 与 `crates/replay` **禁止**依赖 `nautilus-live` 或 `nautilus-hyperliquid`（共用仿真配置与历史解码继续放在轻量的 `crates/velo-venues-core`）。
5. **热路径铁律**：
   - 单线程 `LocalSet` 上**禁止**任何同步阻塞磁盘 I/O（`std::fs` 大写/同步 channel `recv()`）或策略下单时的隐式 HTTP REST 回退。
   - 策略下单/改单报价**只读内存 `Cache`**，缺失或过期直接 fail-fast 返回错误。
   - 异步审计日志通道满时**只做原子丢弃计数，永不阻塞交易**。
6. **唯一内存真相源**：实盘账户/持仓/挂单状态只认常驻私有 WS 维护的 Nautilus `Cache` + `Portfolio`，禁止在其外再造镜像状态机。
7. **禁止留僵尸代码**：删除功能时必须同步清理其协议字段、CLI 参数、TS SDK 类型、`Cargo.toml` 依赖与对应测试文件；禁止用 `#[allow(dead_code)]` 敷衍残留代码。
8. **每 Phase 独立闭环**：严格按 **Phase 0 → Phase 5** 顺序执行；每个 Phase 完成后必须跑通该 Phase 指定的 `cargo` 构建、Clippy 与测试命令并单独提交一个干净的 git commit，才能进入下一个 Phase。
9. **不得修改 `Cargo.toml` 中锁定的 Nautilus 版本**：保持 `nautilus-* = "=0.69.0"` 与 `[patch.crates-io] nautilus-hyperliquid = { path = "vendor/nautilus-hyperliquid" }`。
10. **分支起手动作**：从 `main` 切出工作分支 `git checkout -b refactor/lean-hft-engine`，按 Phase 0 → Phase 5 依次提交；严禁在任何阶段回流任何未合并的账户镜像补丁。

---

## 1. 目标 Workspace 拓扑与依赖变更

### Workspace 成员变更（根 `Cargo.toml`）
- **删除成员**：`crates/smart-orders`（整目录 `git rm -r`）。
- **删除依赖**：移除所有 `Cargo.toml` 中的 `rusqlite` 与 `smart-orders`。
- **保留成员（10 个）**：
  - `apps/cli`：极薄 CLI + REPL（`clap` 强类型命令、持久 IPC 连接、`bt opt` 透传至 `velo-runner opt`）。
  - `apps/velod`：零 V8 单线程 `LocalSet` 守护进程（`paper` / `ro` / `live` / `replay`，启动参数定模式）。
  - `apps/velo-runner`：全仓唯一链接 V8 的二进制，承担 3 个子命令：`strategy-host`（受控子进程）、`run`（无头单次回测）、`opt`（进程内共享数据多线程并行寻优）。
  - `crates/velo-command`：强类型 `Command`（`clap`）、极简 IPC 协议、`strategy_wire` v3 全二进制编解码、`data_dir`、`manifest`。
  - `crates/velo-storage`：~250 LOC，仅提供原子 `risk_config.json` 与非阻塞异步 `audit.jsonl`。
  - `crates/velo-engine-core`：O(1) `RiskGate`、核心 `OrderPlanner`、`VeloManualDesk`、`VeloStrategyBridge`（Conflated Mailbox）、`BacktestHost`（含 `FundingClock`）。
  - `crates/velo-venues-core`：~500 LOC，零网络依赖的 `SimulatedVenueConfig`（含费率/杠杆/FillModel/LatencyModel）与 `HyperliquidL2ParquetDecoder`。
  - `crates/velo-venues`：~900 LOC，直连 `HyperliquidAdapter` + `CredentialsStore`（删除 `VenueExtension` / `VenueRegistry` / `open_orders.rs`）。
  - `crates/velo-ts-runtime`：V8 + Oxc + 原生指标运行时（数值化行情视图、零 `Object.freeze`、零热路径 `JSON.stringify`）。
  - `crates/replay`：单遍流式 Parquet 解码、RowGroup 裁剪、L2 Diff、Catalog 管理。
  - `vendor/nautilus-hyperliquid`（patch 成员）：修复重连死锁、双队列 `ActionWriter`、`BatchModify`、`scheduleCancel`、`expiresAfter`、移除 `IntentPersistenceFence` 与临时 WS。

---

## 2. 核心模块零歧义接口契约（执行 AI 必须严格按此实现）

### 2.1 存储契约（`crates/velo-storage` — 目标 ≤ 300 LOC）

删除整个 `crates/velo-storage/src/intent_db/` 目录，替换为两个极简模块：

1. **`crates/velo-storage/src/risk_config.rs`**（路径：`<velo_data_dir>/config/risk-<env>.json`）
   ```rust
   #[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
   pub struct PersistedRiskConfig {
       pub paused: bool,
       pub max_order_notional: Option<Decimal>,
       pub max_market_exposure: Option<Decimal>,
       pub max_account_exposure: Option<Decimal>,
       pub max_adverse_price_bps: Option<u32>,    // 默认 500
       pub max_spread_bps: Option<u32>,           // 默认 200
       pub max_daily_loss: Option<Decimal>,       // 新增：日内最大亏损熔断（USDC，正数）
       pub max_drawdown_pct: Option<Decimal>,     // 新增：峰值回撤熔断百分比（0..100）
       pub max_open_orders: Option<usize>,        // 新增：最大挂单数
       pub max_order_submit_rate: Option<String>, // 如 "200/00:00:01"
       pub max_cancel_rate: Option<String>,       // 新增：撤单速率保护
       pub per_strategy: BTreeMap<String, StrategyRiskLimit>, // 新增：单策略独立限额
   }
   ```
   - 写入方式：写入同目录 `.tmp.<pid>.<seq>` → `file.sync_all()` → `fs::rename` 原子覆盖（冷路径操作，仅在 `risk set` / `halt` / `resume` 时经 `spawn_blocking` 调用）。

2. **`crates/velo-storage/src/audit_log.rs`**（路径：`<velo_data_dir>/logs/audit-<env>-YYYYMMDD.jsonl`）
   - 使用有界通道 `std::sync::mpsc::sync_channel::<AuditRecord>(8_192)` + 1 个后台普通 OS 线程批量写盘（`BufWriter`，每 64 条或 100ms `flush`）。
   - 热路径入口 `AuditLog::record(&self, rec: AuditRecord)` 必须用 **`try_send`**：通道满时立即返回并 `dropped_count.fetch_add(1, Ordering::Relaxed)`，**绝不阻塞、绝不返回错误阻断交易**。
   - 记录事件类型：`OrderSubmitted`、`OrderAccepted`、`OrderFilled`、`OrderCanceled`、`OrderRejected`、`RiskBreach`、`KillSwitch`。

---

### 2.2 命令解析与 IPC 契约（`crates/velo-command` + `apps/cli`）

1. **删除整个 `crates/velo-command/src/dsl*`**（`dsl.rs` 与 `dsl/{lex,expr,parser,help,tests}.rs`），新建 **`crates/velo-command/src/command.rs`**（~300 LOC）：
   - 使用 `clap::Parser` 定义单一 `Command` 枚举（同时作为 `Serialize + Deserialize` 结构体，直接跨 IPC 传输）。
   - 核心子命令清单（实盘、Paper、Replay **100% 共享**）：
     - `Use { symbol: Option<String>, #[arg(long)] clear: bool }`
     - `Limit { side: Side, amount: Amount, price: Decimal, #[arg(long, short='t')] tif: Option<Tif>, #[arg(long)] post_only: bool, #[arg(long)] reduce_only: bool, #[arg(long, short='s')] symbol: Option<String>, #[arg(long)] ttl_ms: Option<u64> }`
     - `Market { side: Side, amount: Amount, #[arg(long)] slippage_bps: Option<u32>, #[arg(long)] reduce_only: bool, #[arg(long, short='s')] symbol: Option<String>, #[arg(long)] ttl_ms: Option<u64> }`（支持别名 `buy` / `sell`）
     - `Stop { side: Side, amount: Option<Amount>, trigger: Decimal, #[arg(long)] limit: Option<Decimal>, #[arg(long)] reduce_only: bool, #[arg(long, short='s')] symbol: Option<String> }`
     - `Cancel { order_id: String, #[arg(long, short='s')] symbol: Option<String> }`
     - `CancelAll { #[arg(long, short='s')] symbol: Option<String> }`
     - `Amend { order_id: String, #[arg(long, short='p')] price: Option<Decimal>, #[arg(long, short='a')] amount: Option<Amount>, #[arg(long, short='s')] symbol: Option<String> }`
     - `Close { amount: Option<Amount>, #[arg(long, short='s')] symbol: Option<String>, #[arg(long)] all: bool }`
     - `Leverage { leverage: u32, #[arg(long)] mode: Option<MarginMode>, #[arg(long, short='s')] symbol: Option<String> }`
     - `Query { #[command(subcommand)] target: QueryTarget }`（`instruments`, `instrument`, `quote`, `book`, `balance`, `positions`, `orders`, `order <id>`, `fills`, `risk`, `status`）
     - `Strat { #[command(subcommand)] cmd: StratCmd }`（`list`, `start <name> [--symbol <SYM> | --bind <ROLE=SYM,...>] [--candle <TF>] [-p K=V...]`, `pause <id>`, `resume <id>`, `stop <id>`, `set <id> -p K=V...`, `status [id]`）
     - `Risk { #[command(subcommand)] cmd: RiskCmd }`（`status`, `set ...`, `clear`）
     - `Replay { #[command(subcommand)] cmd: ReplayCmd }`（`load <path> [--from <MS>] [--to <MS>] [--speed <X>] [--latency-ms <MS>]`, `start`, `pause`, `resume`, `speed <X>`, `seek <MS>`, `stop`, `status`）
     - `Halt` / `Resume` / `Nuke { #[arg(long)] force: bool }`
   - `Amount` 解析规则（`FromStr`，~20 LOC）：
     - 尾随 `$` → `Amount::QuoteUsd(Decimal)`（如 `500$`）
     - 尾随 `%` → `Amount::Percent(Decimal)`（如 `25%`，范围 `(0, 100]`）
     - 纯正小数 → `Amount::Base(Decimal)`（如 `0.01`）
   - **REPL 切词**：提供 `split_repl_args(line: &str) -> Result<Vec<String>, String>`（处理双引号/单引号/空白），直接传给 `Command::try_parse_from(std::iter::once("velo").chain(tokens))`。
2. **IPC 简化（`crates/velo-command/src/ipc.rs` + `protocol.rs`）**：
   - 协议版本升为 `FRAME_VERSION = (8, 0)`，单帧上限直接放宽至 **4 MiB**（彻底删除 `\0VR1` 16MiB 兼容分片、`can_fit_next_close_submission` 64KiB 迭代截断与旧版降级分支）。
   - `IpcRequest` 直接携带结构化 `Command`（不再传 `expression: String`），`velod` 侧**零词法/语法解析**。
   - CLI 交互会话维护**单条持久 `LocalConnection`**（断连时按需重连），取消“每敲一条命令新建 2 条 Socket 连接并额外发一次 `DaemonInfo`”的开销。
3. **启动模式固定化（删除运行时 `connect` / `disconnect`）**：
   - `velod` 与 `velo start` 仅通过启动参数定模式：
     - `--environment paper`（含 `--offline`）
     - `--environment testnet`（默认只读；加 `--live` 启动实盘交易）
     - `--environment mainnet`（默认只读；加 `--live` 启动实盘交易）
     - `--environment replay`
   - 删除 `Action::Connect`、`Action::Disconnect`、`LiveHotSwapController`、`draining_db_liveness` 与运行时重建 `LiveNode` 的全部状态机。

---

### 2.3 O(1) 增量风控契约（`crates/velo-engine-core/src/risk_gate.rs` — 目标 ≤ 800 LOC）

彻底重写 `RiskAdmissionGate` 为轻量单锁（或单线程 `RefCell` + 外部快照读）O(1) 风控引擎：

1. **数据结构**：
   ```rust
   pub struct ExposureLedger {
       // 由成交回报实时维护（或启动快照初始化）
       net_position_qty: HashMap<InstrumentId, Decimal>,
       // 每品种挂单中 + 在途未确认的非 reduce_only 名义敞口（按 client_order_id 精确增减，O(1) 维护总和）
       open_order_notional: HashMap<ClientOrderId, (InstrumentId, Option<StrategyId>, OrderSide, Price, Decimal)>,
       market_open_notional: HashMap<InstrumentId, Decimal>,
       strategy_open_notional: HashMap<StrategyId, Decimal>,
       total_open_notional: Decimal,
       open_orders_count: usize,
       // 回撤跟踪
       day_start_equity: Option<Decimal>,
       peak_equity: Option<Decimal>,
       current_equity: Option<Decimal>,
   }
   ```
   - **关键不变量**：每次 `admit()` **绝不遍历 `cache.orders_open()` 或 `cache.positions_open()`**！仅做 O(1) HashMap 查表 + 标量加减。
   - 在 `OrderFilled` / `OrderCanceled` / `OrderRejected` / `OrderDenied` / `OrderExpired` / `OrderUpdated` 回调中 O(1) 更新 `ExposureLedger`。
2. **8 道风控检查顺序（全部在微秒级内完成）**：
   1. 全局熔断（`paused == true` 时拒绝开仓，放行 `reduce_only` 与撤单）与单策略熔断（`strategy_halted.contains(&sid)`）。
   2. **日内亏损 & 峰值回撤自动熔断**：若 `day_start_equity - current_equity >= max_daily_loss` 或 `(peak_equity - current_equity) / peak_equity * 100 >= max_drawdown_pct`，自动将 `paused = true`、关闭 `opening_gate`、写 `AuditEvent::RiskBreach` 并拒绝开仓。
   3. **行情新鲜度 + 价格偏离 + 异常点差保护**（仅校验非 `reduce_only` 开仓；严格读传入的内存 `QuoteTick`，无报价或超预算直接拒绝）。
   4. **本地自成交防护（STP）**：检查同品种反方向挂单价格（`Buy px >= best_resting_sell_px` 或 `Sell px <= best_resting_buy_px`），按策略配置拒绝或标记需先撤对侧单。
   5. **单笔名义限额（`max_order_notional`）** 与 **最大挂单数（`max_open_orders`）**。
   6. **O(1) 单市场敞口、全账户敞口与单策略独立敞口校验**。
   7. **下单腿数速率限额**（`OrderSubmitRateLimiter`）与 **撤单速率限额**（`CancelRateLimiter`，独立统计不阻塞紧急 `Nuke`）。
   8. 原子写入 `open_order_notional` 预占。

---

### 2.4 无状态 Kill-Switch 契约（`apps/velod/src/nuke_manager.rs` — 目标 ≤ 280 LOC）

删除所有 SQLite `nuke_tasks` 持久化、跨重启恢复、6 阶段状态机与归属取证代码。新实现为纯粹的 `execute_kill_switch(ctx, scope, force_close)`：
1. 同步将 `RiskGate` 置 `paused = true` 并关闭 `opening_gate`（立即阻断任何新开仓）。
2. 并发冻结所有运行中策略（停止向策略派发新行情，拒收新开仓意图）。
3. 从 `Cache` + 交易所一次 `openOrders` 获取当前挂单，经**高优撤单通道**发 `BatchCancelOrders`（每批最多 100 笔，并发发送）。
4. 若 `force_close == true`：等待撤单确认（上限 3s）后，按 `Cache` / 交易所净持仓并发发送 `reduce_only` 市价保护单平仓，写 `AuditEvent::KillSwitch` 并返回简洁 `NukeReport`。
5. 仅当显式启用且交易所已确认 **`scheduleCancel` DMS** 时，进程崩溃后由 Hyperliquid 在到期时自动撤销账户全部挂单。默认关闭时，挂单可能继续成交。

---

### 2.5 Hyperliquid 执行底座契约（`vendor/nautilus-hyperliquid` + `crates/velo-venues`）

1. **修复 `recovery_gate` 永久死锁（`vendor/nautilus-hyperliquid/src/execution.rs:3995-4042`）**：
   - `NautilusWsMessage::Reconnected` 不再 inline `.await` `fetch_reconnect_reports`（避免阻塞 WS 读循环）。
   - 改为 `session_spawner.spawn` 一个带 `connection.generation` 检查的恢复任务：失败时按 `200ms → 400ms → 800ms → 1600ms → 3000ms` 指数退避重试，直到成功调用 `velo_gates.recovery.open(recovery_generation)` 或连接代次变化（新断连取消旧任务）。
2. **接入 `scheduleCancel`（Dead-Man's Switch）与 `expiresAfter`**：
   - `HyperliquidLiveOptions.scheduled_cancel_timeout_secs` 只区分两种模式。默认 `off`（`None`，CLI 省略或设置 `--dms-timeout-secs 0`）不请求定时撤单。`required`（`Some(seconds)`，至少 15 秒）要求交易所确认，未确认或过期时禁止开仓，不自动降级。两种模式都保留账户对账和其他风控。
   - `vendor/nautilus-hyperliquid/src/websocket/client.rs:877-896` 中 `post_action_command` 开放 `expires_after: Option<u64>`（从订单 `params["velo_expires_after_ms"]` 或全局默认订单 TTL 透传，毫秒 Unix 时间戳）。
3. **移除 `IntentPersistenceFence`**：
   - 删除 `vendor/nautilus-hyperliquid/src/velo.rs:590-780` 中的 `IntentPersistenceFence`、`IntentPersistenceWriter`、`PersistenceWatermark`，删除 `vendor/nautilus-hyperliquid/src/websocket/client.rs:926-950` 中的 `persistence_barriers` 等待循环。
   - **效果**：`sign_action_exec_request` 分配 Nonce 后立刻写 WS，彻底消除 SQLite 抖动导致的 Nonce 老化。
4. **双队列 `ActionWriter`（`vendor/nautilus-hyperliquid/src/websocket/action_writer.rs`）**：
   - 将单队列 `mpsc::Receiver<QueuedAction>` 拆为两条队列：
     - `priority_rx`（`Cancel` / `CancelByCloid` / `BatchCancel` / `reduce_only` 订单）
     - `normal_rx`（普通开仓 / 改单 / 杠杆）
   - 信号量拆分为：总槽位默认 **64**（上限 **96**，`VELO_WS_ACTION_INFLIGHT`），其中 **保留 16 个槽位仅供 `priority_rx` 使用**（`normal_rx` 最多占用 `total - 16`）。
   - `ActionWriter::run` 使用 `tokio::select! { biased; Some(a) = priority_rx.recv() => ..., Some(a) = normal_rx.recv() => ... }` 确保撤单永远零队头阻塞。
   - **删除每笔发送额外 `get_runtime().spawn` 的清理协程**（`action_writer.rs:225-235`）：改由连接断连时统一 `router.cancel_all_for_epoch(epoch)` 批量清理，消除每单 50% 的任务分配开销。
5. **实现 `BatchModify` 并释放 `ModifyChain`**：
   - 在 `HyperliquidExecutionClient` 实现 `batch_modify_orders`（复用 `vendor/nautilus-hyperliquid` 既有的 `HyperliquidExchangeAction::BatchModify` 签名与序列化）。
   - 移除 `crates/velo-engine-core/src/manual_desk.rs:151-170` 和 `crates/velo-engine-core/src/bridge.rs:422-441` 的单笔改单互斥拒绝，允许同一 `ClientOrderId` 连续提交流水线改单（由底层 `WsDispatchState::ModifyChain` 顺序关联）。
6. **精简 `crates/velo-venues` 为直连 `HyperliquidAdapter`（~900 LOC）**：
   - 删除 `registry.rs`、`extension.rs`、`plugin.rs`、`hyperliquid/open_orders.rs` 及 `velo.rs` 中的 `fetch_all_dexs_clearinghouse_state`。
   - 缓存静态元数据（`perpDexs`、`userAbstraction` 在启动时拉一次，仅在遇到未知币种时刷新）。
   - 取消 8s/20s/2s 周期性全 DEX 扫表；仅在启动与重连时做一次 `Cache` 对账，运行期完全信赖常驻私有 WS 推送（每 60s 可选做一次轻量 `clearinghouseState` 一致性健康检查，仅告警不破坏 `Cache`）。

---

### 2.6 TS/V8 策略热路径、`strategy_wire` v3 与 SDK 契约

1. **Conflated Mailbox（替代 `LIVE_MARKET_CHANNEL_CAPACITY = 4_096` FIFO 队列）**：
   - 在 `crates/velo-engine-core/src/bridge.rs` 中，每策略实例持有一个 `Arc<MarketMailbox>`：
     ```rust
     pub struct MarketMailbox {
         // 按 instrument_idx 覆盖最新 Quote / L2 快照（永远只保留最新一帧）
         latest_quotes: Mutex<Vec<Option<QuoteTick>>>,
         latest_books: Mutex<Vec<Option<OrderBookDeltas>>>, // 或最新 L2 Top-N 快照
         // 有序事件保持有界队列（满时丢旧保新或触发背压计数）
         trades: Mutex<VecDeque<TradeTick>>,
         bars: Mutex<VecDeque<Bar>>,
         mark_funding: Mutex<Vec<Option<MarkFundingUpdate>>>,
         notify: Notify,
         conflated_quotes: AtomicU64, // 统计合并覆盖次数
     }
     ```
   - `live_loop` 被 `notify` 唤醒后，**一次排空**所有可用 `ExecutionEvent` + 最新 `Quote/Book` + 有序 `Trades/Bars`，打包成一个微批帧发给 `velo-runner`。
2. **`strategy_wire` v3 全二进制协议（`crates/velo-command/src/strategy_wire.rs`）**：
   - 彻底取消热路径中的 `rmp_serde::encode::write_named`、`serde_json::Value` DOM 与编码前 `.clone()`。
   - 热路径全走定长/紧凑小端二进制帧（8B 帧头：`magic(0x57) | ver(3) | opcode | flags | len: u32`）：
     - `velod → runner`：
       - `0x01 StepBatch`：连续打包 `[ExecEvent*, TimerTick?, MarkFunding*, Quote*, Trade*, BookSnapshot*, Bar*]`。
       - `0x02 QueryReply`：二进制定长回报（仅用于低频控制/查询；`book`/`quote`/`positions` 优先走随帧下发或本地镜像减少同步查询）。
     - `runner → velod`：
       - `0x10 StepDone`：`[TradeAction*]`（把该回调内产生的全部下单/撤单/批改价一次性随完成帧回传，**0 次中间往返**；logs 仅在非空时附带）。
       - `TradeAction` 二进制编码覆盖：`PlaceSingle`, `PlaceBatch(N)`, `ModifySingle`, `BatchModify(N)`, `CancelSingle`, `BatchCancel(N)`, `CancelAll`。
   - **Fire-and-Forget 语义**：策略调用 `ctx.trade.limit(...)` / `batchModify(...)` 时，在 JS 侧立即由单调计数器生成确定性 `cloid`（`S{run_id}-{seq}`）并**同步返回 `cloid: string`**（不再必须 `await` 等待交易所 ACK 释放并发槽）；所有接受/成交/撤单/拒绝事件均通过 `on_order_event` 推送。
3. **V8 运行时零分配/零 Freeze 改造（`crates/velo-ts-runtime/src/runtime.rs`）**：
   - 行情对象字段直接传 `v8::Number`（`f64` 价格/数量/时间戳毫秒）与预缓存 `v8::Global<v8::String>`（`instrument_id`、`side`），**删除** `StackFmt` UTF-8 格式化与 `freeze_obj`（`Object.freeze`）。
   - `op_strategy_trade` 直接接收 V8 类型化参数或 `#[buffer] &[u8]` 二进制帧（JS SDK 层直接写入预分配 `DataView` 缓冲区），**彻底删除 `JSON.stringify` + `serde_json::from_str`**。
   - `live_loop` 移除每 Tick 的 `publish_strategy_status` `watch::Sender` 锁写入，改用 `AtomicU64` 计数器。
4. **`packages/strategy-sdk/index.ts` 精简与中高频原语补齐**：
   - **删除**：`chase`, `swarm`, `localTwap`, `cancelAlgo`, `twap`, `cancelTwap`, `scale`, `trailing`, `protect`, `registerCommand`, `on_smart_order_event`。
   - **保留并升级**：
     - 多品种绑定：所有行情回调与 `ctx.trade.*` 均携带 `instrument_id`（单品种时默认省略，多品种按 `symbol`/`role` 路由）。
     - 交易接口：`market`, `limit`, `stop`, `batch`, `amend`, `batchModify`, `cancel`, `batchCancel`, `cancelAll`, `close`（支持 `ttl_ms?: number` 透传 `expiresAfter`，同步返回 `client_order_id`）。
     - 新增回调：`on_timer(ctx, now_ms: number)`（启动声明 `timer_ms?: number`）、`on_mark_funding(ctx, ev: MarkFundingEvent)`。
     - 新增零延迟只读查询：`ctx.book(instrument?, depth?)`（返回引擎/本地维护好的 Top-N `{ bids: [px, sz][], asks: [px, sz][], ts_ms }`）。

---

### 2.7 Backtest & Replay 精确契约（实盘同构训练 + 高频真实仿真）

1. **仿真真实度配置（`crates/velo-venues-core/src/simulation.rs` + `backtest_host.rs`）**：
   ```rust
   #[derive(Clone, Debug, Serialize, Deserialize)]
   pub struct SimExecutionParams {
       pub maker_fee: Decimal,          // 默认 0.00015，支持负值 Rebate（如 -0.00003）
       pub taker_fee: Decimal,          // 默认 0.00050
       pub default_leverage: Decimal,   // 默认 1，CLI 可配 --leverage
       pub trade_execution: bool,       // 默认 true（当数据含 TradeTick 时启用逐笔排队穿透）
       pub prob_fill_on_limit: f64,     // FillModel 参数（默认 1.0，可配如 0.5）
       pub prob_slippage: f64,          // FillModel 参数
       pub submit_latency_ms: u64,      // 发单延迟
       pub cancel_latency_ms: u64,      // 撤单/改单延迟（默认等于 submit_latency_ms）
   }
   ```
   - 接入 Nautilus `FillModel` 与 `LatencyModel`（替代仅推迟下单的简陋 `NextFrameCommandBuffer` 延迟模拟）。
   - **Replay 同步开启 `FundingClock`**（修复 `crates/velo-engine-core/src/backtest_host/funding.rs:154-157` 跳过 Replay 资金费的 Bug），删除 `evidence` JSON 账本与冗余归因样板。
2. **Replay 实盘同构训练架构（`apps/velod/src/replay_manager.rs` + `backtest_host.rs`）**：
   - **完整保留**：回放运行或暂停期间执行所有与实盘一致的 `Command`（`limit/market/stop/cancel/cancel-all/amend/close/halt/resume/nuke/risk/query`）以及随时 `strat start / pause / resume / stop / status`。
   - **删除每帧 `capture_snapshot`**：`BacktestHost` 只用原子变量暴露 `frames`、`current_ts_ms`、`state`；任何 CLI `query` 通过 `BacktestControl::Query { target, reply: oneshot::Sender }` 发送给引擎线程，由引擎线程在帧边界直接读 `Cache` 返回（零帧间拷贝）。
   - **删除**：`ReplaySmartOrders`、`MountActivationGate`、`handover`、`velo-replay-premount-ctrl` 临时线程。
3. **Parquet 单遍流式解码与 `velo-runner opt` 进程内并行加速**：
   - `crates/replay/src/catalog.rs:351-373`：删除 `while check.advance()?.is_some() {}` 假读丢弃循环，SHA-256 校验仅在 `--verify-hash` 时执行；`Dataset` 直接复用已打开的流元数据，确保每个 Parquet 分片**只解码 1 次**。
   - `crates/replay/src/reader.rs`：利用 Parquet `RowGroupMetaData` 的 `time` 列 min/max statistics 跳过 `[from, to)` 之外的 RowGroup；提前缓存列索引，消除逐行 `column_by_name`；L2 帧输出增量 Diff 替代全量 `Clear + 2N Add`。
   - **迁入 `velo-runner opt`**：将 `apps/cli/src/opt.rs` 的网格寻优核心迁入 `apps/velo-runner/src/opt.rs`。在启动 worker 线程池前，**单次解码目标时间窗口全部数据进共享只读 `Arc<Vec<BacktestDataBatch>>`**；N 个 OS 线程（默认 `num_cpus`）各自构建轻量 `BacktestEngine` + V8 Isolate 并行回放内存数据（零重复读盘、零进程 fork）；`apps/cli/src/opt.rs` 退化为 ~150 行透传包装。
4. **中高频回测报告扩展（`BacktestSummary`）**：
   - 新增字段：`maker_fills: u64`, `taker_fills: u64`, `maker_volume_ratio: Decimal`, `gross_pnl: Decimal`, `total_fees: Decimal`, `total_funding: Decimal`, `turnover_notional: Decimal`, `avg_hold_ms: u64`, `order_count: u64`, `cancel_count: u64`, `order_to_trade_ratio: Decimal`。
   - `velo-runner run` 支持 `--export-trades <PATH.csv>` 输出逐笔成交明细。

---

## 3. 逐阶段可执行 Runbook（Phase 0 → Phase 5）

### Phase 0：止血与实盘安全底座
- **目标**：不破坏现有功能，先修 3 个致命实盘 Bug。
- **修改清单**：
  1. `vendor/nautilus-hyperliquid/src/execution.rs:3995-4042`：将 `fetch_reconnect_reports` 迁至异步重试任务（指数退避 200ms→3s），保证断连恢复成功前持续重试、成功后打开 `recovery_gate`，且不阻塞 WS 读循环。
  2. 在 `crates/velo-venues/src/hyperliquid.rs` 和 `apps/velod/src/main.rs` 接入 `scheduled_cancel_timeout_secs`（实盘默认 `None`，通过 `--dms-timeout-secs` 显式启用），透传订单 `expires_after` 至 `vendor/nautilus-hyperliquid/src/websocket/client.rs`。
  3. `apps/velod/src/live_host/strategy.rs:189-193`（及 L357、L667）：策略下单/改单/Batch 改为严格调用仅读内存 `Cache` 的 `cached_quote(instrument)`（缺失或超新鲜度预算直接返回 `quote_stale` / `quote_unavailable`，禁止调 `query_venue_quote` 发 HTTP）。
- **新增测试**：
  - `vendor/nautilus-hyperliquid` 单测：模拟重连后前 2 次 `fetch_reconnect_reports` 返回 429/超时、第 3 次成功，验证 `recovery_gate` 自动恢复打开且期间 WS 私有流不被阻塞。
  - `apps/velod` 单测：验证策略下单在缓存报价缺失/过期时 0 次 HTTP 调用并立即 fail-fast。
- **验收命令**：
  ```bash
  cargo test --locked --manifest-path vendor/nautilus-hyperliquid/Cargo.toml --features high-precision --lib
  cargo test --locked -p velod --lib
  cargo build --locked --workspace --bins
  ```
- **Commit**：`fix(live): eliminate reconnect recovery deadlock, wire DMS/expiresAfter, remove strategy hot-path REST fallback`

---

### Phase 1：彻底去 SQLite + 删 `startup_intent_cleanup` + 精简 `nuke_manager`
- **目标**：斩断本地磁盘事务对交易热路径的耦合，砍掉 ~10,000 Prod LOC。
- **删除文件（`git rm`）**：
  - `crates/velo-storage/src/intent_db/*`（全部文件：`mod.rs`, `backup.rs`, `fence.rs`, `lock.rs`, `repo_intents.rs`, `repo_nuke.rs`, `repo_smart_orders.rs`, `schema.rs`, `writer.rs`, `tests.rs`）
  - `apps/velod/src/live_host/startup_intent_cleanup.rs`
  - `apps/velod/tests/startup_intent_cleanup.rs`
  - `apps/velod/tests/step_03.rs`、`apps/velod/tests/p0_1_safety_hardening.rs`、`apps/velod/tests/p0_2_compound_recovery.rs` 及 `apps/velod/tests/p0_2_compound_recovery/`、`apps/velod/tests/p0_1_safety_hardening/`
- **新建/重写文件**：
  - 新建 `crates/velo-storage/src/{lib.rs, risk_config.rs, audit_log.rs}`（按 §2.1 实现，移除 `crates/velo-storage/Cargo.toml` 与 `apps/velod/Cargo.toml` 中的 `rusqlite`）。
  - 重写 `apps/velod/src/nuke_manager.rs`（按 §2.4 实现 ≤ 280 LOC 无状态 Kill-Switch）。
  - 修改 `vendor/nautilus-hyperliquid/src/{velo.rs, execution.rs, websocket/client.rs}`：移除 `IntentPersistenceFence` / `PersistenceWatermark` / `persistence_barriers` / `clamped_order_reports`。
  - 清理 `apps/velod/src/{live_host/, local.rs, main.rs, engine_adapters.rs}` 及 `apps/cli` 中所有 SQLite `intent_db`、`backup`/`restore`、`resolve twap` 引用。
- **验收命令**：
  ```bash
  ! grep -rn "rusqlite" Cargo.toml apps/*/Cargo.toml crates/*/Cargo.toml
  cargo test --locked -p velo-storage
  cargo test --locked -p velod --lib
  cargo build --locked --workspace --bins
  ```
- **Commit**：`refactor(storage): remove SQLite intent_db, persistence fence, startup cleanup and rewrite stateless nuke`

---

### Phase 2：砍掉 Smart Orders + Handover + 外部 IOC 取证 + 运行时 `connect/disconnect`
- **目标**：砍掉最大单文件毒瘤与多重账户镜像，再减 ~16,000 Prod LOC。
- **删除文件（`git rm`）**：
  - `crates/smart-orders/`（整目录，并从根 `Cargo.toml` 移除）
  - `crates/velo-engine-core/src/smart_order_planner.rs`
  - `apps/velod/src/smart_order_manager.rs`
  - `apps/velod/src/live_host/handover.rs`
  - `apps/velod/src/strategy_supervisor/handover.rs`
  - `apps/velod/src/live_host/queries/history.rs`
  - `crates/velo-venues/src/hyperliquid/open_orders.rs`
  - 测试文件：`apps/velod/tests/t1_1_smart_orders.rs`、`apps/velod/tests/a2b_strategy_smart_orders_isolation.rs` 及 `a2b_strategy_smart_orders_isolation/`、`apps/velod/tests/t1_2_strategy_controls.rs`、`apps/velod/tests/step_06.rs`
- **修改/精简文件**：
  - `apps/velod/src/live_host/queries.rs`：删除全部 IOC 事后取证（`IocEvidence`、`resolve_orders`、`normalize_orders`），余额/持仓/挂单/成交直接读内存 `Cache` / `Portfolio`（外加极薄的按需直查交易所辅助方法）。
  - `apps/velod/src/live_host/reconciliation.rs`（缩至 ≤ 250 LOC）：删除多 DEX 扫描、Native TWAP 追踪与主线程同步 DB 读；仅保留启动与重连单次快照同步。
  - `vendor/nautilus-hyperliquid/src/velo.rs`：删除 `fetch_all_dexs_clearinghouse_state` 等临时 WS 代码。
  - `apps/velod/src/{local.rs, main.rs, live_host/lifecycle.rs}`：删除 `LiveHotSwapController`、运行时 `connect`/`disconnect`、`draining_db_liveness` 与 64KiB 迭代截断；改为启动参数 `--live` 直接决定只读或交易模式。
  - `crates/velo-engine-core/src/{bridge.rs, backtest_host.rs, backtest_strategy_core.rs}`：删除 `MountActivationGate`、`order_instance_stamps`、`InstanceEventFilter`、`ReplaySmartOrders`、`SmartOrder` 全部引用。
  - `crates/velo-command` & `packages/strategy-sdk/index.ts`：删除 `SmartOrder`、`NativeTwap`、`Handover`、`CustomStrategyCommand`（`registerCommand`）类型。
- **验收命令**：
  ```bash
  cargo build --locked --workspace --bins
  cargo test --locked -p velo-engine-core --lib
  cargo test --locked -p velod --lib
  cargo test --locked -p velod --test phase4_paper_node --test phase3_controller_bridge
  ```
- **Commit**：`refactor(core): remove smart orders, strategy handover, external IOC forensics and live hot-swap`

---

### Phase 3：重写 O(1) 风控 + 去假多所抽象 + `clap` 替代表达式 DSL
- **目标**：消除风控热路径全表扫描、多所空壳与 5,800 行 DSL 编译器，再减 ~20,000 Prod LOC。
- **删除文件（`git rm`）**：
  - `crates/velo-command/src/dsl.rs` 与 `crates/velo-command/src/dsl/`（整目录）
  - `crates/velo-venues/src/{registry.rs, extension.rs, plugin.rs}`
- **新建/重写文件**：
  - 重写 `crates/velo-engine-core/src/risk_gate.rs`（按 §2.3 实现 ≤ 800 LOC O(1) 增量风控：含日内回撤熔断、单策略限额、最大挂单数、撤单速率保护、STP；同步删除 `risk_store.rs` 冗余抽象，直接用 `velo_storage::RiskConfigStore`）。
  - 重写 `crates/velo-venues/src/hyperliquid.rs`（≤ 900 LOC 直连 `HyperliquidAdapter`，缓存静态 `perpDexs` / `userAbstraction`，删除 26 方法 `VenueExtension` 转发层）。
  - 新建 `crates/velo-command/src/command.rs`（按 §2.2 实现 `clap` 强类型 `Command` + `Amount` + `split_repl_args`），将 `ipc.rs` 升为 v8.0（4 MiB 单帧、删 `\0VR1` 分片），删 `StrategyHostRequest`/`Reply` 死代码。
  - 精简 `crates/velo-engine-core/src/{order_planner.rs, manual_desk.rs}` 与 `apps/velod/src/live_host/{builder.rs, manual.rs, context.rs, strategy.rs}`（合并 3 份重复 builder、直接消费类型化 `Command`）。
  - 改造 `apps/cli/src/{main.rs, daemon.rs, output.rs}`：REPL 复用单条持久 IPC 连接，CLI 与 REPL 共用 `Command` 解析。
- **验收命令**：
  ```bash
  cargo clippy --locked --workspace --all-targets -- -D warnings
  cargo test --locked -p velo-command -p velo-engine-core -p velo-venues
  cargo test --locked -p velo-cli
  cargo test --locked -p velod --lib
  ```
- **Commit**：`refactor(engine): rewrite O(1) RiskGate, flatten HyperliquidAdapter, replace DSL with typed clap Command`

---

### Phase 4：中高频执行底座 & TS/V8 策略热路径极致打磨
- **目标**：把执行通道与 TS/V8 策略热路径打磨到中高频可用水平。
- **修改清单**：
  1. `vendor/nautilus-hyperliquid/src/websocket/action_writer.rs`：按 §2.5 实现**高优撤单/减仓队列 + 普通队列**双队列与槽位预留（默认总 64 槽、上限 96 槽、撤单预留 16 槽），删除每单额外的 `get_runtime().spawn` 清理协程。
  2. `vendor/nautilus-hyperliquid/src/execution.rs` + `manual_desk.rs` + `bridge.rs`：实现 `batch_modify_orders`；解除 `try_register_modify` 单笔在途锁限制，打通 `ModifyChain` 连续改价。
  3. `crates/velo-engine-core/src/bridge.rs` + `apps/velod/src/strategy_supervisor/{live_loop.rs, async_host.rs, execution.rs}`：
     - 替换 4,096 槽 FIFO 队列为 §2.6 的 **`ConflatedMailbox`**（`Quote` / `Book` 最新值合并，`Trade` / `Execution` 有序）；
     - 策略下单默认走 **Fire-and-Forget 异步模式**（立返 `cloid`，回报走事件流）；
     - 移除每 Tick `watch::Sender` 锁更新。
  4. `crates/velo-command/src/strategy_wire.rs` + `crates/velo-ts-runtime/src/{runtime.rs, bootstrap.js}` + `apps/velo-runner/src/strategy_host.rs`：
     - 升级 `strategy_wire` v3 全二进制（涵盖 `StepBatch` 与 `StepDone` 下单/改撤回报，零 `serde_json::Value` DOM、零具名 MessagePack）；
     - V8 行情与下单改用数值字段/二进制缓冲，移除热路径 `StackFmt`、`Object.freeze` 与 `JSON.stringify`。
  5. `packages/strategy-sdk/index.ts` + `strategy_supervisor/supervisor.rs`：
     - 解除 `Session::single`，完整支持 **多品种绑定**；
     - 开放 `batchModify`、`batchCancel`、`ctx.book(instrument?, depth?)`、`on_timer`、`on_mark_funding`。
- **新增测试**：
  - 双队列 `ActionWriter` 压测单测：普通队列塞满 48 笔在途开仓时，高优撤单立即发送（0 阻塞）。
  - `ConflatedMailbox` 单测：连续灌入 1,000 条 Quote 后策略只消费最新 1 条，且 `conflated_quotes` 准确递增。
  - 多品种做市示例策略（使用 `batchModify` + `on_timer` + `ctx.book()` + Fire-and-Forget）在 Paper 模式端到端跑通。
- **验收命令**：
  ```bash
  cargo test --locked --manifest-path vendor/nautilus-hyperliquid/Cargo.toml --features high-precision --lib
  cargo test --locked -p velo-ts-runtime -p velo-command -p velo-runner
  cargo test --locked -p velod --test phase4_paper_node
  ```
- **Commit**：`perf(hft): priority ActionWriter, BatchModify, ConflatedMailbox, binary strategy_wire v3, numeric V8 & multi-instrument SDK`

---

### Phase 5：Backtest & Replay 实盘同构训练升级、加速与 Benchmark SLO 闭环
- **目标**：打通实盘同构 Replay 训练、高频真实仿真、10×+ 进程内并行寻优与端到端 Benchmark SLO。
- **修改清单**：
  1. `crates/velo-venues-core/src/simulation.rs` + `crates/velo-engine-core/src/backtest_host.rs`：
     - 按 §2.7 实现可配置 `SimExecutionParams`（`maker_fee`/`taker_fee` 含 Rebate、`default_leverage`、`FillModel`、`trade_execution`、分离发单/撤单延迟的 `LatencyModel`）。
     - Replay 开启 `FundingClock`（删 `funding.rs` 冗余 `evidence` JSON 样板）。
     - **完整保留 Replay 实盘同构手操下单/改撤/平仓/风控/Nuke 与运行中启停策略**；彻底删除每帧 `capture_snapshot`，改为轻量原子进度 + 按需 `BacktestControl::Query` 直读 `Cache`。
     - 合并精简 `backtest_handler.rs` / `backtest_strategy_core.rs` / `replay_manager.rs`，同步对齐多品种、`batchModify`、`on_timer`、`ctx.book()`、`mark_price`/`funding_rate`。
  2. `crates/replay/src/{catalog.rs, reader.rs, decode.rs, run.rs}`：
     - 修复 `Catalog::open` 的 2× SHA-256 + 3× Parquet 全解码（单遍流式解码，`--verify-hash` 可选）。
     - `reader.rs` 加入 RowGroup min/max 时间裁剪、列索引预缓存与 L2 增量 Diff。
  3. `apps/velo-runner/src/{opt.rs, backtest_cli.rs}` + `apps/cli/src/opt.rs`：
     - 寻优迁入 `velo-runner opt` 进程内多线程共享 `Arc<Vec<BacktestDataBatch>>`；`apps/cli/src/opt.rs` 精简为薄透传。
     - `BacktestSummary` 补齐 Maker/Taker 占比、手续费/资金费归因、换手率、撤单成交比，新增 `--export-trades`。
  4. `apps/velo-runner/tests/perf_benchmarks.rs`：
     - 重写为含**端到端 TS/V8 Tick-to-Trade（含下单 + 成交回报）**、**O(1) 风控延迟**、**Catalog 回测吞吐**、**进程内 `opt` 吞吐** 的带硬性 SLO 断言套件。
  5. 同步更新 `README.md` 与 `doc/design/README.md`。
- **验收命令**：
  ```bash
  cargo clippy --locked --workspace --all-targets -- -D warnings
  cargo test --locked --workspace
  cargo test --release --locked -p velo-runner --test perf_benchmarks -- --ignored --nocapture
  ```
- **Commit**：`perf(backtest): realistic sim models, live-parity replay, single-pass parquet, shared-memory opt and HFT SLO benchmarks`

---

## 4. 现有 30 个集成测试文件处置总表（消除接手 AI 猜测）

| 测试文件 | 处置 | 理由 |
|---|---|---|
| `apps/velod/tests/a2b_strategy_smart_orders_isolation.rs` (+ 子目录) | **DELETE (Phase 2)** | 测已删除的本地 Smart Orders 隔离 |
| `apps/velod/tests/t1_1_smart_orders.rs` | **DELETE (Phase 2)** | 测已删除的本地 Smart Orders |
| `apps/velod/tests/startup_intent_cleanup.rs` | **DELETE (Phase 1)** | 测已删除的 SQLite 启动意图清理 |
| `apps/velod/tests/step_03.rs` | **DELETE (Phase 1)** | 测已删除的 SQLite 意图库/备份/恢复 |
| `apps/velod/tests/p0_1_safety_hardening.rs` (+ 子目录) | **DELETE (Phase 1)** | 测已删除的 SQLite 备份与热路径围栏 |
| `apps/velod/tests/p0_2_compound_recovery.rs` (+ 子目录) | **DELETE (Phase 1)** | 测已删除的跨重启复合 DB/Nuke 恢复 |
| `apps/velod/tests/t1_2_strategy_controls.rs` | **DELETE (Phase 2)** | 测已删除的 Handover / `registerCommand` |
| `apps/velod/tests/step_06.rs` | **DELETE (Phase 2)** | 测已删除的跨重启恢复与 6 阶段 Nuke |
| `apps/velod/tests/step_10.rs` | **REWRITE (Phase 5)** | 重写为精简后的端到端 CLI/Paper/Replay/Backtest 验收剧本 |
| `apps/velod/tests/phase2_live_node.rs` (+ 子目录) | **REWRITE (Phase 2–3)** | 删除 IOC 取证/TWAP/多 DEX 扫表用例，保留 LiveNode 核心下单/风控/重连恢复/DMS 用例 |
| `apps/velod/tests/step_01.rs`, `step_02.rs`, `pr4_single_entry_daemon.rs` | **UPDATE (Phase 3)** | 适配新 `clap` `Command` 与固定启动模式，保留单入口守护进程与核心会话用例 |
| `apps/velod/tests/phase3_controller_bridge.rs`, `phase4_paper_node.rs`, `live_shutdown_regression.rs`, `candle_burst_observability.rs` | **KEEP & UPDATE (Phase 2–4)** | 核心实盘/Paper/停机/行情稳定性用例，适配新接口后全保留 |
| `apps/velod/tests/phase4_backtest_engine.rs`, `phase4_e2e_backtest_replay_paper.rs` (+ `phase4/`), `a2a_strategy_typed_equivalence.rs` | **KEEP & UPDATE (Phase 4–5)** | 扩展验证多品种、Replay 实盘同构手操+资金费、做市 `batchModify` 同构 |
| `apps/cli/tests/start.rs`, `aliases.rs`, `backtest_opt.rs` | **KEEP & UPDATE (Phase 3 & 5)** | 适配新 `clap` 命令与进程内 `velo-runner opt` |
| `apps/velo-runner/tests/headless_backtest.rs`, `strategy_wire_host.rs`, `perf_benchmarks.rs` | **KEEP & UPGRADE (Phase 4–5)** | 升级覆盖 `strategy_wire` v3 全二进制、数值 V8、多品种与端到端 SLO |
| `crates/replay/tests/catalog.rs`, `historical_decoder_baseline.rs`, `step_08.rs` | **KEEP & UPDATE (Phase 5)** | 适配单遍解码与可选 `--verify-hash`，新增 RowGroup 裁剪断言 |
| `crates/velo-venues/tests/hyperliquid_phase1.rs` | **SLIM & UPDATE (Phase 3–4)** | 删除 Native TWAP / 临时 WS 用例，新增 DMS / `expiresAfter` / `BatchModify` / 撤单优先用例 |

---

## 5. 最终验收红线（Definition of Done）

所有 Phase 完成后，执行 AI 必须验证以下 **7 项客观指标全部达标**：

1. **代码规模红线**：全仓 Rust 生产代码（不含 `vendor/` 与测试代码）**≤ 28,000 LOC**（较基线 ~83,000 LOC 削减 ≥ 66%）。
2. **零禁用依赖**：`Cargo.lock` 中无 `rusqlite`；workspace 中无 `smart-orders`；`apps/cli` 与 `apps/velod` 依赖树零 V8；`apps/velo-runner` 与 `crates/replay` 零 `nautilus-live` / `nautilus-hyperliquid`。
3. **静态检查零警告**：`cargo clippy --locked --workspace --all-targets -- -D warnings` 与 `cargo test --locked --workspace` 全绿。
4. **实盘安全红线**：
   - `recovery_gate` 重连恢复失败自动指数退避重试，永不永久死锁；
   - `scheduleCancel` DMS 在测试网和主网默认关闭，显式启用后必须确认才允许开仓。
   - 策略下单热路径 0 次磁盘等待、0 次隐式 HTTP REST 回退。
5. **中高频核心能力红线**：
   - 撤单优先双队列 `ActionWriter`、`BatchModify`、`ModifyChain` 连续改价、Fire-and-Forget 异步下单全部实测通过；
   - 多品种、`on_timer`、`ctx.book()`、`mark_price`/`funding_rate` 在 Backtest / Replay / Paper / Live 100% 同构跑通。
6. **Replay 训练红线**：Replay 模式中手操下单/改撤/平仓/风控/Nuke、动态启停策略与小时资金费结算全部跑通，且无每帧 O(N) 全表快照。
7. **性能 SLO（`--release` 本地基准）**：
   - `RiskGate::admit()` 单次校验 **p99 < 2 µs**；
   - TS/V8 端到端 `StepBatch → StepDone(下单)` 往返 **p50 < 150 µs, p99 < 500 µs**（无 GC 停顿均值）；
   - 100k 帧 L2 Catalog 单次回测较基线提速 **≥ 3×**，多参寻优 `velo-runner opt`（20 trials）较旧逐进程版提速 **≥ 10×**。
