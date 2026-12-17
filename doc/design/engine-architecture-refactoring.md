> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# Velo 引擎模块化拆解与多场所演进架构改造方案

> [!NOTE]
> **代码基线**：`main @ 98e13c5`（已合入 PR #48 `v5 P0-3a-1 多标的历史行情、策略协议 v2 与指标重预热` 与 PR #50 IOC 延迟成交对账修复）。  
> PR #48 已在 `crates/replay` 落地 `Catalog` v1、`Source::{L2Book, Trades, Bars, Funding}` 与 `MarketMerge`，并在 `velo-command` / `velo-ts-runtime` 落地 `binding.rs` 与 `strategy_wire` v2，但尚未将多标的历史归并流接入 `BacktestHost` 执行层（见 [multi-instrument-core.md](./multi-instrument-core.md#L48-L49)）。本文档严格基于此基线制定，避免任何重复建设。

---

## 一、改造目标、原则与全景路线图

### 1.1 四大核心目标

| 阶段 | 代号 | 核心目标 | 解决的架构痛点 |
| :--- | :--- | :--- | :--- |
| **阶段一（P0）** | **P0-1** | 拆解巨型状态机 `risk_gate.rs` 与 `smart_order_manager.rs` | 消除 4,096 / 6,122 行纯生产单文件的认知与评审瓶颈，隔离状态子域 |
| **阶段一（P0）** | **P0-2** | 新建 `crates/velo-exec-guard`，切断 `velo-storage -> velo-venues` 反向依赖 | 持久化层不再传递依赖交易所插件、Nautilus Live、Alloy 与 Parquet |
| **阶段二（P1）** | **P1-1** | 沉淀通用执行保护中间件 `GuardedActionWriter` 与 `VenueOrderRules` | 剥离 `vendor/nautilus-hyperliquid` 与 `velo-engine-core` 的单所耦合，铺平第二家交易所接入路径 |
| **阶段二（P1）** | **P1-2** | 收敛 Smart Orders 双轨宿主 + 打通 `Catalog`/`MarketMerge` 多标的执行链路 | 消除 Live 与 Replay 算法宿主重复维护与漂移，补齐 PR #48 多标的回测/回放执行闭环 |

### 1.2 工程铁律（全阶段强制遵守）

1. **纯搬迁与逻辑变更严格分 PR**：P0-1 只做模块拆分与可见性整理，**零行为变化、零公共 API 破坏**；逻辑收敛与抽象改造全部放在独立 PR 中，确保 `git diff` 可审计、可单独回滚。
2. **错误码与协议零回归**：所有 `CommandError::code`、`OrderDenial::code`、`IntentDbError::code`、SQLite v4 Schema、IPC v7.0 与 `strategy_wire` v2 线缆格式保持 100% 向后兼容。
3. **Fail-Closed 不变量不可削弱**：写前落盘屏障、9 重开仓锁存器、4 道代次门禁、26 项启动清理规则、以及 `velod` 单线程 `LocalSet` 下“严禁跨 `.await` 持有 `RefCell`”的约束不得在改造中松动。
4. **Cargo 依赖 DAG 单向无环**：通过 `cargo tree` 在 CI 层面校验层级红线（如 `velo-storage` 不得依赖 `velo-venues` / `nautilus-hyperliquid` / `parquet`）。

### 1.3 改造前后 Crate 依赖 DAG 对比

```mermaid
flowchart TB
    subgraph BEFORE["改造前 (存在反向依赖与 Vendor 补丁淤积)"]
        B_STORE["velo-storage"] -->|"仅因 3 个符号\n(Fence/Writer/derive_cloid)"| B_VENUES["velo-venues"]
        B_VENUES --> B_NHL["vendor/nautilus-hyperliquid\n(淤积 OrderGate + ActionWriter + Fence)"]
        B_VENUES --> B_VCORE["velo-venues-core (含 parquet)"]
        B_ECORE["velo-engine-core\n(params/order_planner 含 HL 规则)"] --> B_CMD["velo-command"]
    end

    subgraph AFTER["改造后 (严格分层 · 零反向依赖 · 通用保护层下沉)"]
        A_GUARD["NEW: crates/velo-exec-guard\nOrderGate / OrderGuard / OrderDenial\nIntentPersistenceFence / PersistenceBarrier\nGuardedActionWriter / ClientOrderTagEncoder"]
        A_VCORE["crates/velo-venues-core\nVenueOrderRules / VenueCapabilities\nHistoricalDecoder / SimulationConfig"]
        A_STORE["crates/velo-storage\n(彻底脱离 velo-venues / nautilus-hyperliquid)"]
        A_ECORE["crates/velo-engine-core\nrisk_gate/* + smart_order_host\n多标的 BacktestHost"]
        A_NHL["vendor/nautilus-hyperliquid\n(极薄适配层, 复用 velo-exec-guard)"]
        A_VENUES["crates/velo-venues\nHyperliquidPlugin / 未来 Binance·OKX Plugin"]

        A_STORE --> A_GUARD
        A_STORE --> A_ECORE
        A_NHL --> A_GUARD
        A_VENUES --> A_GUARD
        A_VENUES --> A_VCORE
        A_VENUES --> A_NHL
        A_ECORE --> A_VCORE
    end
```

### 1.4 PR 切分与实施排期总览

| PR 编号 | 归属 | 改造内容 | 前置依赖 | 预估风险 | 核心验收指标 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **PR-1** | P0-1A | 拆分 `crates/velo-engine-core/src/risk_gate.rs` 为 10 个子模块 | 无 | 极低（纯搬迁） | 外部零改动，全量单测与集成测试全绿 |
| **PR-2** | P0-1B | 拆分 `apps/velod/src/smart_order_manager.rs` 为 8 个子模块 | 无（可与 PR-1 并行） | 极低（纯搬迁） | `t1_1_smart_orders`、`a2b_*`、`p0_2_*` 全绿 |
| **PR-3** | P0-2 | 新建 `crates/velo-exec-guard`，解除 `velo-storage -> velo-venues` | 无（建议在 PR-1/2 后） | 中低 | `cargo tree -p velo-storage` 零 `velo-venues`/`nautilus-hyperliquid`/`parquet`；`vendor` 删除 ~650 行重复代码 |
| **PR-4** | P1-1 | 通用化 `GuardedActionWriter` + 引入 `VenueOrderRules` 剥离 HL 硬编码 | PR-3 | 中 | `vendor/action_writer.rs` 降至 <90 行；`step_10` 规则一致性测试全绿；`OrderDenial::code()` 零变化 |
| **PR-5** | P1-2A | 抽出 `velo_engine_core::smart_order_host::SmartOrderLedger` 收敛双轨宿主 | PR-1, PR-2 | 中高 | Live 与 Replay 共享同一套状态/围栏/配额核心，双端测试全绿 |
| **PR-6** | P1-2B | 打通 `Catalog` / `MarketMerge` -> `BacktestHost` 多标的执行与组合回撤统计 | PR-5（可选解耦） | 中高 | 多标的 L2+Trades+Bars 端到端回测、多标的 `ReplaySmartOrders` 与 `strategy_wire` v2 跑通 |

---

## 二、P0-1：巨型状态机模块化拆解

### 2.1 PR-1：`crates/velo-engine-core/src/risk_gate.rs` 拆分蓝图

- **现状**：[risk_gate.rs](../../crates/velo-engine-core/src/risk_gate.rs) 总计 6,739 行（生产代码 L1–L4096，内联测试 L4097–L6739），单一 `impl RiskAdmissionGate` 块长达 2,718 行（L684–L3402）。
- **目标结构**：将 `risk_gate.rs` 转为目录模块 `crates/velo-engine-core/src/risk_gate/`，所有原 `pub` 类型、常量与函数通过 `mod.rs` 原样 `pub use` 重导出，保证外部调用方零代码修改。

| 目标子文件 | 原文件行号范围 | 承接的核心类型与方法 | 预估行数 |
| :--- | :--- | :--- | :--- |
| `risk_gate/mod.rs` | L1–48, L268–279, L506–627, L684–892, L1251–1448 | `RiskAdmissionGate` 定义、构造（`with_store*` / `in_memory*` / `commit_staged_risk_limits`）、`RiskGateState` 核心结构、`sync_to_risk_engine`、`update_risk_settings`、`config_snapshot` / `status`、所有对外 `pub use` | ~550 |
| `risk_gate/types.rs` | L49–145, L241–267, L280–320, L362–505 | 全部 DTO 与 trait：`OpeningGate`、`RiskConfigSnapshot`、`OpeningPriceCheck`、`OrderBookFreshness`、`ProposedRiskOrder`、`AmendEventMatch`、`PauseApplyOutcome`、`PendingResumeArmOutcome`、`NativeTwap*`、`PositionSyncTarget`、`StartupPositionLag*`、`UnknownNativeTwap*`、`ParentChildValuation`、`ParentAlgoReservation` | ~420 |
| `risk_gate/latch.rs` | L321–361, L893–1222, L1449–1664 | `PreparedPauseTransition`（含 `Drop`）、9 重开仓阻断判定 `opening_blocked_locked` / `check_opening_latches_locked`、orphan / nuke / restored / startup_intent_cleanup 锁存器、`prepare_set_paused` / `finish_set_paused` / `abort_set_paused`、`arm_pending_resume` / `take_ready_pending_resume`、`sync_opening_gates` | ~580 |
| `risk_gate/price_guard.rs` | L146–240, L1989–2009, L3403–3624 | `extract_opening_price_checks`、`check_opening_price_protection`、`is_confirmed_non_reversing_reduce_only`、`validate_opening_price_protection_locked`、`remaining_quote_freshness`、`validate_opening_book_locked` | ~340 |
| `risk_gate/amend.rs` | L1665–1988 | `reserve_amend_overlap` / `_with_token`、`bind_amend_command_id`、`try_release_amend_overlap_for_update` / `_for_reject`、`release_amend_overlap*` | ~330 |
| `risk_gate/twap.rs` | L2010–2193, L2799–3243, L3639–3777 | 原生 TWAP 两阶段准入（`admit_native_twap` / `recheck_native_twap_pre_send` / `check_native_twap*`）、绑定与未知处理（`bind_native_twap` / `mark_native_twap_unknown` / `bind_unknown_native_twap`）、历史对账与持仓同步释放（`stage_account_twap_history` / `complete_account_twap_position_reconciliation` / `capture_position_sync_targets` / `release_position_sync_targets_if_synced`）、`compute_twap_exposure` | ~760 |
| `risk_gate/algo_pool.rs` | L2238–2798, L3787–3903 | 父算法单预算池全生命周期：`reserve_parent_algo`、`restore_parent_algo`、`allocate_child_from_parent`、`settle_parent_child`、`release_parent_algo`、`restore_closing_parent_child`、`restore_deferred_parent_reservation`、`parent_reservation_exposure`、`compute_parent_algo_exposure*` | ~680 |
| `risk_gate/exposure.rs` | L2194–2219, L3244–3402, L3625–3638, L3778–3786, L3904–4096 | 核心准入主入口 `admit_internal` / `admit*`、`reserve` / `release`、实测与预占敞口去重计算（`observed_market_exposure` / `observed_account_exposure` / `compute_total_reserved_exposure` / `compute_total_account_reserved_exposure` / `observed_signed_position_qty` / `live_quote_conservative_px`） | ~410 |
| `risk_gate/rate_limit.rs` | L628–683, L1223–1232, L2220–2237 | `OrderSubmitRateLimiter` 滑动窗口实现、`parse_order_rate_limit`、`set_order_submit_rate`、`check_submit_rate_limit` | ~90 |
| `risk_gate/tests.rs` | L4097–6739 | 完整保留既有单元测试（后续可按子域继续拆目录，但 PR-1 保持一次性搬迁零遗漏） | ~2,640 |

**关键实现约束**：
- **Step 1（PR-1 内执行）**：保持单一 `Mutex<RiskGateState>` 不变，所有子文件通过 `impl RiskAdmissionGate` 分散实现，字段均为 `pub(super)`，**零锁粒度变化、零原子语义变化**。
- **Step 2（PR-1 末尾或随后的小清理）**：在 `RiskGateState` 内部按子域组合子结构体（`latches: LatchState`、`amends: AmendState`、`twaps: TwapState`、`algo_pools: AlgoPoolState`），消除 `RiskGateState` 顶层 40+ 个平铺字段的跨子域误改。

---

### 2.2 PR-2：`apps/velod/src/smart_order_manager.rs` 拆分蓝图

- **现状**：[smart_order_manager.rs](../../apps/velod/src/smart_order_manager.rs) 纯生产代码 **6,122 行**（测试独立在 `apps/velod/tests/t1_1_smart_orders.rs`、`a2b_strategy_smart_orders_isolation*.rs`、`p0_2_compound_recovery.rs`），职责混杂了总线订阅、SQLite 持久化可见性缓存、策略隔离、启动对账恢复、事件驱动与 `EmergencyStopParticipant`。
- **目标结构**：拆为 `apps/velod/src/smart_order_manager/` 8 个高内聚子模块，对外保持 `velod::smart_order_manager::SmartOrderManager` 签名 100% 不变。

| 目标子文件 | 原文件行号范围 | 承接的核心职责与方法 | 预估行数 |
| :--- | :--- | :--- | :--- |
| `smart_order_manager/mod.rs` | L1–67, L296–322, L375–495, L506–650 | `SmartOrderManager` 结构体定义、`new`、`attach_context` / `detach_context`、`shutdown`、只读状态/监控指标查询（`has_active_parents` / `awaiting_startup_reconcile_count` / `tracked_children_count` / `next_driver_sleep_duration`）、时间与 ID 辅助函数 | ~360 |
| `smart_order_manager/state.rs` | L68–295, L323–374, L402–475 | 内部状态容器与 RAII 守卫：`BusEvent`、`OrderSubGuard`、`QuoteSubGuard`、`ChildTrack`、`PendingChildSubmit`、`PendingNonTerminalAck`、`AttachedRuntime`、`ManagerState`、`CancelRollbackOrigin`、`CancelPersistState`、`PendingCancelPersistGuard`、revision 与 cancel-persist 记账工具 | ~440 |
| `smart_order_manager/persistence.rs` | L3991–4527 | 持久化与提交可见性核心：`finalize_parent_after_transition`、`persist_terminal_parent*`、`retry_pending_terminal_persists*`、`remember_committed_*`、`drain_committed_non_terminal_acks`、`visible_parent_summary`、`enqueue_parent_persist_strict` / `await_enqueued_parent_persist_strict`、`persist_parent_strict` / `best_effort*` | ~540 |
| `smart_order_manager/submit_cancel.rs` | L651–879, L1708–2118 | 手动与通用查询/提交/撤单：`ensure_quote_subscription` / `maybe_unpin_unused_quotes`、`submit_command`、`query_parents`、`cancel_parent`（含 `PendingCancelPersistGuard` 回滚保护） | ~640 |
| `smart_order_manager/strategy.rs` | L880–1707 | 策略实例专属智能单控制面：`submit_strategy_plan`、`query_parents_for_strategy`、`cancel_strategy_parent`、`fence_strategy_parents`、`pause_strategy_parents`、`resume_strategy_parents`、`cancel_strategy_parents_for_stop_or_handover` | ~830 |
| `smart_order_manager/recovery.rs` | L2119–3990 | 账户级暂停/恢复与启动崩溃恢复：`on_halt`、`on_resume` / `on_resume_parked_only`、`wake_driver_for_pending_resume` / `complete_pending_resume_if_ready`、`recover_from_db`、`complete_deferred_startup_recovery`、`reconcile_halted_parent_on_recovery` | ~1,870（后续 PR-5 可再压缩 40%+） |
| `smart_order_manager/driver.rs` | L4528–5882, L6018–6122 | 单线程事件循环与动作执行器：`run_driver_loop`、`handle_bus_event`、`handle_order_event`、`tick_all_active`、`step_single_parent`、`execute_actions`、`fail_child_sync`、`next_driver_sleep` | ~1,460 |
| `smart_order_manager/emergency.rs` | L5883–6017 | `impl EmergencyStopParticipant for SmartOrderManager`（`participant_name`、`freeze_and_cancel_pending`） | ~140 |

**关键防退化守卫（PR-2 评审红线）**：
- 每个 `async fn`（主要集中在 `submit_cancel.rs`、`strategy.rs`、`persistence.rs`、`recovery.rs`、`driver.rs`）进入 `.await` 前，必须通过显式词法作用域 `{ let mut st = self.state.borrow_mut(); ... }` 释放 `RefCell` 借用；建议在 `state.rs` 中提供轻量辅助方法 `with_state` / `with_state_mut` 收拢借用作用域，从写法上根除跨 `.await` `BorrowMutError`。

---

## 三、P0-2：切断 `velo-storage -> velo-venues` 反向依赖（PR-3）

### 3.1 现状诊断与为什么不能下沉到 `velo-venues-core`

经源码审计，[crates/velo-storage/Cargo.toml](../../crates/velo-storage/Cargo.toml) 依赖 `velo-venues` 的**全部原因仅限 3 个符号**：
1. `velo_venues::IntentPersistenceFence`（定义在 [vendor/nautilus-hyperliquid/src/velo.rs](../../vendor/nautilus-hyperliquid/src/velo.rs#L697)）
2. `velo_venues::IntentPersistenceWriter`（定义在 [vendor/nautilus-hyperliquid/src/velo.rs](../../vendor/nautilus-hyperliquid/src/velo.rs#L705)）
3. `velo_venues::derive_cloid_hex`（定义在 [crates/velo-venues/src/lib.rs](../../crates/velo-venues/src/lib.rs#L46)，底层是 `keccak256(cid)[..16]` 十六进制编码）

**为什么不能直接把它们放进 `crates/velo-venues-core`？**
- [crates/velo-venues-core/Cargo.toml](../../crates/velo-venues-core/Cargo.toml#L9) 依赖了重型的 `parquet`（用于 `historical.rs` 解码）。
- 若把 `IntentPersistenceFence` 和 `OrderGate` 放入 `velo-venues-core`，将导致 `velo-storage` 与 `vendor/nautilus-hyperliquid` 被迫传递依赖 `parquet`，反向污染编译图。

### 3.2 解决方案：新建 Level-0 轻量基础库 `crates/velo-exec-guard`

在 Workspace 根目录新增 `crates/velo-exec-guard`（加入顶层 `Cargo.toml` `members` 与 `[workspace.dependencies]`）：

```toml
# crates/velo-exec-guard/Cargo.toml
[package]
name = "velo-exec-guard"
version.workspace = true
edition.workspace = true
rust-version.workspace = true

[dependencies]
dashmap = "6" # 与 vendor/nautilus-hyperliquid 锁定的版本对齐
futures-util = "0.3"
nautilus-model.workspace = true
thiserror.workspace = true
tokio = { workspace = true, features = ["sync", "time"] }
```

> 零 `parquet`、零 `rusqlite`、零 `nautilus-live`、零 `nautilus-network`、零 `alloy`、零 `v8`。

#### `crates/velo-exec-guard/src/` 模块结构

| 文件 | 迁入的核心内容 | 迁移来源 |
| :--- | :--- | :--- |
| `src/lib.rs` | 统一重导出三大子模块 | 新建 |
| `src/order_guard.rs` | `OrderDenial`、`OrderGateState`、`OrderGate`、`OrderGuard`、`GuardedPost`（原样迁出，保留所有 `OrderDenial::code()` 字符串与代次逻辑） | [vendor/nautilus-hyperliquid/src/websocket/order_guard.rs](../../vendor/nautilus-hyperliquid/src/websocket/order_guard.rs) |
| `src/persistence_fence.rs` | `FailedSeqRange`、`PersistenceWatermark`、`IntentPersistenceFence`、`IntentPersistenceWriter`、`PersistenceBarrier`（原样迁出，保留 256 失败区间隔离与 `verified` latch） | [vendor/nautilus-hyperliquid/src/velo.rs](../../vendor/nautilus-hyperliquid/src/velo.rs#L589-L1007) |
| `src/client_order_tag.rs` | 定义交易所客户单号外部关联标签契约 `ClientOrderTagEncoder` trait（见下方设计） | 替代 `velo_venues::derive_cloid_hex` 硬耦合 |

#### `ClientOrderTagEncoder` 设计（解耦 `derive_cloid_hex`）

不同交易所对客户端订单关联 ID 的编码规则各不相同（Hyperliquid 是 `keccak256(cid)[..16]` 128-bit `0x` 前缀 hex；Binance/OKX 则是字符集受限的 32/36 字节 `newClientOrderId` / `clOrdId`）：

```rust
// crates/velo-exec-guard/src/client_order_tag.rs
use std::fmt::Debug;
use nautilus_model::identifiers::ClientOrderId;

/// 将 Nautilus ClientOrderId 确定性映射为交易所线缆侧关联标签（如 Hyperliquid 的 128-bit hex cloid），
/// 存入 `order_intents.cloid` 列供启动对账与紧急熔断识别所有权。
pub trait ClientOrderTagEncoder: Debug + Send + Sync + 'static {
    fn encode(&self, client_order_id: ClientOrderId) -> String;
}

/// 默认透传实现（供未定制哈希编码的交易所或纯存储单元测试使用）
#[derive(Clone, Copy, Debug, Default)]
pub struct PassthroughTagEncoder;

impl ClientOrderTagEncoder for PassthroughTagEncoder {
    fn encode(&self, client_order_id: ClientOrderId) -> String {
        client_order_id.as_str().to_owned()
    }
}
```

- 在 `crates/velo-venues/src/plugin.rs` 的 `VenuePlugin` trait 上新增方法：
  ```rust
  fn client_order_tag_encoder(&self) -> Arc<dyn ClientOrderTagEncoder> {
      Arc::new(PassthroughTagEncoder)
  }
  ```
- `HyperliquidPlugin` 返回 `Arc::new(HyperliquidCloidEncoder)`（内部调用 `Cloid::from_client_order_id(cid).to_hex()`，与现网字节级完全一致）。
- `VeloIntentDatabase` 新增 `open_with_tag_encoder(path, env, account_id, encoder: Arc<dyn ClientOrderTagEncoder>)`，在 `apps/velod/src/main.rs::ProductionLiveHostFactory` 与 `live_host/builder.rs` 中直接从 `VenueRegistry::get(&venue)?.client_order_tag_encoder()` 注入。
- **平滑过渡**：`VeloIntentDatabase::open(...)` 在 `velo-storage` 内部默认使用 `PassthroughTagEncoder`（同时提供 `VeloIntentDatabase::open_with_tag_encoder` 给所有实盘路径与需要验证 Hyperliquid `cloid` 字节等价性的测试）。`crates/velo-storage/src/intent_db/tests.rs:86` 中的 Hyperliquid `Cloid` 黄金等价测试迁至 `apps/velod/tests/step_03.rs` 或 `crates/velo-venues`，彻底断绝 `velo-storage` 对 `velo-venues` 的依赖。

#### `vendor/nautilus-hyperliquid` 同步瘦身（PR-3 内完成）
- 在 `vendor/nautilus-hyperliquid/Cargo.toml` 中添加路径依赖 `velo-exec-guard = { path = "../../crates/velo-exec-guard" }`。
- `vendor/nautilus-hyperliquid/src/websocket/order_guard.rs` 瘦身为重导出 `pub use velo_exec_guard::{GuardedPost, OrderDenial, OrderGate, OrderGateState, OrderGuard};`。
- `vendor/nautilus-hyperliquid/src/velo.rs` 删除 L589–L1007，替换为 `pub use velo_exec_guard::{FailedSeqRange, IntentPersistenceFence, IntentPersistenceWriter, PersistenceBarrier, PersistenceWatermark};`。
- **立刻收益**：`vendor/nautilus-hyperliquid` 减少 ~650 行侵入式补丁代码，且 `velo-venues` / `velod` 原有 import 路径零破坏。

---

## 四、P1-1：沉淀通用执行保护中间件 & 清除 Hyperliquid 形状泄漏（PR-4）

### 4.1 子项 A：将 `ActionWriter` 通用化为 `velo_exec_guard::action_queue::GuardedActionWriter`

#### 现状痛点
[vendor/nautilus-hyperliquid/src/websocket/action_writer.rs](../../vendor/nautilus-hyperliquid/src/websocket/action_writer.rs)（281 行）实现了一套出站有界并发排程器，其核心不变量对**所有交易所（WebSocket Post 或 REST HTTP）完全通用**：
- 有界排队（`MAX_QUEUED_ACTIONS = 256`）+ 全局在途并发信号量（`slots: Semaphore`）
- 通过 `claimed: Arc<AtomicBool>` 原子区分 **`BeforeDispatch`（未发出，100% 安全未触网）** 与 **`AfterDispatch`（可能已触网，进入 `OutcomeUnknown` 查单流）**
- 在真正触网前的最后一刻复检 `OrderGuard::check()`、连接 epoch、超时 `deadline` 与调用方 `CancellationToken`

但它目前直接耦合了 `HyperliquidWsRequest`、`PostRequest`、`PostResponse`、`PostRouter`、`WebSocketRateLimits`、`WebSocketClient`，导致接入 Binance/OKX 时必须整份复制重写。

#### 目标抽象设计（落入 `crates/velo-exec-guard/src/action_queue.rs`）

```rust
// crates/velo-exec-guard/src/action_queue.rs

/// 严格区分触网前拒单（安全，零重复风险）与触网后异常（状态未知，需对账）
#[derive(Debug)]
pub enum GuardedDispatchError<E> {
    BeforeDispatch(OrderDenial),
    BeforeDispatchTransport(E),
    AfterDispatch(E),
}

/// 由各交易所适配器实现的最小传输契约
pub trait ActionTransport: Send + Sync + 'static {
    type Prepared;   // 已序列化待发帧（如 String JSON / Bytes / SignedHttpReq）
    type Response: Send + 'static;
    type Error: Send + 'static;
    type Permit: Send + 'static; // 交易所侧配额/槽位守卫（如 PostRouter 槽位）

    /// 等待交易所侧限频与响应槽位（不消耗外部请求配额，支持在 select! 中被 guard 取消）
    fn reserve_venue_capacity(
        &self,
        action_id: u64,
    ) -> impl Future<Output = Result<Self::Permit, Self::Error>> + Send;

    /// 注册响应路由并返回响应接收通道（所有权独立于调用方 deadline）
    fn register_response(
        &self,
        action_id: u64,
        permit: Self::Permit,
        action_slot: OwnedSemaphorePermit,
        connection: OrderGuard,
    ) -> impl Future<Output = Result<oneshot::Receiver<Result<Self::Response, Self::Error>>, Self::Error>> + Send;

    /// 当触网前检查失败时撤销注册并归还槽位
    fn cancel_registration(&self, action_id: u64) -> impl Future<Output = ()> + Send;

    /// 真正执行底层发送（返回 Err 时显式告知是 BeforeDispatch 还是 AfterDispatch）
    fn send_prepared(
        &self,
        prepared: Self::Prepared,
        epoch: u64,
    ) -> impl Future<Output = Result<(), GuardedDispatchError<Self::Error>>> + Send;

    fn is_epoch_active(&self, epoch: u64) -> bool;
}
```

- **`GuardedActionWriter<T: ActionTransport>`** 完整封装：
  - `open_queue()` / `close_queue()`（`ArcSwapOption<mpsc::Sender>`）
  - `submit(id, prepared, epoch, timeout, order_guard) -> Result<T::Response, GuardedDispatchError<T::Error>>`
  - `run(queue, transport)` 串行消费与 `claimed` 原子交接逻辑
- **Hyperliquid 侧改动**：[vendor/nautilus-hyperliquid/src/websocket/action_writer.rs](../../vendor/nautilus-hyperliquid/src/websocket/action_writer.rs) 缩减为约 70 行的 `HyperliquidWsTransport` 实现（桥接 `PostRouter` + `WebSocketRateLimits` + `WebSocketClient::send_text_on_connection`）。
- **文案去单所化**：更新 `OrderDenial` 的 `#[error(...)]` 显示文案（如将 `"Hyperliquid execution disconnected..."` 改为 `"Venue execution disconnected..."`），**但严格保留 `OrderDenial::code()` 的全部 8 个机器错误码不变**（`execution_disconnected`、`execution_recovering`、`strategy_market_disconnected`、`risk_paused`、`execution_queue_full`、`execution_queue_timeout`、`risk_price_guard`）。

---

### 4.2 子项 B：抽离 `VenueOrderRules` 与 `VenueCapabilities`，消除 `velo-engine-core` 的 Hyperliquid 耦合

#### 现状盘点
当前 [crates/velo-engine-core/src/params.rs](../../crates/velo-engine-core/src/params.rs) 与 [order_planner.rs](../../crates/velo-engine-core/src/order_planner.rs) 隐含了 4 处 Hyperliquid 特有假设：
1. `derive_market_order_limit_price` 硬编码了 Hyperliquid 的 **5 位有效数字舍入**（`round_to_sig_figs(value, 5)`）。
2. 默认市价滑点 `DEFAULT_MARKET_ORDER_SLIPPAGE_BPS = 50` 写死为全局常量。
3. 无数量 `stop` 与 `protect` 直接编码 Hyperliquid 的 `PARAMS_GROUPING = "positionTpsl"` + `PARAMS_CLOSE_POSITION = true`。
4. `OrderPlanner` 无条件允许规划 `NativeTwap`、`TrailingStop` 与单次 50 腿 `Batch`，未按交易所能力表前置校验。

#### 目标设计（落入 `crates/velo-exec-guard/src/venue_rules.rs`）

> [!TIP]
> 将 `VenueOrderRules` 与 `VenueCapabilities` 放入零重依赖的 `crates/velo-exec-guard`（而非依赖 `parquet` 的 `velo-venues-core`），可让 `velo-engine-core` 与 `velo-venues` 共同直接引用，同时保持 `velo-engine-core` 零 `parquet` 传递依赖。

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MarketOrderPriceRounding {
    /// Hyperliquid 永续/现货规则：先按有效数字舍入（5 sig figs），再按方向对齐小数精度
    SignificantFigures { sig_figs: u32 },
    /// 通用中心化交易所规则（Binance/OKX/Bybit）：严格按 price_increment 向上(买)/向下(卖)取整
    TickIncrement,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenueCapabilities {
    pub supports_native_twap: bool,
    pub native_twap_min_minutes: u32,
    pub native_twap_max_minutes: u32,
    pub supports_trailing_stop: bool,
    pub supports_whole_position_tpsl: bool,
    pub max_batch_orders: usize,
    pub max_scale_orders: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VenueOrderRules {
    pub default_market_slippage_bps: u32,
    pub max_slippage_bps: u32,
    pub market_price_rounding: MarketOrderPriceRounding,
    pub capabilities: VenueCapabilities,
}

impl VenueOrderRules {
    pub const fn hyperliquid_default() -> Self { ... }
}
```

**接入方式**：
- `PlanContext<'a>` 新增字段 `pub venue_rules: VenueOrderRules`（提供兼容构造默认 `VenueOrderRules::hyperliquid_default()` 避免一次性改动存量测试）。
- `VenuePlugin` trait 新增 `fn order_rules(&self) -> VenueOrderRules;`；`LiveNodeContext`、`ReplayJobManager`、`velo-runner` 在构造 `PlanContext` 时从当前 `VenuePlugin` 传入真实规则。
- `OrderPlanner` 根据 `ctx.venue_rules.capabilities` 在规划期即 fail-closed 拒绝目标交易所不支持的能力（如某所不支持 `NativeTwap` 或单批上限仅 20 腿时直接返回清晰 `unsupported_on_venue` 错误），而 `derive_market_order_limit_price` 按 `market_price_rounding` 分发计算。
- 保留 [apps/velod/tests/step_10.rs](../../apps/velod/tests/step_10.rs#L2225) 中的 Hyperliquid 规则黄金等价性测试，并补充 `TickIncrement` 规则单测。

---

## 五、P1-2：收敛 Smart Orders 双轨宿主 & 打通多标的回测执行链路

### 5.1 PR-5：抽出 `SmartOrderLedger` 收敛 `SmartOrderManager` 与 `ReplaySmartOrders`

#### 双轨重复逻辑审计

对比 [apps/velod/src/smart_order_manager.rs](../../apps/velod/src/smart_order_manager.rs) 与 [crates/velo-engine-core/src/backtest_host.rs](../../crates/velo-engine-core/src/backtest_host.rs#L2098-L3325)（`ReplaySmartOrders`），双方存在 **6 块高度重合的核心业务规则**（约 1,000+ 行镜像代码），一旦漏改任意一侧就会产生“回测通过、实盘行为漂移”的隐患：

| 公共逻辑域 | `SmartOrderManager` (Live/Paper) | `ReplaySmartOrders` (Replay/Backtest) | 收敛后的归属 |
| :--- | :--- | :--- | :--- |
| 父单存储、ID 分配、按策略/品种过滤查询 | `ManagerState.parents` + `query_parents*` | `ReplaySmartOrders.parents` + `summaries` / `query_strategy_parents` | `SmartOrderLedger` |
| 策略 3 元组围栏 `(strategy_id, owner_epoch, run_epoch)` | `fenced_instances` + `fence_strategy_parents` | `fenced_instances` + `is_instance_fenced` | `SmartOrderLedger` |
| 子单映射表 `ClientOrderId -> ChildTrack` 与事件分发 | `children` + `handle_order_event` | `children` + `drain_events` / `handle_strategy_child_event` | `SmartOrderLedger` |
| 父算法风险预算池预占/子单扣减/终态释放 | 调用 `RiskAdmissionGate::{reserve,allocate,settle,release}_parent_algo` | 完全相同的 `RiskAdmissionGate` 4 个调用 + `reserved_parent_ids` 追踪 | `SmartOrderLedger` |
| 策略 Pause / Resume / Stop / Handover 批量状态转移 | `pause/resume/cancel_strategy_parents*` | `pause/resume/fence_and_cancel_strategy_*` | `SmartOrderLedger` |
| 账户级 Halt / Resume 对本地父单的开仓阻断与 `LocalTwap` 重排 | `on_halt` / `on_resume` | `pause_opening` / `resume_paused` | `SmartOrderLedger` |

**真正不同的仅是外围 IO 壳**：
- **Live/Paper 壳（`apps/velod/src/smart_order_manager/`）**：异步 SQLite 写前落盘 + `committed_parents` 可见性缓存 + 终态落盘失败重试 + `msgbus` 报价/订单订阅 + `run_driver_loop` 定时唤醒。
- **Replay/Backtest 壳（`backtest_host/replay_smart_orders.rs`）**：同步模拟时钟驱动（零 SQLite）+ 通过 `VeloManualDesk` / `VeloStrategyBridge` 立即提交子单。

#### 目标设计：纯同步 `SmartOrderLedger` + 指令模式（`SmartOrderEffect`）

在 `crates/velo-engine-core/src/smart_order_host.rs` 中建立共享宿主核心：

```mermaid
flowchart LR
    subgraph CORE["crates/velo-engine-core/src/smart_order_host.rs (单源真相)"]
        LEDGER["SmartOrderLedger\n- parents: BTreeMap(String -> SmartOrderParent)\n- children: HashMap(ClientOrderId -> ChildTrack)\n- fenced_instances: HashSet(strategy, owner_epoch, run_epoch)\n- reserved_parent_ids: HashSet(String)\n统一驱动 SmartOrderParent + RiskAdmissionGate"]
        EFFECTS["Vec of SmartOrderEffect\n- SubmitChild (parent_id, owner, order, params, notional)\n- CancelChild (parent_id, client_order_id)\n- NotifyStrategyEvent (owner, summary)\n- PersistParent (parent_id, snapshot, terminal)\n- ReleaseQuotePin (instrument_id)"]
        LEDGER --> EFFECTS
    end

    subgraph LIVE_SHELL["apps/velod/src/smart_order_manager/*"]
        L_EXEC["异步执行器:\nSQLite 写前落盘 & 可见性缓存\nVeloManualDesk / VeloStrategyBridge 实盘提交\nmsgbus 报价订阅 & driver_loop"]
    end

    subgraph REPLAY_SHELL["crates/velo-engine-core/src/backtest_host.rs"]
        R_EXEC["事件时钟同步执行器:\n忽略 PersistParent\n同步推进 BacktestEngine 撮合"]
    end

    EFFECTS --> L_EXEC
    EFFECTS --> R_EXEC
```

**实施要点**：
1. `SmartOrderLedger` **不依赖 `tokio` 或 SQLite**，所有状态变迁方法（`register_parent`、`on_tick`、`on_child_event`、`request_cancel`、`pause_strategy`、`resume_strategy`、`fence_instance`、`on_account_halt`、`on_account_resume`）均为纯同步方法，统一调用 `RiskAdmissionGate` 完成预算预占/结算，并返回确定性的 `Vec<SmartOrderEffect>`。
2. `SmartOrderManager` 侧的“写前落盘 + 失败回滚”机制通过两阶段调用保持 100% 原有语义：`prepare_submit_parent` -> 异步 SQLite 落盘 -> `commit_prepared_parent` / `abort_prepared_parent`；以及 `rollback_undispatched_submit` 统一收口到 `SmartOrderLedger`。
3. 预期效果：`ReplaySmartOrders` 从 ~1,300 行压缩到 ~350 行；`smart_order_manager` 侧再减重 ~1,500 行；未来新增 `Iceberg` / `Vwap` 等算法只需在 `crates/smart-orders` + `smart_order_planner` 实现一次，Live/Paper/Replay/Backtest 四端同步生效。

---

### 5.2 PR-6：打通 `Catalog` / `MarketMerge` -> `BacktestHost` 多标的执行链路

#### 现状缺口（紧接 PR #48）
PR #48 已交付 `crates/replay` 的 `Catalog`、`Source::{L2Book, Trades, Bars}`、`MarketMerge` 和 `strategy_wire` v2，但执行引擎 [crates/velo-engine-core/src/backtest_host.rs](../../crates/velo-engine-core/src/backtest_host.rs) 仍存在 5 处单标的硬限制：
1. `BacktestDataSource::instrument(&self) -> &InstrumentAny`（[backtest_host.rs:109](../../crates/velo-engine-core/src/backtest_host.rs#L109)）仅允许注册单个合约。
2. `BacktestRunConfig` 与 `ReplayJobManager` 围绕单个 `parquet_path` 和单个 `default_instrument` 构建。
3. `track_drawdown`（[backtest_host.rs:1741](../../crates/velo-engine-core/src/backtest_host.rs#L1741)）仅订阅单个 `instrument_id` 的 quote 和 position 事件，多标的持仓时浮盈亏和最大回撤会漏算其他标的。
4. `VeloStrategyBridge` 在 `BridgeMode::Backtest` 下仅以单标的 `pending_deltas` 缓存两阶段帧边界，多标的归并流中不同标的的 `BookDeltas` / `Quote` / `Trade` / `Bar` 需要按 `InstrumentId` 独立维护 `pending_deltas: HashMap<InstrumentId, OrderBookDeltas>` 并保持跨标的时间序确定性。
5. `velo-runner run`（[backtest_cli.rs](../../apps/velo-runner/src/backtest_cli.rs)）和 `velod` 的 `replay input` 尚未暴露 `--catalog` 多标的入口。

#### 改造方案设计

1. **升级 `BacktestDataSource` 与 `BacktestDataStream`（向后兼容旧单文件 Parquet）**：
   ```rust
   pub trait BacktestDataSource: Send {
       /// 返回本次回测/回放涉及的全部合约（至少 1 个）
       fn instruments(&self) -> &[InstrumentAny];

       /// 向后兼容便捷访问器（主标的）
       fn primary_instrument(&self) -> &InstrumentAny {
           &self.instruments()[0]
       }

       fn open_stream(
           self: Box<Self>,
           spec: &BacktestInputSpec, // enum: SingleParquet { path, from, to } | Catalog { path, required_sources, from, to }
           chunk_frames: usize,
       ) -> anyhow::Result<Box<dyn BacktestDataStream>>;
   }
   ```
   - 保留现有 `ReplayBacktestSource<D>` 实现（单 Parquet 文件路径零破坏）。
   - 新增 `CatalogBacktestSource`（落入 `apps/velo-runner/src/replay_source.rs` 与 `apps/velod/src/engine_adapters.rs`）：调用 `velo_replay::Catalog::load` + `Catalog::open(from, to, required_sources)` 拿到 `MarketMerge`，按 `ts_visible` 严格确定性归并输出：
     - `Payload::Book { deltas, quote }` -> `[Data::BookDeltas, Data::Quote]`（仍严格维持 Deltas 在前、Quote 在后的两阶段不变量）
     - `Payload::Trade(trade_tick)` -> `[Data::Trade(trade_tick)]`
     - `Payload::Bar(bar)` -> `[Data::Bar(bar)]`

2. **升级 `BacktestHost` 多标的引擎装配与组合盯市**：
   - `run_engine_thread` 遍历 `source.instruments()` 逐一调用 `engine.add_instrument(inst)`。
   - **组合级 `track_drawdown`**：
     - 订阅所有已注册标的的 `switchboard::get_quotes_topic(inst_id)`，维护 `HashMap<InstrumentId, QuoteTick>` 最新报价表；
     - 任一标的触发 `PositionEvent` 或 `QuoteTick` 时，基于账户总余额 + `portfolio.unrealized_pnl_for_account(&venue)`（遍历全部活跃持仓标的）计算全账户权益并喂给 `ReturnBucketAccumulator`，确保多标的组合 Sharpe / MaxDrawdown 精确无漏。
   - **多标的 `VeloStrategyBridge`（`BridgeMode::Backtest`）**：
     - 将 `pending_deltas: Option<OrderBookDeltas>` 升级为 `pending_deltas: HashMap<InstrumentId, OrderBookDeltas>`；
     - 在 `on_book_deltas(deltas)` 中仅刷新目标标的（或全部到期 `eligible_ts_ns <= ts_ns` 的）`NextFrameCommandBuffer`；
     - 在 `on_trade` / `on_bar` 到达时同步走 `BacktestStepInput` 投递给策略（PR #48 已在 `BacktestStepInput` 与 `InProcessBacktestStepHandler` 支持按标的路由和 `bar_type` 索引，此处完成最后一公里串联）；
     - 同步确保 `BacktestEngine` 线程内 `VeloStrategyBridge` 的 `on_start` 为策略绑定的**全部** `subscribed_instruments` 订阅 `book_deltas` / `quotes` / `trades` / `bars`。

3. **多标的 `ReplaySmartOrders` 与手动命令路由**：
   - 借助 PR-5 抽出的 `SmartOrderLedger`，`ReplaySmartOrders` 天然按 `parent.instrument_id` 存储和订阅多标的盘口报价，在 `drive_manual_replay_smart_orders` 中仅需按事件所属 `instrument_id` 触发对应父单 `on_tick`。
   - `ReplayJobManager::resolve_instrument` 从单 `default_instrument` 升级为按 `Catalog` 的规范 ID + aliases 查找全量已加载合约表。

4. **CLI 与 Runner 入口对接**：
   - `velo-runner run` 新增 `--catalog <path>`（与 `--parquet` 互斥）及可重复的 `--bind <role=symbol>`，与 PR #48 的 `crates/velo-command/src/binding.rs` 直接对接。
   - `velo bt opt`（[apps/cli/src/opt.rs](../../apps/cli/src/opt.rs)）透传 `--catalog` / `--bind`，实现多标的策略的并行参数优化与两阶段 Holdout 验证。
   - `velod` 的 `replay input` DSL 扩展支持 `replay input catalog "<path>" from <ms> to <ms> [speed <x>]`。

---

## 六、测试验收矩阵与风险控制

### 6.1 分 PR 必跑回归验证命令

| 阶段 | 验证命令 | 必须通过的专项校验 |
| :--- | :--- | :--- |
| **PR-1 (`risk_gate` 拆分)** | `cargo test -p velo-engine-core risk_gate` + `cargo test -p velod --test p0_1_safety_hardening --test p0_2_compound_recovery --test step_10` | 9 重锁存器、价格保护、敞口去重、Amend/TWAP/算法池单测与集成测试零失败 |
| **PR-2 (`smart_order_manager` 拆分)** | `cargo test -p velod --test t1_1_smart_orders --test a2b_strategy_smart_orders_isolation --test p0_2_compound_recovery` | 智能单提交/撤单可见性、策略隔离、崩溃恢复、`nuke` 冻结全绿 |
| **PR-3 (`velo-exec-guard` 建库)** | `cargo test -p velo-exec-guard -p velo-storage -p velo-venues` + `cargo test -p velod --test step_03 --test step_06 --test startup_intent_cleanup --test phase2_live_node` | **依赖断言**：`cargo tree -p velo-storage` 输出中不含 `velo-venues`、`nautilus-hyperliquid`、`alloy`、`parquet` |
| **PR-4 (`GuardedActionWriter` + `VenueOrderRules`)** | `cargo test --workspace` + `cargo test -p velod --test step_10 --test phase2_live_node` | Hyperliquid `ActionWriter` 断连/队列满/超时/取消语义 100% 保持；`OrderDenial::code()` 零改动；`derive_market_order_limit_price` 与线上规则字节等价 |
| **PR-5 (`SmartOrderLedger` 收敛)** | `cargo test -p velo-engine-core -p velod --test t1_1_smart_orders --test a2b_strategy_smart_orders_isolation --test phase4_e2e_backtest_replay_paper` | 新增 **Live vs Replay 行为等价性对照测试**（相同行情与 Chase/Swarm/LocalTwap 指令产生一致子单序列与终态） |
| **PR-6 (多标的 `BacktestHost`)** | `cargo test -p velo-replay -p velo-engine-core -p velo-runner --test headless_backtest --test strategy_wire_host --test perf_benchmarks` + `cargo test -p velo-cli --test backtest_opt` | 新增双标的（如 BTC+ETH）`Catalog`（L2+Trades+Bars）端到端回测、组合最大回撤断言、跨标的 `after` 交易链与 `ReplaySmartOrders` 测试；基准吞吐无明显回退 |

### 6.2 关键风险与缓解预案

> [!WARNING]
> **四项高关注风险及防控手段**：
> 1. **`vendor/nautilus-hyperliquid` 路径依赖兼容性**：该目录在根 `Cargo.toml` 中被 `exclude` 并通过 `[patch.crates-io]` 引入。PR-3 给它添加 `velo-exec-guard = { path = "../../crates/velo-exec-guard" }` 后，务必在根目录执行 `cargo build --locked --workspace --bins`（刷新 `Cargo.lock` 后）并验证 `cargo test --manifest-path vendor/nautilus-hyperliquid/Cargo.toml` 在独立/工作区两种视角下均能编译通过。
> 2. **`VeloIntentDatabase::open` 默认 `cloid` 编码器防误用**：在生产路径（`velod` 连接 Hyperliquid 时）绝不能误传 `PassthroughTagEncoder`，否则会导致 `order_intents.cloid` 与交易所返回的 `0x...` 128-bit hex 不匹配、触发启动对账误报孤儿单。防线：在 `ProductionLiveHostFactory` 中强绑定 `VenueRegistry::get(&venue)?.client_order_tag_encoder()`，并在 `phase2_live_node` / `startup_intent_cleanup` 中保留真实 `0x` 32-hex CLOID 断言。
> 3. **PR-5 拆分 `SmartOrderManager` 时的异步落盘竞态**：`SmartOrderManager` 里最脆弱的逻辑是 `committed_parents` 可见性缓存与 `PendingCancelPersistGuard`（防止未提交 SQLite 的状态泄露给 `query algos`）。PR-5 务必让 `SmartOrderLedger` 只管纯领域状态机与 `RiskAdmissionGate`，把提交可见性缓存留在 `velod::smart_order_manager::persistence` 中不强行抽象。
> 4. **PR-6 多标的帧边界防未来函数**：当 Catalog 归并 BTC 与 ETH 两个流时，若 `t=1000` 同时存在 BTC 的 `BookDeltas`/`Quote` 和 ETH 的 `BookDeltas`/`Quote`，必须保证 `MarketMerge` 确定性排序与 `VeloStrategyBridge` 的 `eligible_ts_ns <= ts_ns` 刷单逻辑不会让 `t=1000` 触发的同时间戳订单在同一时间戳 `t=1000` 成交（当 `latency_ns == 0` 时需维持严格 `frame_seq` 或先刷后收的两阶段语义）。

---

## 七、建议落地节奏

建议分 **3 个迭代冲刺** 推进，每步都可独立合入 `main` 不阻塞业务开发：
1. **Sprint 1（P0-1 + P0-2，约 3–4 天）**：并行合入 `PR-1`、`PR-2`，紧接着合入 `PR-3`（建 `crates/velo-exec-guard` 切断反向依赖）。完成后代码库模块化清晰、依赖图彻底健康。
2. **Sprint 2（P1-1，约 3–4 天）**：合入 `PR-4`（`GuardedActionWriter` + `VenueOrderRules`）。完成后系统即具备低成本接入第二家交易所（如 Binance / OKX）的底座。
3. **Sprint 3（P1-2，约 5–7 天）**：先合入 `PR-5`（`SmartOrderLedger` 收敛双轨），再合入 `PR-6`（打通 PR #48 的 `Catalog` 多标的回测/回放执行）。完成后单所到多标的、实盘到回测的整体架构闭环全部拉齐。
