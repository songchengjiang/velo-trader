# `velo-collector` 防断连、费率补齐与归档回填协议架构设计（v4）

> [!NOTE]
> **文档状态**：v4 架构与验收定稿（对齐用户决策 `dm-ai-matrix+usr_1624d0bf77014f17b22524346461d217#913`：`phased_zero_cost_first` —— 先防漏补费率，预留归档）  
> **设计基线**：`origin/main`（`e7a32152c8f7c6ac952ed08519fac42ec32c4486`），承接 [realtime-market-data-collector.md](realtime-market-data-collector.md)（v3）  
> **本期范围**：零额外外部费用（**不引入** AWS S3 Requester Pays 或第三方付费归档源）；聚焦 ① 彻底修复线上重启 5 分 36 秒缺口根因及优雅停机缺陷、② 单机主备双 WS 热备防断连、③ 官方 `/info fundingHistory` 自动巡检与幂等手动补齐、④ 索引安全修订协议（兼容 HTTP ETag/CDN 缓存与 `velo data pull` 增量感知）及实时/回填边界与归档扩展预留。

---

## 1. 架构红线与不可变约束

以下红线在实现与测试验收中**一票否决**，不得妥协：

1. **独立工程与零引擎依赖**：`tools/velo-collector/` 继续作为独立 Cargo 工程（根 `Cargo.toml` `exclude`），**零 `velo-*`、零 `nautilus-*`、零 `v8`、`deno_core`、`rusqlite`、`rmp-serde`、零 AWS SDK** 依赖；仅允许复用现有依赖（`serde_json` 可开启内置 `raw_value` feature，零新增 crate）。
2. **Nautilus `=0.69.0` 字节级原生兼容**：`OrderBookDepth` 与 `TradeTick` Parquet 的列序、`Decimal128(38,16)`、`Timestamp(ns, UTC)`、Schema Metadata 与纳秒文件名约定严格不变。
3. **`velo-backtest` 与 `catalog.json` v1 零破坏**：`crates/velo-backtest` 本期**零代码修改**；`velo data pull` 合成的本地 `catalog.json` 严格只输出纯 v1 合法键（严守 `catalog.rs` 的 `#[serde(deny_unknown_fields)]`）；`apps/cli` 保持 **0 Parquet / 0 V8 / 0 引擎 / 0 交易所 SDK**，既有 `scripts/check-production-dependencies.sh` 零修改全绿。
4. **反伪连续与证据诚实**：任何无法被证明连续的缺口必须显式封口并记录 `gaps`（保持 `next.from >= prev.to + 1`）；**严禁伪造** `settlement_oracle` 链上收据；实时分片与回填分片必须保留来源边界。
5. **存量数据零迁移升级**：所有新增 JSON 字段均带向后兼容默认值（`#[serde(default)]`），已运行实例的数据目录（如悉尼线上节点）未来升级二进制时可直接无缝恢复。
6. **离线测试与环境隔离**：全部自动化测试必须在 `VELO_CI_LOOPBACK_ONLY=1` 下通过本地 loopback Mock WS/HTTP 完成；禁止改动主工作区 `C:\Dev\velo-trader` 与线上实例 `velo-collector-syd`。

---

## 2. 模块一：上次重启 5 分 36 秒缺口复盘与恢复/优雅停机加固

### 2.1 事故根因复盘（`#896` / `codex:802ea243`）

2026-12-27 晚（北京时间 23:54:24 / UTC 15:54:24）对悉尼 `velo-collector` 执行免 Token 配置重启后，8 路 WS 订阅迅速确认且 `frames_received` 持续增长，但四个品种直至北京时间 00:00:00.476（UTC 16:00:00.476）才重新建仓写盘，造成 **5 分 36 秒**行情缺口。经逐行核查 `origin/main` 源码，定位出 **1 处直接致障缺陷 + 3 处高危关联隐患**：

| 编号 | 位置（`origin/main`） | 源码缺陷 | 实际后果 |
| --- | --- | --- | --- |
| **RC-1（直接根因）** | [recovery.rs:83](../../tools/velo-collector/src/storage/recovery.rs#L83)<br>[index.rs:148-156](../../tools/velo-collector/src/index.rs#L148-L156)<br>[publish.rs:173](../../tools/velo-collector/src/storage/publish.rs#L173) | `FundingPoller` 在 `15:00:30 UTC` 拉取当小时资金费后，以半开区间 `[15:00:00, 16:00:00)` 写入 `Funding` 分片（`to` 超前当前时钟 59.5 分钟）。`DailyIndex::coverage_bounds()` 遍历全部流导致 `manifest.instruments[i].to = 16:00:00 UTC`。随后 `recovery.rs` 第 83 行以 `let mut max_to = inst.to;` 初始化 `last_to_by_instrument`，污染了后续仅筛选 `L2Book` 的循环！重启后 `writer.rs` 第 398 行 `book.time_ms <= prev_to` 静默丢弃 `[15:54:24, 16:00:00]` 的所有 L2/Trades 帧（极端若在 `:00:31` 重启将丢弃长达 **59 分 29 秒**），且恢复后记录的缺口错误起点为 `16:00:00.000` 而非 `15:54:24.xxx`！ | **每次整点资金费已发布后的重启都会丢失直至下一整点的全部行情**，且 `velo data pull --last 30m` 也会因 `manifest.to` 超前未来而算错窗口。 |
| **RC-2（高危停机丢数据）** | [main.rs:416-447](../../tools/velo-collector/src/main.rs#L416-L447)<br>[funding.rs:94-110](../../tools/velo-collector/src/ingest/funding.rs#L94-L110)<br>[publish.rs:248](../../tools/velo-collector/src/storage/publish.rs#L248) | `SIGTERM` 停机先串行 `await` `ws_tasks` → `funding_task` → `meta_task` → `ops_task`，**最后才向 `writer_tasks` 发 `ControlCmd::Shutdown`**。而 `ops_task` 内的 `prune_expired_days(..., 60s)` 睡眠、`funding_task` 内的 `TokenBucket::acquire` 与 HTTP 请求、`ws_tasks` 内的 `sink.send(Close)` 均未受 `shutdown` 及时中断。一旦辅助任务阻塞超过 10s 总预算，`drain` 超时直接执行 `remove_dir_all(".staging")`，**未封口的活跃 Parquet 分片（最长 15~60 分钟数据）将被彻底删除，且因 `.staging` 被清空导致下次启动误判为干净重启**！ | 停机恰逢清理宽限或 REST 阻塞时发生静默大段数据丢失。 |
| **RC-3（规格重叠隐患）** | [publish.rs:174](../../tools/velo-collector/src/storage/publish.rs#L174)<br>[index.rs:159-177](../../tools/velo-collector/src/index.rs#L159-L177) | `commit_funding_shard` 直接调用 `daily.upsert_spec(period_ms, period_ms + HOUR_MS, sz_decimals)` 写入整小时规格；若该小时内发生 `szDecimals` 变更，会与细粒度行情 `SpecSpan` 重叠，导致 `velo-backtest` `Catalog::load` 报错 `missing or overlapping specs`。 | 跨精度变更小时写入或回填资金费后回测无法加载目录。 |
| **RC-4（静默丢帧盲区）** | [ws.rs:629](../../tools/velo-collector/src/ingest/ws.rs#L629)<br>[writer.rs:397-403](../../tools/velo-collector/src/storage/writer.rs#L397-L403) | `frames_received` 在进入 `mpsc` 前即递增，`writer.rs` 因 `waiting_for_l2` 或 `book.time_ms <= prev_to` 丢帧既无独立计数器也无超时告警，导致 5m36s 零写盘期间 `/healthz` 200 且指标看似正常。 | 故障只能靠人工盯分片文件发现。 |

### 2.2 根治与优雅停机防缺口设计

#### A. 恢复基线与覆盖边界隔离（根治 RC-1 & RC-3）
1. **`recovery.rs` 严禁读取 `inst.to` 或 `Funding`**：
   - `last_market_to_by_instrument`（保持结构体对外含义清晰，可重命名或明确文档为 `last_market_to_by_instrument`）必须从 `0u64` 初始化，**严格只取 `ShardSource::L2Book | ShardSource::Trades` 的最大 `shard.to`**；
   - 启动时执行时钟漂移防御检查：若任意品种的 `prior_last_to_ms > now_utc_ms() + 60_000`，立即打印 `ERROR` 级别日志（仍严守不覆盖旧分片的反重叠底线，但拒绝静默黑洞）。
2. **`index.rs` 区分市场流覆盖上界与全流覆盖上界**：
   - 新增 `DailyIndex::market_coverage_bounds(&self) -> Option<(u64, u64)>`：仅计算 `L2Book | Trades` 的 `[min_from, max_to)`；
   - `Publisher::rebuild_and_write_manifest_locked()` 计算 `ManifestInstrument.{from, to}` 时优先聚合各日 `market_coverage_bounds()`，仅当该品种尚无任何行情分片（例如仅手动回填了 `funding`）时回退至 `coverage_bounds()`；
   - 效果：`manifest.json` 的 `to` 永远反映真实已发布行情上界（绝不超前 59.5 分钟），`velo data pull --last 1h` 窗口始终准确命中真实行情分片，且 `data.rs` 原本已将 `funding` 拉取范围扩至 `[floor_hour(from), ceil_hour(to))`，边缘小时资金费仍完整带回。
3. **无重叠规格补齐 `DailyIndex::ensure_spec_covered(from, to, fallback_sz)`**：
   - `commit_funding_shard` 与 `commit_funding_backfill_shard` 改用 `ensure_spec_covered`：将 `[from, to)` 减去已被现有 `self.specs` 覆盖的区间，**仅对未覆盖空档插入 `fallback_sz`**，再执行 `coalesce_specs`，数学上保证 `specs` 永远严格不重叠。

#### B. 四阶段优先级优雅停机与崩溃判别（根治 RC-2）

```mermaid
flowchart LR
    SIG["SIGTERM / Ctrl-C / 低磁盘"] --> P1["Phase 1 (≤2s)\n停 WS 采集端\nClose 限 200ms\nTokenBucket/sleep 可中断"]
    P1 --> P2["Phase 2 (≤15s · 最高优先)\n立即向全部 writer_tasks 发 Shutdown\n排空 data_rx + 刷 Parquet + sync_all\n原子发布 index & manifest"]
    P2 --> P3["Phase 3 (≤3s)\n中断/回收 funding/meta/ops/http"]
    P3 --> CHK{"Phase 2 全部 writer\n干净完成?"}
    CHK -- "是" --> CLEAN["删除 .staging/\n原子写入 .clean_shutdown"]
    CHK -- "否（超时或 I/O 失败）" --> DIRTY["严禁删除 .staging/\n不写 .clean_shutdown\n下次启动强制判 process_crash_recovery"]
```

具体工程约束：
1. **可中断辅助任务**：`TokenBucket::acquire_or_shutdown(&self, weight, &mut shutdown)`、`prune_expired_days` 宽限睡眠与 `FundingPoller` 内所有等待/请求均受 `shutdown` watch 即时唤醒退出。
2. **写盘最优先**：停机时不再等待 `funding_task`/`meta_task`/`ops_task`；先以 ≤ 2s 上限收束 `ws_tasks`（停止新帧入队），**立刻**向所有 `writer_tasks` 发送 `ControlCmd::Shutdown` 并给予独立 15s 刷盘封口预算（覆盖多币种 Parquet footer + `sync_all` + 索引发布），随后 ≤ 3s 回收辅助任务与 HTTP 服务。
3. **显式 `.clean_shutdown` 标记**：
   - `open_and_recover` 获取 `.collector.lock` 后读取并**删除** `.clean_shutdown`；
   - 定义 `had_unclean_exit = had_orphan_staging || (manifest_existed && !clean_shutdown_present)`；
   - 仅当 Phase 2 全部 `writer_tasks` 返回 `Ok` 且 `metrics.disk_healthy == true` 时，才清理 `.staging/` 并创建 `.clean_shutdown`；若停机超时或任一写盘失败，**保留 `.staging/` 且不创建 `.clean_shutdown`**，确保下次重启精确记录 `process_crash_recovery`。
4. **更新 `deploy/velo-collector.service`**：`TimeoutStopSec=30`（覆盖 2s + 15s + 3s = 20s 预算并留 10s 余量）。

#### C. 写盘可观测性与预锚点告警（根治 RC-4）
- `Metrics` 新增：`frames_written: AtomicU64`、`frames_dropped_pre_anchor: AtomicU64`、`last_written_ms: AtomicU64`；
- `CoinRunner` 处于 `waiting_for_l2` 且持续收到有效 L2 帧却被 `book.time_ms <= prev_to` 丢弃超过 15 秒时，按 30 秒节流打印 `WARN`（含 `coin`、`book_time_ms`、`last_sealed_to_ms`），彻底消除静默丢帧黑洞。

---

## 3. 模块二：单机主备双 WS 热备防断连（Active-Standby Dual WS）

### 3.1 拓扑、配额预算与配置契约

```mermaid
flowchart LR
    subgraph Up["Hyperliquid wss://api.hyperliquid.xyz/ws"]
        S0["TCP/TLS Socket · Leg 0 (Primary)\n独立 CompactBook · ping 0s/20s/40s"]
        S1["TCP/TLS Socket · Leg 1 (Standby)\n独立 CompactBook · 错峰 +500ms · ping 10s/30s/50s"]
    end

    subgraph Pool["WsPool (共享 WsRateBudget)"]
        R0["WsTask (group g, leg 0, epoch e0)"]
        R1["WsTask (group g, leg 1, epoch e1)"]
    end

    subgraph Coin["CoinRunner (单币单任务 · 零锁状态机)"]
        CH0["leg_data_rx[0] (有界 4096)"]
        CH1["leg_data_rx[1] (有界 4096)"]
        ARB["DualLegArbitrator\nactive_leg + Standby Ring Buffer\nS1~S4 反伪连续门禁 + 滚动 tid 去重"]
        BKT["ActiveBucket -> spawn_blocking Parquet Writer"]
    end

    S0 --> R0 --> CH0 --> ARB
    S1 --> R1 --> CH1 --> ARB
    ARB --> BKT
```

#### 配置扩展（向后兼容现有 `config.toml`）
- 新增枚举 `WsRedundancy`：`Single`（`"single"`）| `Dual`（`"dual"`，**默认**），支持 CLI `--ws-redundancy <single|dual>` 覆盖；
- `[ws]` 新增可选字段（均带 `#[serde(default)]`）：
  - `redundancy = "dual"`
  - `stall_failover_ms = 3000`（主路滞后健康备路超过 3s 主动热切，默认 6 个 ~500ms 盘口周期）
  - `standby_buffer_ms = 15000`（备路有界环形缓冲时间窗口，覆盖 10s `pong_timeout`）
  - `standby_stagger_ms = 500`（备路初始建连与重连错峰，避开同时握手与关联路由抖动）
  - `failover_cooldown_ms = 5000`（仅约束主动静默切换防抖，不延迟硬断连切换）

#### 订阅配额硬预算校验
- `legs = match cfg.ws.redundancy { Single => 1, Dual => 2 }`；
- 单币订阅数：`subs_per_coin = 2 * legs`（`Single` = 2，`Dual` = 4）；
- `CollectorConfig::validate()` 强校验：
  - `Dual` 模式下要求 `ws.max_connections >= 2`（否则启动报错，提示设置 `max_connections >= 2` 或 `--ws-redundancy single`）；
  - `ws.max_connections <= HARD_WS_MAX_CONNECTIONS (6)`（Hyperliquid 官方上限 10/IP）；
  - `resolve_selected_coins` 校验 `coins.len() * subs_per_coin <= ws.max_total_subs <= 750`（Hyperliquid 官方上限 1,000/IP；默认 `max_total_subs = 600` 在双路模式下支持 150 币，4 币仅占 **2 连接 / 16 订阅**）；
  - 分片组数上限 `max_groups = ws.max_connections / legs`，每组币数不超过 `(ws.max_subs_per_conn / 2).max(1)`，确保 `groups.len() * legs <= ws.max_connections`；
  - 双路共享同一个 `WsRateBudget`（`conn_per_min <= 15`、`msg_per_min <= 1000`）。

### 3.2 每币双路隔离与仲裁状态机（`DualLegArbitrator`）

1. **每路独立有界通道与 `epoch` 代次隔离**：
   - 每个币拥有 `leg_data_tx: Vec<mpsc::Sender<LegEvent>>`（`legs` 条，每条独立容量 `channel_capacity`）和共享控制通道 `ctrl_tx`（容量 32）；
   - 每条消息携带 `{ leg: u8, epoch: u64 }`；每次某路 WS 重建连接时 `epoch` 单调 `+1`；
   - `WsTask` 在全部订阅 ACK 后向所负责品种发送 `ControlCmd::LegActive { leg, epoch }`；断连/心跳超时/`ws_l2_resync`/协议错误/单路队列满时发送 `ControlCmd::LegFault { leg, epoch, reason }`；
   - `CoinRunner` 忽略 `epoch` 落后于该路当前已知代次的迟到数据帧，杜绝旧连接残留事件串台；
   - **背压隔离**：单路 `try_send` 命中 `Full` 仅触发该路 `LegFault { reason: "backpressure_overflow" }`，由仲裁器热切至健康备路；仅当双路均故障或不可证明连续时才执行全币 `backpressure_overflow` 缺口封口。
2. **每路健康态 `LegHealth`**：
   - `Disconnected`：未连接或已故障；
   - `Warming { epoch }`：已收齐 ACK，等待首条合法 `Book` 证明书态就绪；
   - `Ready { epoch, ready_since_book_ms, last_book_ms, last_recv: Instant }`：已收到至少一条合法 `Book`；
   - **备路错误隔离**：在 `standby` 路上收到非法盘口/成交（校验失败、时间戳倒退、冲突 `tid`）时，**严禁封口当前活跃会话**！仅记录 `frames_rejected`、将 `standby` 置为 `Disconnected` 并通过每路 `force_reconnect` 通知 `WsTask` 重建备路连接。
3. **有界备路环形缓冲（`StandbyBuffer`）**：
   - 存放已通过 `validate_book` / `validate_trade` 的备路帧，硬上限：`max_books = 64`、`max_trades = 4096`，按 `standby_buffer_ms = 15_000` 随主路水位推进自动剪裁（丢弃 `book.time_ms < active_last_book_ms` 及早于 `active_last_trade_ms.saturating_sub(2_000)` 的历史成交）；
   - 显式追踪 `books_evicted_after_active: bool` 与 `trades_evicted_after_active: bool`：若因容量上限被迫驱逐了 `time_ms > active_last_book_ms` 的 L2 或 `time_ms >= active_last_trade_ms` 的成交，标记为 `true`（待主路追平后复位），防止切换时出现隐性漏帧。
4. **滚动成交去重窗口（`RecentTradeWindow`）**：
   - 将原 `CoinRunner` 仅保留单个 `last_trade_ms` 的 `seen_trades` 升级为有界滚动窗口：保留最近 `max(2_000ms, 512 笔)` 的 `(time_ms, trade_id) -> (price_i128, size_i128, side)`（按最小 `time_ms` 队列淘汰，内存恒定 < 64 KiB/币）；
   - 同 `(time_ms, trade_id)` 签名一致去重，签名冲突立即触发故障封口（红线不变）。

### 3.3 双触发热切与四项反伪连续准入门禁（S1–S4）

**热切触发条件**：
- **Trigger 1（硬故障热切）**：`active_leg` 收到 `LegFault` 或发生校验异常；
- **Trigger 2（静默卡死主动热切）**：`active_leg` 未发 `LegFault`，但 `standby` 处于 `Ready`、收到真实更新使 `standby.last_book_ms > active_last_book_ms + stall_failover_ms`（默认 3,000ms），且距上次主动切换已超过 `failover_cooldown_ms`；同时通知旧主路 `WsTask` 主动重连恢复冗余。冷静市场双路同无帧时 `standby.last_book_ms <= active_last_book_ms`，绝不误切。

**无缝切换四项充要条件（全部满足才允许无缝切换，任一不满足必须执行 `seal_all_on_fault` 记缺口）**：
- **S1（切换前已重叠就绪）**：`standby` 处于 `Ready` 且 `standby.ready_since_book_ms <= active_last_book_ms`（证明断前备路已在同步接收同一实时流）；
- **S2（无缓冲驱逐空洞）**：`!standby_buf.books_evicted_after_active && !standby_buf.trades_evicted_after_active`；
- **S3（备路鲜活未超时）**：`standby.last_recv.elapsed() <= Duration::from_secs(ws.pong_timeout_secs)`（且若 Trigger 2 触发，满足 `standby.last_book_ms > active_last_book_ms`）；
- **S4（回放单调与成交无漏证明）**：
  - **L2 回放**：按时间序回放 `standby_buf.books` 中严格满足 `book.time_ms > active_last_book_ms` 的帧（`<= active_last_book_ms` 为主路已落盘重复帧，跳过），`session_seq` 延续 `+1`，单调不减；
  - **Trades 回放（关键红线）**：按时间序扫描 `standby_buf.trades`：
    - 若 `trade.time_ms < active_last_trade_ms`：查 `RecentTradeWindow`；**命中且签名一致则跳过；命中但签名冲突或未命中（证明旧主路此前曾漏发早于水位的成交！）则立刻中止无缝切换、封口旧分片并记录 `reason = "ws_failover_missed_trade"` 缺口**！
    - 若 `trade.time_ms >= active_last_trade_ms`（含**等于 `active_last_trade_ms`**！）：查 `RecentTradeWindow`，一致去重、冲突封口、未见过的同毫秒尾部成交或新毫秒成交原样写入！从而无损补齐主路断前同毫秒的半截成交批；
  - 回放完成后，切换 `active_leg = Some(standby)`，清空 `standby_buf`，递增 `metrics.ws_failovers_total`。

**双路均不可用 / 不满足 S1–S4**：
- 递增 `metrics.ws_failover_gaps_total`（若曾尝试切换），调用原有 `seal_all_on_fault(reason, false)`，强制下次会话满足 `next.from >= sealed_to + 1` 并写入显式 `GapEntry`。

**`/healthz` 与 `/metrics` 语义**：
- 维护每分片组活跃路数 `ws_group_active[g] ∈ {0, 1, 2}`：
  - `is_healthy() = disk_healthy && (groups == 0 || 所有分片组至少 1 路活跃)`；
  - `/healthz` 返回 `200 OK` 时附带冗余状态：`{"status":"ok","degraded_redundancy":false,"ws_active":2,"ws_expected":2}`（单路重连时仍 `200 OK` 且 `"degraded_redundancy":true`，避免单连接闪断触发误报警/摘流；任一组 0 路活跃或磁盘不健康返回 `503`）；
  - `/metrics` 新增：`velo_collector_ws_failovers_total`、`velo_collector_ws_failover_gaps_total`、`velo_collector_ws_degraded_groups`。

---

## 4. 模块三：`funding` 历史自动巡检与幂等手动补齐

### 4.1 Hyperliquid `/info fundingHistory` 协议与批量分页

- 请求接口：`POST /info` `{"type":"fundingHistory","coin":"<COIN>","startTime":<u64>,"endTime":<u64>}`（闭区间毫秒）；
- **分页上限与动态权重**：
  - 官方单次最多返回 **500 条**（约 20.8 天）；若 `rows.len() >= 500`，下页设 `cursor = last_row.time + 1`（强校验 `cursor > prev_cursor`，防异常上游死循环）；
  - 权重扣费对齐官方计费：请求前通过 `TokenBucket` 申请基础 **20 权重**，收到响应后按 `(rows.len() as u32) / 20` 补扣额外权重（最多 45 权重/页，远低于单小时 500 次请求的 10,000 权重）。
- **原字节证据保全（零 `settlement_oracle` 伪造）**：
  - 在 `tools/velo-collector/Cargo.toml` 启用 `serde_json = { version = "1", features = ["raw_value"] }`（零新 crate）；
  - 单小时实时拉取：直接将响应原字节过 `validate_funding_history_bytes` 后写入 `data/funding/<ID>/<period_ms>.json`；
  - 多小时批量补齐：反序列化为 `Vec<Box<serde_json::value::RawValue>>`，提取每行 `coin` 与 `time`，按 `period_ms = (time / HOUR_MS) * HOUR_MS` 分组，仅对**目标缺失小时集合**内的分组按原样字节拼接 `[<raw_obj_1>,...]`，逐一通过 `validate_funding_history_bytes` 后写入 `data/funding/<ID>/<period_ms>.json`；
  - **严格边界**：仅产出 `ShardSource::Funding`，绝不写入或伪造任何 `settlement_oracle` 文件或索引项。

### 4.2 自动巡检范围与三类触发时机

对每个已配置品种（当 `funding_history = true`）：
1. **缺失整点计算**：
   - `current_hour = (now_utc_ms() / HOUR_MS) * HOUR_MS`；
   - `audit_end_hour = if now_utc_ms() >= current_hour + 30_000 { current_hour } else { current_hour.saturating_sub(HOUR_MS) }`；
   - `earliest_local_ms` = 该品种在 `Publisher` 所有日索引中的最小 `shard.from`（若全新目录尚无任何分片，则 `audit_start_hour = audit_end_hour`，确保启动即补当前已结算整点）；
   - `retention_floor_hour` = 若配置 `retention_days`，为 `ceil_hour(now_utc_ms().saturating_sub(retention_days * DAY_MS))`；并受默认巡检回看上限 `funding_audit_max_lookback_hours = 720`（30 天，可配置）约束；
   - `audit_start_hour = floor_hour(earliest_local_ms).max(retention_floor_hour).max(audit_end_hour.saturating_sub(max_lookback * HOUR_MS))`；
   - 扫描 `[audit_start_hour, audit_end_hour]` 内所有整点 `h`：凡 `Publisher` 对应日索引不存在 `ShardSource::Funding && from == h && to == h + HOUR_MS` 的整点均列入 `missing_hours`。
2. **三大触发时机**：
   - **启动恢复巡检**：`FundingPoller::run` 启动即刻执行一次全品种 `audit_and_backfill_missing`（解决旧版漏掉当前小时及停机期间小时的问题）；
   - **WS 重连触发巡检**：`WsPool` 任一连接从断连恢复至 `Active` 时通过 `Arc<Notify>` 通知 `FundingPoller`（60 秒防抖合并），网络分区恢复后自动补全期间遗漏整点；
   - **整点轮询顺带巡检**：每小时 `:00:30 UTC` 完成当小时拉取后执行 O(1) 内存缺失扫描（无缺失零 HTTP 请求），随后调用 `seal_completed_days`。
3. **不可用历史小时防死循环**：若某历史整点 `h < now - 2 * HOUR_MS` 连续 3 轮巡检返回空数组 `[]`（如品种上币前），在进程内存中标记为 `permanently_unavailable`，不再重复消耗 REST 权重（手动 `backfill` 仍可显式重试）。

### 4.3 幂等手动补齐入口（`velo-collector backfill`）

```text
velo-collector backfill \
  --out <DIR> \
  [--config <TOML>] \
  [--coins <BTC,ETH|all>] \
  [--stream <funding>] \
  [--from <MS|RFC3339>] \
  [--to <MS|RFC3339>] \
  [--info-url <URL>] \
  [--dry-run] \
  [--json]
```

关键语义：
1. **单写者锁保护**：强制通过 `open_and_recover(&out)` 获取 `.collector.lock`；若在线 `velo-collector run` 正持有该锁，立即返回明确错误提示（避免与在线进程并发改写索引），绝不绕过锁；
2. **默认范围**：省略 `--from`/`--to` 时自动扫描 `<DIR>` 现有各品种最早分片至当前已结算整点的全部遗漏小时；指定 `--from`/`--to` 时对齐 `[floor_hour(from), floor_hour(to)]` 并钳位至 `<= audit_end_hour`；
3. **严格幂等**：已存在索引记录且磁盘文件 SHA-256 吻合的整点直接跳过（`skipped_existing++`），零网络请求、零文件改写、零 `revision` 递增；
4. **流校验**：本期仅开放 `--stream funding`；若传入 `l2` 或 `trades`，明确返回非零退出与提示“历史盘口/成交归档源将在后续阶段按需接入 `BackfillProvider`”；
5. **`--dry-run` 与 `--json`**：`--dry-run` 仅报告待补齐整点，不发 HTTP 请求、不修改磁盘；`--json` 输出机器可读摘要（`scanned_windows`、`skipped_existing`、`backfilled_shards`、`unavailable_windows`、`revised_days`）。

---

## 5. 模块四：索引安全修订协议、CDN/ETag 协同与归档 Backfill 预留

### 5.1 索引 Schema 安全演进（v1 向后兼容，零污染 `catalog.json` v1）

保持 `manifest.json` `version: 1`，采用严格加性默认字段，旧盘数据零迁移可读：

#### ① `manifest.json`（新增 `days[].revision`）
```json
{
  "version": 1,
  "instruments": [
    {
      "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
      "sz_decimals": 5,
      "from": 1766448000120,
      "to": 1766620800000,
      "days": [
        { "day": "2026-12-23", "sealed": true,  "revision": 97, "sha256": "<64 hex>" },
        { "day": "2026-12-24", "sealed": true,  "revision": 98, "sha256": "<64 hex>" }
      ]
    }
  ]
}
```
- `ManifestDay.revision: u64`（`#[serde(default = "default_revision_one")]`）：与对应 `DailyIndex.revision` 严格一致；从 `1` 开始，该日索引每次原子落盘严格 `+1`。

#### ② `index/<INSTRUMENT_ID>/<YYYY-MM-DD>.json`（修订号、来源边界、缺口治愈态、可选修订日志）
```json
{
  "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
  "day": "2026-12-24",
  "sealed": true,
  "revision": 98,
  "specs": [
    { "from": 1766534400120, "to": 1766620800000, "szDecimals": 5 }
  ],
  "shards": [
    {
      "source": "l2_book",
      "from": 1766534400120,
      "to": 1766538000000,
      "path": "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/2026-12-24T00-00-00-120000000Z_2026-12-24T00-59-59-980000000Z.parquet",
      "sha256": "<64 hex>"
    },
    {
      "source": "funding",
      "from": 1766534400000,
      "to": 1766538000000,
      "path": "data/funding/BTC-USD-PERP.HYPERLIQUID/1766534400000.json",
      "sha256": "<64 hex>",
      "origin": "backfill",
      "origin_provider": "hyperliquid_info_funding_history"
    }
  ],
  "gaps": [
    { "from": 1766539120450, "to": 1766539123890, "reason": "ws_pong_timeout" }
  ],
  "revisions": [
    {
      "revision": 98,
      "at_ms": 1766625000000,
      "kind": "backfill",
      "stream": "funding",
      "provider": "hyperliquid_info_funding_history",
      "shards_added": 1
    }
  ]
}
```
关键字段契约：
- **`sealed: true` 的精确语义**：表示该 UTC 日的**实时采集窗口已闭合**（未来不再追加实盘 WS 分片），但允许通过受审计的 `Backfill` 提交修订补洞（修订后 `sealed` 仍保持 `true`，`revision += 1`）；
- **`ShardOrigin`（实时 vs 回填来源边界）**：
  - `Live`（默认，`skip_serializing_if = "ShardOrigin::is_live"`，实时分片零额外字节开销）；
  - `Backfill`（显式序列化 `"origin": "backfill"`，并要求携带非空 `origin_provider`，如 `"hyperliquid_info_funding_history"`、未来预留 `"hyperliquid_s3_l2_archive"` 等）；
- **`GapStatus`（缺口历史真相不擦除）**：
  - `Open`（默认，`skip_serializing_if = "GapStatus::is_open"`）；
  - `HealedByBackfill`（未来 `l2_book`/`trades` 回填覆盖缺口后，不删除原始故障记录，改为 `status: "healed_by_backfill"` + `healed_revision: Some(rev)`；部分覆盖则将原缺口拆分为已治愈段与残余 `Open` 段）；
- **`revisions: Vec<RevisionNote>`**（`#[serde(default, skip_serializing_if = "Vec::is_empty")]`）：仅在 `Backfill` 修订时追加 1 条精简审计记录，正常实时滚动零膨胀。

### 5.2 HTTP v1 修订感知缓存矩阵（兼容 ETag 与 CDN）

为彻底消除“已封口日索引设置 `max-age=31536000, immutable` 导致事后补洞被 CDN 锁死一年”的协议隐患，调整 `/v1/index/*` 缓存策略如下：

| 端点与查询参数 | 条件 | `Cache-Control` | `ETag` / 条件请求 | 说明 |
| --- | --- | --- | --- | --- |
| `GET /v1/manifest.json` | 任意 | `public, max-age=15, stale-while-revalidate=60` | `"<sha256>"` + `304` | 短 TTL 发现最新 `day.revision` 与 `day.sha256` |
| `GET /v1/index/{id}/{day}.json`（裸 URL） | `sealed=true` | `public, max-age=60, stale-while-revalidate=300` | `"<sha256>"` + `304` | **严禁 `immutable`**！防止裸路径永久缓存旧修订 |
| `GET /v1/index/{id}/{day}.json`（裸 URL） | `sealed=false` | `public, max-age=15, stale-while-revalidate=60` | `"<sha256>"` + `304` | 当日活跃索引 |
| `GET /v1/index/{id}/{day}.json?rev={N}` | `sealed=true && N == daily.revision` | `public, max-age=31536000, immutable` | `"<sha256>"` + `304` | **修订版不可变缓存键**：补洞后 `N -> N+1` 自然换键，无需 CDN Purge |
| `GET /v1/index/{id}/{day}.json?rev={N}` | `!sealed \|\| N != daily.revision` | `no-store` | `"<sha256>"` | 返回最新 JSON 但禁止 CDN 缓存错位版本 |
| `GET /v1/index/{id}/{day}.json?<非法参数>` | `rev` 非正整数或未知键 | `400 Bad Request` (`no-store`) | — | 防止任意 query 缓存穿透 DoS |
| `GET /v1/data/{stream}/{id}/{file}` | 任意 | `public, max-age=31536000, immutable` | `"<sha256>"` + `206 Range` | 分片文件本体永不覆写，长期边缘缓存 |

> **Nginx / Cloudflare 兼容确认**：Nginx 默认 `proxy_cache_key` 包含 `$request_uri`（含 `?rev=N`），Cloudflare Standard 缓存级同样包含 Query String；`deploy/nginx.example.conf` 补充显式注释说明按上游 `Cache-Control` 缓存 `?rev=` 键即可。

### 5.3 `apps/cli/src/data.rs`（`velo data ls / pull`）增量感知协议

1. **隐藏本地同步侧车（零污染 `catalog.json` v1）**：
   - 在 `<out_dir>/.velo-pull-state.json` 保存 `{ version: 1, sources: { "<base_url>": { "<instrument_id>/<day>": { revision, sha256, sealed } } } }`；
   - 在 `<out_dir>/.pull_cache/index/<instrument_id>/<day>.json` 缓存已校验过的日索引 JSON；
   - `catalog.json` 仍严格输出纯 v1 结构（零新增字段），`velo-backtest` 直接加载无需任何改动。
2. **日索引获取、校验与抗回滚**：
   - 对窗口内每一天 `d`：
     - **未变更命中**：若本地 state 中 `local.revision == d.revision && local.sha256 == d.sha256`，且本地缓存索引文件 SHA-256 吻合，且对应所需本地分片已存在并校验，则跳过 HTTP 请求直接复用缓存索引；
     - **抗回滚防线**：若 `d.revision < local.revision`，携带 `Cache-Control: no-cache` 重拉 `manifest.json` 一次；若仍 `d.revision < local.revision`，**报错中止**（拒绝回退覆盖本地较新数据）；
     - **已修订/新增日**：若 `d.sealed` 请求 `/v1/index/{id}/{day}.json?rev={d.revision}`，否则请求 `/v1/index/{id}/{day}.json`；下载后强校验 `sha256(raw_bytes) == d.sha256 && daily.revision == d.revision`；若因服务端刚好并发修订导致不匹配，携带 `Cache-Control: no-cache` 重拉 `manifest.json` + 该日索引最多 1 次，仍不匹配则报错拒绝写入。
3. **增量下载、来源过滤与原子合入 `catalog.json` v1**：
   - 新增可选参数 `--live-only`（默认 `false`）：开启时跳过 `origin == Backfill` 的 `l2_book`/`trades` 分片（官方 `funding` 费率不受限，除非通过 `--streams` 排除）；
   - 已存在本地且文件 SHA-256 匹配的分片继续命中缓存（0 字节重下），**仅下载新增/回填分片**；
   - 合并 `catalog.json` v1 时对同一 `(instrument_id, source)` 做 `(from, to, path)` 去重与**严格非重叠校验**（拒绝任意重叠脏索引写盘），再原子替换 `catalog.json` 与 `.velo-pull-state.json`；
   - `PullReport`（文本与 `--json`）新增 `revised_days`、`backfilled_shards` 计数；`velo data ls --symbol <COIN>` 展示日修订号、回填分片数及缺口状态（`open` / `healed_by_backfill`）。

### 5.4 归档 Backfill 扩展接口与未来 Phase 2 接入契约

在 `tools/velo-collector/src/backfill/` 建立清晰扩展边界：

- **`backfill/mod.rs`**：定义 `BackfillRequest`、`BackfillOutcome` 与 `BackfillProvider` trait（`provider_id()`、`supported_stream()`、`execute(req, publisher, shutdown)`）；
- **`backfill/funding.rs`**：Phase 1 实现 `HyperliquidFundingBackfillProvider`（供 `FundingPoller` 自动巡检与 `velo-collector backfill --stream funding` 复用同一套核心逻辑，消除重复代码！）；
- **`storage/publish.rs` 预留统一提交接口并强守五项回填不变量（B1–B5）**：
  - `commit_funding_backfill_shard(...) -> Result<BackfillCommitStatus>`（`Committed { revision }` | `AlreadyExists`）；
  - `commit_market_backfill_shard(MarketBackfillCommit) -> Result<BackfillCommitStatus>`（为 Phase 2 S3/外部归档补 `l2_book` / `trades` 预留并**在本期完成完整实现与离线单测**）：
    - **B1（严格非重叠）**：目标 `[from_ms, to_ms)` 不得与同 `(instrument_id, source)` 任何已有分片重叠；既有 `Live` 分片永不覆写；
    - **B2（不跨 UTC 日与 Nautilus 命名）**：`utc_day(from_ms) == utc_day(to_ms - 1)`，文件名遵循 `timestamps_to_filename(first_ts_ms, last_ts_ms)`；
    - **B3（Nautilus `=0.69.0` Schema 校验）**：回填 Parquet 须经相同 `validate.rs` + `schema.rs` 写出并通过 `check` 校验；
    - **B4（来源标定与缺口迁移）**：强制写 `origin: Backfill` + 非空 `origin_provider`；对被完整覆盖的 `Open` 缺口标记 `GapStatus::HealedByBackfill` + `healed_revision`，对部分覆盖的缺口精确拆分为已治愈段与残余 `Open` 段；
    - **B5（零 `settlement_oracle` 伪造）**：任何内置 provider 均不得产出 `settlement_oracle`。

---

## 6. 文件级施工边界（供研发直接落地）

| 文件 | 变更要点 |
| --- | --- |
| `tools/velo-collector/Cargo.toml` | 为 `serde_json` 增加 `features = ["raw_value"]`（零新增 crate） |
| `tools/velo-collector/src/index.rs` | 新增 `ShardOrigin`、`GapStatus`、`RevisionNote`；`ManifestDay`/`DailyIndex` 加 `revision`（默认 1）；新增 `market_coverage_bounds()`、`ensure_spec_covered()`、缺口治愈/拆分纯函数 |
| `tools/velo-collector/src/storage/recovery.rs` | **根治 RC-1**：`last_market_to_by_instrument` 严格从 `0` 仅统计 `L2Book \| Trades`；新增 `.clean_shutdown` 读写与 `had_unclean_exit` 判别 |
| `tools/velo-collector/src/storage/publish.rs` | `rebuild_and_write_manifest_locked` 使用 `market_coverage_bounds()`；`daily.revision += 1`；`commit_funding_shard` 改用 `ensure_spec_covered`；新增幂等 `commit_funding_backfill_shard` 与预留 `commit_market_backfill_shard`（含 B1–B5 强校验） |
| `tools/velo-collector/src/config.rs` | 新增 `WsRedundancy`、`stall_failover_ms`、`standby_buffer_ms`、`standby_stagger_ms`、`failover_cooldown_ms`、`funding_audit_max_lookback_hours` 及双路配额校验 |
| `tools/velo-collector/src/metrics.rs` | 新增 `frames_written`、`frames_dropped_pre_anchor`、`last_written_ms`、`ws_failovers`、`ws_failover_gaps`、`ws_degraded_groups` 及每组活跃计数驱动的 `is_healthy()` / `/healthz` JSON |
| `tools/velo-collector/src/ingest/ws.rs` | 支持 `Single`/`Dual` 双路连接、错峰建连与半周期错峰心跳、每路 `epoch` + `force_reconnect`、可中断 `TokenBucket`、200ms 限时 Close、WS 重连成功通知 `FundingPoller` |
| `tools/velo-collector/src/storage/writer.rs` | 每币多路独立有界通道 + `DualLegArbitrator`（`StandbyBuffer`、`RecentTradeWindow`、Trigger 1/2 热切、S1–S4 反伪连续门禁、备路错误隔离、预锚点丢帧 15s 告警） |
| `tools/velo-collector/src/backfill/mod.rs` & `funding.rs` | 新增 `BackfillProvider` 扩展抽象与 `HyperliquidFundingBackfillProvider`（500 行分页、动态权重、`RawValue` 原字节切片、幂等跳过） |
| `tools/velo-collector/src/ingest/funding.rs` | 接入启动恢复巡检、WS 重连防抖巡检、整点扫描、不可用历史小时 3 次封顶与 `shutdown` 可中断 |
| `tools/velo-collector/src/serve/http.rs` | 实现 `?rev={N}` 解析与新版缓存矩阵（裸日索引禁止 `immutable`、`sealed && rev == current` 返回 `immutable`、错位 `no-store`、非法参数 `400`） |
| `tools/velo-collector/src/check.rs` | 校验 `revision >= 1`、同源分片零重叠、回填分片必须携带 `origin_provider`、无 `settlement_oracle`；报告含 `live_shards`/`backfill_shards`/`healed_gaps`/`missing_funding_hours` |
| `tools/velo-collector/src/main.rs` | 新增 `backfill` 子命令与 `--ws-redundancy` 选项；重构四阶段优先级优雅停机与 `.clean_shutdown` 落盘 |
| `tools/velo-collector/deploy/*` | `velo-collector.service` `TimeoutStopSec=30`；`config.example.toml` 补 `[ws]` 冗余配置示例；`nginx.example.conf` 补 `?rev=` 缓存注释 |
| `apps/cli/src/data.rs` | 支持 `revision`/`origin`/`origin_provider`/`gap.status` 向后兼容反序列化；实现 `.velo-pull-state.json` + `.pull_cache/`、日索引 `sha256`+`revision` 强校验与 `?rev=` 拉取、抗回滚重试、`--live-only` 过滤与修订增量合并纯 v1 `catalog.json` |
| `tools/velo-collector/README.md` | 简明同步双路冗余、`backfill` 子命令与修订协议说明 |

---

## 7. 独立测试验收规范（QA Checklist · `VELO_CI_LOOPBACK_ONLY=1`）

> [!IMPORTANT]
> 全部自动化验收用例**严禁访问公网**，须在 `VELO_CI_LOOPBACK_ONLY=1` 离线沙箱通过本地 `127.0.0.1:0` Mock WS / Mock HTTP 服务运行；最终测试报告须逐项给出命令、断言结果与复现证据。

| 编号 | 验收场景 | 通过标准（Mandatory Pass Criteria） |
| --- | --- | --- |
| **AC-R01** | **重启 5m36s 缺口缺陷回归复现与根治** | 构造已有 `L2Book [T0, T0+10m)` 与未来整点 `Funding [T0, T0+60m)` 的目录并在 `T0+10m02s` 重启采集器：① `recovery` 得到的 `last_market_to == T0+10m`（绝非 `T0+60m`）；② `manifest.instruments[0].to == T0+10m`；③ 首条 `T0+10m03s` L2 帧立即开仓写盘，零 50 分钟黑洞，且缺口精确记为 `[T0+10m, T0+10m03s)` `graceful_restart`；④ 跨 mid-hour `szDecimals` 变更写入 `Funding` 分片不产生重叠 `specs` 且 `velo-backtest` `Catalog::load` 通过 |
| **AC-R02** | **四阶段优雅停机与崩溃判别** | ① 模拟 `ops_task` 处于 60s retention 睡眠或 `funding_task` 阻塞在慢响应时触发 `SIGTERM`：`writer_tasks` 在 2s 内立即收到 `Shutdown` 并完整刷盘发布活跃分片、写入 `.clean_shutdown`，总停机耗时 < 5s；② 模拟强制中断（无 `.clean_shutdown` 且遗留 `.staging`）：下次启动识别为 `process_crash_recovery` 而非 `graceful_restart`；③ 注入预锚点阻塞 > 15s 验证 `frames_dropped_pre_anchor` 递增 |
| **AC-R03** | **双 WS 硬断连与心跳超时零缺口热切** | `redundancy = dual`（默认）对接本地双路 Mock WS：运行中分别向 Leg 0 注入 ① TCP 突然断开、② 忽略 `ping` 触发 `pong_timeout`、③ 紧凑 `l2` 坏 delta 触发 `ws_l2_resync`；验证全程自动无缝切至 Leg 1：**`gaps` 为空（0 缺口）、连续段为完整单段、L2/Trades 行数完整、时间戳严格单调不减、`ws_failovers >= 3`、单路重连期间 `/healthz` 保持 200 且 `degraded_redundancy=true`** |
| **AC-R04** | **主路静默卡死主动热切 + 备路坏帧隔离** | ① 主路 TCP 不断开但停止推帧，备路继续按 500ms 推帧：超过 `stall_failover_ms` 后主动切换并从 `StandbyBuffer` 无损回放滞后帧，0 缺口、0 漏帧；② 冷静市场双路同停帧 2×`stall_failover_ms` 不发生误切；③ 备路注入交叉盘口/非法成交：仅备路重连，主路采集零中断、0 缺口 |
| **AC-R05** | **双 WS 成交同毫秒 `tid` 去重、反伪连续与双路全断** | ① 切换边界同毫秒 `T` 主路发 `[tid=1,2]` 断连、备路发 `[tid=1,2,3]`：切换后去重 `1,2` 并无损补齐 `3`；② 冲突同 `tid` 不同价量触发封口；③ 构造主路已发 `T+5ms` 而备路含未见过的早于水位的 `T` 成交：必须拒绝无缝并封口记录 `ws_failover_missed_trade` 缺口；④ 备路尚未 `Ready` 时主路断连，或双路同时断开：必须封口记录显式缺口且 `next.from >= prev.to + 1`，`/healthz` 返回 `503` |
| **AC-R06** | **双 WS 订阅配额硬红线** | 验证 `redundancy = dual` 时 `max_connections = 1` 配置校验失败；验证 `coins.len() * 4 > max_total_subs` 拒绝启动；验证 4 币默认仅建 2 连接 / 16 订阅，且多连接共享 `WsRateBudget` 不超 `conn_per_min` / `msg_per_min` |
| **AC-R07** | **`funding` 启动恢复与 WS 重连自动巡检补齐** | 构造已有 3 小时 L2 但缺失其中 2 个整点 `funding` 的目录（含 1 个已 `sealed=true` 昨日）：① 启动 `velo-collector run` 后自动通过 Mock `/info fundingHistory` 补齐缺失整点（含昨日已封口日，触发 `revision` 递增并标记 `origin="backfill"`）；② 模拟 WS 断连跨整点重连，验证防抖自动补齐新遗漏整点；③ 验证分页（模拟 >500 行响应分 2 页拉齐）与原字节保留；④ 确认零 `settlement_oracle` 生成 |
| **AC-R08** | **`velo-collector backfill` 幂等手动入口与锁隔离** | ① 对离线目录执行 `velo-collector backfill --stream funding --dry-run --json` 零网络零落盘；② 首次执行补齐缺失整点并产出 `revision` 递增；③ 二次重复执行 100% 跳过（0 HTTP 请求、`revision` 不变）；④ 当 `.collector.lock` 被占用时明确失败拒写；⑤ 传入 `--stream l2` 明确报错提示归档扩展预留 |
| **AC-R09** | **HTTP/CDN 安全修订缓存矩阵与 `ETag`** | 对已 `sealed=true`（`rev=2`）日索引请求：① 裸 URL `/v1/index/.../DAY.json` **不含 `immutable`**（`max-age=60` + `ETag` + `304`）；② `/v1/index/.../DAY.json?rev=2` 返回 **`immutable`** + `ETag`；③ 补齐新分片升至 `rev=3` 后，旧 `?rev=2` 返回最新 JSON 且 **`Cache-Control: no-store`**，新 `?rev=3` 返回 `immutable`；④ 非法 `?rev=abc` / `?foo=1` 返回 `400`；⑤ `/v1/data/...` 分片持续 `immutable` + `Range 206` |
| **AC-R10** | **`velo data pull` 增量修订感知、抗回滚与 `--live-only`** | 端到端链路（Mock HTTP v1 → `velo data pull` → `velo bt run --verify-hash`）：① Pull #1 拉取 `rev=1` 目录并生成纯 v1 `catalog.json`；② 服务端补齐 `funding`（及用 `commit_market_backfill_shard` 注入测试 `l2_book` 回填分片填补缺口）升至 `rev=2`；③ Pull #2 自动识别仅修订日变更，历史未变日 0 次索引请求，旧分片 0 字节重下，仅下载新增回填分片，更新纯 v1 `catalog.json` 且无额外键；④ 模拟 CDN 回退旧 `rev=1` 时触发 `no-cache` 重试并拦截回滚；⑤ `--live-only` 排除回填 `l2_book` 而保留官方 `funding`；⑥ 回填前后 `velo bt run` 对 `catalog.json` 校验与回放均符合预期（补洞前跨缺口报错、补洞后连续可回放、零伪造 `settlement_oracle`） |
| **AC-R11** | **归档 Backfill 扩展边界契约（B1–B5）** | 通过 `Publisher::commit_market_backfill_shard` 验证：① 与现有 `Live` 分片重叠必被拒绝；② 跨 UTC 日必被拒绝；③ 合法 Nautilus `0.69.0` Parquet 回填分片落盘后原 `Open` 缺口迁移为 `healed_by_backfill`（部分覆盖精确拆分），`origin="backfill"` + `origin_provider` 完整保留；④ 经 `velo-collector check --verify-hash` 与 `nautilus_serialization` 原生 `OrderBookDepth::decode_batch` 双重校验通过 |
| **AC-R12** | **独立编译、依赖门禁与全量回归** | ① `tools/velo-collector` 独立 `cargo test --locked` 全绿，`cargo tree --edges normal` 零 `velo-*`/`nautilus-*`/`v8`/`deno_core`/`rusqlite`/`rmp-serde`/AWS SDK；② 根仓库 `cargo test -p velo-cli`、`cargo test -p velo-backtest --test nautilus_native_parquet` 全绿；③ `scripts/check-production-dependencies.sh` 零修改全绿；④ 确认 `C:\Dev\velo-trader` 主工作区 `git status` 零改动，悉尼线上实例未触碰 |
