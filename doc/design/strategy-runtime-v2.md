> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# Velo 策略运行时、回测解耦与单入口托管架构设计及开发操作文档

> **文档状态**：已全面落地（Final v2.1 · PR 1–5 全部落地；PR #7 / #9 / #8 / #10 已合入 `origin/main` @ `ec8ec968`，PR 5 完成 `--release` 全链路基准压测、§7 风险 #4 局部直构 V8 微优化与全仓文档同步）  
> **基线版本**：`origin/main` @ `d8656ad0ebdf065194f80e690b0b3f41c6b9f585`（含 PR #6）  
> **目标拓扑**：三二进制（`velo` 唯一用户入口 + 无 V8 的 `velod` + 唯一含 V8 的 `velo-runner`）+ 公共引擎库 `crates/velo-engine` + 公共 TS 运行时 `crates/velo-ts-runtime`  
> **相关文档**：[模块总览](README.md) · [行情、策略与历史回测](market-quant.md) · [命令、桌面、本地运行与云服务](workspace-runtime.md)  
> **核心架构约束（全部必守）**：
> 1. **用户本地只操作一个 `velo` CLI**，且 **100% 保持“1 个 `velod` 支持多个 `velo` 并发连接”**（先连后启、单环境单例、多窗口共享附着；同时保留 `velod` 独立被 systemd / 云端 / Tauri 托管的能力）；
> 2. **`velod` 零 V8、零新增用户 CLI 参数**，专注实时交易与预演域（`mainnet` / `testnet` / `paper` / `replay`）；
> 3. **全仓仅链接一份 V8**（集中在 `velo-runner`），杜绝双份 ~30MB 体积与重复链接；
> 4. **`mainnet` / `testnet` / `paper` / `replay` 全部保持独立进程强隔离**（保证 `replay` 与线上运行形态一致）；**离线 `backtest` 彻底去掉交互式模式（`velo --environment backtest` 与 `velo-runner serve`），仅保留无头非交互模式（`velo backtest run` / `velo-runner run`）**，走进程内 V8 全速执行，完全无状态、原生支持多核多进程完全并行化；
> 5. **100% 保持 `@velo/strategy-sdk` 与实时/预演 DSL 兼容**，现有策略脚本零改动；同步清理已废弃的 `Environment::Backtest` 及交互式 `backtest input/account/start/stop/status` DSL 命令，仅保留 `BacktestSummary` 供无头回测输出。

---

## 1. 背景与核心架构决策（ADR）

### 1.1 当前瓶颈（源码核实）

| 瓶颈 | 源码位置 | 影响 |
| --- | --- | --- |
| 回测与实盘守护进程耦合 + 逐帧锁步跨进程往返 | `apps/velod/src/{backtest_manager.rs,strategy_supervisor.rs}` | 跑回测需另启 `velod` 守护进程且单作业串行；百万帧 L2 回测产生数百万次上下文切换 |
| 热路径 JSON 编解码 + UTF-8 校验 | `crates/velo-command/src/ipc.rs` (`decode_frame` / `write_frame*`) | `QuoteTick` / `OrderBookDeltas` 每帧分配 `Vec` 并格式化小数字符串 |
| 裸流无缓冲多系统调用 | `ipc.rs` + `crates/ts-strategy-host/src/connection.rs` | 单帧读 3 次 syscall（1B + 7B + body）、写 2 次 syscall + flush，一次往返 ≥10 次 syscall |
| 64KB 帧上限与 `stdout` 污染风险 | `ipc.rs` (`MAX_FRAME_BYTES = 64 * 1024`)、`crates/ts-strategy-host/src/bootstrap.js` | 深盘口/大查询触发 `response_too_large`；任何底层库误写 `stdout` 即破坏帧同步 |
| 本地双终端运维成本 + cwd 耦合 | `apps/cli` + `apps/velod/src/main.rs` | 用户每次使用需手启常驻 `velod` 终端再开 `velo` 连接；实盘 `.velo-{testnet,mainnet}.sqlite3` 落在当前 `cwd`，跨目录启停易丢恢复状态 |

### 1.2 核心架构决策（ADR-1 ~ ADR-6）

- **ADR-1 · 三二进制清晰解耦（方案 B，回测仅保留无头并行模式）**：
  - **`velo`**（`apps/cli`）：唯一面向用户的终端入口；无 V8、无 Nautilus 引擎依赖。
  - **`velod`**（`apps/velod`）：实盘与预演守护进程，只负责 `mainnet` / `testnet` / `paper` / `replay`；**不依赖 `deno_core`/V8**，彻底移除 `Environment::Backtest` 与任何进程内用户 JS 执行，物理级保障实盘安全，且 **零新增用户 CLI 参数**。
  - **`velo-runner`**（`apps/velo-runner`，取代原 `crates/ts-strategy-host`）：**全仓唯一链接 V8 的二进制**，仅承担两种高度纯粹的职责（不设交互式 `velo-runner serve`）：
    1. **隔离策略宿主模式（Strategy Host）**：由 `velod` 以 `env_clear()` + 内部环境变量 `VELO_RUNNER_MODE=strategy-host` 自动拉起，供 `mainnet` / `testnet` / `paper` / `replay` 运行强隔离 TS 策略（每实例独立 PID 与 64MB V8 堆，经专用本地连接 + `strategy_wire` v1 二进制通信）。
    2. **无头全速并行回测模式（Headless Backtest Runner）**：`velo-runner run ...`（用户经 `velo backtest run ...` 透传或脚本/寻优直接调用），完全无状态、零 IPC、零 Daemon，在进程内直接用 V8 驱动 Nautilus `BacktestEngine`，跑完即退释放全部内存，天然支持多核多进程完全并行化。
- **ADR-2 · 抽取两个共享库，保证实盘/回放/回测撮合与策略逻辑 100% 同源**：
  - **`crates/velo-engine`**：从 `apps/velod/src/` 抽出与 `nautilus-live` 无关的核心引擎与策略暂存模块（`order_planner`、`risk_gate`、`intent_db`、`manual_desk`、`bridge`、`backtest_host`、`backtest_strategy_core`、`strategy_staging`），供 `velod`（Live/Paper/Replay）与 `velo-runner`（无头 Backtest）共同依赖。因去掉交互式 `velo-runner serve`，无需为回测抽出交互会话或 IPC 路由层。
  - **`crates/velo-ts-runtime`**：从 `crates/ts-strategy-host` 抽出 `StrategyRuntime`、原生/自定义指标、`oxc` 转译、`bootstrap.js`、`StrategyHostChannel` 与进程内 V8 安全防线（`guard.rs`），仅由 `apps/velo-runner` 依赖。
- **ADR-3 · 策略专用混合二进制协议（`strategy_wire` v1，与 CLI IPC v7.0 解耦）**：
  - CLI ↔ `velod` 继续使用现有 JSON IPC v7.0（`crates/velo-command/src/ipc.rs`），CLI 控制面向后兼容。
  - `velod` ↔ `velo-runner`（策略宿主模式）使用独立 `strategy_wire` v1：8 字节帧头、4 MiB 帧上限。
  - **热路径消息**（`Quote`、`TradeTick`、`BookDeltas`、`Bar`、`CompletedEmpty`）采用**手写紧凑小端二进制编码**（直接编码 `high-precision` 下 `i128`/`u128` 定点 `raw` + `u8` 精度，省略重复 `instrument_id`）。
  - **控制/冷路径消息**（`Start`、`Ready`、`Execution`、`Query`/`QueryResult`、`Trade`/`TradeResult`、`CompletedWithLogs`、`Failed`）强制采用 **`rmp_serde::to_vec_named`（MessagePack 具名 Map 编码）**——`Cargo.lock` 已锁定 `rmp-serde = "1.3.1"`，**无需新增外部依赖**，原生兼容 `serde_json::Value` 与 `#[serde(tag = "...", deny_unknown_fields)]`（严禁使用非具名的 `rmp_serde::to_vec` 或非自描述的 `bincode`/`postcard`）。
- **ADR-4 · 专用临时本地连接（Sync/Async 清晰分层）替代 `stdin/stdout` + 缓冲合并 I/O**：
  - `velod` 为每个 `velo-runner` 策略子进程绑定一次性 `LocalListener`（复用 `crates/velo-command/src/ipc/{unix,windows}.rs` 的当前用户 ACL 与 `peer_cred` 校验），通过 `env_clear()`（显式白名单透传 Unix `XDG_RUNTIME_DIR` 与 OS 库路径）传递 `Endpoint::from_raw_name` 端点名与 32B 随机 Token；子进程 `stdin/stdout/stderr` 全部置 `Stdio::null()`，彻底根除 `stdout` 污染。
  - **严格区分两端 Sync/Async 传输模型（IPC 层零新增 `unsafe`）**：
    - `velo-runner`（`strategy-host`）的 V8 `op_strategy_query` / `op_strategy_trade` 是同步 op（不可在 Tokio 内嵌套 `block_on`，且 Windows 异步 `NamedPipeClient` 无法 `into_std()`），因此通过 `ipc::connect_sync`（Windows 用非重叠 `OpenOptions` + 复用现有 `verify_server`，Unix 用 `std::os::unix::net::UnixStream` + `peer_cred`）搭配 `SyncWireReader`/`SyncWireWriter` 同步收发；
    - `velod` 侧 Live/Paper（`AsyncHost`）直接用 `AsyncWireReader`/`AsyncWireWriter`；Replay（`SubprocessBacktestStepHandler`，跑在无 Tokio 的同步 `BacktestEngine` OS 线程）内部持有轻量单线程 `tokio::runtime::Runtime` 驱动已 accept 的 `LocalConnection`，跨平台走统一代码路径。
  - 写端复用 `Vec<u8>` 合并 `header + body` 单次 `write_all`，读端套 64KB `BufReader` 复用读缓冲，单次往返从 ≥10 次 syscall 压至 2~4 次。
- **ADR-5 · `velo-runner` 无头回测的单次 V8 初始化、零 `unsafe` 桥接与安全防线**：
  - 通过 `BacktestStepHandlerFactory::build_on_engine_thread(cache_rc) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)>` 在 `BacktestEngine` 线程内**一次完成** `!Send` `JsRuntime` 构造、订阅提取与 `on_start`（彻底消除双份 V8 启动），直接借用 `Rc<RefCell<Cache>>` 实现**零 `unsafe`** 同步 `ctx.query`，并统一 `bridge.rs` 中 `on_quote`/`on_trade`/`on_bar` 全部透传 `&Cache` 以保障差分 100% 一致。
  - 在 `velo-ts-runtime/src/guard.rs` 内局部封装 `v8 = 142.2.0` 的 `add_near_heap_limit_callback` `unsafe` FFI（通过 RAII 在 `Drop` 前显式 `remove_near_heap_limit_callback` 杜绝悬垂指针；OOM 后标记 `Faulted` 并跳过 `on_stop`），并配备单线程复用、带代际防误杀（`(generation, deadline_ms)`）且联动 `stop_flag` 的 `v8::IsolateHandle` 看门狗。
- **ADR-6 · `velo` 单一入口、多客户端共享单例 `velod` 与统一数据目录**：
  - 本地用户日常只需操作 `velo` 一个命令。
  - 对 `paper` / `replay` / `testnet` / `mainnet`：`velo` 采用 **“先连后启、单环境单例”** 模型——优先连接同环境 `velod`；仅在未运行时于后台拉起唯一的 detached `velod`；多个 `velo` 窗口并发附着到同一个 `velod`（最多 32 并发客户端），关闭任意 `velo` 窗口均不影响后台 `velod` 与其他客户端。
  - **执行权限红线**：本地 `replay` 无交易所连接与资金风险，`testnet`/`mainnet` 的新服务默认以公开只读模式启动，实盘交易通过 `velo start --environment <testnet|mainnet> --connect` 显式启用。
  - **统一持久化数据目录**：定义 `<velo_data_dir>`（优先 `VELO_DATA_DIR`，默认 Unix `~/.velo` / Windows `%LOCALAPPDATA%\velo`），统一收口实盘 Intent DB（含旧 `cwd` 库防丢单保护）与后台日志（支持按 `VELO_IPC_NAMESPACE` 隔离与 10 MiB 启动轮转）。
  - 对 `backtest`：彻底移除交互式 `velo --environment backtest` 与交互式 `backtest` DSL，仅通过 `velo backtest run ...`（别名 `velo bt run ...`）透传至无头 `velo-runner run ...` 支持多核多进程完全并行化。

---

## 2. 目标架构与依赖拓扑

```mermaid
flowchart TB
    subgraph SharedCrates["共享基础与引擎库"]
        CMD["crates/velo-command\n(DSL · CLI IPC v7 · strategy.rs · 新增 strategy_wire.rs)"]
        VEN["crates/velo-venues\n(VenueRegistry · HyperliquidPlugin)"]
        REP["crates/replay (velo-replay)\n(Parquet 3层流式数据管线)"]
        ENG["crates/velo-engine (新增)\n(OrderPlanner · RiskAdmissionGate · IntentDB\nVeloManualDesk · VeloStrategyBridge · BacktestHost\nBacktestStrategyCore · StrategyStaging)"]
        RTS["crates/velo-ts-runtime (新增 · 仅此库依赖 V8)\n(StrategyRuntime · Indicators · OXC · Channel · Guard)"]
    end

    subgraph Apps["三个最终二进制产物（用户仅操作 velo，全仓仅 velo-runner 含 V8）"]
        CLI["apps/cli -> velo\n(唯一用户 CLI 入口 · 自动托管 velod / 透传无头回测 · 无 V8)"]
        VELOD["apps/velod -> velod\n(Live / Paper / Replay 单例守护进程 · 零 V8)"]
        RUNNER["apps/velo-runner -> velo-runner\n(唯一含 V8: 策略隔离子进程 + 无头全速并行回测)"]
    end

    CMD --> ENG
    VEN --> ENG
    REP --> ENG
    CMD --> RTS

    CMD --> CLI
    CMD --> VELOD
    VEN --> VELOD
    REP --> VELOD
    ENG --> VELOD

    CMD --> RUNNER
    VEN --> RUNNER
    REP --> RUNNER
    ENG --> RUNNER
    RTS --> RUNNER
```

```mermaid
flowchart LR
    subgraph OnlineDomain["实时与预演域：1 个 detached velod（零 V8）服务多个 velo 窗口"]
        U1["velo 窗口 1\n(首次先连后启)"] <-->|"CLI IPC v7"| VD["velod (单环境单例)\nLiveNode / Replay BacktestEngine"]
        U2["velo 窗口 2..N\n(直接附着共享)"] <-->|"CLI IPC v7"| VD
        VD <-->|"专用 UDS/NamedPipe\nstrategy_wire v1 二进制\n合并写 + BufReader"| RH["velo-runner (strategy-host)\n独立 PID · env_clear · 64MB 堆"]
    end

    subgraph OfflineDomain["离线研究回测域：完全无状态 · 零 IPC · 独立于 velod · 多核全并行"]
        U3["velo backtest run (×N 进程完全并行)\n(或直接调用 velo-runner run)"] -->|"无头透传 · 退出即释"| RB["velo-runner run (无头回测)\nBacktestEngine + 进程内 V8\n单次 V8 启动 · 零跨进程 · 零序列化"]
    end
```

---

## 3. 详细设计一：抽取 `crates/velo-engine` 与 `crates/velo-ts-runtime`

### 3.1 `crates/velo-engine`（引擎共享层）

经核对源码依赖：`bridge.rs`、`manual_desk.rs`、`risk_gate.rs`、`order_planner.rs`、`backtest_host.rs` 均**零依赖** `nautilus_live` / `live_host` / `backtest_manager`，仅前三者持有可选 `Option<VeloIntentDatabase>`（`intent_db.rs`）。迁入步骤：

1. 将以下模块从 `apps/velod/src/` 移入 `crates/velo-engine/src/`：
   - `order_planner.rs`
   - `risk_gate.rs`
   - `intent_db.rs`
   - `manual_desk.rs`
   - `bridge.rs`（同步统一 `on_trade` / `on_bar` 与 `on_quote` 同样调用 `handler.on_step_with_cache(input, &cache_ref)`，确保回测/回放在所有回调内对 `ctx.query.*` 的行为 100% 差分一致）
   - `backtest_host.rs`
   - 新增 `backtest_strategy_core.rs`（从 `strategy_supervisor.rs` 抽出的传输无关回测订单状态机：`observe_outcomes`、`settle_completed_in_flight`、`drain_queued_trades`、`plan_backtest_trade`、日志缓冲与 `BoundedTradeOutcomeHistory`，供 `velod` 的 `replay` 子进程 Handler 与 `velo-runner` 的 `backtest` 进程内 Handler 共同组合）
   - 新增 `strategy_staging.rs`（从 `strategy_supervisor.rs` 抽出策略源码与自定义指标目录读取、大小校验、SHA-256 版本哈希计算与工作区解析，供 `velod` 与 `velo-runner` 共用；因已移除交互式 `velo-runner serve`，无需抽取交互回测会话状态或 IPC 路由层）
2. `apps/velod/src/lib.rs` 保留 `pub use velo_engine::*;` 以最小化既有测试路径改动。
3. 依赖隔离：`crates/velo-engine` **不依赖** `nautilus-live` 与 `deno_core`。

### 3.2 `crates/velo-ts-runtime`（唯一 V8 运行时库）

1. 将 `crates/ts-strategy-host/` 的核心迁入 `crates/velo-ts-runtime/`：
   - `src/runtime.rs`、`src/indicators.rs`、`src/indicators/*`、`src/bootstrap.js`、`build.rs`
   - 新增 `src/channel.rs`：
     ```rust
     pub trait StrategyHostChannel: 'static {
         fn pending_trade_limit(&self) -> usize;
         fn query(&mut self, query: StrategyQuery) -> io::Result<StrategyQueryResult>;
         fn trade(&mut self, trade: StrategyTrade, after: Option<u32>) -> io::Result<u32>;
     }
     pub type SharedChannel = Rc<RefCell<dyn StrategyHostChannel>>;
     ```
   - 改造 `runtime.rs` 中的 `op_strategy_query` / `op_strategy_trade` 从 `OpState` 借用 `SharedChannel`。因回测改为纯无头并在引擎线程单次构造 `JsRuntime`，**无需**导出独立的 `probe_strategy_metadata(...)`。
   - 新增 `src/guard.rs`（进程内回测安全防线）：
     - **OOM 软中断（局部受控 `unsafe` + RAII 清理）**：说明口径——IPC 与引擎桥接全程零新增 `unsafe`，仅此处封装 `v8 = 142.2.0` 的 `isolate.add_near_heap_limit_callback(...)` FFI；回调上下文（`oom_flag` + 堆上限状态）由固定堆地址的 RAII 守卫持有，在 `Drop`（且早于 `JsRuntime` 销毁）时**显式调用 `isolate.remove_near_heap_limit_callback(...)`** 杜绝悬垂指针。超 64MB 时临时放宽 8MB 缓冲并调用 `isolate.terminate_execution()` + 置位 `oom_flag`，外层立即将该策略转为 `Faulted` 并**跳过 `on_stop`**（禁止在残缺堆上二次执行 JS），防止进程静默 `abort()`。
     - **死循环与外部中断看门狗（防跨帧误杀 + 单线程复用）**：采用单线程复用 Watchdog（随宿主 `Drop` 优雅退出，零线程泄漏），以 `(active_generation: AtomicU64, deadline_ms: AtomicU64)` 与 `v8::IsolateHandle` 配合（热路径仅原子写，零锁零 syscall）：Watchdog 每 50ms 检视，单回调超 1s（`on_start` 超 5s）且 `generation` 仍匹配当前活跃帧时，才调用 `terminate_execution()` 并标记 `Faulted`；同时轮询 `BacktestHostHandle::stop_flag`，确保外部停止或 `Ctrl-C` 可在 50ms 内中断长耗时 JS 回调。

---

## 4. 详细设计二：`strategy_wire` v1 二进制协议与专用本地连接

### 4.1 协议模块：`crates/velo-command/src/strategy_wire.rs`

**保持 `crates/velo-command/src/ipc.rs`（CLI IPC v7.0）协议向后兼容。**

#### 帧头布局（8 字节，小端）

```text
 0       1       2       3       4       5       6       7
+-------+-------+-------+-------+-------+-------+-------+-------+
| MAGIC |  VER  | TYPE  | FLAGS |      PAYLOAD_LEN (u32 LE)     |
+-------+-------+-------+-------+-------+-------+-------+-------+
```

- `MAGIC = 0x56` (`'V'`)，`VER = 1`，`MAX_WIRE_FRAME_BYTES = 4 * 1024 * 1024`（4 MiB，彻底解决 64KB 截断）。
- `FLAGS bit 0`：`0` = 紧凑手写二进制（热路径），`1` = **`rmp_serde::to_vec_named` / `rmp_serde::from_slice`** MessagePack 具名 Map 编码（控制路径，`Cargo.lock` 已有 `1.3.1`）。
  - **强制约束**：控制路径必须使用 `to_vec_named`（普通 `to_vec` 数组编码会破坏 `StrategyTrade`/`StrategyQuery`/`StrategyTradeResult` 的 `#[serde(tag = "...")]` 与 `deny_unknown_fields`）；单测必须覆盖全部变体以验证无字段序列化为 MessagePack 不支持的原生 128 位整数。

#### 消息类型表

| `TYPE` | 方向 | 编码 | 载荷内容与校验约束 |
| --- | --- | --- | --- |
| `0x01` `Quote` | `velod → runner` | 紧凑二进制 | **固定 84B**（`high-precision` 下）：`bid_px(i128+u8)`, `ask_px(i128+u8)`, `bid_sz(u128+u8)`, `ask_sz(u128+u8)`, `ts_event(u64)`, `ts_init(u64)`（复用已绑定 `instrument_id`） |
| `0x02` `TradeTick` | `velod → runner` | 紧凑二进制 | `px(i128+u8)`, `sz(u128+u8)`, `aggressor_side(u8)`, `trade_id_len(u16)+bytes`, `ts_event(u64)`, `ts_init(u64)`（枚举显式 match 校验） |
| `0x03` `BookDeltas` | `velod → runner` | 紧凑二进制 | **29B 固定头**（`flags(u8)`, `sequence(u64)`, `ts_event(u64)`, `ts_init(u64)`, `delta_count(u32)`）+ **N × 69B 紧凑 `OrderBookDelta`**：每条为 `action(u8)` + `side(u8)` + `price(i128+u8)` + `size(u128+u8)` + `order_id(u64)` + `flags(u8)` + `sequence(u64)` + `ts_event(u64)` + `ts_init(u64)`（复用 `instrument_id`，`action`/`side` 显式 match 校验非法值，禁止 transmute） |
| `0x04` `Bar` | `velod → runner` | 紧凑二进制 | `bar_type_idx(u16)`（索引 `Start` 下发的去重有序 `bar_type_table: Vec<BarType>`，越界直接报协议错并断开）+ `open/high/low/close(4×(i128+u8))` + `volume(u128+u8)` + `ts_event(u64)` + `ts_init(u64)` |
| `0x10` `CompletedEmpty` | `runner → velod` | 零载荷（0B） | **仅 8B 帧头**（无日志回调快速路径，零堆分配） |
| `0x11` `CompletedWithLogs` | `runner → velod` | `rmp-serde` (named) | `Vec<String>` |
| `0x20` `Start` | `velod → runner` | `rmp-serde` (named) | `instrument_id`, `bar_type`, `indicator_bars`, `bar_type_table: Vec<BarType>`（去重确定性排序） |
| `0x21` `Execution` | `velod → runner` | `rmp-serde` (named) | `Box<StrategyExecutionEvent>` |
| `0x22` `QueryResult` | `velod → runner` | `rmp-serde` (named) | `id: u32`, `StrategyQueryResult` |
| `0x23` `TradeResult` | `velod → runner` | `rmp-serde` (named) | `id: u32`, `StrategyTradeResult` |
| `0x24` `Stop` / `0x25` `FinishStop` | `velod → runner` | 零载荷（0B） | 仅 8B 帧头 |
| `0x30` `Ready` | `runner → velod` | `rmp-serde` (named) | `callbacks`, `indicators`, `execution_callbacks` |
| `0x31` `Query` | `runner → velod` | `rmp-serde` (named) | `id: u32`, `StrategyQuery` |
| `0x32` `Trade` | `runner → velod` | `rmp-serde` (named) | `id: u32`, `StrategyTrade`, `after: Option<u32>` |
| `0x33` `Failed` | `runner → velod` | `rmp-serde` (named) | `message: String` |

### 4.2 Sync/Async 分层传输、缓冲合并 I/O 与握手状态机

- **拆分 Sync 与 Async 帧读写器（共享同一编解码核心）**：
  - `SyncWireWriter<W: io::Write>` / `SyncWireReader<R: io::Read>`：供 `velo-runner`（`strategy-host`）使用；写端复用 `write_buf: Vec<u8>`（初容 4KB，超大帧后缩回 64KB，8B 占位 → 写 payload → 回填头 → 单次 `write_all`），读端套 `std::io::BufReader::with_capacity(64 * 1024, stream)` + 复用 `read_buf`。
  - `AsyncWireWriter<W: AsyncWrite + Unpin>` / `AsyncWireReader<R: AsyncRead + Unpin>`：供 `velod` 使用（`tokio::io::BufReader::with_capacity(64 * 1024, stream)` + 合并写），单次往返从 ≥10 次 syscall 压至 2~4 次。
- **扩展 `crates/velo-command/src/ipc/{mod,unix,windows}.rs`（零新增 `unsafe`）**：
  - 新增 `Endpoint::from_raw_name(name: String) -> io::Result<Self>`：严格校验字符集与长度后直接构造，避免子进程侧二次拼接环境前缀与哈希。
  - 新增 `pub fn connect_sync(endpoint: &Endpoint) -> io::Result<SyncLocalClient>`：
    - **Unix**：`std::os::unix::net::UnixStream::connect(socket_path(endpoint, false)?)` + 复用同用户 UID `peer_cred` 校验；
    - **Windows**：以非重叠 `std::fs::OpenOptions::new().read(true).write(true).open(&pipe_name)` 连接（保留 `ERROR_PIPE_BUSY` 2s / 20ms 重试），并复用 `verify_server(&impl AsRawHandle, &owner_sid)`（将现有 `verify_server` 签名泛化到 `AsRawHandle`，**零新增 `unsafe`**）。
- **两端调用矩阵（消除 Windows 重叠 I/O 与 V8 同步 op 冲突）**：
  - **`velod` Live/Paper（`AsyncHost`）**：在 `LocalSet` 上直接使用 `LocalListener` + `AsyncWireReader`/`AsyncWireWriter`。
  - **`velod` Replay（`SubprocessBacktestStepHandler`）**：接受 `LocalConnection` 后，在 Handler 内部持有一个轻量的单线程 `tokio::runtime::Runtime` 驱动 `AsyncWireReader`/`AsyncWireWriter`（Unix/Windows 代码路径 100% 一致，适配无 Tokio 的 `BacktestEngine` OS 线程）。
  - **`velo-runner`（`strategy-host`）**：通过 `ipc::connect_sync` 建立同步阻塞连接，经 `SyncWireReader`/`SyncWireWriter` 支撑 V8 同步 `op_strategy_query`/`op_strategy_trade`（绝不在 `call_with_args().await` 内嵌套 `block_on`）。
- **子进程启动、环境变量白名单与握手状态机**：
  - `velod` 绑定一次性端点：`Endpoint::with_namespace(env, &format!("strat-{pid}-{nonce}"))` + `LocalListener::bind(&endpoint)`。
  - 寻址同目录 `velo-runner` 二进制：优先读取 `VELO_RUNNER` 环境变量（PR 2 过渡期兼容回退 `VELO_STRATEGY_HOST`，PR 5 标注弃用），否则查找同目录 `velo-runner{EXE_SUFFIX}`。
  - 启动子进程：`stdin/stdout/stderr` 全部置 `Stdio::null()`，`env_clear()` 后仅透传：
    - 内部策略变量：`VELO_RUNNER_MODE=strategy-host`、`VELO_STRATEGY_ENDPOINT`（`endpoint.name()` 原始名）、`VELO_STRATEGY_TOKEN`（32B hex）、`VELO_STRATEGY_SOURCE`、可选 `VELO_STRATEGY_INDICATORS`、`VELO_STRATEGY_PENDING_TRADES`；
    - 系统白名单：`PATH`、`SystemRoot`、`WINDIR`、`LD_LIBRARY_PATH`、`DYLD_LIBRARY_PATH`，以及 **Unix 下的 `XDG_RUNTIME_DIR`（若父进程存在则必须透传，防止 Linux 下两端 socket 目录漂移）**。
  - **握手与超时状态机**：
    1. `velod` 用 `tokio::select!` 并发等待 `accept()` + 读取 32B 原始 Token（无帧头，**3s 超时**）与 `child.wait()`；accept 后立即关闭 `LocalListener`，Token 不匹配直接断开并杀子进程；
    2. `velo-runner` 通过 `connect_sync` 建连后立即写 32B 原始 Token，随后转译并加载 TS 模块，发送 `Ready`（或 `Failed`）；从启动到收到 `Ready` 总时限受 `HOST_START_TIMEOUT`（4s）约束；
    3. `velod` 依据 `Ready` 构建去重有序的 `bar_type_table` 并下发 `Start`；`velo-runner` 执行 `on_start` 后回 `CompletedEmpty` / `CompletedWithLogs` / `Failed`，进入主消息循环。

---

## 5. 详细设计三：`apps/velo-runner` 双模式、`velod` 精简与 `velo` 单入口托管

### 5.1 `apps/velo-runner` 入口分流（`apps/velo-runner/src/main.rs`，仅双模式）

1. **内部策略宿主模式**（进程最开头检查，无需解析 CLI 回测参数）：
   - 若 `VELO_RUNNER_MODE == "strategy-host"`：走 `strategy_host.rs`（`Endpoint::from_raw_name` → `ipc::connect_sync` → 写 32B 原始 Token → `SyncWireReader`/`SyncWireWriter` + `StrategyRuntime` 主循环），完全替代原 `ts-strategy-host`。
2. **无头单次并行回测模式**（由 `velo backtest run ...` / `velo bt run ...` 透传，或由脚本/参数寻优直接并发调用）：
   - **完整 CLI 契约**：
     ```text
     velo-runner run \
       --parquet <path> \
       --from <ms> \
       --to <ms> \
       --strategy <file.ts> [--strategy <file2.ts> ...] \
       [--balance <usdc>] \
       [--latency-ms <ms>] \
       [--symbol <sym>] \
       [--indicators <dir>] \
       [--max-order-notional <decimal>] \
       [--max-market-exposure <decimal>] \
       [--json]
     ```
   - **关键行为**：
     - 支持重复传入 `--strategy` 在同一 `BacktestEngine` 内并发挂载多个策略（共用同一账户风控门限 `RiskAdmissionGate`）；
     - 策略源码与自定义指标目录经 `velo_engine::strategy_staging` 校验与暂存；
     - 在当前进程内直接启动 `BacktestEngine` + 进程内 V8，跑完立即向 `stdout` 输出结构化摘要并退出（退出码反映运行成功/失败），**零 IPC、零 Daemon、完全无状态、内存即释、支持 N 核 N 进程完全并行化**；
     - `--json` 固定输出顶层结构：
       ```json
       {
         "status": "completed | failed",
         "summary": { "...BacktestSummary..." },
         "strategies": [ { "...StrategyStatus..." } ]
       }
       ```

### 5.2 进程内 V8 与 `BacktestEngine` 集成（`apps/velo-runner/src/in_process_ts.rs`）

1. **解决 `Send` vs `!Send` 并消除双次 V8 初始化（`crates/velo-engine/src/{bridge.rs,backtest_host.rs}`）**：
   - `BacktestStepHandler` 放宽为 `pub trait BacktestStepHandler: 'static`（移除 `Send`）。
   - 新增单次初始化工厂：
     ```rust
     pub trait BacktestStepHandlerFactory: Send + 'static {
         fn build_on_engine_thread(
             self: Box<Self>,
             cache_rc: Rc<RefCell<Cache>>,
         ) -> io::Result<(Box<dyn BacktestStepHandler>, BridgeSubscriptions)>;
     }
     ```
   - `MountedBacktestStrategy` 支持：
     ```rust
     pub enum MountedHandler {
         Ready {
             subscriptions: BridgeSubscriptions,
             handler: Box<dyn BacktestStepHandler + Send>,
         },
         Factory(Box<dyn BacktestStepHandlerFactory>),
     }
     ```
     - `velod` 的 `--environment replay` 与现有测试替身走 `Ready`（保持独立子进程）；
     - `velo-runner run` 走 `Factory`：在 `BacktestEngine` 线程内就地构造**唯一一份** `JsRuntime`、加载 TS、提取 `BridgeSubscriptions` 并执行 `on_start`，直接返回 `(handler, subscriptions)` 给 `VeloStrategyBridge::new_backtest(...)`，扫参场景 V8 启动开销减半，且 `on_start` 失败直接回写 `StrategyState::Faulted` 与 `last_error`（无延迟启动状态分裂）。
2. **零 `unsafe` 同步 `ctx.query` 与 100% 差分一致**：
   - `InProcessChannel` 持有 `cache_rc: Rc<RefCell<Cache>>`、回测上下文与 `emitted_trades: Rc<RefCell<Vec<_>>>`；`query()` 按需 `cache_rc.borrow()` 查询，**零 `unsafe`**。
   - `bridge.rs` 统一在 `on_quote`、`on_trade`、`on_bar` 三个回调均通过 `handler.on_step_with_cache(input, &cache_ref)` 传递只读 `Cache`，且不跨回调持有外部可变借用，保证进程内与子进程回测在全部回调中的行为 100% 一致。
   - `InProcessBacktestStepHandler` 组合 `velo_engine::backtest_strategy_core::BacktestStrategyCore`，与 `velod` 的 `SubprocessBacktestStepHandler` 共享同一套订单规划、`after` 依赖、0 帧 `on_start` 结算与日志逻辑。
   - `InProcessBacktestStepHandler` 内部持有单线程 `tokio::runtime::Runtime` 同步驱动 `StrategyRuntime` microtask（并接入 `guard.rs` OOM/Watchdog 与 `stop_flag`），随 `VeloStrategyBridge` 在 `run_engine_thread` 退出时原线程 Drop（严格满足 V8 `Isolate` 同线程销毁约束）。

### 5.3 `velod` 与 `velo-command` 的精简（零 V8、零新增 `velod` 参数）

- **彻底清理交互式回测**：
  - `crates/velo-command`：移除 `Environment::Backtest`、交互式 `Action::Backtest` / `BacktestCommand`（`backtest input/account/start/stop/status`）DSL 及解析器分支；`Environment::from_str("backtest")` 返回明确提示（改用 `velo backtest run ...`）；保留 `BacktestSummary` 结构体供无头 `velo-runner run --json` 输出使用。
  - `apps/cli`：移除 `watch_backtest` 与 `--environment backtest` 交互分支。
  - `apps/velod`：移除所有 `backtest` 相关逻辑，**不新增任何用户 CLI 参数**；`apps/velod/src/backtest_manager.rs` 精简为专注 `replay` 的 `replay_manager.rs`（保留 `ReplayCommand`、`pause`/`resume`/`stop`、手工单与 `replay` 独立子进程策略挂载）。
- **移除本地 `replay` 的 `--execute` 拦截**：
  - 在 `replay_manager.rs` 移除 `require_replay_execute` 拦截（`replay` 仅读取本地 Parquet 做模拟撮合），通过 `velo start --environment replay` 启动。`testnet`/`mainnet` 通过 `--connect` 显式启用交易。

### 5.4 `velo` 单一入口、多客户端共享单例 `velod` 与数据目录收口（本次必改）

本地用户不再需要手动开双终端分别启动 `velod` 和 `velo`，由 `apps/cli`（`velo`）统一完成生命周期管理，同时 **100% 保持 1 个 `velod` 服务多个 `velo` 窗口**：

| 场景 | 用户操作 | `velo` 内部行为 | 进程形态与多客户端语义 |
| --- | --- | --- | --- |
| Paper / Replay / 公开查行情 | `velo start` / `velo start --environment replay` / `velo start --environment mainnet` | **先连后启**：优先连接 `Endpoint::for_environment(env)`；仅当未运行时自动在后台拉起同目录 **detached 单例 `velod`**（新 `testnet`/`mainnet` 服务默认只读） | **单环境单例常驻**：第 2..N 个 `velo` 直接附着到同一个 `velod`（最多 32 并发连接）；关闭任意 `velo` 窗口均不影响后台 `velod` 和其他窗口 |
| 实盘/定制服务启停与状态 | `velo start --environment testnet --connect [...]` / `velo stop [--environment <env>]` / `velo status [--environment <env>]` | 显式校验并后台拉起单例 `velod`；若同环境已有不兼容模式在运行，**绝不静默杀进程**，明确提示先 `velo stop`；`velo stop` 经同用户 IPC 触发优雅停机并等待端点释放 | 所有后续 `velo start --environment testnet` 窗口自动共享附着到该实盘 `velod`（共享风控、仓位与策略；各自保留独立 `use <symbol>` 选品） |
| 离线回测 / 参数寻优 | `velo backtest run ...`（别名 `velo bt run ...`） | 透传至同目录无头 `velo-runner run ...` 并原样返回退出码与输出 | 完全无状态、跑完即退、零 IPC/Daemon，天然支持脚本/CI N 核全并行 |

**关键实现约束**：
1. **CLI 控制子命令与 DSL 消歧（仅命令行顶层生效，不进交互 REPL）**：
   - `apps/cli` 保留 4 个顶层控制子命令，其余参数继续按 DSL 透传给 `velod`：
     1. `velo start`：支持会话选项 `--instrument`、`--workdir`，用 `--connect` 启用交易。服务选项包括 `--environment`、`--offline`、`--ws-action-inflight`、`--max-order-submit-rate`、`--max-order-modify-rate`、`--book-feed`、`--max-order-notional`、`--max-market-exposure`、`--clear-risk-limits`；
     2. `velo stop [--environment <env>]`（默认 `paper`，绝不误停其他环境）；
     3. `velo status [--environment <env>]`；
     4. `velo backtest run ...` / `velo bt run ...`（透传至 `velo-runner run ...`）。
2. **“先连后启”与多客户端不变量**：
   - 第 1 个 `velo` 拉起的 `velod` 与第 2..N 个 `velo` 连接的 `velod` 是同一个单例进程，共享风控限额、`halt` 状态、策略监管与 `replay` 作业；
   - 每个 `velo` 客户端本地独立维护自己的 `use <symbol>` 选品，跨窗口互不干扰；
   - 两个 `velo` 并发同时冷启动时，未抢到独占 IPC 端点的次 `velod` 立即退出，对应 `velo` 重试探测并自动附着到胜出的同一个 `velod`。
3. **应用层就绪探活、冲突检测与防死锁 `Shutdown` 协议**：
   - 在 `crates/velo-command/src/protocol.rs` 向后兼容扩展本地同用户控制请求 `DaemonInfo` 与 `Shutdown`（保持既有 `{ expression, instrument, workdir }` 客户端 JSON 请求零破坏）。
   - `DaemonInfo` 至少返回：`pid`、`environment`、`execute_enabled`、`offline`、`book_feed`、`log_path`（及风控/速率摘要）。`velo start` 检查已运行服务的离线状态与显式指定的盘口源和风控预设。设置不兼容时提示先 `velo stop --environment <env>`。
   - **应用层就绪探测**：`velo` 拉起后台 `velod` 后，以短退避（25ms → 100ms，**上限 25s**，覆盖 `LiveNode` 的 20s `wait_until_running` 预算）轮询发送 `DaemonInfo` 请求（而非仅做 `connect()`，避免 `velod` 提前 bind 尚未进入 `local::run()` 导致的假阳与首命令超时），每轮同步检查 `child.try_wait()`，异常退出立即读取日志末尾报错返回。
   - **防信号量自锁的 `Shutdown` 流程**：`apps/velod/src/local.rs` 收到 `Shutdown` 后，先触发停机信号、立即回发 `ShutdownAck` 并**立刻退出 `serve()` 释放当前连接 semaphore permit**（避免阻塞 `available.acquire_many(MAX_CONNECTIONS)` 造成死锁），随后由既有 Task C 完成优雅停机（停 TS 策略 → 关 IPC 使已附着客户端收到清晰断连提示 → `LiveNodeHandle::stop()` → 排空 SQLite WAL）。`velo stop` 收到 Ack 后轮询确认端点真正释放（**上限 35s**，覆盖 30s 策略停机预算）再退出，彻底消除 `velo stop && velo start` 竞态。
4. **统一持久化数据目录、Intent DB 防丢单保护与日志轮转**：
   - 定义 `<velo_data_dir>`：优先读取 `VELO_DATA_DIR`，未设置时默认 Unix `~/.velo` / Windows `%LOCALAPPDATA%\velo`（Unix 目录 `0o700`、文件 `0o600`）。
   - **实盘 Intent DB 收口**：由原相对 `cwd` 的 `.velo-{testnet,mainnet}.sqlite3` 迁移至 `<velo_data_dir>/state/velo-<env>[.<namespace>].sqlite3`（设置 `VELO_IPC_NAMESPACE` 时追加命名空间隔离测试）。启动实盘前若检测到当前 `cwd` 存在旧版 `.velo-<env>.sqlite3` 且新路径尚无库，**拒绝静默建空库**，明确报错指引手动迁移，杜绝丢失未决订单恢复记录。
   - **后台日志与轮转**：后台 `velod` 的 `stdout`/`stderr` 重定向至 `<velo_data_dir>/logs/velod-<env>[.<namespace>].log`；每次 `velod` 启动前若日志文件已超 **10 MiB**，自动轮转为 `.1`（保留 1 份），防止长期运行打满磁盘。
   - **跨平台后台脱离（Detach）与外置托管兼容**：Unix 使用 `process_group(0)`（或 `setsid`），Windows 使用 `CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS`；继续支持云端 systemd 或未来 Tauri 桌面直接托管 `velod`，本地已有外置 `velod` 监听同一端点时 `velo` 直接附着而不重复拉起。

---

## 6. 分阶段实施路线（5 个顺序 PR，均为本次必做范围）

每个 PR 独立编译、独立验收、独立可回滚：

### PR 1：抽取共享库 `crates/velo-engine` 与 `crates/velo-ts-runtime`（纯重构，零行为变更）

- **改动范围**：
  - 新增 `crates/velo-engine`（迁入 `order_planner`、`risk_gate`、`intent_db`、`manual_desk`、`bridge`、`backtest_host`，并抽出 `backtest_strategy_core` 与 `strategy_staging`）
  - 新增 `crates/velo-ts-runtime`（迁入 `runtime`、`indicators*`、`bootstrap.js`、`build.rs`，新增 `channel.rs`）
  - 根 `Cargo.toml` 注册两个新成员与 `rmp-serde = "1.3.1"`
  - `apps/velod` 与 `crates/ts-strategy-host` 切换引用新库，不改任何外部行为与协议
- **验收标准**：`cargo fmt --all -- --check`、`cargo test --locked --workspace` 全绿；`cargo tree -p velod -i v8` 返回空。

### PR 2：`strategy_wire` v1 二进制专线（Sync/Async 分层）+ 引入 `apps/velo-runner`（取代 `ts-strategy-host`）

- **改动范围**：
  - 更新 `crates/velo-command/src/ipc/{mod,unix,windows}.rs`：新增 `Endpoint::from_raw_name` 与同步客户端 `connect_sync`（Windows 非重叠 `OpenOptions` + 泛化 `verify_server`，Unix `std::os::unix::net::UnixStream` + `peer_cred`，零新增 `unsafe`）
  - 新增 `crates/velo-command/src/strategy_wire.rs`（8B 帧头、4 MiB 上限、热路径紧凑二进制含固定 69B `OrderBookDelta` + 控制路径 **`rmp_serde::to_vec_named`**、`SyncWireReader`/`SyncWireWriter` 与 `AsyncWireReader`/`AsyncWireWriter`）
  - 新增 `apps/velo-runner`（先实现 `VELO_RUNNER_MODE=strategy-host` 同步连接模式），退役 `crates/ts-strategy-host`
  - 更新 `apps/velod/src/strategy_supervisor.rs`：`AsyncHost`（Live/Paper）与 `SubprocessBacktestStepHandler`（Replay，内置轻量单线程 Tokio Runtime 驱动已 accept 连接）全部切到 `velo-runner`（支持 `VELO_RUNNER` 环境变量，过渡期兼容 `VELO_STRATEGY_HOST`）+ 专用 UDS/NamedPipe + 32B 原始 Token + `strategy_wire` v1，`stdin/stdout/stderr` 置 `Stdio::null()`，`env_clear()` 显式透传 Unix `XDG_RUNTIME_DIR`
- **必补测试**：
  1. `strategy_wire` 全消息类型编解码往返单测（`Quote` 固定 84B、`OrderBookDelta` 固定 69B、`CompletedEmpty` 固定 8B、枚举非法值拒绝、`bar_type_idx` 越界拒绝，以及 `StrategyExecutionEvent`/`StrategyQueryResult`/`StrategyTradeResult` 全部变体的 `rmp_serde::to_vec_named` 往返测试）。
  2. 大载荷测试：> 128KB 的 `OrderBookDeltas` 与 `QueryResult` 正常收发。
  3. 鉴权、跨平台与异常退出测试：错误 Token 被拒绝；子进程启动崩溃不干等超时；子进程意外写 `stdout` 不影响帧同步；Linux 设置自定义 `XDG_RUNTIME_DIR` 时子进程正常建连；Windows 非重叠 `connect_sync` 与 `AsyncHost`/`SubprocessBacktestStepHandler` 双端互通。
  4. 依赖与参数核对：`cargo tree -p velod -i v8` 为空；`velod --help` 零新增参数。

### PR 3：`velo-runner` 无头全速并行回测、进程内安全防线与清理交互式回测

- **改动范围**：
  - 新增 `crates/velo-ts-runtime/src/guard.rs`（RAII 封装 `v8` 64MB Near-Heap-Limit 软中断 + OOM 跳过 `on_stop` + 单线程复用代际 Watchdog 联动 `stop_flag`）
  - 更新 `crates/velo-engine/src/{bridge.rs,backtest_host.rs}`：支持单次初始化的 `BacktestStepHandlerFactory -> (handler, subscriptions)` 与无 `Send` 约束的 `BacktestStepHandler`，并统一 `on_trade`/`on_bar`/`on_quote` 均透传 `&Cache`
  - 在 `apps/velo-runner` 实现 `in_process_ts.rs` 与无头批跑模式 `velo-runner run`（支持重复 `--strategy`、风控参数与固定 `--json` 输出结构）
  - 精简 `crates/velo-command`、`apps/cli` 与 `apps/velod`：
    - 移除 `Environment::Backtest`、交互式 `Action::Backtest` / `BacktestCommand` DSL 与 `watch_backtest`（传入 `--environment backtest` 时清晰引导使用 `velo backtest run`），保留 `BacktestSummary`；
    - 在 `apps/cli` 接入 `velo backtest run ...`（及 `velo bt run ...`）透传至无头 `velo-runner run ...`；
    - `apps/velod` 将 `backtest_manager.rs` 精简为 `replay_manager.rs` 并移除本地 `replay` 的 `--execute` 门槛（保留 `--execute` 参数兼容不报错）。
- **必补测试**：
  1. **差分一致性集成测试**：同一 L2 Parquet + 综合策略（指标、`on_quote`/`on_trade`/`on_bar` 内 `ctx.query.*`、`ctx.trade.limit/market/batch`、`after` 依赖、`on_order_event`/`on_position_event`、`on_start` 0 帧边界），对比 `velo-runner run` 进程内模式 vs `SubprocessBacktestStepHandler` 子进程模式，断言成交、余额、PnL、日志与 `BacktestSummary` **逐项完全一致**。
  2. **多策略与风控批跑测试**：单次 `velo-runner run` 挂载多 `--strategy` + `--max-order-notional`/`--max-market-exposure` + `--json` 契约校验。
  3. **OOM、死循环与中断隔离测试**：恶意分配内存、`while (true) {}` 与 `stop_flag` 外部取消在 `velo-runner` 中均受控降级为 `Faulted` 或及时中止，RAII 清理无崩溃、无僵尸进程、无线程泄漏。
  4. **多进程完全并行回测测试**：同时并发启动 4 个 `velo backtest run` / `velo-runner run` 进程跑不同时间窗/策略，结果互不干扰、全部确定性一致。
  5. **Replay 独立进程与免 `--execute` 测试**：`velod --environment replay`（不带 `--execute`，含 `replay pause` → `strat start` → `replay resume`）全程走隔离 `velo-runner` 子进程 + `strategy_wire` v1。

### PR 4：`velo` 单入口托管 `velod`、统一数据目录与多客户端共享验证

- **改动范围**：
  - 更新 `crates/velo-command/src/protocol.rs`：向后兼容扩展本地同用户 `DaemonInfo`（`pid`/`environment`/`execute_enabled`/`offline`/`book_feed`/`log_path`）与 `Shutdown` 控制请求
  - 更新 `apps/velod/src/{local.rs,main.rs}`：
    - 接入 `DaemonInfo` 与防死锁 `Shutdown`（先触发停机、回 Ack、立刻释放 permit，再执行 Task C 优雅停机），**不新增 `velod` 用户 CLI 参数**；
    - 实盘 Intent DB 收口至 `<velo_data_dir>/state/velo-<env>[.<namespace>].sqlite3`，增加旧 `cwd` `.velo-<env>.sqlite3` 迁移保护检查。
  - 更新 `apps/cli/src/`：
    - `paper` / `replay` / `testnet` / `mainnet` 公开模式实现 **先连后启** 自动拉起 detached 单例 `velod` + 25s 应用层 `DaemonInfo` 探活 + `child.try_wait()` 失败日志诊断 + 10 MiB 日志启动轮转；
    - 实现顶层控制命令 `velo start`（完整参数透传 + `DaemonInfo` 冲突保护）、`velo stop`（默认 `paper`，等待端点释放上限 35s）、`velo status`。
- **必补测试**：
  1. **1 个 `velod` + 多 `velo` 并发共享测试**：第 1 个 `velo` 自动拉起 `paper` / `replay` 后台 `velod`；第 2、3 个 `velo` 直接附着到同一 `velod`（验证 PID 相同、跨窗口共享风控限额/策略列表/`replay` 状态、各自 `use <symbol>` 独立）；关闭第 1 个 `velo` 后其余 `velo` 与后台 `velod` 正常工作；执行 `velo stop` 后优雅退出、清理 socket/WAL，且紧接着 `velo start` 无端点竞争失败。
  2. **安全、冲突与竞态测试**：`velo --environment mainnet query quote` 自动拉起只读 `velod`；`velo start --environment testnet --connect` 可连接已有只读服务，显式指定不兼容的 `--book-feed` 时提示配置冲突；两个 `velo` 并发冷启动不会产生双 `velod`；`Shutdown` 在并发连接下零死锁。
  3. **数据目录与启动失败诊断测试**：验证 Intent DB 落盘 `<velo_data_dir>/state/` 与旧 `cwd` 库防丢单报错、按 `VELO_IPC_NAMESPACE` 隔离日志与 DB、超 10 MiB 日志轮转，以及配置错误时快速读日志报错不卡满 25s。

### PR 5：全链路性能基准压测与全仓文档同步

- **基准压测**（`--release` 构建，`apps/velo-runner/tests/perf_benchmarks.rs` 内确定性生成 10 万帧 20 档 BTC L2 Parquet 与内联策略 `bench_l2_trader.ts`——每帧扫描全部 20 档盘口并每 1,000 帧执行市价开平仓共 200 笔成交；同时保持原 `apps/velod/tests/fixtures/on_quote_trade_perf.ts` 夹具完好）：
  - `backtest` 10 万帧总耗时与吞吐对比：重构前（`velod` + JSON stdio 子进程） vs `velo-runner run`（进程内 V8）及 4 进程完全并行总吞吐。
  - Live / Paper / Replay 子进程热路径延迟（`on_quote` / `on_book_deltas` p50/p95/p99）与每千帧 syscall 次数对比。
- **全仓文档同步**：一次性更新 `README.md`（快速上手改为单入口 `velo` + 无头并行 `velo backtest run` 流程，保留云端/systemd 直接托管 `velod` 说明）、`doc/design/{README,market-quant,workspace-runtime}.md`、`doc/velo_v2_0.md` 与 `doc/implementation/{08-historical-replay,09-strategies-algos,progress}.md`（同时标注 `VELO_STRATEGY_HOST` 弃用迁移至 `VELO_RUNNER`）。

---

## 7. 验收门槛与风险清单

| 维度 | 验收标准 |
| --- | --- |
| 用户入口与多客户端 | 本地只需操作 `velo` 单一入口；1 个单例 `velod` 稳定服务多个并发 `velo` 窗口，关闭任一窗口不影响后台与其余客户端；`velod --help` **零新增参数** |
| 进程与依赖隔离 | `velod` 与 `velo` 依赖树 **零 V8**；全仓仅 `velo-runner` 链接 1 份 V8 |
| 环境与并行边界 | `mainnet` / `testnet` / `paper` / `replay` 全部经 `velod` + 隔离 `velo-runner` 子进程；离线 `backtest` 仅走无头无状态 `velo backtest run` / `velo-runner run` 进程内 V8，支持 N 核完全并行 |
| SDK 与一致性 | 现有 `examples/strategies/*.ts` 与实时/预演 DSL 零破坏；`velo-runner run` 进程内 vs 子进程（含 `on_quote`/`on_trade`/`on_bar` 内 `ctx.query.*`）差分测试 100% 一致 |
| Backtest 吞吐 | 原定目标：10 万帧 L2（含 `on_book_deltas`）单进程提速 **≥ 5×～10×**，且支持多进程多核线性扩展。<br>**Architect 实测验收口径**：20 档 L2 全链路受约 `1.6 s` 固定 Parquet Arrow + Nautilus `BacktestEngine` 撮合底噪（Amdahl 定律）约束，单进程全链路实测 **`3.80×`**（扣除底噪后策略交付/V8 路径提速 **`> 6×`**），Architect 明确按单进程独立指标签收；4 进程并行实测扩展 **`2.85×`**（聚合 **`76,598.8 frames/s`**，较旧单守护进程基线 **`10.84×`**），单进程与多核吞吐严格分列、互不替代 |
| Live/Replay 子进程开销 | `strategy_wire` v1 空日志回调往返 syscall **≤ 4 次**；`QuoteTick` 帧 **92B**（8B 头 + 84B 体）、单条 `OrderBookDelta` **69B**；支持 **> 64KB** 大帧（上限 4 MiB） |

### 风险与规避

1. **现有回测 e2e 测试迁移**：`apps/velod/tests/phase4_e2e_backtest_replay_paper.rs` 等测试当前在 `velod` 进程下跑交互式 `backtest`，PR 3 需将其回测用例对应迁移至无头 `velo backtest run` / `velo-runner run` 端到端测试，保持覆盖率不降。
2. **跨平台链接与传输验证**：`velo-runner` 依赖 `nautilus-backtest` + `velo-engine` + `v8`，PR 2/PR 3 合入前需同时在 macOS、Linux（含 `XDG_RUNTIME_DIR`）与 Windows x64（含非重叠 `connect_sync` Named Pipe）验证编译、链接与测试通过（若希望 `velo-runner` 不链接 `rusqlite`，可在 `crates/velo-engine` 中将 `intent_db` 置于 `feature = "intent-db"` 下，仅 `velod` 启用）。
3. **旧版实盘 Intent DB 平滑迁移**：老用户若此前在项目目录跑过 `velod --environment testnet/mainnet --execute`，当前目录可能残留 `.velo-{testnet,mainnet}.sqlite3`；PR 4 启动保护会在检测到旧库且新目录无库时显式中断并提示迁移命令，避免静默丢失未决订单恢复记录。
4. **后续微优化预留**：若 PR 5 压测后发现 `serde_v8::to_v8` 构造 JS 对象成为进程内 `on_book_deltas` 新热点，可在不改任何架构和协议的前提下，仅在 `crates/velo-ts-runtime` 内局部优化为直接 V8 对象构造。（**已在 PR 5 按实测热点落地**：采用 `v8::Object::with_prototype_and_properties` 批量构造冻结 null-prototype 记录与 `v8::Array::new_with_elements` 构造自有索引数组，同时保留完整 `JsError` 调用栈与未处理 Promise 拒绝检查；实测 10 万帧 20 档 L2 单进程吞吐由 `12,860 frames/s` 提升至 `26,873 frames/s`，`on_book_deltas` 20 档 p50 由 `55.9 µs` 降至 `30.9 µs`。）

---

## 8. PR 5 实测基准结果（Release）

### 8.1 测试环境、基线来源与复现命令

- **硬件与系统**：AMD Ryzen 5 9600X（6 物理核 / 12 逻辑处理器，3.9 GHz），31.2 GiB RAM，Windows 11 x64（`10.0.26300`），Rust `1.100.1`（`--release --locked`）
- **测得版本与历史参考基线来源**：
  - **历史参考基线 ①（重构前）**：`e7faedc09e78fd1f4c9a66bb839a8274fb85115a`（旧版 `velod --environment backtest` + `ts-strategy-host` JSON stdio 子进程）。在同一主机上的独立临时目录检出 `e7faedc` 后，使用与 `perf_benchmarks.rs` 相同的 100,000 帧 20 档 BTC L2 Parquet 与内联策略 `bench_l2_trader.ts`，通过旧版交互式 `backtest input`/`start` 驱动测得（此行为历史对照记录，下方复现命令仅直接重跑当前 PR 5 代码）。
  - **历史参考基线 ②（PR 1–4 合入态）**：`origin/main` @ `ec8ec968099b659a3dbf1b170545bda986f39e26`（含 PR #7、PR #9、PR #8、PR #10，未做 §7 风险 #4 优化）。在同一主机使用相同 100,000 帧 20 档 Parquet 与 `bench_l2_trader.ts` 执行 `velo-runner run --json` 测得（历史对照记录）。
  - **PR 5 最终版本**：基于 `ec8ec968` 新增 `apps/velo-runner/tests/perf_benchmarks.rs` 并按 §7 风险 #4 仅在 `crates/velo-ts-runtime` 内落地直接 V8 null-prototype 冻结记录（`Object::with_prototype_and_properties`）+ 自有索引数组（`Array::new_with_elements`）与单 Scope 同步调用（保留完整 `JsError` 栈与未处理 Promise 拒绝检查，零架构与协议变更）。
- **PR 5 复现命令**（直接复现下方 PR 5 全部 3 项回测模式、Named Pipe 延迟与线协议/I/O 不变量）：
  ```powershell
  cargo build --release --locked --workspace --bins
  cargo test --locked -p velo-runner --test perf_benchmarks
  cargo test --release --locked -p velo-runner --test perf_benchmarks -- --ignored --nocapture --test-threads=1
  ```

### 8.2 10 万帧 BTC L2 回测吞吐对比（20 档深度 / 帧，`on_book_deltas` + `on_quote` + 200 笔成交）

数据集与工作负载：由 `apps/velo-runner/tests/perf_benchmarks.rs` 确定性生成 100,000 帧 BTC L2 Parquet（每帧 10 买 + 10 卖 = 20 档，7.10 MiB），运行其内联策略 `bench_l2_trader.ts`（每帧扫描全部 20 档盘口并在 `on_quote` 中每 1,000 帧执行一次市价开平仓，共 200 笔成交；PR 5 进程内与 `strategy_wire` v1 子进程实测全部 12 项 `BacktestSummary` 字段及 `quotes_processed=100,000`、`book_updates_processed=100,000` 逐字段完全一致）：

| 测试模式 | 墙钟耗时 | 吞吐（frames/s） | 相对 `e7faedc` 提速 | 备注 |
| --- | --- | --- | --- | --- |
| 重构前基线 `e7faedc`（历史参考：`velod` + `ts-strategy-host` JSON stdio） | `14.158 s` | `7,063.2` | `1.00×` | 同机同数据集/策略历史对照，单守护进程串行 |
| PR 1–4 基线 `ec8ec96`（历史参考：`velo-runner run`，未做风险 #4 优化） | `7.776 s` | `12,860.2` | `1.82×` | 同机同数据集/策略历史对照，热点集中于 `serde_v8::to_v8` |
| **PR 5 单进程进程内 V8（`velo-runner run --json`）** | **`3.721 s`** | **`26,872.9`** | **`3.80×`**（单进程独立指标） | 较 `ec8ec96` 提速 `2.09×`，较 `strategy_wire` v1 子进程提速 `1.76×`（单帧总计 `37.2 µs`，含 Parquet 解码 + 200 万条 L2 增量撮合 + 20 万次 V8 回调、null-prototype 冻结对象与未处理 Promise 拒绝检查） |
| **PR 5 4 进程完全并行（`4 × velo-runner run`，共 40 万帧）** | **`5.222 s`**（单进程均 `5.200 s`） | **`76,598.8`**（聚合） | **`10.84×`**（多核聚合，另计） | 相对单进程并行扩展 **`2.85×`**，4 份 JSON 摘要 100% 比特级一致 |
| PR 5 `strategy_wire` v1 子进程（`velo-runner` `strategy-host`） | `6.547 s` | `15,274.6` | `2.16×` | 与 `velo-runner run` 全部 12 项 `BacktestSummary` 及回调计数 100% 精确一致 |

> 说明（单进程口径与 §7 门槛对照）：单进程全链路实测提速为 **`3.80×`**（`3.721 s` vs `14.158 s`），低于原定 §7 纸面目标 `≥ 5×`。原因在于 20 档 L2 全链路 `3.721 s` 中已包含约 `1.6 s` 不可规避的 Parquet Arrow 读取与 Nautilus `BacktestEngine` 20 档盘口撮合固定底噪（Amdahl 定律）；扣除该固定引擎底噪后，V8 策略交付与执行路径提速超过 **`6×`**。Architect 已显式按上述单进程实测结果签收通过，并明确将 **单进程提速（`3.80×`）** 与 **4 进程并行扩展（`2.85×` / 聚合 `76,598.8 frames/s`，较单守护进程基线 `10.84×`）** 严格分列报告，不以多核聚合吞吐替代单进程门槛。

### 8.3 Live / Paper / Replay `strategy_wire` v1 子进程热路径延迟（Named Pipe，20,000 样本）

真实 `velo-runner`（`VELO_RUNNER_MODE=strategy-host`）子进程经本机 Named Pipe + `strategy_wire` v1 通信（预热 `1,000` 次，采样 `20,000` 次空日志回调；每次计时结束后在 `--release` 中均以 `assert_eq!` 逐条验证回复为 `CompletedEmpty`）：

| 回调与帧大小 | p50 (µs) | p95 (µs) | p99 (µs) | Mean (µs) | 吞吐（callbacks/s） |
| --- | --- | --- | --- | --- | --- |
| `on_quote`（92B 请求 / 8B `CompletedEmpty` 回复） | **`14.5`** | **`17.6`** | **`43.5`** | `15.3` | **`65,307`**（0.306 s） |
| `on_book_deltas` 20 档 L2（1,417B 请求 / 8B 回复） | **`30.9`** | **`43.3`** | **`69.0`** | `33.1` | **`30,184`**（0.663 s） |

### 8.4 线协议与 I/O 预算不变量验收（`perf_benchmarks.rs` 非忽略单测）

| 验收项 | 实测断言结果 |
| --- | --- |
| `QuoteTick` 线帧总长 | **92 bytes**（8B 头 + 84B 紧凑体） |
| 单条 `OrderBookDelta` 载荷步长 | **69 bytes**（20 档总帧 `8 + 29 + 20×69 = 1,417` bytes） |
| `CompletedEmpty` 线帧总长 | **8 bytes**（8B 头 + 0B 载荷） |
| 大载荷往返（> 64 KiB，4 MiB 上限） | 2,500 条 `OrderBookDeltas` 载荷 `29 + 2,500×69 = 172,529 B`（**`~168.5 KiB`**，含 8B 帧头总长 `172,537 B`）与 `160 KiB`（`163,840 B`）`QueryResult` 在 `SyncWire`/`AsyncWire` 均无损往返；超 4 MiB 返回 `FrameTooLarge` |
| 空日志回调往返 I/O 调用次数 | `SyncWire` 与 `AsyncWire` 计数适配器实测均为 **精确 4 次（1W + 1R / 端）≤ 4 次**，零逐字段碎写 |
| 依赖隔离与参数红线 | `cargo tree -p velod -i v8` 与 `cargo tree -p velo-cli -i v8` 均为空；`velod --help` 零新增用户参数 |
