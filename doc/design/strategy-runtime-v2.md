# Velo 策略运行时、回测解耦与单入口托管架构设计及开发操作文档

> **文档状态**：定稿（Final · 2026-12-11，全部 5 个 PR 均纳入本次改造完整范围）  
> **基线版本**：`origin/main` @ `d8656ad0ebdf065194f80e690b0b3f41c6b9f585`（含 PR #6）  
> **目标拓扑**：三二进制（`velo` 唯一用户入口 + 无 V8 的 `velod` + 唯一含 V8 的 `velo-runner`）+ 公共引擎库 `crates/velo-engine` + 公共 TS 运行时 `crates/velo-ts-runtime`  
> **相关文档**：[模块总览](README.md) · [行情、策略与历史回测](market-quant.md) · [命令、桌面、本地运行与云服务](workspace-runtime.md)  
> **核心架构约束（全部必守）**：
> 1. **用户本地只操作一个 `velo` CLI**，且 **100% 保持“1 个 `velod` 支持多个 `velo` 并发连接”**（先连后启、单环境单例、多窗口共享附着；同时保留 `velod` 独立被 systemd / 云端 / Tauri 托管的能力）；
> 2. **`velod` 零 V8、零新增用户 CLI 参数**，专注实时交易与预演域（`mainnet` / `testnet` / `paper` / `replay`）；
> 3. **全仓仅链接一份 V8**（集中在 `velo-runner`），杜绝双份 ~30MB 体积与重复链接；
> 4. **`mainnet` / `testnet` / `paper` / `replay` 全部保持独立进程强隔离**（保证 `replay` 与线上运行形态一致），**仅离线 `backtest`** 走进程内 V8 全速执行，并支持多核多进程并发；
> 5. **100% 保持 `@velo/strategy-sdk` 与现有 DSL 兼容**，现有策略脚本零改动。

---

## 1. 背景与核心架构决策（ADR）

### 1.1 当前瓶颈（源码核实）

| 瓶颈 | 源码位置 | 影响 |
| --- | --- | --- |
| 回测与实盘守护进程耦合 + 逐帧锁步跨进程往返 | `apps/velod/src/{backtest_manager.rs,strategy_supervisor.rs}` | 跑回测需另启 `velod` 守护进程且单作业串行；百万帧 L2 回测产生数百万次上下文切换 |
| 热路径 JSON 编解码 + UTF-8 校验 | `crates/velo-command/src/ipc.rs` (`decode_frame` / `write_frame*`) | `QuoteTick` / `OrderBookDeltas` 每帧分配 `Vec` 并格式化小数字符串 |
| 裸流无缓冲多系统调用 | `ipc.rs` + `crates/ts-strategy-host/src/connection.rs` | 单帧读 3 次 syscall（1B + 7B + body）、写 2 次 syscall + flush，一次往返 ≥10 次 syscall |
| 64KB 帧上限与 `stdout` 污染风险 | `ipc.rs` (`MAX_FRAME_BYTES = 64 * 1024`)、`crates/ts-strategy-host/src/bootstrap.js` | 深盘口/大查询触发 `response_too_large`；任何底层库误写 `stdout` 即破坏帧同步 |
| 本地双终端运维成本 | `apps/cli` + `apps/velod` | 用户每次使用都必须先手启一个常驻 `velod` 终端，再开 `velo` 终端连接 |

### 1.2 核心架构决策（ADR-1 ~ ADR-6）

- **ADR-1 · 三二进制清晰解耦（方案 B）**：
  - **`velo`**（`apps/cli`）：唯一面向用户的终端入口；无 V8、无 Nautilus 引擎依赖。
  - **`velod`**（`apps/velod`）：实盘与预演守护进程，只负责 `mainnet` / `testnet` / `paper` / `replay`；**不依赖 `deno_core`/V8**，彻底移除 `--environment backtest` 与任何进程内用户 JS 执行，物理级保障实盘安全，且 **零新增用户 CLI 参数**。
  - **`velo-runner`**（`apps/velo-runner`，取代原 `crates/ts-strategy-host`）：**全仓唯一链接 V8 的二进制**，承担两种内部职责：
    1. **隔离策略宿主模式（Strategy Host）**：由 `velod` 以 `env_clear()` + 内部环境变量 `VELO_RUNNER_MODE=strategy-host` 自动拉起，供 `mainnet` / `testnet` / `paper` / `replay` 运行强隔离 TS 策略（每实例独立 PID 与 64MB V8 堆，经专用本地连接 + `strategy_wire` v1 二进制通信）。
    2. **离线全速回测模式（Backtest Runner）**：独立于 `velod` 运行，在进程内直接用 V8 驱动 Nautilus `BacktestEngine`（零跨进程切换、零序列化、跑完即释放全部内存、天然支持多核多进程并发参数寻优）。
- **ADR-2 · 抽取两个共享库，保证实盘/回放/回测撮合与策略逻辑 100% 同源**：
  - **`crates/velo-engine`**：从 `apps/velod/src/` 抽出与 `nautilus-live` 无关的核心引擎模块（`order_planner`、`risk_gate`、`intent_db`、`manual_desk`、`bridge`、`backtest_host`、`backtest_strategy_core`），供 `velod`（Live/Paper/Replay）与 `velo-runner`（Backtest）共同依赖。
  - **`crates/velo-ts-runtime`**：从 `crates/ts-strategy-host` 抽出 `StrategyRuntime`、原生/自定义指标、`oxc` 转译、`bootstrap.js`、`StrategyHostChannel` 与进程内 V8 安全防线（`guard.rs`），仅由 `apps/velo-runner` 依赖。
- **ADR-3 · 策略专用混合二进制协议（`strategy_wire` v1，与 CLI IPC v7.0 解耦）**：
  - CLI ↔ `velod`（以及 `velo --environment backtest` ↔ 会话私有 `velo-runner`）继续使用现有 JSON IPC v7.0（`crates/velo-command/src/ipc.rs`），CLI 控制面零破坏。
  - `velod` ↔ `velo-runner`（策略宿主模式）使用独立 `strategy_wire` v1：8 字节帧头、4 MiB 帧上限。
  - **热路径消息**（`Quote`、`TradeTick`、`BookDeltas`、`Bar`、`CompletedEmpty`）采用**手写紧凑小端二进制编码**（直接编码 `i128`/`u128` 定点 `raw` + `u8` 精度，省略重复 `instrument_id`）。
  - **控制/冷路径消息**（`Start`、`Ready`、`Execution`、`Query`/`QueryResult`、`Trade`/`TradeResult`、`CompletedWithLogs`、`Failed`）采用 **`rmp-serde`（MessagePack）**——`Cargo.lock` 已锁定 `rmp-serde = "1.3.1"`，**无需新增外部依赖**，原生兼容 `serde_json::Value` 与 `#[serde(tag = "...")]`（禁止直接对现有枚举套非自描述的 `bincode`/`postcard`）。
- **ADR-4 · 专用临时本地连接替代 `stdin/stdout` + 缓冲合并 I/O**：
  - `velod` 为每个 `velo-runner` 策略子进程绑定一次性本地监听端点（复用 `crates/velo-command/src/ipc/{unix,windows}.rs` 的当前用户 ACL 与 `peer_cred` 校验，**零新增 `unsafe`**），通过 `env_clear()` 后的内部环境变量传递端点名与 32B 随机 Token；子进程 `stdin/stdout/stderr` 全部置 `Stdio::null()`，彻底根除 `stdout` 污染。
  - 写端复用 `Vec<u8>` 合并 `header + body` 单次 `write_all`，读端套 64KB `BufReader` 复用读缓冲，单次往返从 ≥10 次 syscall 压至 2~4 次。
- **ADR-5 · `velo-runner` 进程内回测的线程所有权与容错边界**：
  - 通过 `BacktestStepHandlerFactory` 将 `!Send` 的 `JsRuntime` 延迟到 `BacktestEngine` 线程内就地构造，并直接借用 `VeloStrategyBridge` 已有的 `Rc<RefCell<Cache>>` 实现 **零 `unsafe`** 同步 `ctx.query`。
  - 在 `velo-ts-runtime/src/guard.rs` 内加装 V8 Near-Heap-Limit 软中断（64MB 上限优雅降级 `Faulted`，防止 `abort()`）与 `v8::IsolateHandle` 原子看门狗（死循环超时中止）。
- **ADR-6 · `velo` 单一入口与“先连后启”单例托管（本次改造一并交付）**：
  - 本地用户日常只需操作 `velo` 一个命令。
  - 对 `paper` / `testnet` / `mainnet` / `replay`：`velo` 采用 **“先连后启、单环境单例”** 模型——优先连接已运行的同环境 `velod`；仅在未运行时于后台拉起唯一的 detached `velod`；多个 `velo` 窗口并发附着到同一个 `velod`（继续支持最多 32 个并发客户端），关闭任意 `velo` 窗口均不影响后台 `velod` 与其他客户端；**自动拉起严禁隐式开启实盘 `--execute`**。
  - 对 `backtest`：`velo --environment backtest` 自动拉起会话私有 `velo-runner`（随 CLI 退出自动释放，支持多窗口同时跑不同回测），`velo backtest run ...` 透传至 `velo-runner run` 支持多核无头批跑。

---

## 2. 目标架构与依赖拓扑

```mermaid
flowchart TB
    subgraph SharedCrates["共享基础与引擎库"]
        CMD["crates/velo-command\n(DSL · CLI IPC v7 · strategy.rs · 新增 strategy_wire.rs)"]
        VEN["crates/velo-venues\n(VenueRegistry · HyperliquidPlugin)"]
        REP["crates/replay (velo-replay)\n(Parquet 3层流式数据管线)"]
        ENG["crates/velo-engine (新增)\n(OrderPlanner · RiskAdmissionGate · IntentDB\nVeloManualDesk · VeloStrategyBridge · BacktestHost\nBacktestStrategyCore)"]
        RTS["crates/velo-ts-runtime (新增 · 仅此库依赖 V8)\n(StrategyRuntime · Indicators · OXC · Channel · Guard)"]
    end

    subgraph Apps["三个最终二进制产物（用户仅操作 velo，全仓仅 velo-runner 含 V8）"]
        CLI["apps/cli -> velo\n(唯一用户 CLI 入口 · 自动托管 velod / velo-runner · 无 V8)"]
        VELOD["apps/velod -> velod\n(Live / Paper / Replay 单例守护进程 · 零 V8)"]
        RUNNER["apps/velo-runner -> velo-runner\n(唯一含 V8: 策略隔离子进程 + 离线全速回测)"]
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

    subgraph OfflineDomain["离线研究回测域：完全独立于 velod，支持多核并发"]
        U3["velo --environment backtest\n(会话私有 runner，退出即释)"] <-->|"私有 IPC v7"| RB["velo-runner (backtest)\nBacktestEngine + 进程内 V8\n零跨进程 · 零序列化"]
        U4["velo backtest run (×N 进程并发)"] -->|"无头一键批跑"| RB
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
   - `bridge.rs`
   - `backtest_host.rs`
   - 新增 `backtest_strategy_core.rs`（从 `strategy_supervisor.rs` 抽出的传输无关回测订单状态机：`observe_outcomes`、`settle_completed_in_flight`、`drain_queued_trades`、`plan_backtest_trade`、日志缓冲与 `BoundedTradeOutcomeHistory`，供 `velod` 的 `replay` 子进程 Handler 与 `velo-runner` 的 `backtest` 进程内 Handler 共同组合）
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
   - 改造 `runtime.rs` 中的 `op_strategy_query` / `op_strategy_trade` 从 `OpState` 借用 `SharedChannel`，并导出 `probe_strategy_metadata(...)` 供挂载前语法/指标校验。
   - 新增 `src/guard.rs`（进程内回测安全防线）：
     - **OOM 软中断**：注册 `isolate.add_near_heap_limit_callback(...)`，超 64MB 时临时放宽 8MB 缓冲并调用 `isolate.terminate_execution()` + 置位 `oom_flag`，转为单策略 `Faulted`，避免静默 `abort()`。
     - **死循环看门狗**：通过 `v8::IsolateHandle` + 单 `AtomicU64` 截止时间戳（热路径仅 2 次原子写，零锁零 syscall），Watchdog 每 50ms 检视，单回调超 1s（`on_start` 超 5s）即终止 JS 执行并标记 `Faulted`。

---

## 4. 详细设计二：`strategy_wire` v1 二进制协议与专用本地连接

### 4.1 协议模块：`crates/velo-command/src/strategy_wire.rs`

**保持 `crates/velo-command/src/ipc.rs`（CLI IPC v7.0）协议兼容性不变。**

#### 帧头布局（8 字节，小端）

```text
 0       1       2       3       4       5       6       7
+-------+-------+-------+-------+-------+-------+-------+-------+
| MAGIC |  VER  | TYPE  | FLAGS |      PAYLOAD_LEN (u32 LE)     |
+-------+-------+-------+-------+-------+-------+-------+-------+
```

- `MAGIC = 0x56` (`'V'`)，`VER = 1`，`MAX_WIRE_FRAME_BYTES = 4 * 1024 * 1024`（4 MiB，彻底解决 64KB 截断）。
- `FLAGS bit 0`：`0` = 紧凑手写二进制（热路径），`1` = `rmp-serde` MessagePack（控制路径，`Cargo.lock` 已有 `1.3.1`）。

#### 消息类型表

| `TYPE` | 方向 | 编码 | 载荷内容 |
| --- | --- | --- | --- |
| `0x01` `Quote` | `velod → runner` | 紧凑二进制 | **固定 84B**：`bid_px(i128+u8)`, `ask_px(i128+u8)`, `bid_sz(u128+u8)`, `ask_sz(u128+u8)`, `ts_event(u64)`, `ts_init(u64)`（复用已绑定 `instrument_id`） |
| `0x02` `TradeTick` | `velod → runner` | 紧凑二进制 | `px(i128+u8)`, `sz(u128+u8)`, `aggressor_side(u8)`, `trade_id_len(u16)+bytes`, `ts_event(u64)`, `ts_init(u64)` |
| `0x03` `BookDeltas` | `velod → runner` | 紧凑二进制 | `flags(u8)`, `sequence(u64)`, `ts_event(u64)`, `ts_init(u64)`, `delta_count(u32)` + N × 紧凑 `OrderBookDelta` |
| `0x04` `Bar` | `velod → runner` | 紧凑二进制 | `bar_type_idx(u16)`（`Start` 时下发 `bar_type_table: Vec<BarType>`）+ `open/high/low/close/volume` + `ts_event/ts_init` |
| `0x10` `CompletedEmpty` | `runner → velod` | 零载荷（0B） | **仅 8B 帧头**（无日志回调快速路径，零堆分配） |
| `0x11` `CompletedWithLogs` | `runner → velod` | MessagePack | `Vec<String>` |
| `0x20` `Start` | `velod → runner` | MessagePack | `instrument_id`, `bar_type`, `indicator_bars`, `bar_type_table: Vec<BarType>` |
| `0x21` `Execution` | `velod → runner` | MessagePack | `Box<StrategyExecutionEvent>` |
| `0x22` `QueryResult` | `velod → runner` | MessagePack | `id: u32`, `StrategyQueryResult` |
| `0x23` `TradeResult` | `velod → runner` | MessagePack | `id: u32`, `StrategyTradeResult` |
| `0x24` `Stop` / `0x25` `FinishStop` | `velod → runner` | 零载荷（0B） | 仅 8B 帧头 |
| `0x30` `Ready` | `runner → velod` | MessagePack | `callbacks`, `indicators`, `execution_callbacks` |
| `0x31` `Query` | `runner → velod` | MessagePack | `id: u32`, `StrategyQuery` |
| `0x32` `Trade` | `runner → velod` | MessagePack | `id: u32`, `StrategyTrade`, `after: Option<u32>` |
| `0x33` `Failed` | `runner → velod` | MessagePack | `message: String` |

### 4.2 合并写 + 缓冲读与专用本地连接

- **`WireWriter<W>`**：复用 `write_buf: Vec<u8>`（初容 4KB，超大帧后缩回 64KB），8B 占位 → 写入 payload → 回填头 → **单次 `write_all(&write_buf)`**。
- **`WireReader<R>`**：包裹 `BufReader::with_capacity(64 * 1024, stream)` + 复用 `read_buf: Vec<u8>`，消除单字节探 EOF 与每帧临时分配。
- **专用本地连接建立（`velod` ↔ `velo-runner` 策略宿主模式，零 `unsafe`）**：
  - `velod` 在 `AsyncHost::start`（Live/Paper）和 `TsBacktestStepHandler::spawn_and_start`（Replay；改造后演进为子进程实现 `SubprocessBacktestStepHandler`）绑定一次性端点：`Endpoint::with_namespace(env, &format!("strat-{pid}-{nonce}"))` + `LocalListener::bind(&endpoint)`（复用 Unix `0o600` + `peer_cred` / Windows 当前用户 ACL）。
  - 拉起同目录的 `velo-runner`（`stdin/stdout/stderr` 全部 `Stdio::null()`，`env_clear()`，仅传入 `VELO_RUNNER_MODE=strategy-host`、`VELO_STRATEGY_ENDPOINT`、`VELO_STRATEGY_TOKEN`（32B hex）、`VELO_STRATEGY_SOURCE`、可选 `VELO_STRATEGY_INDICATORS`、`VELO_STRATEGY_PENDING_TRADES` 与必需 OS 库路径）。
  - `tokio::select!` 并发等待 `accept()`（3s 超时）与 `child.wait()`；accept 后立即关停监听并校验 32B 原始 Token，随后进入 `WireReader`/`WireWriter` 循环。

---

## 5. 详细设计三：`apps/velo-runner` 双模式、`velod` 精简与 `velo` 单入口托管

### 5.1 `apps/velo-runner` 入口分流（`apps/velo-runner/src/main.rs`）

1. **内部策略宿主模式**（最开头检查，无需解析回测参数）：
   - 若 `VELO_RUNNER_MODE == "strategy-host"`：走 `strategy_host.rs`（连专用端点 → 发送 32B Token → `WireChannel` + `StrategyRuntime` → `strategy_wire` 主循环），完全替代原 `ts-strategy-host`。
2. **交互回测会话模式**（由 `velo --environment backtest` 自动拉起，用户无感）：
   - `velo --environment backtest` 自动拉起同目录 `velo-runner serve --ipc-namespace <session-id> --shutdown-on-stdin-eof`（私有命名空间 + stdin EOF 随 CLI 自动退出），支持多终端同时开启互不干扰的回测会话。
   - 内部承载精简后的回测作业管理器（支持 `backtest input`、`backtest account`、`strat start/list/status/stop`、`backtest start/stop/status`、`query *`），所有策略自动走**进程内 V8**。
3. **无头单次批跑模式**（由 `velo backtest run ...` 透传或脚本/寻优并发调用）：
   - `velo-runner run --parquet <path> --from <ms> --to <ms> --strategy <file.ts> [--balance <usdc>] [--latency-ms <ms>] [--symbol <sym>] [--indicators <dir>] [--json]`
   - 直接在当前进程启动 `BacktestEngine` + 进程内 V8，跑完立即向 `stdout` 输出结构化摘要并退出，**零 IPC、零 Daemon、支持开 N 个进程并发扫参**。

### 5.2 进程内 V8 与 `BacktestEngine` 集成（`apps/velo-runner/src/in_process_ts.rs`）

1. **解决 `Send` vs `!Send`（`crates/velo-engine/src/bridge.rs`）**：
   - `BacktestStepHandler` 放宽为 `pub trait BacktestStepHandler: 'static`（移除 `Send`）。
   - 新增 `pub trait BacktestStepHandlerFactory: Send + 'static { fn build_on_engine_thread(self: Box<Self>, cache_rc: Rc<RefCell<Cache>>) -> io::Result<Box<dyn BacktestStepHandler>>; }`。
   - `MountedBacktestStrategy` 支持 `MountedHandler::{Ready(Box<dyn BacktestStepHandler + Send>), Factory(Box<dyn BacktestStepHandlerFactory>)}`：
     - `velod` 的 `--environment replay` 与现有测试替身走 `Ready`（保持独立子进程）；
     - `velo-runner` 的 `backtest` 走 `Factory`，在 `BacktestEngine` 线程内就地构造 `InProcessBacktestStepHandler`。
2. **零 `unsafe` 同步 `ctx.query` 与共享状态机**：
   - `InProcessChannel` 持有 `cache_rc: Rc<RefCell<Cache>>`、回测上下文与 `emitted_trades: Rc<RefCell<Vec<_>>>`；`query()` 按需 `cache_rc.borrow()` 查询，**零 `unsafe`**。
   - `bridge.rs` 调用 `handler.on_step(...)` 时不跨回调持有外部 `cache_rc.borrow()`，确保借用作用域最小化。
   - `InProcessBacktestStepHandler` 组合 `velo_engine::backtest_strategy_core::BacktestStrategyCore`，与 `velod` 的子进程 Handler（现有 `TsBacktestStepHandler` / `SubprocessBacktestStepHandler`）共享同一套订单规划、`after` 依赖、0 帧 `on_start` 结算与日志逻辑。
   - `InProcessBacktestStepHandler` 内部持有单线程 `tokio::runtime::Runtime` 同步驱动 `StrategyRuntime` microtask，并随 `VeloStrategyBridge` 在 `run_engine_thread` 退出时原线程 Drop（严格满足 V8 `Isolate` 同线程销毁约束）。

### 5.3 `velod` 的精简（零 V8、零新增用户 CLI 参数）

- `apps/velod/src/main.rs`：移除 `--environment backtest` 支持（传入时清晰提示改用 `velo --environment backtest` 或 `velo backtest run`），**不新增任何用户 CLI 参数**。
- `apps/velod/src/backtest_manager.rs` 精简为专注 `replay` 的 `replay_manager.rs`（仅保留 `ReplayCommand`、`pause`/`resume`/`stop`、手工单与 `replay` 独立子进程策略挂载）。

### 5.4 `velo` 单一入口与多客户端共享单例 `velod` 托管（本次必改）

本地用户不再需要手动开双终端分别启动 `velod` 和 `velo`，由 `apps/cli`（`velo`）统一完成内部进程拉起与生命周期管理，同时 **100% 保持 1 个 `velod` 服务多个 `velo` 窗口** 的能力：

| 场景 | 用户操作 | `velo` 内部行为 | 进程形态与多客户端语义 |
| --- | --- | --- | --- |
| Paper / Replay / 公开查行情 | `velo` / `velo --environment replay` / `velo --environment mainnet` | **先连后启**：优先连接 `Endpoint::for_environment(env)`；仅当未运行时自动在后台拉起同目录 **detached 单例 `velod`**（`testnet`/`mainnet` 严格只启公开只读模式，**绝不隐式开启 `--execute`**） | **单环境单例常驻**：第 2..N 个 `velo` 直接附着到同一个 `velod`（最多 32 并发连接）；关闭任意 `velo` 窗口均不影响后台 `velod` 和其他窗口 |
| 实盘下单服务启停 | `velo start --environment testnet --execute [...]` / `velo stop` / `velo status` | 显式校验并后台拉起带 `--execute` 的单例 `velod`；若同环境已有不兼容模式（如只读 `velod`）在运行，**绝不静默杀进程**，明确提示先 `velo stop`；`velo stop` 经同用户 IPC 触发 `velod` 优雅停机 | 所有后续 `velo --environment testnet` 窗口自动共享附着到该实盘 `velod`（共享风控、仓位与策略；各自保留独立 `use <symbol>` 选品） |
| 交互式回测 | `velo --environment backtest` | 自动拉起会话私有 `velo-runner serve`（私有 IPC namespace + `--shutdown-on-stdin-eof`） | 随当前 `velo` 退出自动销毁，支持同时开多个窗口并行跑不同回测 |
| 批跑 / 参数寻优 | `velo backtest run ...` | 透传至同目录无头 `velo-runner run` 并原样返回退出码与结果 | 跑完即退，支持脚本/CI N 核并发 |

**关键实现约束**：
1. **“先连后启”与多客户端不变量**：
   - 第 1 个 `velo` 拉起的 `velod` 与第 2..N 个 `velo` 连接的 `velod` 是同一个单例进程，共享同一份风控限额、`halt` 状态、策略监管与 `replay` 作业；
   - 每个 `velo` 客户端在本地独立维护自己的 `use <symbol>` 选品，跨窗口互不干扰；
   - 两个 `velo` 并发同时冷启动时，未抢到独占 IPC 端点的次 `velod` 立即退出，对应 `velo` 重试连接并自动附着到胜出的同一个 `velod`。
2. **优雅停机与状态查询协议（`Shutdown` / `DaemonInfo`）**：
   - 在 `crates/velo-command/src/protocol.rs` 扩展本地同用户 IPC 控制能力（注：当前 `protocol::Request` 为结构体 `{ expression, instrument, workdir }`，PR 4 在保持现有客户端 JSON 请求向后兼容前提下新增 `Shutdown` 控制请求与 `DaemonInfo` 基础状态字段），触发 `velod` 现有 Task C 优雅停机（停 TS 策略 → 关 IPC 使已附着客户端收到清晰断连提示 → `LiveNodeHandle::stop()` → 排空 SQLite WAL）并返回基础状态信息（PID、环境、只读/执行模式、日志文件路径），供 `velo status` 与模式冲突检测使用。
3. **跨平台后台脱离（Detach）与日志落盘**：
   - Unix（macOS/Linux）：`process_group(0)`（或 `setsid`）脱离终端 SIGHUP；Windows：`CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS`。
   - 后台 `velod` 的 `stdout`/`stderr` 重定向到固定日志文件（`<velo_data_dir>/logs/velod-<env>.log`），`velo` 以短退避（25ms → 100ms，上限 10s）轮询 IPC 就绪并同步检查 `child.try_wait()`，启动失败时直接读取日志末尾报错返回。
4. **保留外置托管兼容**：云端 Linux（systemd）或未来 Tauri 桌面仍可直接启动和托管 `velod`；本地若已有外置托管的 `velod` 监听同一端点，`velo` 直接附着而不重复拉起。

---

## 6. 分阶段实施路线（5 个顺序 PR，均为本次必做范围）

每个 PR 独立编译、独立验收、独立可回滚：

### PR 1：抽取共享库 `crates/velo-engine` 与 `crates/velo-ts-runtime`（纯重构，零行为变更）

- **改动范围**：
  - 新增 `crates/velo-engine`（迁入 `order_planner`、`risk_gate`、`intent_db`、`manual_desk`、`bridge`、`backtest_host`，并抽出 `backtest_strategy_core`）
  - 新增 `crates/velo-ts-runtime`（迁入 `runtime`、`indicators*`、`bootstrap.js`、`build.rs`，新增 `channel.rs`）
  - 根 `Cargo.toml` 注册两个新成员与 `rmp-serde = "1.3.1"`
  - `apps/velod` 与 `crates/ts-strategy-host` 切换引用新库，不改任何外部行为与协议
- **验收标准**：`cargo fmt --all -- --check`、`cargo test --locked --workspace` 全绿；`cargo tree -p velod -i v8` 返回空。

### PR 2：`strategy_wire` v1 二进制专线 + 引入 `apps/velo-runner`（取代 `ts-strategy-host`）

- **改动范围**：
  - 新增 `crates/velo-command/src/strategy_wire.rs`（8B 帧头、4 MiB 上限、热路径紧凑二进制 + 控制路径 `rmp-serde`、`WireReader`/`WireWriter`）
  - 新增 `apps/velo-runner`（先实现 `VELO_RUNNER_MODE=strategy-host` 模式），退役 `crates/ts-strategy-host`
  - 更新 `apps/velod/src/strategy_supervisor.rs`：`AsyncHost`（Live/Paper）与 `TsBacktestStepHandler`（Replay，可更名为 `SubprocessBacktestStepHandler`）全部切到 `velo-runner` + 专用 UDS/NamedPipe + 32B Token + `strategy_wire` v1，`stdin/stdout/stderr` 置 `Stdio::null()`
- **必补测试**：
  1. `strategy_wire` 全消息类型编解码往返单测（`Quote` 固定 84B、`CompletedEmpty` 固定 8B、高精度 `Price`/`Quantity`/`OrderBookDeltas`/`Bar` 无损往返）。
  2. 大载荷测试：> 128KB 的 `OrderBookDeltas` 与 `QueryResult` 正常收发。
  3. 鉴权与异常退出测试：错误 Token 被拒绝；子进程启动崩溃不干等超时；子进程意外写 `stdout` 不影响帧同步。
  4. 依赖与参数核对：`cargo tree -p velod -i v8` 为空；`velod --help` 零新增参数。

### PR 3：`velo-runner` 进程内 V8 回测与 `velod` 解耦

- **改动范围**：
  - 新增 `crates/velo-ts-runtime/src/guard.rs`（64MB Near-Heap-Limit 软中断 + Watchdog 死循环中断）
  - 更新 `crates/velo-engine/src/{bridge.rs,backtest_host.rs}`（支持 `BacktestStepHandlerFactory` 与无 `Send` 约束的 `BacktestStepHandler`）
  - 在 `apps/velo-runner` 实现 `in_process_ts.rs`、交互会话模式（`velo-runner serve`）与无头批跑模式（`velo-runner run`）
  - 更新 `apps/cli`：`velo --environment backtest` 自动拉起并管理会话私有 `velo-runner`（免启 `velod`），支持 `velo backtest run ...`
  - 精简 `apps/velod`：移除 `--environment backtest` 与回测管理逻辑，专注 `mainnet` / `testnet` / `paper` / `replay`
- **必补测试**：
  1. **差分一致性集成测试**：同一 L2 Parquet + 综合策略（指标、`ctx.query.*`、`ctx.trade.limit/market/batch`、`after` 依赖、`on_order_event`/`on_position_event`、`on_start` 0 帧边界），对比 `velo-runner` 进程内模式 vs `TsBacktestStepHandler`（`SubprocessBacktestStepHandler`）子进程模式，断言成交、余额、PnL、日志与 `BacktestSummary` **逐项完全一致**。
  2. **OOM 与死循环隔离测试**：恶意分配内存与 `while (true) {}` 策略在 `velo-runner` 中均受控降级为 `Faulted`，正常退出且无僵尸进程。
  3. **多进程并发回测测试**：同时并发启动 4 个 `velo-runner run` 进程跑不同时间窗/策略，结果互不干扰、全部确定性一致。
  4. **Replay 独立进程一致性测试**：`velod --environment replay`（含 `replay pause` → `strat start` → `replay resume`）全程走隔离 `velo-runner` 子进程 + `strategy_wire` v1。

### PR 4：`velo` 单入口托管 `velod` 与多客户端共享验证

- **改动范围**：
  - 更新 `crates/velo-command/src/protocol.rs`：向后兼容扩展本地同用户 `Shutdown` 控制请求与守护进程状态字段 `DaemonInfo`（PID、执行模式、日志路径）
  - 更新 `apps/velod/src/{local.rs,main.rs}`：接入本地 `Shutdown` 控制请求触发 Task C 优雅停机，**不新增 `velod` 用户 CLI 参数**
  - 更新 `apps/cli/src/`：
    - `paper` / `replay` / `testnet` / `mainnet` 公开模式实现 **先连后启** 自动拉起 detached 单例 `velod` + 退避就绪探测 + 失败日志诊断
    - 实现 `velo start --environment <env> --execute [...]`（含运行中模式冲突保护）、`velo stop`、`velo status`
- **必补测试**：
  1. **1 个 `velod` + 多 `velo` 并发共享测试**：第 1 个 `velo` 自动拉起 `paper` / `replay` 后台 `velod`；第 2、3 个 `velo` 直接附着到同一 `velod`（验证 PID 相同、跨窗口共享风控限额/策略列表/`replay` 状态、各自 `use <symbol>` 独立）；关闭第 1 个 `velo` 后其余 `velo` 与后台 `velod` 正常工作；执行 `velo stop` 后优雅退出且清理 socket/WAL。
  2. **安全与竞态测试**：`velo --environment mainnet query quote` 自动拉起的是只读 `velod`（绝不开启 `--execute`）；已有只读 `velod` 时执行 `velo start --environment testnet --execute` 报清晰冲突提示而不静默杀进程；两个 `velo` 并发冷启动不会产生双 `velod`。
  3. **启动失败诊断测试**：模拟配置/端点错误，验证 `velo` 快速读日志报错而非卡满 10s 超时。

### PR 5：全链路性能基准压测与全仓文档同步

- **基准压测**（`--release` 构建，固定 10 万帧 BTC L2 Parquet 与 `apps/velod/tests/fixtures/on_quote_trade_perf.ts`）：
  - `backtest` 10 万帧总耗时与吞吐对比：重构前（`velod` + JSON stdio 子进程） vs `velo-runner`（进程内 V8）及 4 进程并发总吞吐。
  - Live / Paper / Replay 子进程热路径延迟（`on_quote` / `on_book_deltas` p50/p95/p99）与每千帧 syscall 次数对比。
- **全仓文档同步**：一次性更新 `README.md`（快速上手改为单入口 `velo` 流程，保留云端/systemd 直接托管 `velod` 说明）、`doc/design/{README,market-quant,workspace-runtime}.md`、`doc/velo_v2_0.md` 与 `doc/implementation/{08-historical-replay,09-strategies-algos,progress}.md`。

---

## 7. 验收门槛与风险清单

| 维度 | 验收标准 |
| --- | --- |
| 用户入口与多客户端 | 本地只需操作 `velo` 单一入口；1 个单例 `velod` 稳定服务多个并发 `velo` 窗口，关闭任一窗口不影响后台与其余客户端；`velod --help` **零新增参数** |
| 进程与依赖隔离 | `velod` 与 `velo` 依赖树 **零 V8**；全仓仅 `velo-runner` 链接 1 份 V8 |
| 环境边界 | `mainnet` / `testnet` / `paper` / `replay` 全部经 `velod` + 隔离 `velo-runner` 子进程；仅 `backtest` 走 `velo-runner` 进程内 V8 |
| SDK 与 CLI 兼容 | 现有 `examples/strategies/*.ts` 与 `velo --environment backtest` 交互命令零破坏；进程内 vs 子进程差分测试 100% 一致 |
| Backtest 吞吐 | 10 万帧 L2（含 `on_book_deltas`）单进程提速 **≥ 5×～10×**，且支持多进程多核线性扩展 |
| Live/Replay 子进程开销 | `strategy_wire` v1 空日志回调往返 syscall **≤ 4 次**；`QuoteTick` 帧仅 **92B**（8B 头 + 84B 体）；支持 **> 64KB** 大帧 |

### 风险与规避

1. **现有回测 e2e 测试迁移**：`apps/velod/tests/phase4_e2e_backtest_replay_paper.rs` 等测试当前在 `velod` 进程下跑 `backtest`，PR 3 需将其回测用例对应迁移至 `velo-runner` / `velo --environment backtest` 端到端测试，保持覆盖率不降。
2. **跨平台链接验证**：`velo-runner` 依赖 `nautilus-backtest` + `velo-engine` + `v8`，PR 2/PR 3 合入前需同时在 macOS 与 Windows x64 验证链接通过（若希望 `velo-runner` 不链接 `rusqlite`，可在 `crates/velo-engine` 中将 `intent_db` 置于 `feature = "intent-db"` 下，仅 `velod` 启用）。
3. **后续微优化预留**：若压测后发现 `serde_v8::to_v8` 构造 JS 对象成为进程内 `on_book_deltas` 新热点，可在不改任何架构和协议的前提下，仅在 `crates/velo-ts-runtime` 内局部优化为直接 V8 `Object::new` 构造。
