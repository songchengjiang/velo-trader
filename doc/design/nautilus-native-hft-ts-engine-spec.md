# Velo Trader — Nautilus-Native 高频量化 TS 引擎框架约束设计规格（v1.1）

> [!IMPORTANT]
> **文档状态**　v1.1 在 v1.0 架构约束上补充原生 TWAP、风控恢复、有序回调与作业取消契约。迁移基线为 `0163b2a`，锁定 `nautilus-* = "=0.69.0"` 和 `high-precision`。下文区分现行实现与验收目标，实测范围和历史口径见[进度表](../implementation/nautilus-progress.md)。
>
> **核心定位**：**“Nautilus 为核、TS 为壳、CLI 为纯客户端、`velod` 为统一服务端”**。最大化复用锁定版本 **NautilusTrader `=0.69.0`（`high-precision`）** 原生引擎能力，Velo 仅在其上构建**极薄纯客户端 CLI**、**Live/Paper 手动交易桌**、**安全合规的薄风控/资金费扩展**与**同进程独立线程隔离的同构 TypeScript/V8 策略层**。

### 四大核心架构决策

1. **TS 策略隔离模型**：**同进程独立 OS 线程隔离**（每策略独占一条 OS 线程 + 独立 `v8::Isolate` + Watchdog + OOM 软上限，通过全有界进程内内存协议与 Nautilus `LocalSet` 主线程通信；取消跨进程 `velo-runner` 子进程、`strategy_wire` 与策略 NamedPipe/UDS IPC）。
2. **手动交易范围**：**仅覆盖 Live（`testnet`/`mainnet`，默认只读、仅显式 `--live` 可交易）与 Paper**（内置薄 `VeloManualDesk` 接入 `LiveNode`；彻底剥离历史交互式 `Replay` 训练场，回测回归原生 `nautilus_backtest::BacktestEngine`）。
3. **风控与账本底座**：**以 Nautilus `RiskEngine + Portfolio + Cache` 为唯一核心底座**（废除平行持仓镜像账本，保留经源码核实必要的薄动态风控与在途预占层补足 Nautilus `0.69.0` 原生能力缺口）。
4. **纯客户端/服务端边界（含回测触发）**：**`velo` CLI 为 100% 纯薄客户端、`velod` 为统一服务端**。回测与寻优命令保留 **`velo backtest`** 与 **`velo bt`** 两个入口，均通过扩展的 CLI IPC v8.0 作业协议连接**物理独立的 `velod --environment backtest` 服务端实例**（与 `mainnet` / `testnet` / `paper` 分进程、分端点完全隔离，零实盘凭据、零 `LiveNode`）。

---

## 0. 引擎框架 10 条核心架构红线（Architecture Guardrails）

1. **Nautilus 唯一仓位/账本真相源**：账户、仓位、挂单与成交事实以 Nautilus `Cache + Portfolio` 为唯一真相源，严禁再维护第二套平行持仓账本；允许按版本号维护可从 `Cache`/`Portfolio` 完整重建的派生汇总缓存（禁止每笔全扫 `Portfolio::equity()` 却承诺常数时间）。
2. **双二进制、纯 C/S 与 Crate 依赖红线**：
   - 全仓收敛为 **2 个二进制**：`velo`（`apps/cli`，纯客户端）与 `velod`（`apps/velod`，统一服务端）。
   - `apps/cli`（`velo`）**严格禁止**依赖 `velo-ts-runtime`、`deno_core`/V8、`parquet`、`nautilus-live`、`nautilus-backtest`、`nautilus-hyperliquid`；所有 4 个环境（`mainnet` / `testnet` / `paper` / `backtest`）均统一走 CLI ↔ `velod` 本地同用户 IPC 协议（“先连后启、单环境单例”本地自动托管）。
   - `velo-engine-core`、`velo-ts-runtime`、`velo-backtest` 和 `velo-venues-core` 均禁止依赖实盘适配器。`velo-engine-core` 不依赖回测引擎或 V8。历史数据与原生回测可关闭默认特性单独构建，只有启用 `ts` 时才由回测库引入 `velo-ts-runtime`。
   - `apps/velod` 按 `--environment` 严格分进程、分端点隔离：`testnet` / `mainnet` 默认只读，**仅显式 `--live` 允许实盘交易**；`velod --environment backtest` 必须在凭据加载、网络与实盘初始化之前完成模式分流，仅用于回测服务、作业与服务管理，**严禁 `--live`、交互交易、启动 `LiveNode`、读取实盘凭据或连接交易所**；实盘/纸面 `velod` **严禁受理回测/寻优作业**。
3. **物理同构策略核与统一有序事件流**：Live、Paper、Backtest、Opt 共用同一份 `VeloStrategyBridge(impl nautilus_trading::Strategy + DataActor)` 与 `TsStrategyCore`；输入必须采用**单一统一有序事件流**（携带 `run_id`、`generation`、`seq`、`ts_ns`、参数版本与可见状态版本），单个 `StrategyStepEnvelope` 只包含一个可见版本或逐事件显式绑定版本与盘口快照，严禁批首看到批尾状态。
4. **主线程零阻塞与全通道有界铁律**：
   - `velod` Live/Paper 单线程 `LocalSet` 上**严禁**同步阻塞磁盘 I/O、策略热路径 HTTP REST 回退、`join` 策略线程或等待策略应答；
   - 策略线程的输入队列、输出队列、冷查询队列、单步动作数/字节数及日志**全部有界**，封禁/停止等控制与故障信号走独立通路；改参可优先接收但生效仍须按 `seq` 入流，只有封禁/停止可抢占；满载或过龄由主线程直接原子封禁该实例并撤单，绝不反等策略线程。
   - 审计日志满槽时仅原子递增丢弃计数，永不阻塞交易。
5. **显式背压与反静默分叉铁律**：
   - 默认模式 `StrictOrdered` 逐帧按序投递，队列满载或超龄直接触发滞后故障封禁并撤单，**严禁默认静默丢帧**；
   - 显式声明 `conflate_quotes: true` 时，**仅允许合并同标的相邻报价或完整盘口快照**，不得跨越成交、参数变更、定时事件或角色依赖边界，原始 L2 增量必须逐条有序应用（断序重同步），并记录合并边界供复放。
6. **单次计延迟与故障可撤回契约**：每个动作**只计一次净延迟**。已在预占缓冲计时的延迟开仓单，无论到期复核结果如何，底层交易所 `insert` 延迟均置为 `0`；未越过发送边界前保留可撤回预占，到期按暂停、实例代次与 `RoleGate` 新鲜度复核，失败即释放预占且绝不发送；已发送后才进入撤单竞争，已挂单的改单与撤单走 Nautilus `StaticLatencyModel`。
7. **共享仿真配置与单一资金费入账者**：Paper 与 Backtest 共享同一份 `SimExecutionParams` 配置与模块工厂（各自驱动内核），完整对齐 `use_message_queue = true`、费用、随机种子、`FillModel`、各动作净延迟、`book_type`、`bar_execution`/`trade_execution`、`liquidity_consumption`、`queue_position`（后两项独立，不可由 `trade_execution` 替代）；行情通知（`on_mark_funding`）与资金费账务结算严格分离，**全链路仅允许一个资金费入账者**，禁止原生 `FundingRate` 路径与自定义模块重复扣账。
8. **手动交易原生薄封装与撤单/强平隔离（仅 Live/Paper）**：手动交易通过 `LiveNode` 内置 `VeloManualDesk` 提供；**严格区分单策略故障撤单与账户级 `nuke`**，故障清理按实例代次锁定订单且严禁调用不按策略过滤的账户级 `CancelAll`，旧单未清前不得复用同策略 ID 通撤；账户 `nuke --force` 严禁让 `VeloManualDesk` 越权调用仅作用于本策略的 `close_all_positions` 去强平其他策略持仓。
9. **永久禁回流清单**：严禁重新引入 SQLite/`rusqlite`、`IntentPersistenceFence`、`AccountMirror`、外部 IOC 事后取证、多 DEX 临时短命 WS、`smart-orders`、策略 `handover`、手写表达式 DSL、交互式历史 `Replay` 训练场、`apps/velo-runner` 独立二进制与 `strategy_wire` 跨进程策略总线；Velo 自身 workspace 成员**零 `rmp-serde` 直接依赖**（允许 `nautilus-*` 传递依赖留在 `Cargo.lock`）。
10. **安全与口径优先于 LOC 数字**：锁定 `nautilus-* = "=0.69.0"`（`high-precision`）与薄 `vendor/nautilus-hyperliquid` 补丁边界；生产代码规模以标准 `cargo fmt` + `scripts/production_loc.py` 分阶段追踪净变化并作为优化目标，**绝不以牺牲风控/对账/一致性或单行压行来换取行数指标**。

---

## 1. 目标进程拓扑与 Workspace 边界

### 1.1 系统拓扑

```mermaid
flowchart LR
    CLI["apps/cli (velo · 纯客户端 · 零 V8 · 零引擎)\nclap 强类型命令 · REPL · --watch · backtest|bt run/opt"] <-->|"CLI IPC v8.0\n(持久连接 · 同用户 NamedPipe/UDS)"| SERVE["velod --environment paper|testnet|mainnet [--live]\n单线程 Tokio LocalSet (实时服务端)"]
    CLI <-->|"CLI IPC v8.0 (DaemonInfo能力探测 · 单作业专用双向会话)\n最小白名单自动托管独立回测服务端"| BT_SRV["velod --environment backtest\n独立回测服务端 (零实盘凭据 · 零 LiveNode)"]

    subgraph LiveNodePath["Live / Paper (实时 velod 进程 · Nautilus LiveNode)"]
        SERVE --> MANUAL["VeloManualDesk (impl Strategy)\nLive/Paper 手动下单·改撤·平仓"]
        SERVE --> NUKE["Stateless Nuke (账户级紧急处置)\n并发冻结 · 全域撤单 · 原归属强平"]
        SERVE --> GUARD["VeloRiskGuard (薄动态护栏 + OpenOrderReserve)\n直读 Portfolio/Cache · 派生汇总缓存"]
        MANUAL --> GUARD
        TS_BRIDGE_L["VeloStrategyBridge (impl Strategy)\nThreadIsolatedDriver (全有界协议)"] --> GUARD
        TS_BRIDGE_L <-->|"有界输入/输出/控制 Channel (零序列化)\n冷查询限时接收 (无死锁)"| TS_THREAD["专属 OS 线程 velo-strat-N\nTsStrategyCore (V8 Isolate + Watchdog + OomGuard)"]
        GUARD --> NRISK_L["Nautilus RiskEngine + ExecEngine + Cache + Portfolio"]
        NRISK_L <-->|"Live: HyperliquidAdapter\nMass-Status 对账 · 双队列 ActionWriter · DMS"| HL["vendor/nautilus-hyperliquid"]
        NRISK_L <-->|"Paper: 共享配置/模块工厂 + VirtualClock"| SIM_P["Nautilus SimulatedExchange\n+ 单一资金费结算模块"]
    end

    subgraph BacktestPath["Backtest / Opt (独立 backtest velod 进程 · Nautilus BacktestEngine)"]
        BT_SRV --> JOBMGR["BacktestJobManager\n有界宿主预算 · 协作取消 · 强哈希只读 LRU 缓存"]
        JOBMGR --> RPL["velo-backtest · data → replay\nParquet 裁剪 · 多源归并 · L2 增量"]
        RPL --> |"DataBatch"| BENG["velo-backtest · execution / Nautilus BacktestEngine\n(单作业隔离构造 · 回收后归还配额)"]
        TS_BRIDGE_B["同一份 VeloStrategyBridge (impl Strategy)\nSyncDirectDriver (同线程同步)"] <-->|"直接调用 TsStrategyCore::step"| BENG
        BENG --> SIM_B["同一套共享配置/模块工厂\nSimulatedExchange + 单一资金费结算模块"]
        BENG --> ANALYZER["现有账户权益/365d桶口径\n+ 可选 PortfolioAnalyzer 扩展 + HftExecMetrics"]
    end
```

### 1.2 Workspace 成员收敛（10 成员 → 9 成员，3 二进制 → 2 二进制）

- **删除成员**：`apps/velo-runner`（回测与寻优引擎迁入 `apps/velod` 的独立 `backtest` 环境服务，`strategy-host` 子进程模式彻底移除）。
- **删除直接依赖**：Velo workspace 成员零 `rmp-serde`、`rusqlite`、`smart-orders`。
- **规模追踪方式**：以基线 `0163b2a`（`scripts/production_loc.py` 实测估算 **44,505 LOC**，其中 `risk_gate.rs` 生产部分约 2,158 行）为起点，下列行数均为**分阶段优化目标**（同 `cargo fmt`、同脚本、同测试排除规则复算，安全与一致性门禁优先）：

| Crate / App | 核心职责 | 严格依赖红线 | 分阶段优化目标（参考） |
| --- | --- | --- | --- |
| `apps/cli` (`velo`) | 100% 纯客户端：统一托管 4 类环境 `velod`（`mainnet`/`testnet`/`paper`/`backtest`）、持久 CLI IPC v8.0、REPL、`--watch`、发起 `backtest`/`bt` 流式作业与 `Ctrl-C` 取消、原子落盘分块导出 | 零 V8、零 Parquet、零引擎、零交易所 SDK | 瘦身至 ~2,500–3,000 |
| `apps/velod` (`velod`) | 全仓唯一服务端（含引擎与 V8）：实时模式（Live/Paper + 组装 TS 驱动 + `VeloManualDesk` + 账户 `nuke`）与物理独立的 `backtest` 服务端模式（作业管理/协作取消/分块导出/只读缓存） | 零交互式 Replay 状态机、零策略子进程管理；实时与回测按进程、端点与环境变量白名单硬隔离 | 较现状削减 ≥ 50% |
| `crates/velo-command` | `clap` 强类型 `Command`（无 Replay）、CLI IPC v8.0（含 `DaemonInfo` 能力协商与回测作业/流式/分块/取消消息）、`RolePlan`、策略发现、数据目录 | 零引擎、零 V8、零 `strategy_wire`、零 `rmp-serde` | 削减 ~2,200+（删 `strategy_wire`） |
| `crates/velo-storage` | 原子覆写操作员配置、限制性风控检查点 + 8,192 槽非阻塞每日轮转 `audit-<env>-YYYYMMDD.jsonl` | 零 `rusqlite`、热路径零磁盘阻塞 | 保持 ~300–400 |
| `crates/velo-engine-core` | `VeloStrategyBridge`、会话订阅、交易规划、`VeloRiskGuard`、订单准入与发送前复核、`VeloManualDesk` | 无 V8、实盘适配器、Parquet 和回测引擎依赖 | 较现状削减 ≥ 50% |
| `crates/velo-ts-runtime` | `TsStrategyCore`（`deno_core` V8 + Oxc + `nautilus-indicators` + 自定义指标 + `OomGuard` + `ExecutionWatchdog` + 数值 V8 视图 + `DataView` 二进制 op） | **零 `nautilus-live` / `nautilus-hyperliquid`**。实时由 `velod` 组装，回测由 `velo-backtest` 的 `ts` 特性组装 | 保持精简 ~2,500–3,200 |
| `crates/velo-backtest` | Catalog 校验、Parquet 时间裁剪、多源归并、L2 增量、回测宿主与同步策略、寻优及窗口缓存 | 无实盘适配器。默认开启 `ts`，`--no-default-features` 可独立读取数据和执行原生回测，无需 V8 | 统一流式回放与批次接口 |
| `crates/velo-venues-core` | 零网络依赖的 `SimExecutionParams`、共享 `SimulatedVenueConfig` 与模块构造工厂、Hyperliquid L2 Parquet 解码、Paper 与回测共用的资金费结算 | **零 `nautilus-live` / `nautilus-hyperliquid` / V8** | 保持 ~600–800 |
| `crates/velo-venues` | 极薄 `HyperliquidAdapter` + `CredentialsStore` + `LiveNodeBuilder` 挂载 + 账户余额规范化与同代校验 | 单所极薄适配，直接对接 `vendor/nautilus-hyperliquid` | 保持精简 ~900–1,200 |
| **全仓生产 Rust（不含 `vendor/` 与测试）** | — | — | **阶段优化目标 ≤ 24,000，长期优化目标 ≤ 18,000** |

> [!NOTE]
> 三平台 CI 通过 `.github/scripts/check-production-dependencies.sh` 和自测脚本验证依赖边界。默认工作区测试覆盖 TS 作业，另运行 `cargo test --locked -p velo-backtest --no-default-features` 验证原生路径。保留双二进制的链接峰值内存、包体大小、冷启动时间与常驻 RSS 记录。

---

## 2. NautilusTrader `=0.69.0` 原生复用与薄扩展精确边界

以下逐项核实自 `nautilus-* = "=0.69.0"` 锁版源码，严禁超出其实际能力做错误假设：

| 能力域 | Nautilus `=0.69.0` 原生实际能力（已源码核实） | 原生局限 / 陷阱（必须由 Velo 薄层承接） |
| --- | --- | --- |
| **策略与回调接口** | `Strategy` / `StrategyCore` / `DataActor`：订单构造 `order().market/limit/stop_*/create_list`；提交与改撤 `submit_order`、`submit_order_list`、`modify_order`、`Strategy::modify_orders`、`cancel_order`、`cancel_orders`、`cancel_all_orders`、`close_position`、`close_all_positions`；定时回调 `DataActor::on_time_event` | `close_all_positions` 仅作用于本 `StrategyId`，且 `NETTING` 下 `ExecutionEngine` 校验策略与 `position_id` 归属（`trading/strategy/mod.rs:1234`, `execution/engine/mod.rs:3768`）；普通 `CancelAll` 在 HL 不按策略过滤（`vendor/nautilus-hyperliquid/src/execution.rs:2648`）。 |
| **风控引擎（`RiskEngine`）** | 构造期静态 `max_order_submit` / `max_order_modify`（`RateLimit`）、`set_max_notional_per_order(instrument_id, dec)`、`set_trading_state(Active/Reducing/Halted)`、基础保证金/精度检查 | ① `SubmitOrderList` 只扣 1 次配额、批改按 `modifies.len()` 整批预占；② 两个 `RateLimit` 无运行期热改接口；③ `set_max_notional_per_order` 无单项清除，`reset()` 会清空限频与交易态；④ `Reducing` 拒批单和所有改单，单笔减仓仍需合法反向足量 `position_id` 并受原生提交限频，`Halted` 连新减仓也拒。**故保留 `RiskEngine` 静态安全底线，动态限额/按腿限频/减仓豁免/撤单预算/策略级限额与回撤熔断由薄 `VeloRiskGuard` 接管。** |
| **组合与账户（`Portfolio` / `Cache`）** | `Cache` 维护实时订单/仓位/行情；`Portfolio::net_position`、`net_exposure`、`equity(&venue, Some(&account_id))` | ① `equity()` 需 `&mut self`、返回分币种映射且会遍历排序（非 O(1)），缺价仅得部分权益；② `net_exposure` 为单标的有符号 `Option` 且无策略维度，`net_exposures` 会跨标的抵消；③ HL 标准永续 `total_raw_usd` 可为负、统一账户按现货 USDC + 永续浮盈亏。**故在适配边界规范化余额输入并同代核验，按版本缓存可重建的派生汇总，禁止每笔全扫 `equity()` 或另建仓位账。** |
| **回测与模拟撮合** | `BacktestEngine::add_venue(SimulatedVenueConfig)` 内部自建 `SimulatedExchange`；支持 `MakerTakerFeeModel`、`DefaultFillModel`、`StaticLatencyModel`、`SimulationModule` | ① `StaticLatencyModel` 只计算到达时刻，不负责无行情唤醒；② 原生撤单不能撤掉尚未到场的提交，`BacktestEngine::end` 会推到最晚在途到期时间且不再跑模块；③ `kernel.rs:674` 的 `shutdown_flag` 为 `Rc<Cell<bool>>`，跨线程不能直接中断 `run`；④ 原生 `FundingRate` 路径可能早于 `SimulationModule` 用 mark/mid 结算；⑤ 普通行情步按品种处理到期命令，Paper 公共 `process` 按全场结算。 |
| **绩效分析（`PortfolioAnalyzer`）** | `PortfolioAnalyzer::default()` 注册 20 项统计，但不含 `MaxDrawdown`（需显式注册）；`Sharpe` 默认下采样为日、按 252 交易日年化 | 现行 [host.rs](../../crates/velo-backtest/src/execution/host.rs) 采用 365 天按桶年化、逐事件回撤与扣费/扣资金费后账户权益口径（含样本不足原因与 Opt 排名契约）。**不得静默替换为原生 252 日口径**；须保留现有账户收益/回撤/Opt 排名口径，仅将 `PortfolioAnalyzer` 用于显式注册的补充指标。 |
| **内置指标（`nautilus-indicators`）** | 40+ 原生 Rust 高性能指标 | 继续沿用 `crates/velo-ts-runtime/src/indicators.rs` 与自定义 `VeloIndicator`。 |

---

## 3. 核心模块零歧义接口契约

### 3.1 统一 TS 策略核、有界线程隔离协议与反分叉契约

1. **V8 平台与多 Isolate 线程安全规则（针对 `deno_core = "=0.371.0"` / `v8 = 142.2.0`）**：
   - 在共同父线程进程初始化阶段调用一次 `JsRuntime::init_platform(None, false)`；
   - Live/Paper 下每个策略实例在所属专属 OS 线程 `velo-strat-<run_id>` 上完成创建、执行与释放，**严禁跨线程迁移 `!Send` 的 `JsRuntime` 或持有 V8 句柄**；
   - Backtest/Opt 多实例场景保留 `GuardedJsRuntime` 的显式 `enter()`/`exit()` 与严格析构顺序；
   - 跨线程仅传递 `Send + 'static` 的 owned 数据与线程安全句柄（`v8::IsolateHandle`、原子代次与通道端点）。

2. **单一统一有序事件流与单可见版本契约**：
   [协议定义](../../crates/velo-command/src/strategy_step.rs)和[驱动返回值](../../crates/velo-engine-core/src/lib.rs)采用以下结构。单步失败由 `io::Result` 返回。

   ```rust
   pub struct StrategyStepEnvelope<T = StepBatch> {
       pub stamp: StepStamp,
       pub request: T,
   }

   pub struct StepStamp {
       pub run_id: u64,
       pub generation: u64,
       pub seq: u64,
       pub ts_ns: u64,
       pub param_version: u64,
       pub state_version: u64,
   }

   pub struct StrategyStepOutcome {
       pub stamp: StepStamp,
       pub actions: Vec<StrategyTradeAction>,
       pub logs: Vec<String>,
   }
   ```

   - `TsExecutionDriver::step` 接受 `StrategyStepEnvelope<StepBatch>`。首步从 1 开始，后续同一运行与代次内严格递增 1，参数版本必须与运行时相符。`ts_ns` 取事件时间（定时器毫秒转纳秒），不代替顺序号。盘口快照随对应输入传递，缺口由 `gaps` 显式标记。
   - Live / Paper 的 [ThreadIsolatedDriver](../../crates/velo-ts-runtime/src/driver.rs) 在线程边界传 `StrategyStepEnvelope<StepRequest>`，覆盖启动、行情步、改参和停止。冷查询复用原步戳。行情步的 `state_version` 来自入队时的账户修订号，冷读需命中同版快照或在读取前后验证版本与来源，冲突拒绝。该字段不表示已复制整份 Cache。
   - Backtest / Opt 的 [SyncDirectDriver](../../crates/velo-backtest/src/in_process_ts.rs) 以步序号标识同步可见版本，回调期间直接借用引擎 Cache。启用执行回调的 TS 策略在每次原生回报到达时处理，按发生顺序交付拒绝与成交。首笔回调不能读取随后才入账的成交。L2 半帧回报仍即时调用策略。[宿主](../../crates/velo-backtest/src/execution/host.rs)按回放顺序记录品种、L2 帧序及可见时间，[驱动](../../crates/velo-backtest/src/execution/driver.rs)逐帧核对盘口序号与紧随的同品种 BBO，错配拒绝。即使成交先于盘口更新、旧盘口与旧报价仍一致，或相邻帧时间相同，等待报价期间的动作仍占用原有 8 条、4 MiB 预算。需定价的动作在本帧报价入账后、行情回调前按配对价格规划。指令经准入后缓冲，等后续合格行情再派发。原生处理器默认维持行情步节奏。
   - 等待配对报价期间，[全撤](../../crates/velo-backtest/src/execution/driver/schedule.rs)通过归属校验和撤单限频后，在本帧释放到期指令前撤回同策略、目标品种范围内更早的本地待发提交，命令组整体撤回，逐腿释放预占。限频被拒不撤回。配对报价到达时沿用这次准入，只补处理同批排在撤令之前的提交，不重扫其他批次。撤令后的新单继续按原顺序规划，原生撤单仍需后续合格行情。按 ID 撤单仍依赖原生 Cache 中可查的归属，未入账可返回 `order_not_owned`。
   - 冷启动时，`on_start` 中尚无首价的提交按顺序进入 `startup_orders`。品种全撤和 `all_owned` 全撤通过准入后，只撤回同一策略在相应范围内排在撤令之前的提交及其待处理回执。尚未定价的提交没有风控预占。撤令被拒时保留原单，撤令后的替换单仍按原决定时间计算延迟（#66）。
   - 本地规划与准入拒绝按决定顺序迭代交付。回调新产生的拒绝排在已决定的事件之后，保留各自原因和原事件时间，不依赖客户单号或时间排序，不补发 timer，不跨帧补发或在收尾改写为零时刻。
   - 每个独立根动作的拒绝链最多执行 32 次回调。多腿逐条计入同一链，回调发出的动作继承该链。等待 BBO、穿插成交或接单回报、行情步和空的拒绝列表均不重置次数。第 33 次调用前即令策略故障，释放尚未派发的预占，已成交部分仍可见。
   - [回放驱动](../../crates/velo-backtest/src/execution/driver.rs) 在可见行情步检查策略 `timer_ms`，首次及到期时各触发一次。空窗不造行情、不补发错过的周期，下一次从实际触发时刻起算。独立的成交回报不驱动该定时器。交易所改撤到期、聚合 Bar 和资金费时钟各按自己的调度规则执行。

3. **全链路有界通信与防阻塞协议（Live / Paper）**：
   - **全部通道有界**：输入通道（默认 4,096 帧）、**输出通道有界**（默认 1,024 帧，且 `LocalSet` 每轮事件循环限制最大消费批数防单策略饿死其他任务）、冷查询通道有界（每策略最多 1 个在途同步查询）、单步动作数/字节数与日志条数/字节数设硬上限；**仅封禁/停止与故障上报走独立抢占控制通道**，改参控制消息虽可优先接收，但必须按 `seq` 入流生效，不与数据面乱序。
   - [改参屏障](../../apps/velod/src/strategies/live_loop.rs)在有序邮箱的生产者锁内记录队尾序号并截断报价合并。每轮最多处理一帧或一次改参，优先轮询控制。通道 8 槽，另限 8 个待生效屏障，拒绝超额请求。暂停过滤临时帧，保留已收及暂停期间收到的 Bar、Gap 和屏障次序。保留队列上限 4,096 帧，超额 Bar 按原有策略计入丢弃计数。独立 CLEAR 产生的深度失效 Gap 若无法入队，须计入行情丢弃并撤销本代，禁止继续使用已经撤回的深度。屏障前仍有保留帧时等恢复，先按旧参数处理，再提交 `StepRequest::UpdateParams`，校验预期版本，收到 `ParamsUpdated` 才发布新版本并应答。[本地 IPC](../../apps/velod/src/local.rs) 从请求首字节起算有效期，Paper 为 9 秒，早于 CLI 的 10 秒等待上限，其他环境最多 15 秒。排队期间监测断连，提交工作线程前复核连接、期限和应答通道。未提交即失效的请求跳过，后续请求可复用其等待槽。
   - 独立 IPC 连接可在改参应答未到时送入 Pause、Resume、Stop，同一连接仍串行。等待改参时沿用同一解码器，首字节后头部与正文共享 5 秒期限。预读限两帧，窗口满则结束本次等待并按序处理已读帧。已提交后超时、断连或丢失应答时结果未知，不承诺回滚。重试前用 `velo --environment paper --json "strat status <run_id>"` 核对 `param_version` 与 `params`，实盘替换为对应环境。控制无需等待队列排空，正在执行的单个回调仍受自身超时约束。停止或故障关闭未完成的改参应答，调用者得到控制不可用错误。紧急撤销走独立唤醒。
   - **主线程零等待与即时封禁**：`LocalSet` 永不 `join` 策略线程、永不阻塞等待策略输出；向策略输入通道投递使用非阻塞 `try_send`，一旦检测到输入队列满载或队头事件过龄（滞后超阈），**主线程立即就地原子递增代次并封禁该实例**（绝不试图把故障消息塞进已满队列或等待策略线程回应），随后走 §3.3 策略故障撤单流程。
   - **冷查询限时可取消（严禁使用 `tokio::sync::oneshot::blocking_recv`）**：
     - 热路径 `ctx.book()`、`ctx.query.quote()`、`ctx.query.instrument()` 读策略线程本地同版只读缓存，零跨线程等待；
     - 冷查询（`balance`/`positions`/`orders`/`fills`/`risk`）从策略 OS 线程经有界通道携带 `(generation, state_version, monotonic_deadline)` 发往 `LocalSet`，使用支持超时的同步接收（如 `std::sync::mpsc::sync_channel` 的 `recv_timeout(remaining_budget)`，**严禁在 Tokio `1.54.1` 下使用无超时且在异步上下文会 panic 的 `oneshot::blocking_recv`**）；
     - `LocalSet` 按请求携带的可见版本答复或显式返回版本不可用错误；停机/封禁时立刻关闭并唤醒所有已取走的在途查询；**跨等待全程严禁持有任何锁、`RefCell` 或 Nautilus actor 借用**。
   - **Watchdog、内存边界与物理限制声明**：
     - Watchdog 独立通知并核验 `(instance_id, generation, step_seq)`，防止误杀下一轮回调；`v8::IsolateHandle::terminate_execution()` 只能打断 JS 执行，**不能打断 Rust 同步阻塞**（故冷查询必须自带剩余截止时间超时），且现有 [guard.rs](../../crates/velo-ts-runtime/src/guard.rs) 默认轮询间隔 50ms（实盘可调短，但规格不承诺毫秒级精确到点打断）。
     - 每个策略 Isolate 的 [V8 软堆阈值](../../crates/velo-ts-runtime/src/guard.rs)默认为 64 MiB，保留退栈空间。固定长度 `ArrayBuffer` 的[底层存储配额](../../crates/velo-ts-runtime/src/allocator.rs)默认为 16 MiB，另为宿主预留 65,544 字节（交易缓冲 65,536 字节及调用点缓冲 8 字节）。策略模块执行前[禁用](../../crates/velo-ts-runtime/src/bootstrap.js) WebAssembly、SharedArrayBuffer、ShadowRealm 和可伸缩 ArrayBuffer。上述配额分别约束堆和固定缓冲，不构成进程级 RSS 上限（#68）。
     - **显式边界声明**：V8 内部 C++ `abort()` 与 OS OOM Killer 不在线程隔离保护范围内；DMS 默认 `off` 时无进程崩溃自动撤单保证，CLI 自动重启亦不能作为崩溃安全保证。

4. **队列背压与显式合并边界**：
   - 默认 `StrictOrdered`：从入口即移除现 `bridge.rs:235-398` 的默认上游报价/标记资金费合并；全序保真，队列满或过龄即触发 `LagOverflow` 封禁并撤单。
   - 显式 `conflate_quotes: true`：仅允许合并**同标的相邻报价或完整盘口快照**，绝不跨越交易、参数变更、定时或 `RoleGate` 角色依赖边界，原始 L2 增量逐条保序，并记录合并边界与次数供复放审计。
   - 策略动作落地主线程时，必须逐笔复核 **实例代次、`RoleGate` 权限/新鲜度/连续性、过期时间与风控准入**。

---

### 3.2 薄动态风控、派生汇总与 `OpenOrderReserve` 契约

1. **职责清晰分层（Nautilus `RiskEngine` + 薄 `VeloRiskGuard`）**：
   - **`nautilus_risk::RiskEngine` 负责**：静态基础单笔名义上限（启动或单标的设置）、基础提交/改单硬速率兜底、订单基本结构/精度/保证金检查、`TradingState` 底层门控。
   - **`VeloRiskGuard`（使用引擎 `Clock`，实盘走实时钟、回测走模拟钟）负责补足 Nautilus `0.69.0` 缺失的全部动态规则**：
     1. **`risk set / clear` 全项动态限额与限频执行**：覆盖**单笔名义限额、单市场敞口、全账户敞口、最大挂单数、策略级独立限额与单策略暂停、按腿提交限频**（保持含开仓批次按 `leg_count` 计费）、**纯 `reduce_only` 豁免、独立撤单速率预算**（不阻塞紧急撤单）以及 **`max_daily_loss` / `max_drawdown_pct` 自动熔断**；热更新配置与重连对账**绝不白送额外限频令牌**。
     2. **退出路径保障**：鉴于 `RiskEngine` 在 `TradingState::Reducing` 下拒绝批单和所有改单、单笔减仓仍需同账户合法反向足量 `position_id` 且受原生提交限频（`Halted` 更会拒新减仓），`halt`、自动熔断与 `nuke` 统一使用 `TradingState::Reducing`（永不误锁 `Halted` 堵死平仓），并为 `reduce_only` 退出保留独立可用路径，不假设高优 WS 队列能绕开前置拒单。
     3. **开仓行情新鲜度、价格偏离、点差保护与市价滑点上限**。Live 与 Paper 的非 `reduce_only` 开仓在本地缓存中选择当前连接上较新的有效 BBO 或托管 L2 顶档，时间相同时 BBO 优先。价格、数量和时间必须来自同一次更新。策略、手动台和风控共用该规则，市价开仓单注入 `PARAMS_ORDER_LIMIT_PRICE_CAP`。缺少有效顶档时拒绝新增风险，交易热路径不回退至 REST。L2 失效立即清除相应深度并通知依赖它的策略，直到新快照建立基线。
     4. **本地 STP 自成交防护**：覆盖所有静息限价单（**包含免开仓预占的减仓静息限价单**）；`batchModify` 先逻辑移除本批全部旧腿，再校验目标组合与其他挂单，同时覆盖“部分腿仍停留在旧价”与交易所逐腿拒绝（`vendor/nautilus-hyperliquid/src/execution.rs:638-1009`）场景；`normalTpsl` 仅原生触发子单可成组原子提交，普通限价子单走分阶段分支时若要求原子保护则整组预检失败即拒。

2. **权益估值、自动熔断与账户/策略敞口口径（先证输入正确，再替换旧估值）**：
   - **适配边界余额规范化**：针对 Hyperliquid 标准永续 `total_raw_usd` 可为负、实盘优先取 `account_value`、统一账户取现货 USDC 加永续浮盈亏的差异（`vendor/nautilus-hyperliquid/src/common/parse.rs:1124-1158, 1253-1286`、`apps/velod/src/live_host/context.rs:208`），在 `velo-venues` 适配边界统一规范输入，并以**同代次交易所权益**做交叉校验，杜绝重复叠加浮盈亏或错计负余额。
   - **完整快照准入、重估与水位熔断**：启动与重连必须取得完整同版账户、仓位、挂单以及有效 `mark`（或有效中间价）、汇率与快照；任一缺失或过期时关闭开仓并冻结水位。在**成交（`OrderFilled`）、账户状态（`AccountState`）及有效价格更新（`MarkPriceUpdate` / 有效中间价）后重估权益**；首笔有效权益初始化会话内存态 `(utc_day, day_start_equity, peak_equity)`；同会话重连保留水位；跨 UTC 日仅重置 `day_start_equity`、峰值延续；越过 `max_daily_loss` 或 `max_drawdown_pct` 时**立即关闭开仓门禁、切换 `RiskEngine` 至 `TradingState::Reducing` 并写 `AuditEvent::RiskBreach`**；重置水位不写盘也不自动解除暂停。
   - **敞口汇总口径（禁止每笔全扫 `Portfolio::equity()`）**：
     - 账户总敞口 = 按品种汇总 `abs(net_position_notional)` + `OpenOrderReserve` 挂单/在途预占（不用会跨标的抵消的 `Portfolio::net_exposures()`）；
     - 单策略敞口 = 按可证归属仓位与预占单独计算；
     - 允许按 `state_version` 维护**可随时从 `Cache`/`Portfolio` 完整重建的派生汇总缓存**以保障热路径常数级查表，但**严禁维护第二套仓位账**。

3. **`OpenOrderReserve` 与对账状态闭环（绝不止扫 `orders_open`）**：
   - 完整延续 `apps/velod/src/live_host/reconciliation.rs:135-218` 与 `crates/velo-engine-core/src/risk_gate.rs:1783-1945` 的 `connection_generation`、私流恢复代次、`execution_revision`、订单身份与部分成交投影（若快照拉取期间发生新成交则重试对账，严禁重复记仓）。
   - 合并追踪 6 类挂单/在途状态：已挂 `open`、在途 `inflight`、已准入未入缓存、交易所外部单、待撤单（未确认撤单绝不释放预占）及 `ModifyChain` 未决版本；按 `(account, instrument, owner, order_identity)` 去重，按 `command_id` 与代次处理乱序、重复、拒绝、部分成交与替换 ID。
   - 改单按同一快照版本补齐目标价与量，风控按**剩余量**校验、发单按**已成交 + 剩余量**发送，在途期间对旧版与所有可能新版取**峰值预占**。
   - 每次成交与对账重算标的未知归属差额；差额归零仅解除对应策略开仓限制，绝不越权解除暂停、DMS 或其他门禁。

4. **实盘账户同步与差异修复（Phase 2）**
   - 以交易所确认的当前状态为准。冷启动只收集本账户余额与权益、挂单、持仓及其估值输入，按 DEX 校验覆盖范围，不逐合约查询，不从历史成交重建仓位。通过原生 `LiveNode` 启动对账写入 `Cache` 与 `Portfolio`，首次查询无需再发请求。
   - 运行中接收同一账户所有客户端的私有推送。外部单和外部成交立即计入账户风险，身份不明的数量不分配给 TS 策略。同步本身不向交易所提交、修改、撤销订单或平仓。显式账户紧急处置遵循 §3.3。
   - 断线即撤销当前快照的开仓许可。重连先补齐私流缺口，发现运行期差异也可触发同一条异步恢复路径。每账户只允许一次同步在途，合并重复信号，失败指数退避。常态不定时全量拉取，查询和策略不触发隐式 REST。
   - 校验账户、交易所、连接代次、私流恢复代次与拉取前后的执行版本。过期或缺页时丢弃候选快照，保留最近已验证状态并禁止将其作为当前状态返回。只有确认覆盖完整时，快照中缺失的本地永续仓位才按零净仓参与对账。消失的挂单按订单 ID 核实终态，未核实前保留预占。
   - 锁版 Nautilus 的运行时 `ExecutionEngine::reconcile_execution_mass_status` 只检查净仓差异。需要补仓、减仓、归零或反转时，使用原生 `ExecutionManager` 对账事件修复本地缓存。快照已包含的累计成交只修正订单进度，不重复入仓。逐品种校验账户净仓、挂单身份及剩余量，校验账户估值，重建预占后才解除对账限制。
   - 内部区分断连、同步中、同步失败和就绪。对外保留 IPC v8 兼容的连接指示、恢复状态与最近失败原因。恢复成功不解除操作员暂停、熔断或 DMS 限制，不重置权益水位与限频令牌。

---

### 3.3 手动交易桌、单策略故障撤单与账户级 `nuke` 分离契约

1. **`VeloManualDesk`（仅 Live / Paper，内置 `Strategy` `VELO-MANUAL-001`）**：
   - 负责手工命令执行（`use`、`limit` 含 `--sl/--tp`、`market`/`buy`/`sell`、`stop`、`take`、`amend`、`cancel`、`cancel-all`、`close [--all]`、`leverage`、`query *`、`strat *`、`risk *`、`halt`、`resume`），经薄 `Amount` 换算后调用 `OrderFactory` + `VeloRiskGuard` + `RiskEngine` 流水线。
   - `query` 热态读 `Cache`/`Portfolio` 与同版派生汇总，0 隐式 REST。

2. **单策略故障撤单（按实例代次锁定，严禁账户级 `CancelAll`）**：
   - 策略超时、OOM、滞后满载或异常时：
     1. 主线程立即原子封禁该策略实例、递增代次并废弃其旧输出及未发动作；
     2. 仅针对该 `(account, strategy_id, instance_generation)` 锁定的目标订单集合，逐品种调用 `strategy_only = true` 或显式 `ClientOrderId`/`VenueOrderId` 列表经高优通道撤单（因 Hyperliquid 普通 `CancelAll` 不按策略过滤，见 `vendor/nautilus-hyperliquid/src/execution.rs:2648`）；
     3. **旧实例代次的挂单在全部确认终态前，严禁复用相同 `strategy_id` 启动新实例后再按 `strategy_id` 通撤**；
     4. 保持监听器直至全部目标订单进入终态：收到迟到 `OrderAccepted` 或替换 ID 时立即补撤，期间已成交部分照常入仓记账；超确认时限仍未验证则保留未验证告警状态，不影响同节点其他策略与手动交易。

3. **账户级紧急处置 `nuke`（会话内有状态协调，仅“不跨重启续办”）**：
   - 冻结所有并发入口（切 `TradingState::Reducing` + 关 `opening_gate` + 停所有策略派发，但**不阻塞等待策略 OS 线程**）；
   - 合并 `Cache` 挂单、在途单、外部单与交易所全范围 `openOrders` 快照，按 `(account, instrument, venue_order_id)` 去重后经高优通道分批并发撤单；跨连接代次或快照失败不得宣布撤单确认；迟到 `OrderAccepted` 自动补撤；
   - 若指定 `--force`：等待撤单确认（上限 3 秒），未确认则保持暂停并要求人工复核，**禁止带未确认挂单盲目强平**；撤单确认后重读最新净仓，按**原归属策略与合法 `position_id`** 逐笔提交 `reduce_only` 平仓（严禁 `VeloManualDesk` 调 `close_all_positions` 越权平 TS 策略仓），平仓后复查残仓归零才报告完成；
   - 进程重启后不续办未完的紧急任务；必测多策略同品种、外部残仓、断连重连及限频耗尽场景。

---

### 3.3.1 Hyperliquid 原生 TWAP 的有限例外

- 仅允许 Live 通过[原生计划接口](../../apps/velod/src/live_host/twap/commands.rs)向交易所一次提交整份 TWAP，分片调度归交易所。禁止恢复客户端 `smart-orders`、TWAP 拆单器、Chase、Grid 或同类本地循环。Paper、Backtest、Opt 不模拟此接口。
- 提交前校验账户权限、代次、报价有效期、数量步长和减仓方向，以计划总量一次准入和预占。本地 `TWAP-<UUID>` 仅关联尝试、审计与额度，不作为交易所客户端单号。成功 ACK 绑定账户下的 `twap_id`、品种和预占键。明确拒绝释放，未知 ACK 保留 pending 与预占，阻止新计划，禁止自动重提。恢复时只允许用新读历史中唯一匹配本次提交区间和全部固定参数的新 ID 认领，不能唯一确认时须人工核对。

**`apps/velod/src/live_host/twap/` 的七个模块**

| 模块 | 职责 |
| --- | --- |
| [mod.rs](../../apps/velod/src/live_host/twap/mod.rs) | `TwapBook` 保存计划身份、预占、进度与冲突，按已认证范围归档和淘汰 |
| [commands.rs](../../apps/velod/src/live_host/twap/commands.rs) | 估值、准入、提交、撤销、查询及平仓额度检查 |
| [sync.rs](../../apps/velod/src/live_host/twap/sync.rs) | 监测进度，读取历史和分片，核验账户净仓、强平凭证并提交快照 |
| [interval.rs](../../apps/velod/src/live_host/twap/interval.rs) | 仓位基线、本地提交边界、`CoveredInterval`、普通成交身份和减仓归属 |
| [ledger.rs](../../apps/velod/src/live_host/twap/ledger.rs) | `SliceLedger` 校验分片归属、两路成交重合量和逐笔重放连续性 |
| [projection.rs](../../apps/velod/src/live_host/twap/projection.rs) | 挂单部分成交投影、冲回后的真实成交身份及关单投影回收 |
| [tests.rs](../../apps/velod/src/live_host/twap/tests.rs) | 模块内回归测试，不参与生产执行 |

**账户恢复与分片对账**

- 启动及[重连](../../apps/velod/src/live_host/reconciliation.rs)先取计划进度，再核对同代账户仓位。按精确市场和新鲜报价重建活动计划的整笔预占，同一预占键不重复计费。历史缺行不证明终态。只有终态及成交已反映在仓位中才能释放，已有计划进度或挂单投影时须重新取仓，不能按时间戳推定首份快照已覆盖成交。
- 按账户和市场核对普通成交与原生分片。保留父 `twap_id`，按 `(oid, time, tid, side, qty)`、起仓和出现次数核对重合部分，只计一次。父单累计量与分片量不相加。冷启动先以连续成交重放核对独立净仓，已计入提交基线的成交和迟到的同一分片不得再入仓。此后从已核净仓续接普通成交变化及尚未覆盖的有符号 TWAP 增量。同毫秒的反向成交也须逐笔衔接，不能让两笔相同起仓的成交相互抵消。
- `CoveredInterval` 只在本地提交边界明确、单向累计增量与独立仓位吻合时记录区间起止净仓及各父单覆盖量。补到的明细须由 `SliceLedger` 核对父子身份、时间、数量和起仓到终仓的连续路径。时间戳或净变化相等本身不足以证明覆盖。部分分片不得建立冷启基线或证明新增量。
- [适配器](../../crates/velo-venues/src/hyperliquid/twap.rs)以整个分片响应检测 2,000 行窗口截断（`2000-row slice window truncated`），包括其他计划的行。满窗时以最早成交时间为界，启动时间不晚于该界的计划可能被截断。此类计划若累计取得的分片不足计划总量，拒绝据此通过核验。读失败、超时或取消使旧读失效，局部证据只可用于收紧风险。可补齐的缺口须完整重读并重新认证。
- 同一执行账户串行恢复。排队前记下 `completed_recoveries`，取锁后仅在计数已变化时共享等待期间实际完成的成功或失败结果，仍须检查风险阻断与连接代次。后台空检、排队取消和未完成的读取不推进计数。

**平仓与强平验收**

- [普通平仓](../../apps/velod/src/live_host/manual.rs)与 `nuke --force` 按市场核对交易所净仓和本地归属。仅在原 `position_id`、开仓单与合成修仓均可逐笔核实时，才抵扣已证实的 TWAP 减仓，按原策略和原仓位提交 `reduce_only` 净额。真实对冲或归属不清时拒绝该市场并记录残仓，独立核实的其他市场可继续。已核抵扣后净额为零时，`close --all` 跳过空腿，单币 `close` 返回 `no_open_position`。
- `close` 扣除本地减仓计划仍占用的退出额度，分片未核入仓前不得释放。外部活动计划仍有余量且与平仓同向时，即使未标 `reduce_only` 也须拦截竞争退出。
- [nuke](../../apps/velod/src/nuke_manager.rs) 单独查询和撤销计划，普通挂单快照不能覆盖 TWAP。范围内待确认提交在 ACK 后补撤。撤单 ACK 不等于终态，须核对 ID、市场、方向、数量、减仓标记和启动时间，更新时间及累计成交量不得倒退。计划缺行、仍活跃或结果未知时不得报告撤销成功。撤单、账户代次或 TWAP 完整性未通过时禁止整批强平。
- `--force` 发单前预验、结束前终验都先重读 TWAP 进度再取仓位，期间进度变化须拒绝验收。即使零目标也要复验，某腿提交失败即停止后续发单，已尝试的部分仍须终验。单币只验目标范围空仓且无未归属残仓，其他币种可保留已核持仓。全账户须全部验空。两种范围均受全账户 TWAP 缺证、身份冲突和重放拦截。失败时保持锁存，进入 `HaltedForManualReview`，不写 `verified_at_ms`。通过终验也只进入 `CompletedLatched`，不自动恢复交易。
- `nuke_manager.rs` 只在本轮调用栈内保存成功提交的 `SubmittedClose` 凭证。预验不接收凭证，终验只借用本轮清单，普通 `close`、上轮强平或仅同 PID 的订单均无效。对原生边界可核、无父计划、时间戳偏早且起仓为零的减仓市价 IOC，只有原 PID 和开仓单号、本轮单号、策略、品种、方向及数量全部匹配，Cache 证明唯一新增成交且全额成交，已有减仓分片与重放终点可核、目标范围验空时，才允许作为最后一笔平仓核销。

**24/7 运行的回收边界**

- 对已离开历史窗口的计划，用 `VenueTwap::clone_without_slices()` 只复制元数据，避免深拷贝旧分片。仅在当前账户无竞态的认证快照提交后裁剪。尚有 pending、在读请求或冲突时不回收。逐币排除仍有预占、活动、未核、未满额终态或未结修仓的范围。可回收已关挂单的纯投影，保留证明真实成交冲回及身份替代所需的凭证。
- 仅归档已核满额终态的连续前缀，不切开共享区间。须从本次新读的计划历史和分片窗口同时消失，且满窗截止时间严格晚于最后证据，无满窗截止时间时须已超过 24 小时。尚有未核实的挂单推定成交时暂停该币新增归档。释放分片容量后保留前缀终点、时间和分片摘要，非空重报须证明完整一致。
- `MAX_ARCHIVED_TWAPS = 4_096` 仅是可安全淘汰的纯归档水位。超出时按更新时间从仍符合条件的归档中淘汰，联动清理 `terminal` 和 `local_ids`。普通成交的逐单累计、身份、起仓、次数和父单关联，以及仍受保护的证据均不得按时间或条数强删，长期占用仍可能增长。
- 未归档计划的同一 ID 在不同读取中出现启动时间等身份字段不符时，仅缺行不会清除冲突。若 `invalid_window` 未锁存该 ID，重读到与原身份匹配的记录可清除此项冲突，恢复增险仍须重新通过账户认证。全账户共用已淘汰 ID 高水位。未知 ID 不高于水位时，即使只见分片或来自其他币种，也须按可能重放处理并阻断增险（fail-closed）。疑似已淘汰 ID 重放、归档证据冲突及 `invalid_window` 锁存的窗口矛盾均不会因缺行、重试或重连解除。须人工逐笔核对权威计划、成交、订单和仓位，排除在途风险和重复计仓后重建基线并重新认证。重启本身不能证明对账完成。

### 3.4 共享仿真配置、单一资金费入账与绩效口径契约（Paper / Backtest / Opt）

1. **共享配置与模块工厂，分别驱动内核**：
   - `crates/velo-venues-core/src/simulation.rs` 定义唯一 `SimExecutionParams` 与共享 `build_simulated_venue_config()` / 模块工厂；
   - **Backtest / Opt**：将共享 `SimulatedVenueConfig` 交给 `BacktestEngine::add_venue`（由其内部构建 `SimulatedExchange`）；
   - **W1 历史随机种子**。`bt run` 和 `bt opt` 共用同一个 `u64` 种子。省略 `--seed`、显式 `--seed 0` 和 v1 输入清单缺省或指定 `seed: 0` 均使用 0。每次运行及每个寻优窗口都以 `Some(seed)` 初始化 `DefaultFillModel`，以同一数值初始化历史策略的 `Math.random`，输出清单的 `seed` 记录实际值。复放时使用相同的 v1 `--manifest` 配置，并再次传入相同的 `--prob-fill-on-limit`、`--prob-slippage` 等清单外仿真参数。在其他输入、事件顺序和配置固定时，逐笔成交、净值和报告应可重复。
   - **Paper** 使用 [VeloPaperExecClientFactory](../../apps/velod/src/paper_sim.rs)、kernel Cache 与独立虚拟时钟。工厂构造时要求 `latency_insert_ms == 0`，正插入延迟直接报错。当前工厂选择 `InsertDelay::Exchange`。开放正插入延迟前须接入可撤回预占缓冲和到期复核，并切换到 [`InsertDelay::Buffered`](../../crates/velo-venues-core/src/simulation.rs)，防止重复计时或失去故障撤回能力。Backtest 已使用 Buffered。
   - **必须 100% 对齐的配置与驱动项**：`use_message_queue = true`、Maker/Taker 费率（含负 Rebate）、随机种子、`FillModel`、各动作净延迟、`book_type`、`bar_execution`、`trade_execution`、`liquidity_consumption`、`queue_position`（明确后两项与 `trade_execution` 独立，不可互相替代）。
   - **Paper 驱动补齐与调度等价证明**：补齐 Paper 对 `TradeTick`、资金费结算与**无行情时段定时到期唤醒**的驱动（因 `StaticLatencyModel` 仅计算到达时刻，不负责唤醒）；Paper 同刻先排空命令与回报再调用一次 `process_modules` 并正确处理账户调整回报与错误。鉴于原生回测在普通行情步按品种处理到期命令而 Paper 公共 `process` 按全场结算，**必须新增“标的 A 于 `t0` 发单在 `t5` 到期、仅标的 B 在 `t6` 有行情”的跨品种差分用例，证明调度等价后再删除旧 Paper/Backtest 驱动**。

2. **单次计延迟与故障可撤回语义**：
   - 严格保证“每个动作只计一次净延迟”：**已在预占缓冲计时的延迟开仓提交，无论复核结果如何，底层交易所 `insert` 延迟均置为 `0`**；到期发送前复核暂停、实例代次与 `RoleGate` 新鲜度，复核失败直接释放预占且绝不发送；已发送单进入交易所后按撤单竞争处理，已挂单的改单与撤单走 Nautilus `StaticLatencyModel`。
   - 完整保留现有回归契约：故障单零成交与预占释放、同账户健康策略正常成交、冷启动首个可见盘口暂存、预热窗与验证窗、稀疏跨品种、末帧不产生虚假成交。

3. **资金费单一入账者（杜绝重复扣账）**：
   - 严格区分**行情通知**（`on_mark_funding` 给策略看）与**资金费账务结算**（修改账户余额），禁用或隔离原生 `FundingRate` 路径自动按 mark/mid 扣账的行为，确保全系统仅由单一模块入账；
   - 延续 [funding.rs](../../crates/velo-venues-core/src/funding.rs) 契约：使用交易所实际结算时点、逐品种官方小时费率与独立结算预言机价（不假设恰好整点、不用 mark 替代预言机价）；按 `(account, venue, period, instrument)` 幂等，同刻全组校验通过后合成单笔账户调整，仅在 `SimulationModule` 的 `acknowledge` 确认成功后记录归因与残差；
   - **W5 历史价格来源**。Catalog v1 的结算索引无需新列。经哈希校验的结算收据仅在缺少 `mark_price` 键时用 `settlement_oracle_price` 代理标记价。显式值必须是符合 `[0-9]+(\.[0-9]+)?` 的正十进制字符串，须能按合约价格精度无损表示。允许小数尾零，拒绝 `null`、符号、分隔符、空白和指数记法。输出清单的可选 `mark_price_source` 按该窗口已验证的价格收据汇总，独立提供记为 `independent`，全为代理记为 `oracle_fallback`，两者都有记为 `mixed`。来源与是否持仓及两价是否相等无关，无价格证据时省略该字段。
   - 同一场所共享结算时钟，价格和费率通知仅发给本次回放选中的标的。已选标的缺少缓存定义时明确报错。原生计划和目录输入都须在发布价格对之前确认两价为正、符合标的精度并可精确表示，任一价格不合格时两条价格消息均不发布。
   - 价格在 `visible_ms` 依次发布 `IndexPriceUpdate(oracle_price)` 与 `MarkPriceUpdate(mark_price 或 oracle_price)`，费率在 `rate_visible_ms` 发布 `FundingRateUpdate`。策略 `on_mark_funding` 一次看到本次完整价格对，同刻可见的对应费率并入该回调，分时可见的更新按各自可见时间回调，禁止提前暴露后续值。
   - 唯一入账模块在实际结算时点按同刻开平仓前的有符号净持仓计算 `-qty × oracle_price × hourly_rate`，只按 USDC 账务精度量化一次。预热期不结算，同刻策略和订单准入读取结算后的可用余额。价格与费率通知均不触发额外入账。
   - 必测无行情跨小时、重复事件、缺价、错时与尾窗；缺证时禁止宣称全成本或进入 Opt 正式排名；Paper 缺结算源时必须明确阻断或显式标为未结算。

4. **绩效统计与 `Opt` 排名口径**：
   - 保留现有扣费与扣资金费后账户权益序列、桶宽、365 天按桶年化、逐事件最大回撤、样本不足原因及 `Opt` 排名确定性口径（[host.rs](../../crates/velo-backtest/src/execution/host.rs)），**绝不静默切换为 `PortfolioAnalyzer` 默认的 252 日采样 Sharpe**；
   - 可将 `PortfolioAnalyzer`（显式注册 `MaxDrawdown` 等所需统计项）作为附加统计补充，并叠加薄 `HftExecMetrics` 输出 Maker/Taker 占比、换手率、平均持仓时长、撤单成交比与 `--export-trades <CSV>`。

---

### 3.5 独立回测服务端（`velod --environment backtest`）与纯 C/S 回测 IPC 契约

为落实 **“CLI 纯做客户端、`velod` 做服务端”** 且确保重计算回测绝不拖垮实盘进程，本节定义 5 项硬性协议与运行时契约：

1. **版本协商、环境路由与防误拉起**：
   - 保留 `CLI IPC v8.0` 帧头及既有实时消息不变（不触发现 `ipc.rs:24-27` 拒绝更高 minor 版本）；通过在向后兼容的 `DaemonInfo` 中扩展可选能力列表（如 `backtest_jobs_v1`）与 `server_instance_id`，客户端在发送独立带标签的回测作业消息前先核验目标端点的**环境、能力与协议版本**；旧端、错环境或能力缺失必须**明确报错**。
   - `velod` 支持 4 个互斥环境：`mainnet`、`testnet`、`paper`、`backtest`，按 `(environment, VELO_IPC_NAMESPACE)` 隔离同用户本地端点；`velod --environment backtest` 仅用于回测服务、作业与服务管理，**禁止 `--live` 及任何实时交易命令**，且在凭据加载、网络与 `LiveNode` 初始化之前完成分流；实时 `velod` 同样拒绝全部回测作业（`wrong_environment`）。
   - `velo backtest` 与 `velo bt` 共用[服务探测和启动流程](../../apps/cli/src/daemon.rs)。自动和显式启动依次取得数据目录内的日志锁和按 IPC 端点划分的启动锁，再重新探测。同一端点的启动者即使配置了不同的 `VELO_DATA_DIR`，也须等待交接。持锁时确认兼容才能复用，确认端点未监听才能拉起服务。探测遇瞬态断连或意外 EOF 时退避并重新竞争锁，等待、探测与启动共用原始 25 秒期限。版本、身份、能力和明确的权限错误直接报错。
   - 启动锁使用与服务相同的 `Endpoint` 名称作为键，包含环境和可选的命名空间摘要。Windows 通过 `LocalListener` 独占 `launch-<端点名>` 对应命名管道的首个实例，沿用服务的用户 SID 和 AppContainer 前缀规则，不另按登录会话、主目录或临时目录分锁。Unix 在套接字所在的私有 `velo-ipc-<有效 UID>` 目录中锁定 `<端点名>.launch` 文件，使用绝对的 `XDG_RUNTIME_DIR`，缺失或为相对路径时使用 `/tmp`。文件随锁释放保留，指向同一目录的路径别名共用同一文件锁。
   - Windows 绑定启动管道首实例时，其他启动者持锁也会导致 `ERROR_ACCESS_DENIED`（OS 5）。即使随后连续多次查询都发现管道空闲，也可能是持锁者在绑定失败与查询之间释放了锁。只要查询本身成功，启动者就释放日志锁，退避后重新竞争两把锁。等待时间从 25 毫秒起逐次翻倍，最多 100 毫秒且不超过原期限内的剩余时间。若反复查空直至超时，诊断保留绑定错误与查空信息。占用查询失败、日志锁权限错误和其他绑定错误直接返回。
   - 端点可连接时，启动者可能仍在等待交接。两个锁都由启动者持有，不传给服务。启动失败、超时或等待被取消时，CLI 只终止自己拉起且尚未交接的子进程，等子进程退出后再释放锁。绝不按探测返回的 PID 杀进程。

2. **单作业专用双向有界会话、去重与取消状态机**：
   - 严禁复用现 `daemon.rs:93-138` 一写一读或 `velod/local.rs:198-275` 等 `dispatch` 完再读下一帧的模型（否则 `Cancel` 与 EOF 被长任务堵死）。每个回测/寻优作业在 CLI 与 `velod --environment backtest` 间建立**一条专用双向异步连接**：独立持续读任务 + 单写者串行有界发送，所有计算与文件 I/O 彻底脱离 IPC 事件循环。
   - 写通道为**控制、心跳与终态帧预留容量**，仅允许合并覆盖中间进度帧；慢读写超时即断连并触发作业清理。
   - **三类超时严格分离**：保活心跳间隔（如 2s）、单帧读写与半帧超时（半帧超时立即关闭连接，不假设 2s 心跳等价于整帧 5s 到达）、以及取消排空期限。
   - `BacktestAccepted` 返回前仅执行轻量校验与资源准入；按 `(server_instance_id, session_id, request_id)` 去重，**禁止结果不明时自动重提**；取消请求仅作用于归属作业。
   - [服务实例](../../apps/velod/src/backtest_service.rs)内的键为 `(session_id, job_id)`，`job_id = request_id`。验证和资源拒绝不占键。准入后即使 Accepted 写失败、EOF、超时、取消或工作线程失败，连接和执行端最后一个持有者退出后才转入历史。在途上限 64，绝不淘汰。最多保留 256 个会话，各保留最近完成的 256 个 ID。新会话满额时只轮换最早空闲的会话。同一会话按完成顺序滚动，活跃键独立保留。重复优先于容量错误。窗口外及重启后无去重保证，不得以此自动重试。
   - 完整定义取消状态机：**`Accepted` 前 `Ctrl-C`、排队中取消、重复取消、完成与取消竞争**；严格区分“取消受理确认（`CancelAck`）”与最终终态（`BacktestCanceled`），**服务端每个作业只能提交唯一一个终态**。

3. **协作式取消、确定性回收与退出排空**：
   - 回测取消语义为 **“立即请求，协作停止，回收后确认”**（鉴于 Nautilus `0.69.0` `kernel.rs:674` 的 `shutdown_flag` 为 `!Send` 的 `Rc<Cell<bool>>`，跨线程 `AtomicBool` 不会自动中断 `BacktestEngine::run`）。
   - 协作取消标志必须在 **数据解码、预热、完整同刻批次边界、trial 调度与结果导出** 五处显式检查，由引擎所属工作线程执行停机，V8 回调则由 `ExecutionWatchdog` 打断。
   - [回测宿主](../../crates/velo-backtest/src/execution/host.rs) 观察到取消后跳过尾部推进，已启动则由 `kernel_mut().stop_trader()` 触发 `on_stop`，释放本地未发预占，在当前虚拟时刻截取 partial，再 `dispose()`。0.69.0 的 `end()` 会推进到最晚在途改撤时刻，仅正常收尾可调用。流式运行遇原生 shutdown 可能已自行结束，禁止再次 end。取消与正常 end 竞争且已无法确认取消前快照时，`BacktestCanceled` 省略 `partial`，CLI 不输出统计。普通帧取消仍可输出可信 partial，禁止用初始化的零值快照填补缺失统计。Opt 取消不发布排名，禁止误报成功。
   - 工作线程完成引擎与 Isolate 清理后才归还并发配额。取消排空超时的作业仍占用工作槽，连接断开也不会提前释放。
   - [回测服务](../../apps/velod/src/backtest_service.rs)统一处理 IPC `Shutdown` 和 `Ctrl-C`，Unix 同时监听 SIGINT 与 SIGTERM。停机后停止监听和作业准入，向发起停机的连接回复 `ShutdownAck`，结束其他空闲或持续查询 `DaemonInfo` 的连接。排队作业取消，运行中的作业协作停止，服务等待作业终态发送和全部工作槽归还。排队、导出或回收期间不计为空闲。
   - 首次进入停机流程时确定 30 秒的绝对期限。连接与工作槽排空超时报错，Tokio 运行时的 `shutdown_timeout` 仅使用剩余时间，错误退出也不重新计时。正常服务时间不计入预算。该期限限制协作等待，无法保证操作系统在此刻强制终止阻塞线程或进程。

4. **大结果统一有界分块校验、路径解析与最小环境白名单**：
   - `4 MiB` 单帧上限按 **JSON 编码后字节** 计算；除 `--export-trades` CSV 外，含完整 `ledger`/归因的大 JSON（`backtest_cli.rs:574-599`）与大 `Opt` trials 报告（`opt.rs:1512-1549`）同样可能超限，因此 **CSV、完整 JSON 与大报告统一走有界分块流**。
   - 每个分块流携带 `(job_id, stream_kind, seq)`，结束帧携带 `total_bytes` 与 SHA-256 摘要，流结束校验后再发小型终态帧；CLI 写入目标同目录临时文件，校验完整与摘要通过后**原子替换**，任何断连、缺块、取消或写盘失败立即删除临时文件并保持原文件不动，且**导出失败绝不得退出 0**。
   - [CLI](../../apps/cli/src/backtest.rs) 在等待服务启动时收到 `Ctrl-C` 可直接取消启动并返回 130。Windows 从启动监听到作业终态排空结束持续持有同一 `Ctrl-C` 订阅。提交作业后仅首次信号触发 `Cancel`，后续信号不会中断等待终帧。
   - 若取消或心跳写入时对端已关管，停用写端并继续读取已缓冲的帧，其他写错误直接报错。心跳间隔 2 秒，单帧限时 8 秒。从请求取消或发现断管起，排空总时限 30 秒，心跳、数据块、`CancelAck` 与重复信号均不续期。缺少终态的 EOF 或超时按通信错误处理。
   - 以服务端终态为准。输出校验完成且 `Finished` 成功时保留成功结果。收到 `BacktestCanceled` 时 `bt run` 和 `bt opt` 均退出 `130`，只有 `run` 可输出服务端提供的 `partial`。保持 `--json` 标准输出纯净，holdout 部分失败仍返回非零退出码。
   - 路径解析规范：裸路径按**调用端 CLI `cwd`** 解析，清单内路径按 **manifest 父目录** 解析（`manifest.rs:72-75`），服务端重新校验路径范围并**严禁修改服务端进程 `cwd`**。
   - 拉起 `velod --environment backtest` 必须采用**最小环境变量白名单**（克服 `daemon.rs:855` 默认继承父进程环境变量导致实盘凭据透传的风险）。
   - **当前仅开放同用户本地 IPC**；未来开放远程回测服务时须另行定义认证授权、数据集 ID 映射与策略包上传协议，严禁远程服务端直接解释客户端本地绝对路径。

5. **强内容缓存一致性与全宿主资源预算**：
   - 单纯 `size + mtime` 无法识别同大小且时间戳不变的文件替换；若启用跨作业缓存并承诺零脏读，缓存键必须基于**强内容身份（内容哈希或不可变内容版本）**，否则默认不跨作业复用；`--verify-hash` 每次必须校验当前磁盘内容，失配立即失败，**绝不降级重载**。
   - [WindowCache](../../crates/velo-backtest/src/window_cache.rs) 目前仅复用单文件 `--parquet` 寻优的原始 L2 批次，键为 `(digest, instrument, window, chunk)`。资金费输入与派生流按作业解析，目录和清单路径不复用该缓存。同一寻优作业共享已编译的 `PreparedStrategy`。
   - 扩展至多源缓存前，键必须覆盖全部输入的强内容身份（含参与缓存的资金费输入）、实际预热窗口、请求的数据流及解码参数。
   - `512 MiB` 仅限制 LRU 缓存条目，驱逐后仍由活跃作业持有的 `Arc` 继续占用内存。全宿主预算还须覆盖排队作业、解码缓冲、在用数据集、并发引擎及导出缓冲，为同机实时 `velod` 留出余量。
   - [WorkerBudget](../../crates/velo-backtest/src/optimization/mod.rs) 为同一服务的 `bt run` 和 `bt opt` 统一发放 CPU 许可。尽可能为实时任务保留 1 核，`capacity = cpus.saturating_sub(1).max(1)`，`ceiling = capacity.min(31)`。显式 `--jobs` 合法范围为 `1..=ceiling`，允许借用空闲配额。`run` 也占 1 个许可。先整组取得所需许可，再尝试预留引擎内存，等待可取消，内存不足归还整组许可，禁止并发超卖。
   - [服务](../../apps/velod/src/backtest_service.rs)最多并行两个作业，`job_slots = capacity.min(2)`。自动并发按封顶后的 `ceiling` 为其他作业槽各留 1 个许可，自身上限为 `(ceiling - (job_slots - 1)).max(1)`。三核主机允许显式 `--jobs 2`，自动并发最多 1 路。32 核及以上自动最多 30 路，为后到作业保留 1 个许可，防止饥饿。
   - [lane_bytes](../../crates/velo-backtest/src/budget.rs) 按每路 32 MiB 引擎与缓存开销加一批数据计费，另按策略实例逐个计入 V8 堆、两次 OOM 余量及 #68 引入的堆外缓冲。每个 Isolate 须计 `DEFAULT_BUFFER_LIMIT_BYTES`（16 MiB）和 `DEFAULT_HOST_BUFFER_BYTES`（65,544 B）。该预算不能保证进程总 RSS 的硬上限。

---

### 3.6 Hyperliquid 薄执行底座与存储契约

- **Hyperliquid 薄执行底座**：完整保留 `0163b2a` 已验证能力——Nautilus 原生 mass-status 对账、带 `connection.generation` 校验的异步指数退避 `recovery_gate`、双队列 `ActionWriter`（16 槽优先撤单/`reduce_only`）、`BatchModify` + `ModifyChain`、默认关闭/显式 ≥15s 必确认且不降级的 `scheduleCancel` DMS、`expiresAfter`、静态 `perpDexs`/`userAbstraction` 缓存与策略热路径 0 REST 回退。
- **限制性持久化**分离操作员配置、[RiskCheckpoint](../../crates/velo-storage/src/risk_config.rs) 和 8,192 槽非阻塞每日轮转审计。数据目录下的 `config/` 默认使用 `risk-<env>.json`，`VELO_IPC_NAMESPACE` 非空时使用 `risk-<env>.<ns_hash>.json`。实盘检查点保留配置文件名前缀，将 `.json` 替换为 `.<wallet_hash>.state.json`，按规范化账户钱包地址哈希隔离。无钱包作用域时将 `.json` 替换为 `.state.json`。只保存版本、干净退出位、UTC 日索引、日初与峰值权益、账户采样时间、熔断原因及已配置策略的风险状态，不保存持仓账本、订单所有权或可自动续办意图。
- [恢复与写盘](../../crates/velo-engine-core/src/risk_guard/checkpoint.rs)必须防止重启重置熔断或水位。启动校验并恢复限制，立即写入 dirty，等新权益样本。上次未干净退出时触发保护性熔断，损坏或写入失败不得放开新仓。clean 不解除已有熔断。

**恢复放行与持久提交**

- [全局恢复](../../apps/velod/src/live_host/context.rs)及 [manual.rs](../../apps/velod/src/live_host/manual.rs) 中的单策略恢复、清除限制都在交给阻塞线程前固定恢复代次。提交时须复验暂停、紧急锁存、对账状态和 [OrderGate](../../vendor/nautilus-hyperliquid/src/websocket/order_guard.rs) 的账户快照。快照同时绑定连接代次和确认修订号，断线重连或同连接撤销再确认均不能让旧请求通过（防 ABA）。增险受阻期间仍允许减仓、撤单和账户对账。
- [恢复否决标记](../../crates/velo-engine-core/src/risk_guard/controls.rs)默认为 `risk-<env>.resume-pending`。`VELO_IPC_NAMESPACE` 非空时，将 `risk-<env>.<ns_hash>.json` 的扩展名替换为 `.resume-pending`，得到 `risk-<env>.<ns_hash>.resume-pending`。同一数据目录、环境及 IPC 命名空间内的所有钱包共用该标记，切换钱包不能绕过。启动时存在则按暂停恢复并修复配置，检查出错时禁止放行。解除已持久化的全局暂停以成功删除标记为提交点，删除前后分别核验账户连接代次和确认修订号，删除期间不阻塞断连或撤销。删前核验失配须保留否决并修回暂停，删除成功后复核或回执时发现账户失效返回 `resume_committed_reconciling`，迟到回执不能解除新一轮 `nuke`。
- 单策略恢复及清除先以 `.strategy-pending` 备份原配置，持久化前后复验，核准后才删除备份并发布内存状态。提交前失败须还原，中断后启动修复并保留更新的全局暂停。

**Live 启停与检查点**

- [velod](../../apps/velod/src/main.rs) 先独占 IPC 端点并校验启动配置。启用实盘执行时先以 `CredentialsStore::load` 加载凭据，再准备风控存储并以 `AuditLog::for_environment` 打开审计日志，完成后才进入 `LocalSet`。端点冲突或凭据校验失败时不得触碰审计文件。启动与停机的同步磁盘 I/O 均须移出 `LocalSet`。
- [CredentialsStore](../../crates/velo-venues/src/credentials.rs) 读取凭据文件时拒绝符号链接和 FIFO 等非普通文件。Unix 先检查路径，再以 `O_NOFOLLOW | O_NONBLOCK` 打开，在同一描述符上用 `fstat` 复核类型、属主和权限后读取。属主须匹配当前有效用户 ID（euid），部署使用 `0600` 或 `0400`，group/other 任一权限位非零即拒绝。校验失败即拒绝加载（fail-closed），不自动 `chmod`。
- [LiveNodeHost](../../apps/velod/src/live_host/lifecycle.rs) 从启动到退出独立监督节点、就绪观察任务和故障订单监控任务。[IPC](../../apps/velod/src/local.rs) 在历史初始化期间也须监听宿主退出与停机信号。任务异常、未经停机请求就返回 `Ok` 或退出通道关闭均按失败处理，宿主故障与主动停机同时到达时优先保留故障。任何退出都须在排空前立即封锁增险，未完成的恢复和迟到的对账不能重开门禁。
- 只有业务正常结束且无异常否决时才能申请发布 `clean_shutdown = true`。服务所有者通过 `CheckpointRuntime::shutdown_with_local_set` 持续驱动 `LocalSet`，监督阻塞线程收尾。发布与撤销在同一把锁内仲裁，阻塞线程在不可逆替换前复核撤销、异常及绝对期限。授权前撤销或超时保留 dirty，授权后即使调用者取消也须收妥实际发布结果，绝不以同步刷盘或等待写线程阻塞 `LocalSet`。
- `CleanCheckpoint` 将缺失或空父路径归一为 `.`，在同目录暂存并同步文件，原子替换后在 Unix 对父目录执行 `fsync`。替换失败保留 dirty。替换后打开或同步目录失败须返回 `risk_persist_failed`，保留已替换事实、目标路径、父目录和底层错误。此时 clean 可能已可见，断电持久性未确认，不得假定已回滚。
- 退出顺序固定为 **checkpoint 刷盘并收妥发布结果 → 最后一个 `AuditLog` 句柄等待后台线程刷盘退出（`join`）→ 释放独占 IPC 端点**。IPC 排空、节点收尾和检查点共用 30 秒绝对期限，不能据此抢占已进入的系统调用。提交后超期或并发异常须连同替换结果上报，旧写者结束前不得让新实例接管。

**非阻塞审计与部署兼容性**

- [AuditLog](../../crates/velo-storage/src/audit_log.rs) 保持 8,192 槽 `try_send`。`dropped_count` 只计队列满或断开时的拒收。`health()` 返回 `AuditLogHealth`，分别累计 `write_errors`、`flush_errors`、`rotate_errors` 和受影响的非空批次 `affected_batches`。仅在含完整记录的刷新和 `sync_data` 成功后更新 `last_success_ms`，不能由错误数反推丢行数。
- 大行直写前先排空旧缓冲，短写后按底层已接收的字节偏移续写。缓冲外只保留一条待续记录，未完成前不得拼入下一条。持续故障仍可能丢失新记录，退出时最后一次刷新失败仍可能留下残行。
- **每个审计文件只允许单一写入者**。首次打开后在首条追加前、跨 UTC 日轮换时在切换前，均须读取非空文件的尾字节验证换行边界。打开需要 `read + append`，只有追加权限的 ACL 可能失败。Windows 已有句柄须允许共享读取 `FILE_SHARE_READ`，拒绝共享读取会导致共享冲突（OS 32）。初次打开失败可能阻止 Live 启动。轮换目标打不开或无法建立边界时安全回退旧文件，旧文件未刷成功也不得切换。
- 旧尾缺 LF 时保留原始字节，补一个 LF 物理隔离并计入写入异常。无法确认或建立边界时禁止继续向该文件追加。后续完整记录可独立读取，残行仍可能是非法 JSON 或截断的 UTF-8。读端须按 LF 逐行解码、解析并容错跳过坏行。现有 [scripts/calibrate_matching.py](../../scripts/calibrate_matching.py) 遇任一情况仍会中止。

---

## 4. 分阶段实施路线图（Phase 0 → Phase 4）

> 每个 Phase 独立可编译、独立验收闭环并单独提交；差分一致性测试与同机配对基准从 Phase 0 起逐阶段滚动执行。

| 阶段 | 核心目标 | 关键执行动作 | 阶段验收标准 |
| --- | --- | --- | --- |
| **Phase 0 · 基线实测固化与 Windows IPC 根因修复** | 重新测定当前 `HEAD` 真实基线并清零本地通信阻塞 | 1. 基于当前 `HEAD` 重新实测并固化全量测试失败清单（历史验收记录 [lean-hft-validation.md](../implementation/lean-hft-validation.md) 中的 63 例仅作历史参照，不得直接标成 `0163b2a` 已复现）、行为夹具、同机配对性能基线、LOC（`0163b2a` 为 44,505）与依赖树；<br>2. **不预设错误 5 单一归因**：分别验证管道创建、打开、服务端身份验证与续接，保留同用户与拒远程约束，定位并清零 Windows 本地通信、子进程启动、超时与断言失败。 | Windows 管道专项与全量测试失败根因定位清零；当前 `HEAD` 基线夹具与配对基准固化。 |
| **Phase 1 · 剥离交互 Replay & 统一仿真/资金费内核** | 砍掉交互回放，先证等价再删旧驱动 | 1. 先迁移 Replay 集成测试中仍适用于 Backtest/Paper 的回归用例，再删除 `replay_manager.rs`、`backtest_handler.rs` 及 Replay CLI/协议字段；<br>2. 前置验证事件全序、风控模拟时钟、单一资金费入账者（含无行情跨小时/缺证阻断/Paper 未结算标记）与共享仿真配置/模块工厂；<br>3. 补齐 Paper `TradeTick`/结算/无行情唤醒，跑通“A `t0→t5`、仅 B `t6` 更新”跨品种调度等价差分用例后再移除旧驱动；保持单次计延迟（缓冲计时则底层 `insert = 0`）与现有账户收益/365d/Opt 排名口径。 | Backtest 与 Paper 共享配置/模块工厂差分等价全绿；资金费无重复入账；无交互 Replay 残留。 |
| **Phase 2 · 风控与手动桌收敛至 Nautilus 底座** | 新旧离线对账通过后再删旧账本 | 1. 在同一事件流上离线差分对比新 `VeloRiskGuard`（含动态限额/按腿限频/回撤自动熔断、`OpenOrderReserve`、派生汇总缓存、HL 余额规范化同代校验）与旧 `risk_gate.rs`（对已知旧缺陷按本规格契约单列预期差异表）；<br>2. 覆盖未知归属恢复、减仓限价单 STP、`batchModify` 组合与逐腿失败、`normalTpsl` 原子校验、按实例代次锁定的单策略故障撤单与账户 `nuke`（原归属 `position_id` 强平）；<br>3. 核验全绿后替换旧 `risk_gate.rs`、精简 `order_planner.rs`/`manual_desk.rs`/`live_host/manual.rs`/`nuke_manager.rs`。 | 新旧离线差分除单列预期修复外 0 偏差；多策略同品种、外部残仓、断连、限频耗尽及全部复审回归全绿。 |
| **Phase 3 · 同进程独立线程策略核、纯 C/S 回测服务端与双二进制收敛** | 先证双驱动等价，再切纯 C/S 回测服务端与双二进制产物 | 1. 实现统一有序单可见版本 `StrategyStepEnvelope`、`TsStrategyCore`、`SyncDirectDriver` 与 `ThreadIsolatedDriver`（`init_platform` 一次初始化、全有界输入/输出/控制/冷查询、限时同步冷查询、主线程即时封禁、改参按 `seq` 生效、`StrictOrdered` 默认 + 显式受限 `conflate_quotes`）；<br>2. 落地独立 `velod --environment backtest` 服务端（`DaemonInfo` 能力探测与防误拉起、单作业双向异步会话、三类超时分离、协作取消与回收后归还配额、统一分块流与原子落盘、最小白名单环境变量、强内容缓存键与全宿主资源预算），将 `velo backtest|bt run/opt` 改造为 100% 纯 C/S 客户端；<br>3. 跑通双驱动确定性夹具等价、死循环/OOM/满载故障隔离压测及回测 C/S 全套契约测试后，删除 `apps/velo-runner`、`strategy_wire.rs`、`strategy_supervisor/` 与 Velo 直接 `rmp-serde` 依赖；<br>4. 同步更新 `.github/scripts/{check,test}-production-dependencies.sh`、两条 GitHub Actions workflow、安装脚本、相邻二进制查找与基准入口。 | 双二进制 `velo`/`velod` 三平台编译、依赖门禁与全量测试全绿；独立回测服务端隔离、取消回收、大结果分块、强缓存一致性与双客户端并发全绿；死循环/OOM 0 阻塞主线程。 |
| **Phase 4 · 全量复核、压测与同机配对收口** | 最终 DoD 证据闭环 | 1. 运行全量确定性三模式差分套件 + 真实并发压力套件（满仓、多品种、批改、故障注入）；<br>2. 运行 `--release` 同机配对基准（对比 `0163b2a` 候选与旧路径，冷/热缓存分报，含 p50/p99/p99.9/max/样本量/Watchdog 调度余量、三平台链接峰值、包体、冷启动与 RSS）；<br>3. 同脚本复算各 Phase 生产 Rust LOC 净变化并产出最终验收报告。 | §5 全部 7 项验收红线通过并归档完整证据。 |

---

## 5. 最终验收红线（Definition of Done）

所有阶段完成并准备合入前，以下 **7 项客观指标必须全部达标**：

1. **质量与三平台全绿红线**：`cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`vendor/nautilus-hyperliquid --features high-precision --lib` 及三平台全工作区离线测试 **0 失败**（基于 Phase 0 实测清单彻底清零全部 Windows IPC、启动、超时与断言失败，保留同用户与拒远程约束）。
2. **双二进制、纯 C/S 与依赖门禁红线**：
   - 仅产出 **2 个二进制**：`velo`（纯客户端，保留 `backtest` 与 `bt` 入口）与 `velod`（统一服务端，无 `apps/velo-runner`）；
   - `cargo tree -e normal -p velo-cli` 零 V8 / 零 Parquet / 零引擎 / 零实盘客户端；
   - `velo-engine-core`、`velo-backtest`、`velo-venues-core` 和 `velo-ts-runtime` 均无实盘依赖。`cargo tree -e normal -p velo-backtest --no-default-features` 不含 `velo-ts-runtime`、`deno_core` 或 `v8`。
   - `Cargo.lock` 零 `rusqlite` / `smart-orders`；Velo 自身 workspace 成员零直接 `rmp-serde` 依赖、零 `strategy_wire`；`.github/scripts/check-production-dependencies.sh` 及其自测脚本正反例全绿；
   - `velod --environment backtest` 严格禁止 `--live`/实时命令/实盘凭据/`LiveNode`，实时 `velod` 严格拒绝回测命令，且拉起回测服务采用最小环境变量白名单；通过 `DaemonInfo` 能力探测、单作业双向异步会话、协作取消与回收确认、大结果分块校验与原子落盘、同元数据换内容强哈希防脏读、慢读大结果、断连取消、双客户端并发互不干扰与连续作业 RSS 稳态验证。
3. **有界线程隔离与实盘安全红线**：
   - 注入 JS `while(true){}` 死循环、渐进 OOM 与队列持续滞后策略：主线程 WS 收包、手动下单/`nuke` 及同节点健康策略无阻塞，主线程在预算内封禁故障实例并按实例代次锁定目标订单经 `strategy_only`/显式 ID 高优撤清（不误撤其他策略，旧单未清前不复用同策略 ID）；
   - 账户 `nuke --force` 通过多策略同品种、外部残仓、断连重连与限频耗尽回归（3 秒未确认撤单则保持暂停人工复核，确认后按原归属合法 `position_id` 强平并复查残仓）；
   - `recovery_gate` 异步指数退避无死锁、`scheduleCancel` DMS 默认 `off`/显式 ≥15s 必确认、策略热路径 0 磁盘阻塞与 0 隐式 REST 回退。
4. **分层的回测-实盘一致性红线**：
   - **确定性逐笔一致**：同一输入全序、单可见版本、虚拟钟、动作到达点、随机种子与共享撮合/单一资金费规则下，Backtest、Paper、Mock-Live（含 Form A / Form B、跨品种到期调度、故障零成交与预占释放）逐笔委托、成交、手续费、资金费与最终权益完全一致；
   - **真实并发鲁棒性**：异步多线程运行下验证不静默丢事件、改参按 `seq` 生效、过期/旧代次动作被拒、故障隔离有效、尾延迟受控；显式合并模式完整记录边界可供复放。
5. **账务、风控与统计口径不退化红线**：
   - Hyperliquid 标准永续与统一账户权益输入经同代交易所权益校验无误差；成交/账户/有效价格重估、跨日/重连水位与越限自动切 `Reducing`、未知归属差额恢复、动态 `risk set/clear`、减仓限价单 STP、`batchModify` 组合及逐腿失败、`normalTpsl` 原子校验全绿；
   - 资金费单一入账、无行情跨小时/缺证阻断与 Paper 未结算标记全绿；
   - 扣费/扣资金费后账户权益序列、365 天桶年化、逐事件回撤与 `Opt` 排名确定性保持不变。
6. **性能与资源实证红线（`--release` 同机独占配对）**：
   - 对比 `0163b2a` 基线做同机配对重采样（无统计显著退化，冷/热缓存分报），同时报告满仓/多品种/批改/故障压力下的 `p50 / p99 / p99.9 / max`、样本量、Watchdog 调度余量、三平台链接峰值、二进制体积、冷启动时间与常驻 RSS；
   - 优化目标：`VeloRiskGuard` 附加校验 `p99 < 1 µs`；Backtest 同线程 TS 热路径 `p50 < 25 µs / p99 < 80 µs`；Live 独立线程隔离热路径 `p50 < 40 µs / p99 < 120 µs`；100k L2 回测提速 `≥ 4×`；20-trial `velod` 并行寻优较旧逐进程版提速 `≥ 10×`。
7. **代码精简追踪与文档唯一性红线**：
   - 按 `scripts/production_loc.py`（标准 `cargo fmt`）逐 Phase 记录生产 Rust LOC 净变化（阶段优化目标 ≤ 24,000，长期优化目标 ≤ 18,000，安全与一致性门禁优先）；
   - 本规格书与 [doc/design/README.md](README.md) 成为仓库唯一现行引擎框架约束文档，旧规格均明确归档。
