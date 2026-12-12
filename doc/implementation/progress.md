# Velo 开发进度与证据

这是开发接续登记表。当前处于第一产品阶段（单所无头 CLI，M1～M7 与 M9 核心架构均已重构并合入 `main`）。阶段 10 整体验收签收后进入 M8 桌面 VeloUI（11～14）开发，14 签收后进入多交易所插件（15）与 M10 云端执行及商业云（16～17）开发。每次签收在对应行附上实际构建与可复核的证据。任务依赖和入口见[分步开发手册](README.md)。

| 阶段 | 状态 | 实现版本、实际验证摘要或未决条件 |
| --- | --- | --- |
| 01 工程基线 | 已通过（架构已演进） | Rust `1.100.1` + NautilusTrader `0.69.0`（`high-precision`）锁定 workspace 与 IPC 端点互斥已验证。PR #4（`e5a6303`）已退役 `engine-dylib` 改为直接集成，PR #5（`6281fe2`）清理 `-C prefer-dynamic`；历史 Windows DLL 替换记录保留在下方归档 |
| 02 本地命令与 CLI | 已通过 | `velo-command`（CLI IPC v7.0 + `strategy_wire` v1 + `<velo_data_dir>`）与单入口 `velo`（`apps/cli`，零 V8）支持 `paper`/`testnet`/`mainnet`/`replay` 四环境先连后启单例 `velod` 托管（`start`/`stop`/`status`、多窗口并发共享、`velo start` 自动 REPL、UX-1 移除 `--execute` 并落地 DSL `connect`/`disconnect` 热切换）、无头并行 `velo bt run` / `velo bt opt`、完整 DSL、本地别名、`--workdir` 与 `--watch` 全屏监看。见[Phase 1 Track 1 / Track 2 / UX-1 基线总结](#phase-1-track-1--track-2--ux-1-基线总结)与[阶段 02 记录](#02-cli-回复日志) |
| 03 事务存储 | 已通过 | `VeloIntentDatabase`（位于 `crates/velo-engine`，实现 Nautilus `CacheDatabaseAdapter`，内置 `rusqlite 0.44.0` / SQLite `3.55.0` WAL，热路径零写盘、后台 FIFO 64-op 批量写入 + 独立 `PASSIVE` checkpointer + 故障封闭 `IntentPersistenceFence`）；PR #12（T2-1）落地 `v1 -> v2` 声明式校验和迁移、迁移前自动在线备份、独占 `DbFileLock`、在线 `backup_to` / `restore_from_backup`（`owner_epoch` 递增与恢复对账锁存）及 `query status` / `velo status` 数据库健康视图；PR #22（T1-1）扩展 `v2 -> v3`（`smart_order_parents`）自动迁移与恢复期代次门控；实盘库统一收口至 `<velo_data_dir>/state/velo-<env>[.<namespace_hash>].sqlite3`，`step_03` **15/15** 通过 |
| 04 行情与夹具 | 已通过 | Nautilus `DataEngine` + `velo-venues`（`l2Book`/`l2`、4 类市场目录、`HyperliquidDataGates` 新鲜度门控）与 `paper_sim`（`FixtureDataClientFactory` + 3-tick 确定性夹具）已整合验证 |
| 05 纸面交易 | 已通过 | `LiveNode` + `VeloPaperExecClientFactory`（`SimulatedExchange` + `BacktestExecutionClient`）+ `VeloManualDesk` + `RiskAdmissionGate` 同构闭环已由 `phase4_paper_node`、`phase4_e2e_backtest_replay_paper` 与 `step_10` 纸面交易日跨进程验收覆盖 |
| 06 恢复与熔断 | 已通过 | 已落地统一 128-bit `cloid` 派生与重启恢复、`IntentPersistenceFence` / `PersistenceBarrier` 异步栅栏、按腿数计数的提交速率限额、买单签名限价上限、`halt`/`resume` 联动 `opening_gate` + `RiskEngine::TradingState::Reducing`、保守原生 TWAP 因果快照对账 + HIP-3 全清算所覆盖 + `resolve twap`；PR #17（T2-2）落地崩溃可恢复 `nuke --all`、`EmergencyStopParticipant`（先冻结策略/算法再撤单平仓）、保守外部订单保护（`HaltedForManualReview`）、跨重启锁存持久化与恢复后 `owner_epoch` 校验，`step_06` **20/20** 通过 |
| 07 HL 测试网与主网 | 部分验证 | `crates/velo-venues` 插件隔离层 + `vendor/nautilus-hyperliquid/src/velo.rs` 钩子已落地并支持测试网/主网多市场、共享 WS 窗口（可配 `1..=100`）、全单型与扩展操作；回环模拟测试网已由 `step_06`、`t1_1_smart_orders` 与 `step_10` 覆盖，在线脚本 `scripts/acceptance-hyperliquid-testnet.mjs` 已对齐 UX-1 与 SQLite v3；历史实盘闭环见[本轮闭环验收](#07-试验账户闭环验收)，架构重构后的新一轮在线测试网全量复验待 Owner 凭据与测试窗口执行 |
| 08 历史与回测 | 已通过（核心引擎） | 已落地 `crates/replay` 三层流式 Parquet 管线与共享引擎 `crates/velo-engine` Nautilus `BacktestEngine`（`BacktestHost` + `BacktestStepHandlerFactory` + 两阶段帧边界 + `NextFrameCommandBuffer` + 期末防虚构成交）：无头全速多核并行回测由 `velo bt run` / `velo-runner run` 承载（输出 `BacktestSummary` 与 `--json`），统一参数寻优由 `velo bt opt` 承载（PR #18），交互倍速回放由 `velod --environment replay`（`replay_manager.rs`）承载；由 `headless_backtest`、`perf_benchmarks`、`phase4_backtest_engine`、`phase4_e2e_backtest_replay_paper`、`step_08` 与 `step_10` 覆盖；数据集清单版本库与 DuckDB 分析留待后续扩展 |
| 09 策略与算法 | 已通过 | 已落地共享 `crates/velo-ts-runtime`（V8 + Oxc + `nautilus-indicators` + `guard.rs` 64 MiB OOM 软中断与代际 Watchdog + 直接 V8 市场事件构造）、唯一含 V8 的 `apps/velo-runner`、`@velo/strategy-sdk`、`VeloStrategyBridge` 与 `VeloStrategySupervisor`；PR #16（T1-2）落地热调参 `strat set` 原子批更新与回滚、自定义命令 `registerCommand` / `strat commands` / `strat cmd` / 简写与防重入 `handover`（`run_epoch` 推进）；PR #18（T1-3）落地统一参数寻优 `velo bt opt`（网格搜索、`--split` 训练/验证/留出切分、`--metric sharpe`、并行进程池）；PR #22（T1-1）落地 `crates/smart-orders` 与 `SmartOrderManager`（本地 Chase / Swarm / LocalTwap 父子单调度、SQLite v3 持久化与 `EmergencyStopParticipant` 冻结） |
| 10 完整 CLI 签收 | 部分验证 | **离线与回环无头 CLI 验收已全部通过**：包括三二进制跨进程统一验收 `apps/velod/tests/step_10.rs`（**6/6** 场景覆盖 CLI 卫生/三二进制 `Cargo.lock` 隔离/主网默认只读、纸面交易日多 CLI 协同与重启、量化研究 `bt run`/`bt opt` 多参网格与失败退出码传播/回放/策略热控与 `handover`、SQLite `v2 -> v3` 自动迁移备份/重启恢复/只读与 `connect`/`disconnect` 热切换、`nuke --all` 外部单与外部仓位保守保护/崩溃重启锁存持久化与备份恢复对账+`owner_epoch` 门控、以及 IPC 不可用时受管守护进程与 `velo-runner` 子进程树清理）、`step_03`（15/15）、`step_06`（20/20）、UX-1（PR #19）、Windows 无弹窗修复（PR #20）及 Post-PR5 `--release` 性能基线；在线脚本 `scripts/acceptance-hyperliquid-testnet.mjs` 已对齐 UX-1、真实场所 HTTP `orderStatus` 查询与丢回执 `client_order_id`/OID 安全撤单恢复，并由 `scripts/acceptance-hyperliquid-testnet.test.mjs` 离线回环回归通过。**待执行项**：使用已授权测试网账户与窗口执行最终在线 Hyperliquid 测试网全量回归复验 |
| 11 VeloUI 编译器 | 待实施 | 规划中（M8 未启动） |
| 12 桌面工作台 | 待实施 | 规划中（M8 未启动） |
| 13 工作台扩展 | 待实施 | 规划中（M8 未启动） |
| 14 单所 UI 签收 | 待实施 | 规划中（M8 未启动） |
| 15 多所适配 | 待实施 | 规划中（`crates/velo-venues` 插件抽象已就绪，Bybit/Binance 插件待 14 签收后实施） |
| 16 云端执行与交接 | 待实施 | 规划中（M10 未启动）。待验收 Linux 云端 `velod`、TLS 1.3 远程连接与执行权交接。见[阶段 16](16-edge-execution.md) |
| 17 云与商业 | 待实施 | 规划中（M10 未启动） |
| 18 全系统验收 | 待实施 | 规划中 |

使用“待实施、开发中、部分验证、已通过”四种状态。“部分验证”须列出已通过项和未通过或未执行项；“已通过”要求该阶段必交路径有可定位的运行证据。跨平台、场所、设备、部署域分别记，后续回归失败时更新对应行，并注明受影响的下游。

## 架构演进与最新基线记录

### Phase 1 Track 1 / Track 2 / UX-1 基线总结

在完成 `strategy-runtime-v2`（PR #7～#11）后，Phase 1 Track 1（策略、寻优与智能订单）、Track 2（存储迁移、应急熔断与 CLI 统一签收）及 UX-1 全部合入 `main`：

- **PR #11（`fa29f54`，PR 5）**：`--release` 性能压测基准套件 `perf_benchmarks.rs`、直接 V8 null-prototype 市场事件记录与全仓文档同步。
- **PR #12（`9a4b18e`，T2-1）**：SQLite `v1 -> v2` 校验和自动迁移、迁移前在线备份、跨进程 `DbFileLock`、`backup_to` / `restore_from_backup`（`owner_epoch` 递增与 `restored_requires_reconcile` 锁存）、`query status` / `velo status` 数据库健康视图及 `apps/velod/tests/step_03.rs`。
- **PR #13（`c00aeb0`） / PR #14（`8302e36`） / PR #15（`1ceb83d`）**：60s 速率限额窗口规范化、Windows `velod` 实盘超时停机修复、`velo bt` Ctrl-C 退出码修复。
- **PR #16（`3f677cb`，T1-2）**：`strat set` 原子批量热调参与版本并发守卫、`registerCommand` / `strat commands` / `strat cmd` / 直接简写、防重入 `handover`（冻结 -> 挂单核对 -> `run_epoch` 推进 -> 启动目标）及 `apps/velod/tests/t1_2_strategy_controls.rs`。
- **PR #17（`6addc2d`，T2-2）**：崩溃可恢复 `nuke --all`、`EmergencyStopParticipant`、外部订单保守保护（`HaltedForManualReview`）、跨重启锁存持久化及 `apps/velod/tests/step_06.rs`。
- **PR #18（`29c1fae`，T1-3）**：统一无头参数寻优 `velo bt opt`（参数网格、`--split` 训练/验证/留出切分、`--metric sharpe` / `net_pnl` / `calmar`、多进程 `velo-runner` 工作池与确定性排名）。
- **PR #19（`076d17b`，UX-1）**：彻底移除 `velo` / `velod` 的 `--execute` 标志，确立实盘默认只读（`ro`）、DSL `connect` / `disconnect` 运行期热切换、`velo start` 自动 REPL 与防陈旧模式守卫。
- **PR #20（`3734c3a`）**：Windows 后台启动与测试全面启用 `CREATE_NO_WINDOW`，消除终端弹窗闪烁。
- **PR #22（`4faef5b`，T1-1）**：新增 `crates/smart-orders` 与 `SmartOrderManager`（本地 Chase / Swarm / LocalTwap 父子单调度）、SQLite `v2 -> v3`（`smart_order_parents`）自动迁移、恢复期 `owner_epoch` 故障封闭暂停、`nuke --all` 冻结集成与 `disconnect` `active_algos_present` 守卫及 `apps/velod/tests/t1_1_smart_orders.rs`。
- **PR T2-3（`feat/t2-3-step10-acceptance`）**：新增统一跨进程无头 CLI 验收套件 `apps/velod/tests/step_10.rs`（6 个场景，调用同构建真实 `velo` / `velod` / `velo-runner` 二进制，Windows 全程 `CREATE_NO_WINDOW`、Job Object 与受管进程树 RAII 清理守卫）、完善 `velo --help` `Commands:` 分段（`start`/`stop`/`status`/`backtest`/`help` 含 `bt` 别名）、对齐 `scripts/acceptance-hyperliquid-testnet.mjs` 与 `scripts/acceptance-hyperliquid-position.mjs` 至 UX-1 `connect` 热切换 + 三二进制校验 + `<VELO_DATA_DIR>/state/` SQLite v3 布局 + 真实场所 `orderStatus` 与丢回执恢复（附 `scripts/acceptance-hyperliquid-testnet.test.mjs` 离线回环回归），并同步阶段 10 文档。
  - **本轮实测验证结果（Windows x64，同构建 `cargo build --locked --workspace --bins`）**：
    - `cargo test --locked -p velod --test step_10 -- --list`：6 tests
    - `cargo test --locked -p velod --test step_10 -- --test-threads=1`（连续复跑两轮）：**6 passed, 0 failed**（零遗留进程、零残留 `TempDir` 且系统临时目录零泄漏 `velo-strategy-*.ts`）
    - `cargo test --locked -p velod --test step_03 -- --test-threads=1`：**15 passed, 0 failed**
    - `cargo test --locked -p velod --test step_06 -- --test-threads=1`：**20 passed, 0 failed**
    - `node --check scripts/acceptance-hyperliquid-testnet.mjs` / `acceptance-hyperliquid-position.mjs` / `acceptance-hyperliquid-testnet.test.mjs` 与 `node --test scripts/acceptance-hyperliquid-testnet.test.mjs`（**4/4**）均通过；
    - 三二进制隔离核对：`cargo tree -p velo-cli -i v8`、`cargo tree -p velo-cli -i velo-engine`、`cargo tree -p velod -i v8` 均为空（且 `step_10` 进程内校验 `Cargo.lock` 传递依赖图）；
    - **在线测试网说明**：本轮未在无授权凭据与窗口下执行真实外部 Hyperliquid 测试网下单，最终在线回归复验待 Owner 凭据与测试窗口执行，阶段 10 状态保持“部分验证”。

### `strategy-runtime-v2` 策略运行时、回测解耦与单入口托管（PR #7 / #9 / #8 / #10 / PR 5）

完整实施 [strategy-runtime-v2.md](../design/strategy-runtime-v2.md)（Final v2.1）全部 5 个顺序 PR，确立三二进制（零 V8 的 `velo` / `velod` + 全仓唯一含 V8 的 `velo-runner`）+ 两共享库（`crates/velo-engine`、`crates/velo-ts-runtime`）架构：

- **PR 1（PR #7，`1b10bec`）**：抽取共享核心引擎库 `crates/velo-engine`（迁入 `order_planner`、`risk_gate`、`intent_db`、`manual_desk`、`bridge`、`backtest_host`，抽出 `backtest_strategy_core` 与 `strategy_staging`）与共享 TS 运行时 `crates/velo-ts-runtime`（含传输无关 `StrategyHostChannel`），`velod` 保持零 V8。
- **PR 2（PR #9，`5e2381a`）**：落地 `crates/velo-command/src/strategy_wire.rs`（`strategy_wire` v1 混合二进制协议：8B 帧头、4 MiB 帧上限、热路径紧凑小端编码 + 控制路径 `rmp_serde::to_vec_named`、`SyncWire`/`AsyncWire` 缓冲合并 I/O）、`ipc::connect_sync` 与 `Endpoint::from_raw_name`；引入 `apps/velo-runner`（`VELO_RUNNER_MODE=strategy-host`，支持 `VELO_RUNNER`，保留弃用 `VELO_STRATEGY_HOST` 兼容回退）并退役 `crates/ts-strategy-host`；`velod` 为每策略子进程绑定一次性 UDS/NamedPipe + 32B 随机 Token + `Stdio::null()`。
- **PR 4（PR #8，`4afd212`）**：实现单入口 `velo` 先连后启自动托管单例 detached `velod`（`velo start|stop|status`，多窗口最多 32 并发客户端共享、25s `DaemonInfo` 应用层探活、35s 防死锁 `Shutdown`、实盘绝不隐式开启 `--execute`）；收口统一 `<velo_data_dir>`（实盘 Intent DB 落盘 `state/` + 旧 `cwd` 库防丢单报错 + 后台日志 10 MiB `.1` 启动轮转）；`velod --help` 零新增参数。
- **PR 3（PR #10，`ec8ec96`）**：实现 `crates/velo-ts-runtime/src/guard.rs`（RAII 64 MiB Near-Heap-Limit OOM 软中断 + 单线程复用代际 Watchdog 联动 `stop_flag`）、`BacktestStepHandlerFactory` 单次引擎线程 V8 初始化与零 `unsafe` `Rc<RefCell<Cache>>` 查询、无头全速并行 `velo-runner run` 与 `velo backtest run` / `velo bt run` 透传；彻底移除交互式 `Environment::Backtest` 与交互式 `backtest` DSL；将 `velod` 的 `backtest_manager.rs` 精简为 `replay_manager.rs` 并移除本地 `replay` 的 `--execute` 拦截。
- **PR 5（`feat/pr5-benchmarks-doc-sync`）**：新增可复现 `--release` 性能压测与线协议/I/O 预算测试套件 `apps/velo-runner/tests/perf_benchmarks.rs`；按 Final v2.1 §7 风险 #4 在 `crates/velo-ts-runtime` 内局部落地直接 V8 null-prototype 冻结记录（`Object::with_prototype_and_properties`）+ 自有索引数组（`Array::new_with_elements`）与单 Scope 同步调用（保留完整 `JsError` 调用栈与未处理 Promise 拒绝检查，100% 字段/原型/描述符级差分一致，零架构/协议变更）；完成全仓文档同步（`README.md`、`doc/design/*`、`doc/velo_v2_0.md`、`doc/implementation/*`）。
  - **Windows 11 x64 / Ryzen 5 9600X `--release` 实测摘要（10 万帧 20 档 BTC L2，200 笔成交）**：
    - 单进程 `velo-runner run --json`：**`3.721 s`（`26,872.9 frames/s`）**，相对重构前历史参考 `e7faedc`（`14.158 s` / `7,063.2 frames/s`）单进程全链路提速 **`3.80×`**（较 `ec8ec96` 快 `2.09×`，较 `strategy_wire` v1 子进程 `6.547 s` / `15,274.6 frames/s` 快 **`1.76×`** 且全部 12 项 `BacktestSummary` 与回调计数完全一致）；扣除约 `1.6 s` 固定 Parquet Arrow + Nautilus 20 档撮合底噪后策略交付/V8 路径提速 **`> 6×`**（原 §7 单进程目标 `≥ 5×`，Architect 已按单进程 Amdahl 底噪口径显式签收，与多核指标严格分列）；
    - 4 进程完全并行（`4 × velo-runner run`，共 40 万帧）：**`5.222 s`（单进程均 `5.200 s`，聚合 `76,598.8 frames/s`，`2.85×` 并行扩展，较重构前单守护进程聚合吞吐 `10.84×`**）；
    - `strategy_wire` v1 子进程延迟（Named Pipe，20,000 样本，`--release` `assert_eq!` 逐条验证）：`on_quote`（92B/8B）**p50 `14.5 µs` / p95 `17.6 µs` / p99 `43.5 µs`（`65,307 cb/s`）**；`on_book_deltas` 20 档（1,417B/8B）**p50 `30.9 µs` / p95 `43.3 µs` / p99 `69.0 µs`（`30,184 cb/s`）**；
    - 线协议不变量与 I/O 预算：`Quote` 92B、`OrderBookDelta` 69B、`CompletedEmpty` 8B、`172,529 B`（`~168.5 KiB`，含 8B 帧头 `172,537 B`）2,500 档盘口与 `160 KiB` `QueryResult` 大帧无损往返、空日志往返精确 **4 次 I/O ≤ 4**。

### PR #5 高频执行优化与严格保守对账

- 基线：`e5a6303..6281fe2`（2026-12，PR #5 `fracto-1900/hft-perf-opt`，共 24 次提交），在不破坏 PR #4 Nautilus 原生同构架构的前提下，完成热路径延迟优化、批量提交打通与资金安全加固：
  - **异步 SQLite 落盘与故障封闭栅栏**：`VeloIntentDatabase` 升级内置 `rusqlite = "=0.44.0"`（SQLite `3.55.0`，修复 WAL 重置缺陷），将 SQLite 写操作下沉至专用 FIFO 批量写入线程（每批至多 64 操作，`AddOrderList` 原子不拆分，`PRAGMA wal_autocheckpoint = 0`）+ 独立 `PASSIVE` checkpointer 线程；在 `vendor/nautilus-hyperliquid/src/velo.rs` 新增 `IntentPersistenceFence` / `PersistenceBarrier`，使 WAL commit 与 EIP-712 签名重叠执行，对缺失或淘汰 `ClientOrderId` 严格 fail-closed，瞬时错误按精确 `seq` 区间隔离，已验证栅栏锁存不可淘汰证明。
  - **端到端 `SubmitOrderList` 批量提交**：打通 `@velo/strategy-sdk` `ctx.trade.batch({ orders })` → 策略宿主（历史为 `ts-strategy-host`，现为 `velo-runner`）→ `OrderPlanner` → `LiveNode` / `Paper` / `BacktestEngine` / `Replay`，支持最多 50 腿独立订单、每腿独立 `slippage_bps` 上限、`after` 依赖传播（含 IOC 余量 `canceled` 腿判定）与真实逐腿回执统计。
  - **可配置吞吐与按腿数速率限制**：`velod` 新增 `--ws-action-inflight <1..=100>`（`VELO_WS_ACTION_INFLIGHT`，默认 24）、`--max-order-submit-rate`（`VELO_MAX_ORDER_SUBMIT_RATE`，默认 `100/00:00:01`）与 `--max-order-modify-rate`（`VELO_MAX_ORDER_MODIFY_RATE`）；提交速率按实际订单腿数统一计数（含 `close all` 逐仓平仓与 `SubmitOrderList` N 腿）。
  - **严格保守原生 TWAP 对账与 `resolve twap`**：`RiskAdmissionGate` 与 `LiveNodeHost` 建立 `Running` / `CancelRequested` / `TerminalAwaitingPositionSync` + `StartupPositionLag` + `UnknownNativeTwap` 状态机，通过单调 `(target, state_version)` 因果快照与 `query_all_position_snapshots` 全清算所（含全部 HIP-3 dex）仓位覆盖释放预占，严禁启发式认领未知 TWAP，新增 CLI 命令 `resolve twap <seq> <twap-id|none>` 供操作者显式核销；同时引入 `PARAMS_ORDER_LIMIT_PRICE_CAP` 限制买单签名限价不超过风控批准预算。
  - **历史回测/回放边界修复**：保留并结算 `on_start` 指令（含 0 帧运行）、缓存暂停期间回执、释放末帧未提交指令的风险预占并明确返回失败、清理过时的 `.cargo/config.toml` `-C prefer-dynamic`。
  - 关键测试套件：`crates/velo-venues/tests/hyperliquid_phase1.rs`、`apps/velod/tests/phase2_live_node.rs`、`apps/velod/tests/phase3_controller_bridge.rs`、`apps/velod/tests/phase4_backtest_engine.rs`、`apps/velod/tests/phase4_paper_node.rs`、`apps/velod/tests/phase4_e2e_backtest_replay_paper.rs`、`crates/replay/tests/step_08.rs`、`apps/velod/tests/step_01.rs`、`apps/velod/tests/step_02.rs`。

### PR #4 Nautilus 原生架构重构

- 基线：`e5a6303`（2026-12，PR #4 `fracto-1900/nautilus-arch-refactor`）：
  - **退役旧组件**：移除 `crates/engine-dylib`、`SimVenue`、`OfflineKernel`、`apps/velod/src/journal*`、`strategy/market_transport.rs`、`live/strategy_execution.rs` 及早期 Windows DLL 替换脚本 `scripts/verify-step-01-engine.ps1`。
  - **新增多交易所插件层 `crates/velo-venues`**：以 `VenueRegistry`、`VenuePlugin`、`VenueExtension`、`CredentialsStore` 隔离 Hyperliquid 适配器，核心运行层实现零直接交易所耦合；将全部 Velo 生产钩子收敛至 `vendor/nautilus-hyperliquid/src/velo.rs`。
  - **统一执行与策略同构**：落地单线程 `LocalSet` 托管 `LiveNodeHost`、`VeloPaperExecClientFactory`（`add_simulated_exec_client`）、独立 OS 线程 `BacktestHost` + `BacktestJobManager`、三层流式 `crates/replay`（`reader`/`decode`/`batch`）、永久 `VeloManualDesk`、同构 `VeloStrategyBridge`（`Controller` 动态热插拔 + `BacktestEngine` 两阶段帧边界与 `NextFrameCommandBuffer`）、`OrderPlanner`、`RiskAdmissionGate` 与极简 `VeloIntentDatabase`。

## 历史接续与验收归档

> 以下为架构重构前（阶段 01～07）保留的原始实测与验收记录，其中的 `engine-dylib`、`velo-types`、`-receipts` 与 `verify-step-01-engine.ps1` 反映当时对应提交的真实历史状态。

### Hyperliquid 主网接入

- 2026-12-06。Windows x64 锁定离线构建及 158 项工作区测试通过。主网和测试网分别使用独立的 IPC 端点、凭据和 SQLite 日志。回环场所验证了成交账户的主网签名域、风控拦截、回执丢失、重启恢复、撤单和只减仓。
- 使用主网公开模式启动真实 `velod` 和 CLI，查询到 725 个品种，验证 BTC WebSocket 报价及 ETH HTTP 报价。公开模式的开仓请求返回 `mainnet_execution_required`。脱敏记录见 `target/hl-mainnet-public-tcYdSt/acceptance.json`。[主网启动说明](../../README.md#hyperliquid-主网)
- 未选品种的 CLI 可查询账户余额、仓位、挂单、委托历史、成交和指定订单。两套网络的回环测试核对了跨品种查询与选品过滤，主网 CLI 的提示符和回执使用中性标签。Windows x64 锁定构建和 164 项工作区测试通过。
- 普通账户查询与当前选品解耦。需要缩小范围时使用 `for <symbol>`。主网和测试网回环测试均核对了 BTC 会话查询 ETH 委托，以及显式品种过滤的结果。Windows x64 锁定构建和 165 项工作区测试通过。
- 账户查询范围改为跟随会话。未选品种时查询账户，选中品种后查询该品种，`for <symbol>` 为单次查询指定品种。主网和测试网回环测试验证了账户范围、会话范围及显式覆盖，165 项工作区测试通过。

### 06 开仓限额与暂停

- 2026-12-06。Windows x64 锁定离线构建和 148 项工作区测试通过。模拟场所验收覆盖仓位与挂单计入限额、两个 IPC 客户端同时开仓只发送一笔、丢回执后预占跨重启保留。`halt` 状态在强制结束后恢复，暂停期间仍可查询、撤单和减仓。复跑入口见[风控切片](06-recovery-halt.md#测试网风控切片)。
- 代码整理后锁定离线构建与 149 项工作区测试通过。待核对开仓委托按品种轮转，长期查不到的 CLOID 仍保留预占，同时给后续委托留出查询名额。
- 官方测试网 `--case risk` 验证了单笔限额、品种限额和暂停三种拒绝，三笔被拒请求均未新增本地委托意图或交易所订单。重启时读回暂停状态与限额，暂停期间查询并撤销 `66622558771`，`resume` 后挂出并撤销 `66622590418`。公开接口复核两笔均为 `canceled`，BTC 仓位、挂单及活动 TWAP 均为零。证据见 `target/hl-acceptance-VixeL3/acceptance.json`。
- 补验暂停期间实际减仓。IOC 委托 `66622825583` 成交 `0.00030 BTC`，核对归属并暂停开仓后，`close` 委托 `66622827985` 以 `reduceOnly: true` 成交相同数量。公开接口复核本轮两笔挂单已撤销、两笔成交已终结，BTC 仓位、挂单和活动 TWAP 均为零。证据见 `target/hl-acceptance-snqL8n/acceptance.json`。

### 07 试验账户闭环验收

- 2026-12-06。Windows x64 锁定构建和 140 项 Cargo 工作区测试通过。子进程验收覆盖模拟场所受理后丢回执、CLI 报告一笔未确认、强制终止，再重启按原 CLOID 查回同一笔成交。模拟场所写请求总数为一。
- Hyperliquid 官方测试网中，订单 `66618119380` 重启后仍以原 ID 查到并撤销。原生 TWAP `21191` 成功创建，撤销后为 `terminated`，成交为零。随单主单 `66618151743` 成交 `0.00027 BTC`，止盈单 `66618151744` 成交，止损单 `66618151745` 返回 `siblingFilledCanceled`。
- 通过官方测试网只读接口复核上述五条终态。最终 BTC 仓位、挂单及活动 TWAP 均为零。验收和核对记录位于 `target/hl-acceptance-Bz3BIo/`。复跑入口见[测试网验收](07-hyperliquid-testnet.md#两条验收路径)。

### 07 多市场目录和 CLI 选品

- 2026-12-06。官方测试网通过 `--case market` 挂出并撤销 ETH 永续 `66622636055` 和 HYPE/USDC 现货 `66622668873`。公开接口按 OID 和 CLOID 分别复核，均返回 `canceled`。ETH 最终仓位、挂单及活动 TWAP 为零，HYPE 和 USDC 现货余额与验收前一致且无挂单。证据见 `target/hl-acceptance-Exunjc/acceptance.json` 和 `target/hl-acceptance-0f0udL/acceptance.json`。
- 2026-12-06。接入 Hyperliquid 测试网市场目录，涵盖交易所公布的标准永续、HIP-3 永续、现货和结果市场。CLI 支持 `use <symbol>`、`query instrument`、`query instruments [page]` 和 `--instrument`。选择按窗口隔离，委托及撤单使用所选市场对应的原生资产 ID。本地 IPC 升级至 v4。
- 锁定依赖的离线构建和 112 项工作区测试通过。模拟 WebSocket 验证了四类市场的签名下单及撤单路由，进程测试验证了两个 CLI 的选品隔离和失败后保留原品种。
- 本次在线验收中，官方测试网公开市场数据接口返回 HTTP 403，市场数量和真实交易待在线确认。记录见 `target/testnet-markets/acceptance.json`。

### 07 仓位和账户操作

- 2026-12-06。CLI 增加百分比平仓、BTC 杠杆、全仓／逐仓切换、逐仓保证金增减，以及按时间查成交和资金费。仓位表显示标记价、未实现盈亏、强平价、保证金方式、杠杆和已用保证金。锁定依赖的离线构建和 103 项工作区测试通过。
- Hyperliquid 测试网回读确认了保证金方式和杠杆变更。逐仓测试仓显示标记价、未实现盈亏和强平价，随后实际增加 3 USDC 保证金、减少 1 USDC，并通过 `close 25%` 成交 0.00027 BTC。验收结束时 BTC 仓位和挂单均为零，杠杆和保证金方式恢复原值。
- 测试网按时间分别读到 50 条成交和 2 条资金费记录。脱敏证据见 `target/testnet-account-panel/acceptance.json` 和 `target/testnet-account-panel/signed-acceptance.json`。

### 07 永续订单面板

- 2026-12-06。CLI 增加 GTC／IOC／ALO 限价、显式市价滑点、独立止盈市价和限价、止损限价、剩余数量改单与 `query history`。锁定依赖的离线构建和 94 项工作区测试通过。本地 WebSocket 回归核对了签名请求、滑点价格边界和部分成交 IOC 的终态。
- 官方测试网 `query history` 读取到 50 条 BTC 永续委托。配置账户已有 BTC 仓位，本次验收仅查询，新增单型、数量改单和保护触发仍待在线确认。记录见 `target/testnet-order-panel/acceptance.json`。

### 07 Gain 和 Loss 百分比

- 市价、限价开仓及 `protect` 支持按 BTC 配置杠杆把 `sl` 和 `tp` 的百分比换算为触发价。市价取盘口中间价，限价取委托价，已有仓位取开仓均价。回执显示交易所价位精度下的触发价。
- 官方测试网用 `40511` 的限价买入单验证 20 倍杠杆配置。输入 `tp 10% sl 5%`，止盈触发价为 `40713`，止损触发价为 `40409`，两腿等待开仓成交。测试单撤销后 BTC 仓位和挂单均为零。脱敏记录见 `target/testnet-sl-tp-percent/acceptance.json`。
- 锁定依赖的离线构建和 74 项工作区测试通过。

### 07 随单止盈止损

- 市价和限价开仓支持独立或同时指定 `sl`、`tp`。市价单以实际确认成交数量提交仓位保护。限价单使用原生随单保护分组，CLI 分别显示开仓及各保护单的回执。
- 官方测试网查询到限价主单处于挂单状态，两条保护单等待成交。单独指定 `tp` 后也得到等待成交的回执。两笔测试主单均在成交前撤销。市价实际成交 `0.00039 BTC`，两条只减仓保护单的数量均为 `0.00039 BTC`，按 CLOID 查实后撤单并平仓。验收结束时 BTC 挂单和仓位均为零。脱敏证据见 `target/testnet-attached/acceptance.json`。
- 锁定依赖的离线构建和 69 项工作区测试通过，本地回归覆盖市价单部分成交按实际成交量设置保护。

### 07 批量撤单、改单与仓位保护

- 2026-12-05。官方测试网从零 BTC 仓位和零挂单开始，以两笔各 `0.00040 BTC` 的限价单验证重启后按原单号对账。将其中一笔改到 `40943`，按新 CLOID 查到同量挂单，原单为已撤。批撤确认两笔，随后空列表返回零笔。
- 测试网实际成交 `0.00065 BTC`，挂出止损 `40678` 和止盈 `45013` 两条只减仓触发单，并按各自 CLOID 核对。随后批撤两条保护单，先平 `0.00032 BTC`，再平剩余 `0.00033 BTC`。验收结束时 BTC 持仓及活动委托均为零。两条保护单在触发前撤销，在线记录覆盖挂出和查询。
- 锁定依赖的离线构建和 61 项工作区测试通过。脱敏验收记录位于 `target/testnet-advanced/acceptance.json`。

### 07 测试网启动、订单恢复与平仓

- 2026-12-05。签名账户校验与标准永续元数据并行加载，BTC 合约规格供执行和行情共用。账户校验、元数据、WebSocket 握手和行情订阅分别报告启动错误。订单和成交由 CLI 主动查询。
- 下单意图在派发前写入按账户隔离的本地 SQLite 日志。启动、重连和撤单后通过 HTTP 按原 CLOID 对账未确认订单，并补查近期成交。`close` 查询当前仓位，支持全部或指定 BTC 数量的平仓。对账、成交去重及平仓参数的测试使用本地数据和模拟回报。
- Windows x64 独立目录下的锁定离线构建和 47 项工作区测试通过。模拟 WebSocket 验证下单和撤单的首条业务消息为签名请求。

### 07 单笔撤单与成交查询

- 2026-12-05。测试网 BTC 永续支持按交易所订单号或 CLOID 提交单笔撤单，并通过 `query fills` 查询最近最多 50 条成交。Windows x64 匹配锁文件的离线构建及 38 项工作区测试通过。本地 WebSocket 测试涵盖两种订单编号、确认、拒绝和不确定回执，CLI 进程测试涵盖撤单确认、成交金额、手续费和空结果。
- 官方测试网联调返回 50 条 BTC 永续成交。以 `38498` 挂买入限价单 `0.00039 BTC` 得到订单 `66571129097`，挂单列表可查且成交量为 `0.00000 BTC`。撤单回执为 `CANCELED`，按原单号查到 `canceled` 终态，挂单列表已移除此单，BTC 仓位与验收前一致。

### 07 Hyperliquid 测试网基础委托与查询

- 2026-12-05。`velod --environment testnet --execute` 使用测试网 API 钱包，通过 NautilusTrader WebSocket 提交市价 IOC、限价 GTC 和显式数量的止损市价单。挂单、仓位、余额和单笔订单通过同一适配器查询。CLI 显示场所回执或查询数据，结果不确定时返回可用于核对的 CLOID。
- Windows x64 格式检查、离线构建和 30 项锁定工作区测试通过。本地 WebSocket 测试覆盖签名提交、成交与挂单回执、拒单及回执超时。CLI 进程测试覆盖订单状态和编号显示。在线签名委托与成交回报待有授权的测试网账户验证。

### 07 Hyperliquid 测试网公开行情

- 2026-12-05。`engine-dylib` 使用 NautilusTrader 0.69.0 Hyperliquid 适配器加载公开 BTC 永续合约规格，并订阅官方测试网 WebSocket 的买一卖一。`velod --environment testnet` 可通过 `query quote` 查询报价，用买入卖一价、卖出买一价估算简单市价单。`--offline` 可在同一环境使用离线模拟。
- Windows x64 格式检查、离线锁定构建和 25 项工作区测试通过。实进程联调收到 `market_data_ready`，完成 `query quote`、`buy 500$` 和 `sell 0.01`，核对引用价分别为卖一 `44090.0` 和买一 `44089.0`，并验证正常停机。
- CLI 直接显示 `query quote` 回复的品种、买一卖一价格与数量、行情时间戳。实测测试网行情与 CLI 显示字段一致，新增 IPC 回归测试后工作区共 26 项测试通过。

### 02 CLI 回复日志

- 2026-12-05。CLI 收到成功回复后立即输出一行带状态和命令的确认，失败时向标准错误输出诊断。Windows x64 格式检查、离线锁定构建和 22 项工作区测试通过，涵盖单条命令和同一 CLI 会话中的成功、错误、继续输入。

### 02 命令帮助与文档示例

- 2026-12-05。交互 CLI 支持 `help` 和 `help <command>`，服务未启动时也可查询。帮助包含全部内置 DSL 动作、`buy` / `sell` 简写和会话命令。
- Windows x64 格式检查、离线锁定构建及工作区测试通过，共 22 项。测试覆盖设计 3.1 的原样示例、设计 4.3 的按钮与热键、各类订单的买卖方向，以及 `help` 和 `help chase` 的实进程输出。

### 02 命令模拟与 IPC 端点

- 2026-12-05。CLI 和服务移除 `--data-dir`，按当前用户与 `--environment` 找到 IPC 端点。服务仍在启动时初始化真实离线 `NautilusKernel`，由系统端点拒绝同一环境的第二个实例。`paper` 与 `testnet` 可以并行启动。Windows 使用命名管道。Unix 使用私有运行时 socket，尚待实机验证。
- 协议版本 `3.0`。所有合法 DSL 动作输出 `command_result`、`simulated: true` 及类型化 `result.command`。固定 BTC 永续的直接数值限价保留 `result.limit` 换算。实测 `limit buy 500$ at 50000` 得到 `0.010 BTC` 和 `500.00000000 USDC`。`$click` 保留为符号依赖。当前模拟阶段无需行情和账户数据。
- `cargo fmt --all -- --check`、`cargo build --locked --offline -p velo-cli -p velod`、`cargo test --locked --offline --workspace` 均通过，18 项测试包括 4 项阶段 01 及 4 项阶段 02 实进程测试。真实 CLI 覆盖 12 类 DSL、失败后继续和异常帧恢复。固定点金额跨进程精度与 Windows `verify-step-01-engine.ps1 -Offline` 回归通过，原 `velod.exe` 的哈希在换库前后一致。证据位于 `target/step-01-verified/acceptance-step-02-simulation/`。

### 02 CLI 交互输入

- 2026-12-05，`cargo run --locked -p velo-cli` 默认进入 `velo>`，逐行发送命令，`exit` 或输入结束时退出。命令失败后可继续输入，结果由服务终端输出。带命令的启动方式仍用于脚本和单次调用。
- Windows 原生终端实测同一个 CLI 进程依次处理买入求值、语法错误和卖出求值，每次都回到提示符，输入 `exit` 后以 `0` 退出。`cargo fmt --all -- --check`、锁定依赖构建及 `cargo test --locked --offline --workspace` 通过，共 18 项。其中阶段 02 的实进程测试增加到 3 项。终端实测记录位于 `target/step-01-verified/acceptance-step-02-interactive.json`。

### 02 直接发送命令

- 2026-12-05，按使用路径收窄阶段 02。`velo` 发送一条命令并等待结果，`velod` 直接输出 `command_result` 或 `command_error`。两端默认使用 `paper` 和 Windows `%LOCALAPPDATA%\Velo\data`。账户写入及其授权流程留到纸面执行接入时实现。
- 继续使用当前 OS 用户限定的 IPC，轻量请求包含 DSL 文本，协议版本为 `2.0`。离线限价计算使用 NautilusTrader 的价格、数量、金额和品种规则。Windows 实测默认路径下 `limit buy 500$ at 50000` 输出 `0.010 BTC` 和 `500.00000000 USDC`。显式选择 `testnet` 后由对应服务输出卖单结果。语法不完整时，服务报告字节位置，CLI 以 `1` 退出。
- `cargo build --locked --offline -p velo-cli -p velod`、`cargo fmt --all -- --check` 和 `cargo test --locked --offline --workspace` 通过，共 17 项，其中阶段 02 有 2 项实进程测试。断开的连接、异常长度、未知帧版本和错误消息结构均未影响后续命令。阶段 01 的 Windows 引擎替换、缺库及无效库回归通过。证据位于 `target/step-01-verified/acceptance-step-02-simple/`，运行方式见[本地运行](../../README.md#本地运行)。

### 02 初版 · 本地 IPC 与会话

- 2026-12-05，Windows `x86_64-pc-windows-msvc`。`crates/velo-command` 定义 DSL、协议和当前用户本地传输。Windows 命名管道使用当前用户 ACL，JSON 帧头为小端 `u32` 长度及 `u16` 主、次版本，当前协商 `1.0`，消息上限 65,536 字节。选择数据目录和环境后，CLI 先验证服务身份，再从 Windows Credential Manager 读取配对凭据。
- `cargo build --locked --offline -p velo-cli -p velod`、`cargo fmt --all -- --check`、`cargo test --locked --offline -p velo-command` 和 `cargo test --locked --offline --workspace` 通过。全工作区 24 项通过，其中 `step_02` 有 4 项实进程测试，`step_01` 有 5 项回归。配对测试在正常 Windows 登录会话中执行，后台沙箱的 Credential Manager 返回 `1312`，因此使用实际用户会话复验并清理了临时凭据。
- 两个交互终端完成发现、配对、预演和人工确认。`limit buy 500$ at 50000` 得到 `0.010 BTC`，夹具费用估为 `0.25000000 USDC`。预演不派发委托。模拟提交用原请求 ID 查回回执，再按原客户单号模拟撤单。两笔回执均标记为测试，账户游标推进至修订 `2`。随后撤权并停机。
- 回归覆盖无 TTY 提交、无权限客户端、改账户、改价、执行代次错误、确认过期、重复提交、连接中断、失效游标、异服务凭据和坏帧。管道提交返回 `confirmation_required` 与退出码 `3`。撤销一个订阅后，另一个会话继续读取。原 `velod.exe` 的替换前后哈希一致，阶段 01 的缺库和无效库诊断复验通过。
- 初版的配对及模拟回执存于服务进程内，同一进程可断线重连，服务重启后重新配对。脱敏证据保存在 `target/step-01-verified/acceptance-step-02/report.json`。

### 01 移除共用类型包

- 2026-12-05，工作树版本 `0.1.0`。删除 `crates/velo-types`，工作区包含 `velo-cli`、`velod` 和 `engine-dylib`。`velod` 的配置负责环境校验和目录隔离，CLI 用 Clap 解析相同的启动选项。账户作用域、请求标识和运行时上下文由使用它们的协议及运行模块提供，交易模型继续沿用 NautilusTrader。
- `cargo build --locked --offline -p velo-cli` 和 `cargo build --locked --offline -p engine-dylib -p velod` 通过。CLI 的版本、帮助和带空格的目录参数可独立运行。`cargo fmt --all -- --check` 和 `cargo test --locked --offline --workspace` 通过，工作区共运行 6 项测试，其中 5 项为阶段 01 集成测试。
- Windows x64 的 `verify-step-01-engine.ps1 -Offline` 再次通过。同一 `velod.exe` 在替换前后初始化离线内核并正常退出，替换后上报 `step-01-replacement-82c62df7`。缺库返回 `0xC0000135`，无效库返回 `0xC000012F`。当前锁文件 SHA-256 为 `E18FB27ED3CD00C88C300483FA70CA5D69928180088DD310C7C777B521E8096A`，替换前后 `velod.exe` SHA-256 均为 `CD76338D2254992CB256D508C6E797B2FC7F421F2F9DAC41D9780A6C04438438`。完整报告和导入表位于 `target/step-01-verified/acceptance-without-types/`。

### 01 沿用 NautilusTrader 交易模型

- 2026-12-05，工作树版本 `0.1.0`。`velo-types` 提供 Velo 环境、账户作用域、请求标识、执行代次、账户修订和可注入运行上下文。交易标识及数值直接使用 NautilusTrader `0.69.0`。系统 ID 和 UTC 时间采用上游 `UUID4` 与 `UnixNanos`。精度、范围、步长校验与名义金额计算由上游模型和品种方法处理。
- `cargo generate-lockfile --offline` 更新依赖锁。`cargo build --locked --offline -p engine-dylib -p velod`、`cargo fmt --all -- --check`、`cargo test --locked --offline -p velod --test step_01` 和 `cargo test --locked --offline --workspace` 通过，分别运行 5 项阶段测试和 9 项工作区测试。CLI 可单独构建和启动，PE 导入表中无引擎 DLL。
- `0.010 BTC × 50000 USDC/BTC` 由上游合约计算为 `500 USDC`。`0.9007199254740993 USDC` 和 `-0.02 USDC` 通过上游 JSON 字符串跨进程无损往返。把 `9007199254740993` 作为整单位金额、提交负数量、给限价附加币种和提交不符合品种步长的值均被上游拒绝。
- Windows x64 再次通过 `verify-step-01-engine.ps1 -Offline`。原 `velod.exe` 的 SHA-256 一致，替换后报告 `step-01-replacement-4dbedfb4`，两次均初始化真实离线内核并正常退出。缺库和无效库分别返回 `0xC0000135` 和 `0xC000012F`。证据位于 `target/step-01-verified/acceptance-nautilus/`，包括报告、PE 导入表和服务输出。macOS 的构建与替换仍待实机验证。

| Windows 复验产物 | SHA-256 |
| --- | --- |
| `Cargo.lock` | `4A9874DAC19868C461DD18839CBEB380CAEE071350D2EB0C5885B85993F8EBE5` |
| `velod.exe`（替换前后） | `09CDDF06695ABF659A6A8C7F570ED52CE7A3C527254503818B102FFD53C1E03D` |
| 原 `engine_dylib.dll` | `29F75FC64927C3E22E95BEF6A5548954A7318F68593C410C531B8430387642FC` |
| 替换 `engine_dylib.dll` | `16FB07986389508422CC38CE9744FA2D6AF9A24C30B6329E834879A09CA28D78` |
| `std-1f187c4060916d30.dll` | `11116B956DA1DDE7773C7CF581A82936D5DD406EDFEF1C70AE600A4C05F21A64` |

### 01 初版 · 2026-12-05

- 初始工作树版本 `0.1.0`。入口为 `apps/cli`、`apps/velod`、`crates/engine-dylib`（已于 PR #4 退役）、`crates/velo-types`（已移除）和历史 Windows 替换验收脚本 `scripts/verify-step-01-engine.ps1`（已于 PR #4 移除）。`apps/velod/tests/step_01.rs` 可复验进程生命周期和跨进程序列化。
- Windows 构建号 `26300`，目标 `x86_64-pc-windows-msvc`，SDK `10.0.26100.0`，MSVC 链接器 `14.44.35221.0`。`rustc -Vv` 报告 Rust `1.100.1`，提交 `20ddd01716a87c0fcf06ae4752d85a4abc15bcdf`，提交日期 `2026-11-25`，LLVM `23.1.5`。NautilusTrader `0.69.0` 对应 `09d9233f940a52eeba235063367dc3338cd15313`，启用 `high-precision`。
- `dev` 配置为 `opt-level = 2`、`debug = "line-tables-only"`、`incremental = false`。首次未优化链接触及 Windows PE 导出限制，实测优化后的 DLL 有 10,860 个导出项。构建统一使用 `-C prefer-dynamic`，PE 导入表确认 `velod.exe` 加载 `engine_dylib.dll` 和 `std-1f187c4060916d30.dll`，同时使用本机 MSVC 和 Windows 运行时。
- 首次 `cargo generate-lockfile --offline` 成功。`cargo metadata --locked --no-deps --format-version 1` 与 `cargo fmt --all -- --check` 通过。在全新 `target/step-01-verified` 中运行 `cargo build --locked -p engine-dylib -p velod -p velo-cli` 成功。另在单独的干净目标目录运行 `cargo build --locked -p velo-cli`，确认 CLI 可独立构建，导入表无引擎 DLL。`velo --version`、`velo --help`、含空格的数据根参数和 `velod --help` 均已实测。
- `cargo test --locked -p velod --test step_01` 通过 4 项，`cargo test --locked --workspace` 通过 10 项。真实服务在带空格的路径报告 `process_ready`，同环境第二实例报告 `data_dir_in_use`。`paper` 和 `testnet` 可在同一根目录并行启动。关闭监督管道后正常退出，再用原目录启动成功。未知环境、缺少数据目录参数、路径被文件占用、锁文件不可写均在就绪前退出。Windows 额外实测 `testnet` 目录联接指向 `paper` 时返回 `data_dir_isolation`。
- `0.010 BTC × 50000 USDC/BTC` 跨两个进程仍为 `500 USDC`。`9007199254740993` 与 `-0.02` 以字符串整数系数无损往返。回归测试覆盖超出 `i128` 的数值、负委托数量、不同币种限价、舍入和可独立推进的时钟。
- `verify-step-01-engine.ps1 -Offline` 通过。脚本在独立目标目录重建引擎，换库后同一个 `velod.exe` 将引擎标识从 `nautilus-0.69.0+09d9233f` 更新为 `step-01-replacement-bf4563fd`，两次均报告高精度内核已初始化，正常停机并以 `0` 退出。缺库返回 `0xC0000135`，无效库返回 `0xC000012F`，均无服务就绪输出。本机证据保存在 `target/step-01-verified/acceptance/`，包含 `report.json`、PE 导入表、工具链和服务输出。该目录不纳入版本控制，可重新运行脚本生成证据。
- macOS 的产物、动态依赖与替换尚待在对应目标上复验。当前验收范围为 Windows x64。

| Windows 验收产物 | SHA-256 |
| --- | --- |
| `Cargo.lock` | `EE3E4AA24B5C89E2C7A79609FFB14483ACA32CB2C661A8B6DC1C123BAD90A0CD` |
| `velod.exe`（替换前后） | `7C150F28ADBFDA5B1AA41BD108992F78548AF8DAA0ECE01DF21726A52BEA47FE` |
| 原 `engine_dylib.dll` | `76D8C3D8ADD7CBC9B4AAFE06ECE91932ACA461912BBDE61AF3EF3F1ACFD1F60B` |
| 替换 `engine_dylib.dll` | `CB2A078F6600EA2AF6193329731585FB5AB60597A976CC14A56F3ECC870ABE89` |
| `std-1f187c4060916d30.dll` | `11116B956DA1DDE7773C7CF581A82936D5DD406EDFEF1C70AE600A4C05F21A64` |
