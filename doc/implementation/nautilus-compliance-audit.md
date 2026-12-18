# Nautilus-Native 合规复核与回归记录

## 当前桥接接口

[TsExecutionDriver](../../crates/velo-engine-core/src/execution.rs) 只定义 `step`，由 [AsyncHost](../../apps/velod/src/strategies/async_host.rs) 和 [SyncDirectDriver](../../crates/velo-backtest/src/in_process_ts.rs) 实现。[VeloStrategyBridge::step](../../crates/velo-engine-core/src/bridge/step.rs) 逐项比对输入与返回结果的运行 ID、代次、序号、时间戳、参数版本和可见状态版本，拒绝标识不符的结果。

`StrategyEventSink` 负责原生行情与执行通知，内部 `OrderSchedule` 负责订单调度。实盘与在线 Paper 通过 [MailboxDriver](../../crates/velo-engine-core/src/execution/mailbox.rs) 投递事件，宿主可按需启用 [StrategyOrderAcks](../../crates/velo-engine-core/src/execution/mailbox/acks.rs)。回测与寻优由[回测宿主](../../crates/velo-engine-core/src/backtest_host.rs) 控制各自的 [ReplayDriver](../../crates/velo-engine-core/src/execution/replay.rs) 会话。以下检查点保留当时的验证范围。

## 2026-12-17 后续整改

本节以 `aad46a2` 为基线。下方的旧检查点及其 JSON 保留当时的结果。以下证据限 Windows 本机，使用隔离 IPC、Paper、历史数据和回环 HTTP / WebSocket。模拟交易所的回报不能证明真实交易所的撮合、网络时延或故障恢复行为。

### P0 紧急控制和市场查询

- [紧急冻结](../../apps/velod/src/strategies/registry.rs)覆盖准备启动和运行中的实例。账户熔断时先撤销代次、设置中断标志并唤醒任务，再进行账户撤单。无需等待 `on_stop` 或线程退出。普通 `stop` 仍执行清理回调。账户撤单确认和残仓复核沿用原有流程。
- [策略线程的市场数据](../../crates/velo-ts-runtime/src/runtime/market.rs)由启动快照和已接收的事件更新。报价、绑定合约和盘口查询不等待主线程。行情换代后丢弃旧数据，回调跨代不能开仓。盘口增量断序后，直到收到有效快照才恢复深度，期间新报价只能提供一档买卖价。
- [账户查询](../../apps/velod/src/strategies/execution.rs)在本节点读取，版本已推进时明确拒绝。策略成交历史受本节点缓存覆盖范围、10 毫秒以内的扫描时间、16,384 条订单与事件、512 条结果限制，超限整次报错。资金费支付历史和杠杆缺少本地快照时返回 `unsupported_query`。手动 CLI 保留交易所查询能力。

### P1 状态、隔离与回测

- 账户和订单事件与风控估值、控制参数、预占变动推进同一可见版本。线程查询携带剩余期限，返回前复查版本。单次回测调度中的执行回报、行情和定时器按回调分别处理，动作额度及依赖校验都在下一回调前结算。
- [账户恢复](../../apps/velod/src/live_host/reconciliation.rs)在首次网络读取前记录执行版本、私有流版本和采集起点。判断私有回报是否更新时，使用采集起点和账户快照时间中较早的一个，防止采集期间收到的回报被覆盖。单独运行本次提交时，发现更新的回报将阻断本次恢复并重试。集成环境另有对账改动，允许保留经核对与快照一致的新回报。
- [资金费差分](../../apps/velod/tests/phase4/settlement_parity.rs)检查 Paper、回环 Live 以及 Form A 和 Form B 回测中的挂单、改价、撤销与两次 IOC 成交。BTC 数量为每笔 0.01，买价 50,001、卖价 50,000。初始权益 100,000，手续费 0.500005，资金费 −0.51，平仓权益 99,998.979995 USDC。Live 账户变更由模拟交易所通过私有 WebSocket 上报。
- [故障隔离](../../apps/velod/src/strategies/tests/emergency.rs)覆盖启动时冻结、死循环、V8 软堆上限、同节点健康策略、每轮 256 帧内存 WebSocket 行情、手动订单和账户级撤单。队列满和停滞到期另有代次作废测试。
- [回测服务预算](../../crates/velo-backtest/src/budget.rs)对同一进程的单次回测、寻优、解码、窗口缓存和导出统一计费。训练及验证结束后先释放并行引擎，再给留出集解码和入围策略分配资源。缓存淘汰后仍在使用的窗口继续计费。目录、哈希和批内解码支持协作取消。启动时的内存估算不能限制第三方库在单批内的实际 RSS 峰值。

### P2 统一驱动与事件合并

两个驱动使用 `TsExecutionDriver` 的策略步骤接口和同一种 [StrategyStepEnvelope](../../crates/velo-command/src/strategy_step.rs)。每步携带会话、代次、序号、时间、参数版本和状态版本。历史回放直接执行，实时与 Paper 由独立线程执行。已删除孤立的旧编解码实现和重复的单事件请求分支。

[实时队列](../../crates/velo-engine-core/src/execution/mailbox.rs)默认严格保序。仅显式启用 `conflate_quotes` 才允许合并同品种、同连接代次、同状态版本的相邻报价及配对快照。定时器、执行回报、改参和 L2 增量均形成边界。合并保留最早入队时刻，先将相邻序号和时间写入非阻塞审计队列，无法入队就保留原事件。投递失败和合并分别计数。审计入队不等同于持久化成功。

### 验证范围

最终集成测试包含同时开发的 TWAP 功能。Windows 上执行 `cargo test --locked --offline --workspace --no-fail-fast --jobs 5`，367 项通过、0 项失败、7 项按配置忽略。忽略项为 5 个性能基准、1 个供父测试调用的 Windows 子进程入口和 1 个宏生成的文档用例。测试设置 `RUST_TEST_THREADS=1`，故障和多客户端用例在各自进程内并发运行。严格 Clippy、格式检查、8 组依赖检查、39 项依赖规则自测和 27 项 Node 测试通过。

慢速导出夹具在等候首个分块时补发协议心跳，并用新连接发起独立的关机请求。账户恢复夹具在采集期间插入私有回报，分别核对相同余额、变动保证金和不同权益三种情况。相关的 `a2a_strategy_typed_equivalence` 目标 12 项均在最终集成测试中通过。

按 [production_loc.py](../../scripts/production_loc.py) 的过滤口径，`aad46a2` 为 41,668 行，本次架构整改提交为 42,593 行，净增 925 行。新增门禁、查询本地化、资源预算和中断检查的代码量超过本轮清理量。最终集成时的工作区为 43,845 行，包含同期修改和未跟踪的生产源文件。可用 `python scripts/production_loc.py HEAD --worktree` 复算。

24,000 行的阶段优化目标仍未达到。三平台构建、真实交易所压力测试、所有多品种组合的逐事件回放和同机配对性能基准仍需单独取证。

## 历史检查点

2026-12-17 · Windows x86_64 MSVC · Rust 1.100.1 · 本地代码 `4c512c7`

本次按[正式规格 v1.0](../design/nautilus-native-hft-ts-engine-spec.md)核对 Phase 0 至 Phase 4。按项目负责人意见，允许为模块边界与可维护性调整实现。寻优功能和排名仍在回归范围内，暂缓寻优性能验收。使用隔离数据目录、本机 IPC、回环 HTTP/WS 和 Paper，未使用交易账户，未向交易所发单。

**判定为 Windows 离线范围通过，整体验收未完成。** 还缺三平台全绿、全场景逐事件差分及宿主资源上限证明。测试计数、忽略原因、依赖树与基准数据见[机器可读记录](nautilus-compliance-windows.json)。旧检查点保留在[迁移记录](nautilus-native-validation.md)。

## 本轮修复与证据

| 问题 | 改动及回归证据 |
| --- | --- |
| 标记价变化只刷新敞口，未推进权益、回撤与熔断 | 原先单独输入初始权益 100、日亏上限 10、多仓 1、标记价 100 → 80，结果为权益 100 且未暂停。补传权益 80 才暂停。现已将复现用例固化为 `equity_on_mark_without_account_or_fill`。预期同一行情回调即得到权益 80 并暂停。Paper 节点的 `paper_mark_alone_trips_daily_loss_and_native_reducing_before_next_order` 验证原生 RiskEngine 同步进入 `Reducing`。 |
| 估值来源与重复计费 | 独立的 [valuation.rs](../../crates/velo-engine-core/src/risk_guard/valuation.rs) 使用原生缓存投影的有符号净数量，按有效价差计算线性永续权益变动。账户快照给出绝对值，已覆盖的成交不重复扣费。Live 仅在净仓变化与新成交一致时估算价差与 USDC 手续费。Paper 缺持仓浮盈亏时跳过该次样本。回测沿用多品种同一时刻的联合估值。覆盖多空、无仓位、旧价格、旧账户样本、重复回调、重连冻结和跨日水位。 |
| 故障后可能漏撤尚未确认的订单 | [fault_orders.rs](../../apps/velod/src/live_host/fault_orders.rs) 固定实例代次与订单集合，跟踪在途、活动和挂单，迟到确认或变更交易所订单号时按 ID 补撤。另一策略与手动订单保持不变。原生缓存确认全部终态前禁止复用同策略 ID。未确认时保持阻断，仍需人工复核。 |
| 回调阻塞且不再来行情时未及时发现队头过期 | [实时队列](../../crates/velo-engine-core/src/execution/mailbox.rs) 独立检查 1 秒队头期限，超限即作废代次。[live_loop.rs](../../apps/velod/src/strategies/live_loop.rs) 将定时器放入同一有序队列。已测无新输入时过期、满队列、报价与定时器次序、旧代次拒单。 |
| 作业写入大块时，取消读取被同一写操作拖住 | [backtest_service.rs](../../apps/velod/src/backtest_service.rs) 在写帧期间持续轮询读端，取消直接通知工作线程，确认有独立槽位，写端仍按完整帧串行发送。64 字节双工管道测试故意阻塞大结果写入。[job_control.rs](../../apps/velod/tests/phase4/job_control.rs) 验证暂停读取、并发客户端、取消确认、取消终态、断连及关闭排空。物理管道写满时确认帧仍须等待读者腾出空间。 |

## 规格逐项核对

| §0 红线及对应条款 | 结论 | 验证边界 |
| --- | --- | --- |
| 1　唯一账本，§2、§3.2 | 核心路径符合 | `Cache`、`Portfolio` 提供事实，`VeloRiskGuard` 按标的重建敞口与归属，`OpenOrderReserve` 单独管理在途预占。成交增量旧逻辑仅用于测试对照。已测重复成交、未知归属、预占重建、部分成交、重连净仓变化。尚无完整旧账本全事件差分。 |
| 2　双二进制及依赖，§1、§3.5 | 有意保留一处差异 | Cargo 元数据只声明 `velo` 和 `velod` 两个应用。工作区为 10 个成员，规格为 9 个。保留 `velo-backtest` 作为回测计算库，`velod` 管理服务和连接，CLI 不依赖引擎。未把计算代码并入服务。 |
| 3　共用策略核与顺序，§3.1 | 部分符合 | 共用 `VeloStrategyBridge` 与 `TsStrategyCore`。实时报价、执行回报、定时器按队列投递。改参先处理当时已有的帧。线程消息带代次、序号与可见状态版本。运行标识、参数版本、时间仍分散在会话和事件中，同线程回测走单独驱动。相同报价的订单对比已测，未证明所有事件可按单一日志精确复放。 |
| 4　有界与非阻塞，§3.1、§3.5、§3.6 | 核心路径有验证 | 生产策略输入 4,096 帧，查询有超时，线程启用软堆保护与 Watchdog。覆盖死循环、渐进 OOM 与健康策略共存、日志写满、查询无隐式 REST 回退。独立线程无法保证进程级崩溃隔离。 |
| 5　背压与显式合并，§3.1 | 部分符合 | 生产策略使用严格顺序，过期和溢出使代次失效。未提供规格所述 `conflate_quotes` 用户配置和可回放的合并边界，旧邮箱合并测试并不代表此项完成。 |
| 6　单次延迟与撤回，§3.4 | 部分符合 | 回测预占延迟由缓冲计时，底层插入延迟为零。Paper 直接提交到模拟交易所，由其计时，定时唤醒负责排空。已测延迟开仓熔断、末帧、跨品种到期，尚未覆盖 Paper 所有发送前故障与撤回边界。 |
| 7　仿真与资金费，§3.4 | 已有重点场景通过 | 共用 `SimExecutionParams` 和撮合配置。资金费按证据分组、凭成功回执记账。已测重复、错时、无行情跨小时、缺价、尾窗、排名与 365 天桶年化。Paper 缺结算输入显示未结算。三模式跨小时全链路逐笔对齐待验。 |
| 8　故障隔离与账户 nuke，§3.3 | 部分符合 | 单策略按目标 ID 撤单。账户紧急处置另走 `nuke_manager`，3 秒撤单确认限制和原归属持仓 ID 可在代码中核对。已测迟到确认、暂停与审计。多策略同品种叠加外部残仓、断连、限频耗尽的组合尚未完整验证。 |
| 9　旧架构禁止回流，§1.2 | 所查路径符合 | 无 runner 应用、交互式历史 Replay、策略 IPC 或直接 `rmp-serde` 依赖。锁文件未出现 `rusqlite` 与 `smart-orders`。历史数据加载器仍用于回测。 |
| 10　版本、存储与规模，§3.6 | 版本和存储符合，规模未达目标 | Nautilus 锁定 0.69.0，高精度适配器单测通过。风控配置原子替换，审计 8,192 槽且使用非阻塞投递。规模见下表。 |

### 账户同步与恢复

[reconciliation.rs](../../apps/velod/src/live_host/reconciliation.rs) 在接受候选快照前核对账户、连接、私有流状态、完整性与执行版本。查询经已验证的 Nautilus 缓存返回，恢复期间拒绝将旧仓位作为最新仓位返回。对消失且终态不明的本地订单按 ID 查询确认，保留预占直至终态，未见逐合约扫描。对账与账户紧急处置分开。

已通过本地模拟场景 `live_reconnect_waits_for_private_replay_and_refreshes_once`、`reconnect_repairs_external_net_changes_without_replaying_resting_partials`、`missing_external_order_keeps_reservation_until_terminal_status_and_preserves_pause`。DMS 默认关闭，启用时检查配置与新鲜度。没有用真实账户交叉验证同代权益或实测交易所的灾难恢复。特别是私有账户更新与成交具有相同毫秒时间戳时，采用账户样本优先，真实交易所事件时序仍待核对。

### 一致性与服务回归

- [settlement_parity.rs](../../apps/velod/tests/phase4/settlement_parity.rs) 在固定 BTC 买卖盘下买入 0.01 @ 50,001，再卖出 0.01 @ 50,000。Paper、回测和本地模拟交易所逐笔核对品种、方向、数量、价格及手续费。两笔手续费共 0.500005 USDC，按成交从 100,000 重算出的平仓权益 99,999.489995 与回测报告相同。未将重算权益当作三个账户独立回报的比较。该窗口不跨资金费结算点。
- 资金费另测无行情跨小时、缺失证据、重复事件、同一时刻多标的分组与尾窗。跨品种到期另测 `cross_market_arrival_settles_before_only_the_other_market_ticks`，这个夹具用撤单检查调度。尚未用同一多品种轨迹贯通 Form A、Form B、撤回、资金费和最终权益。
- 30,000 帧的回测经 CLI 返回 11,142,480 字节 JSON，另有 1,728,394 字节 CSV，包括 13,000 笔成交。与同一夹具的旧记录比较，完整 `summary` 相等，CSV 仅 `client_order_id` 不同。大作业未结束时，另 3 个客户端并行执行的 36 个 `bt run --help` 均已返回成功。 缺失资金费依据的首次运行按预期被拒绝，随后使用仓库内 `short-funding` 夹具明确提供资金费证据。
- [window_cache.rs](../../crates/velo-backtest/src/window_cache.rs) 使用内容摘要、品种、时间窗口和分块大小，已测等长、相同修改时间的换内容场景。LRU 最多 64 项、估算 512 MiB，另有并发作业与工作线程配额。该上限不含被活跃作业继续持有的数据、全部 V8 堆和导出缓冲，不能代表全进程上限。

## §5 最终验收

| 项目 | 本轮结论 |
| --- | --- |
| 1　质量和平台 | Windows 工作区 323 通过、0 失败、7 忽略。适配器 1,341 通过、0 失败、5 忽略。Node 离线验收 26 通过。格式和严格 Clippy 通过。Linux、macOS 尚未执行。 |
| 2　拓扑与依赖 | 2 个应用，8 组生产依赖检查通过。Git Bash 在 MSYS 初始化时返回 `0xC0000022`，两个原脚本均未进入脚本主体。读取脚本中的禁用项，另以 Cargo 正常依赖树核对。原脚本正反例自测待验。 |
| 3　隔离与紧急处置 | 已测死循环、软堆耗尽、队头过期、独立健康线程、策略故障迟到确认、替换订单号和同账户隔离。尚缺故障叠加同一节点 WS、手动下单与账户 nuke 全链路压力测试。 |
| 4　三模式一致 | 基础逐笔和多组分项场景已测，完整的多模式全序对照仍待补齐。 |
| 5　账务与动态风控 | 价格、成交和账户样本已分别覆盖。动态限额、STP、批改在途预占、原生止盈止损、资金费和确定性排名已有回归。实盘标准与统一账户同代对照待验。 |
| 6　性能与资源 | 非寻优 Release 基准 4/4 通过，100k L2 加速 4.44 倍，带价格保护的风控准入 p99 为 0.6 微秒，同线程和独立线程 TS 的 p99 分别为 6.8 和 36.7 微秒。未做本次修订对旧版的独占配对、三平台资源峰值或长时压力证明。按要求跳过寻优性能。 |
| 7　规模和文档 | 保留正式规格与设计总览作为现行架构依据，旧设计已标记归档。生产 Rust 从 44,959 行降到 41,668 行，减少 3,291 行，未达到 24,000 行阶段目标。 |

### 可复核的命令和计数

工作区串行执行测试用例，允许并行编译。网络代理指向本机拒绝端口，回环服务放行。使用独立的 `VELO_IPC_NAMESPACE` 和 `VELO_DATA_DIR`，未运行带凭据的验收脚本。工作区的 7 个默认忽略项包含 5 个 Release 基准、1 个 Windows 子进程辅助入口、1 个第三方宏文档示例。适配器 5 个忽略项均涉及外部环境。单独执行的基准与重复专项不加入工作区通过数。

```powershell
$env:RUST_TEST_THREADS = '1'
cargo fmt --all -- --check
cargo check --locked --offline --workspace --all-targets
cargo clippy --locked --offline --workspace --all-targets -- -D warnings
cargo build --locked --offline -p velo-cli -p velod --bins
cargo test --locked --offline --workspace --no-fail-fast --jobs 6
cargo test --locked --offline --manifest-path vendor/nautilus-hyperliquid/Cargo.toml --features high-precision --lib
node --test scripts/acceptance-hyperliquid-smoke.test.mjs scripts/acceptance-hyperliquid-testnet.test.mjs
cargo test --locked --offline -p velo-backtest --release --test perf_benchmarks -- --ignored --nocapture --test-threads=1 --skip bench_in_process_opt
python scripts/production_loc.py 0163b2a 5362c42 0bc6018 69932e7 4c512c7
```

| 代码检查点 | 生产 Rust 行数 |
| --- | ---: |
| 设计基线 `0163b2a` | 44,959 |
| Phase 0 文档起点 `7eb8344` | 44,959 |
| Phase 1 仿真 `5362c42` | 41,726 |
| Phase 2 风控 `0bc6018` | 41,794 |
| Phase 3 双二进制 `69932e7` | 41,066 |
| Phase 4 本轮复核 `4c512c7` | 41,668 |
