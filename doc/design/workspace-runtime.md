> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# 命令、桌面与运行环境

首期由单入口 `velo`（`apps/cli`）托管本地单例 `velod`（`apps/velod`，零 V8），管理 Hyperliquid 实时与预演环境（`paper`、`testnet`、`mainnet`、`replay`）；离线全速并行回测由无头 `velo backtest run` / `velo bt run` 透传至唯一含 V8 的 `velo-runner`（`apps/velo-runner`）独立执行。`velod` 与 `velo-runner` 共享核心引擎库 `crates/velo-engine`，直接集成锁定版本 NautilusTrader `0.69.0`（`high-precision`）的 `LiveNode` 与 `BacktestEngine`（原 `crates/engine-dylib` 与 `crates/ts-strategy-host` 已退役），通过 `crates/velo-venues` 隔离交易所插件。01～10 从 CLI 完成交易、研究与策略接口的无头验收，11～14 的桌面（M8，规划中）沿用同一协议。阶段 16（M10，规划中）在云服务器运行同一套 `velod` 服务，并验证 CLI、桌面和独立策略宿主的远程接入。各环境拥有独立的 IPC 端点、凭据文件与 `<velo_data_dir>` 状态/日志路径。[模块总览](README.md) · [运行时升级设计](strategy-runtime-v2.md) · [总体架构与 VeloUI 规范](../velo_v2_0.md)

## M1 命令与会话

CLI 与 `velod` 共用 `crates/velo-command` 定义的 CLI 控制面协议（当前本地 IPC 为 **v7.0**：8 字节小端帧头 `u32 长度 + u16 主版本 + u16 次版本`，最大 64 KiB JSON 载荷；向后兼容扩展同用户控制请求 `DaemonInfo` 与防死锁 `Shutdown`；支持最多 32 个并发本地连接与 5 秒帧超时）。本地端点使用限当前 OS 用户的 Windows named pipe 或 Unix domain socket，按 `--environment`（`paper`/`testnet`/`mainnet`/`replay`）与可选 `VELO_IPC_NAMESPACE` 隔离，由操作系统端点独占拒绝同环境重复实例。`velod` 与 `velo-runner`（`VELO_RUNNER_MODE=strategy-host`）之间的策略通道采用独立的 `strategy_wire` v1 混合二进制协议（8 字节帧头、4 MiB 帧上限、一次性端点 + 32B 随机 Token、Sync/Async 分层缓冲编解码），与 CLI IPC v7.0 解耦。阶段 16 的远程端点规划在 TCP 上使用 TLS 1.3，沿用同样的有界分帧，校验服务身份并关闭 TLS 早期数据。[TLS 1.3 重放规则](https://www.rfc-editor.org/rfc/rfc9846.html#section-8) · [TLS 服务身份验证](https://www.rfc-editor.org/rfc/rfc9525.html)

所有者在可信管理入口核对客户端身份、目标服务、环境、账户范围、动作与到期时间后完成配对。客户端以绑定凭据证明身份，服务端签发绑定该客户端与目标服务的可撤销会话。未配对的客户端只使用公开发现入口。OS 身份、网络接入方式及客户端自报的账户、角色或窗口标识仅作为上下文，业务授权由 `velod` 按会话和作用域判定。策略宿主以独立身份取得限定账户、品种、动作与预算的授权。

| 接口 | 输入与返回 | 服务端检查 |
| --- | --- | --- |
| `Preview` | 命令、当前选择与点选上下文 → 规范化意图、费用估计、风险检查结果、确认摘要与有效期 | M1 解析 DSL，解析品种、账户及数据版本；M4 执行只读求值。预演期间不预占额度 |
| `Submit` | `request_id`、`scope`、`owner_epoch`、截止时间、意图，以及操作要求的确认凭据 → 请求回执或结构化错误 | 核对当前授权、执行代次与确认摘要；由 M4 在账户队列内重新风控。受理回执表示意图已持久化，场所确认及成交另行返回 |
| `GetCommand` | `scope + request_id` → 已知状态、关联订单、最后更新时间 | 调用方须持有该账户的查询权限。连接中断后使用原 ID 查询，状态未明时展示待核实 |
| `SubscribeAccount` | 账户范围、上次 `owner_epoch + account_revision` → M5 的快照及后续增量 | 服务端验证账户读取权限，快照与游标来自同一读视图；游标过旧或代次变化时返回完整快照 |

`scope` 固定为 `(environment, venue, account)`。提交错误返回错误码、请求 ID 和可执行的下一步。例如，旧确认要求重新预演，同 ID 不同载荷返回冲突，旧执行代次仅能查询原请求。客户主动撤单须提交带目标订单标识的新命令。关闭确认框仅放弃未提交预演。会话撤销阻止后续受理并终止私有订阅。已受理意图的处置由 M4 持续记录。

每次需人工确认的操作预先分配 `request_id`。可信 CLI 或桌面 Rust 宿主展示服务身份、环境、账户和服务端摘要并接受确认。服务端签发短期一次性确认凭据，绑定请求 ID、意图摘要、用户批准的价格边界、会话、账户、执行代次和到期时间。M4 在写入新命令的同一事务内标记凭据已消费。同 ID 重试先查原结果。沿用确认凭据换一个 ID 或换一个账户均拒绝。CLI、桌面按钮和热键的重复投递遵守相同约束。

收到回执前断线时，客户端标记结果待查询，重连并验证原服务身份后以原 `request_id` 调用 `GetCommand`。账户订阅使用上次的 `owner_epoch + account_revision` 接续，游标缺失、失效或代次变化时先获取完整快照。切换连接配置只改变访问目标，待确认操作和会话须按新服务重新校验。账户写入权的转移走 M10 交接流程。客户端与云端服务断线时显示状态未知，已受理订单继续由当前执行域处理。

每个连接维护有界发送队列。行情积压时合并快照，账户增量断档时重新取快照。慢订阅与命令回执及账户执行队列隔离，CLI 或桌面的订阅卡住时，策略的授权连接和服务端已受理的执行继续处理。

## M8 桌面与 VeloUI

Tauri Rust 宿主负责连接 `velod`、管理会话和显示可信确认界面。WebView 经宿主桥接接收授权数据，在画布内处理移动和缩放，松手改单时才发送带订单版本的动作。模板、剪贴板和外部 MCP 提供的内容均作为草稿。窗口身份由宿主创建并绑定会话。布局按钮只能引用已注册命令，宿主显示 M1 解析出的目标服务、账户、环境和实际动作。

布局预览返回草稿 ID、规范化内容哈希、所需能力和 `base_revision`。用户批准后，宿主预建窗口和订阅，在同一事务中比较当前版本、写入新修订与草稿提交结果，再切换绑定。重复提交同一草稿返回首次结果。并发编辑产生版本冲突、创建窗口失败或用户丢弃草稿时，释放候选资源。切换后迟到的旧热键失效；切换中崩溃则按已提交的活动修订重建窗口。关闭桌面仅释放窗口订阅。恢复以前的布局须以当前修订为基线重新提交，恢复动作只调整布局。

每个窗口单独维护有界队列。M3 行情过载时合并为最新完整快照，切品种时递增订阅代次，拒收旧帧。账户视图用 `account_revision` 检测缺口，从 M5 恢复快照后续读。账本还原或执行域切换后废弃旧会话游标并重新订阅。账户事件先入账再推送，窗口卡顿只影响显示。

## M9 执行域运行、存储与诊断

M9 覆盖**单入口 `velo` 托管生命周期**（`apps/cli/src/daemon.rs`）、**统一数据目录**（`crates/velo-command/src/data_dir.rs`）以及 `apps/velod` 的单线程 `tokio::task::LocalSet` 托管运行（Task A：`LiveNode::run_with_mode(NodeRunMode::Hosted)`，`DISPATCHES_PER_YIELD = 64` 防止高频行情饿死同线程 IPC；Task B：`LocalListener` IPC + `VeloStrategySupervisor` + `Controller`；Task C：优雅停机协调器，依次停止策略、关闭 IPC、停止 `LiveNode` 并排空在途事件与落盘）、独立线程 `BacktestHost`（`replay_manager.rs`）、极简 SQLite WAL 存储（`crates/velo-engine/src/intent_db.rs`）与非阻塞 JSON 报告线程（`reporting.rs`）。密钥仅经 `CredentialsStore` 加载并在调试输出脱敏，交易签名由 M2 在当前执行域完成。

- **单入口 `velo` 与多客户端共享单例 `velod`**：
  - 对 `paper`/`replay`/`testnet`/`mainnet`，`velo start` 和单次 DSL 命令执行“先连后启”：优先连接同环境 `velod`；未运行时拉起同目录后台 detached 单例 `velod`（新 `testnet`/`mainnet` 服务以公开只读模式启动），并以 `DaemonInfo` 应用层探活（上限 25s，覆盖 `LiveNode` 20s 启动窗口；同时检查 `child.try_wait()` 快速输出失败日志）。第 2..N 个 `velo` 直接附着到同一 `velod`（最多 32 并发客户端），共享风控、`halt`、策略与 `replay` 状态，各自保留独立 `use <symbol>` 选品；关闭任一 `velo` 不影响后台 `velod` 与其他窗口。
  - 顶层控制子命令：`velo start [选项]`（启动或附着到同环境的守护进程，终端中进入交互。`--connect` 等待账户连接和启动对账，`-d` 只执行启动步骤。服务设置不兼容时提示先 `velo stop`）、`velo stop [--environment <env>]`（默认 `paper`，发送 `Shutdown` 并在释放 permit 后等待端点彻底释放上限 35s）、`velo status [--environment <env>]`、`velo backtest run ...` / `velo bt run ...`（透传至 `velo-runner run`）。
  - **外置托管兼容**：`velod` 保持零新增用户 CLI 参数，继续支持 systemd、云主机或 Tauri 桌面直接托管；若已有外置 `velod` 监听同一端点，`velo` 直接附着而不重复拉起。
- **统一持久化数据目录 `<velo_data_dir>`**：
  - 优先读取 `VELO_DATA_DIR`，未设置时默认 Unix `~/.velo`（目录 `0o700`、文件 `0o600`）或 Windows `%LOCALAPPDATA%\velo`。
  - **实盘 Intent DB 收口**：落盘至 `<velo_data_dir>/state/velo-<env>[.<namespace_hash>].sqlite3`。启动实盘前若当前工作目录存在旧版 `.velo-<env>.sqlite3` 且新路径尚无有效库，拒绝静默新建空库并输出 `legacy_intent_db_migration_required` 指引迁移。
  - **后台日志与轮转**：由 `velo` 拉起的后台 `velod` 输出重定向至 `<velo_data_dir>/logs/velod-<env>[.<namespace_hash>].log`，启动前超过 **10 MiB** 自动轮转为 `.1`（保留 1 份）。
- **策略运行时寻址**：`velo` 与 `velod` 均优先读取 `VELO_RUNNER` 环境变量，其次查找同目录 `velo-runner{EXE_SUFFIX}`；`velod` 仅保留已弃用的 `VELO_STRATEGY_HOST` 作为兼容回退。

| 生命周期 | 处理方式 |
| --- | --- |
| 启动 | 校验 CLI 参数（`--environment`、`--offline`、`--ws-action-inflight`、`--max-order-submit-rate`、`--max-order-modify-rate`、`--book-feed`、风控限额）与环境变量；绑定当前用户隔离的 IPC 端点（操作系统保证单实例互斥）；实盘核查旧 `cwd` Intent DB 防丢单保护；装配 `LiveNodeHost` 或 `ReplayJobManager`；等待引擎就绪与启动对账（实盘模式执行 CLOID 未决单恢复与原生 TWAP / HIP-3 全清算所仓位同步），随后输出 `process_ready`（及实盘就绪事件）并开放 IPC 受理 |
| 停机 | 收到 `velo stop`（IPC `Shutdown` 先回 `ShutdownAck` 并立即释放连接 permit 防信号量死锁）、中断信号或 `--shutdown-on-stdin-eof` 时进入 Task C 排空：依次停止所有 `velo-runner` 策略子进程、关闭 IPC 监听并等待在途请求结束、调用 `LiveNodeHandle::stop()` 排空引擎事件、冲刷 `VeloIntentDatabase` 后台写入与 WAL checkpoint 后正常退出 |
| 升级与还原 | 保持 `velo`、`velod` 与 `velo-runner` 同版本构建（CLI IPC v7.0 + `strategy_wire` v1）。备份与还原操作前排空在途写操作；后续多客户端与云端交接阶段（M10）还原旧备份时生成新执行代次、撤销旧会话并重新对账 |

进程初始化失败（无效配置、凭据缺失、旧版 Intent DB 需迁移、IPC 端点占用、引擎或执行通道启动失败）时，`velod` 向标准错误输出结构化错误码（如 `invalid_execution_environment`、`legacy_intent_db_migration_required`、`ipc_setup_failed`、`testnet_execution_init_failed`、`mainnet_execution_init_failed`）并以非零退出码终止，不输出 `process_ready`。

健康与状态查询（`velo status`、`query status`、`query pending`、`query risk`、`strat status`、`replay status`）覆盖后台守护进程元数据、执行连接、对账状态、未确认委托与 `TWAP-UNKNOWN-<seq>` 尝试、风控暂停/限额、策略回调计数及故障日志。`reporting.rs` 使用独立有界队列线程输出 JSON 事件，stdout 持续阻塞时按队列边界丢弃并记录 `output_dropped`，不阻塞交易主循环。

## M10 云端执行与商业云（规划中）

云端执行节点部署 `velod`，在该执行域运行 M1、M2～M5 和 M9，配有独立的持久数据目录和用户授权的可撤销交易身份。交易凭据留在执行域。策略宿主可以与 `velod` 同机以独立进程运行，也可从另一台机器通过受授权会话接入。需要在客户端离线期间持续执行的计划由执行域内的 M6 调度器运行，受批准的计划版本、预算和期限约束。行情、预算或存储失效时停止新增风险。

商业云独立部署，负责账户权益、模板同步与费用核对。云模板以内容版本同步，冲突保留两个版本，下载后进入 M8 草稿流程。商业云离线时向用户展示同步状态与待处理事项。交易授权、签名与派发仍由当前执行域的 `velod` 处理。

转移执行权按交易凭据实际覆盖的账户集合进行。冻结旧域的新意图，停止派单，挂单、预占、熔断和幂等记录形成交接清单。确认旧凭据已在场所撤销后，新域核对清单与场所现状并签发新的 `owner_epoch`。网络分区时客户端显示远端未知，执行域内任务按已授权预算与期限继续。旧域失联须在场所撤销其凭据并补做对账，结果未明时维持当前权属及待核实状态。

## 联调验收

| 场景 | 通过条件 |
| --- | --- |
| CLI · 启动 `velod` 并验证单实例互斥、同构执行与优雅停机 | `velod` 完成 `LiveNode`/`BacktestEngine` 初始化、拒绝同环境重复实例，断线或重启后按 CLOID / `resolve twap` 恢复状态 |
| CLI · 从首次配对到重启均使用终端，在原请求 ID 下查回已发送的测试网委托 | 单独构建 CLI、服务与所需无头组件即可完成全程；撤单有独立请求和核实的终态 |
| CLI · 迁移中断并还原早于某笔成交的备份 | 健康接口显示恢复中，旧请求无法新增订单，已成交事实经场所核对入账一次 |
| 单所 UI · 关闭桌面后用已配对的 CLI 查询同一笔测试网委托 | 原请求可追踪，场所订单数不因关闭窗口增加 |
| 单所 UI · 两份草稿基于同一修订提交，同时向已关闭窗口注入迟到交互 | 仅一个修订生效；失败原因可见；旧交互产生的交易意图数为零 |
| 单所 UI · 阻塞一个窗口、撤销其账户读取权限，再恢复窗口 | 其他窗口和账户入账继续；恢复连接后无私有数据，重新授权须从有效快照接续 |
| 扩展 · CLI、桌面及独立策略宿主通过远程端点连接云端 `velod` | 客户端使用相同的命令和订阅契约，按独立会话权限提交或读取，断线重连后用原请求 ID 和账户游标接续 |
| 扩展 · 云端 `velod` 仍可访问交易所，客户端与服务断连，商业云也不可用 | 客户端显示远端未知，云端继续按原授权处理已受理操作。切回本地执行须按交接流程撤销旧凭据并完成对账 |
