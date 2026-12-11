# Velo 分步开发手册

**开发顺序为完整 CLI → 单交易所 UI → 多交易所与云端执行。** 第一次从 [01 工程基线](01-foundation.md) 开始。接续开发先看[实施进度](progress.md)，核对当前产品阶段和工单依赖。下表描述各工单的目标和验收入口。

| 产品阶段 | 签收条件 | 通过后可开始 |
| --- | --- | --- |
| 01～10 · 单所无头 CLI | 用 `velo`、`velod` 和本地策略宿主独立完成单所交易、查询、风控、恢复、策略和研究。固定夹具与 Hyperliquid 测试网分别留证。[CLI 签收工单](10-cli-acceptance.md) | 11 开始实现 VeloUI 编译器和工作台 |
| 11～14 · 单所 UI | UI 复用已签收的 CLI 契约，验证模板、桌面操作、扩展组件、安装与恢复。逐平台记录可发布能力。[单所 UI 签收工单](14-single-venue-release.md) | 15 多交易所和 16 云端执行，两条工作线可并行 |
| 15～18 · 场所与执行域扩展 | 各场所、云端 `velod` 与执行权交接、商业云按能力独立验收，最后用同一源码版本的各平台构建完成跨模块演练。[系统签收工单](18-system-acceptance.md) | 按实测平台、场所和授权范围交付 |

## 工单与依赖

“前置”列是开工所需的已通过工单。可在同一产品阶段内并行：01 完成后可同时做 02、03、04；06 完成后可同步推进 07 的测试网和 08～09 的本地量化。测试账户或设备缺失时，标为部分验证，并继续本阶段其他已就绪任务。10 和 14 分别决定何时进入下一产品阶段。

| 工单 | 前置 | 开发完成时应能演示 |
| --- | --- | --- |
| [01 工程基线与上游模型](01-foundation.md) | 无 | 从干净检出构建 CLI、服务与 NautilusTrader `0.69.0`（`high-precision`）内核，验证精确金额跨接口往返及 IPC 端点互斥（注：初始阶段曾验证 `engine-dylib` 替换，PR #4 已重构为直接集成） |
| [02 本地 CLI 命令与服务输出](02-command-session.md) | 01 | CLI 通过本地 IPC 发送 DSL 命令，`velod` 输出类型化结果或结构化错误，支持交互 REPL、别名与离线帮助 |
| [03 本地事务、迁移与备份](03-storage.md) | 01 | 在真实 SQLite WAL 中落盘、单写者并发隔离与故障恢复（当前实盘意图/风控/TWAP 尝试已落地于 `VeloIntentDatabase`；完整迁移备份体系待后续扩展） |
| [04 合约、行情与录制夹具](04-market-fixtures.md) | 01 | 建立盘口、行情新鲜度门控（`market_gate`）与离线夹具（`paper_sim`） |
| [05 纸面交易与账本](05-paper-execution.md) | 02、03、04 | 在线 `paper`（`LiveNode` + `VeloPaperExecClientFactory` / `SimulatedExchange`）与离线夹具闭环：下单、成交、撤单、改单与仓位查询 |
| [06 对账、熔断与故障恢复](06-recovery-halt.md) | 05 | 丢回执与重启按 CLOID 恢复、`IntentPersistenceFence` 故障封闭栅栏、保守原生 TWAP 对账与 `resolve twap`、`halt`/`resume` 持久化与限额控制 |
| [07 引擎适配与 Hyperliquid 测试网](07-hyperliquid-testnet.md) | 06 | 通过 `crates/velo-venues` + `vendor/nautilus-hyperliquid/src/velo.rs` 接入 Hyperliquid 测试网与主网，覆盖多市场目录、下单/改单/撤单/保护单/TWAP/追踪止损与账户查询 |
| [08 历史数据与确定性回放](08-historical-replay.md) | 06 | 通过 `crates/replay` 三层流式 Parquet 管线与 `crates/velo-engine` Nautilus `BacktestEngine` 运行无头并行回测（`velo backtest run` / `velo-runner run`，含 `BacktestSummary`）与 `velod` 托管的倍速交互 `replay`（免 `--execute`） |
| [09 策略宿主与算法执行](09-strategies-algos.md) | 08 | 共享 `crates/velo-ts-runtime`（V8 + Oxc + `nautilus-indicators` + `guard.rs`）与 `apps/velo-runner`（隔离 `strategy-host` + `strategy_wire` v1 二进制专线 / 无头并行 `run`）经 `VeloStrategyBridge` 同构接入 Live/Paper/Replay/Backtest，支持 `ctx.query`/`ctx.trade`（含 50 腿 `batch` 与 `after` 依赖）；本地算法调度与 `opt` 寻优待扩展 |
| [10 完整 CLI 验收与交付](10-cli-acceptance.md) | 07、09 | 从干净数据目录、通过真实 CLI 完成交易与研究，输出可重复的运行、恢复和诊断记录 |
| [11 VeloUI 编译器与草稿](11-veloui-compiler.md) | 10 | 从 Rust 类型导出 Schema，示例 YAML 完成往返校验，非法布局给出字段路径，草稿预览无交易副作用 |
| [12 桌面执行工作台](12-desktop-workstation.md) | 11 | 从桌面看行情、预演和发送纸面单，用 CLI 查回同一单，重载布局不改变挂单 |
| [13 工作台扩展与外部输入](13-workstation-extensions.md) | 12 | 检验 SQL 隔离、MCP 草稿权限、多屏交互、热键与外设，分别记录模拟和硬件结果 |
| [14 单交易所 UI 验收与发行](14-single-venue-release.md) | 13 | 从安装包操作单所工作台，复验订单、持仓及恢复结果，用原版服务验证独立重建的兼容引擎库，出具逐平台验收记录 |
| [15 多交易所与跨所执行](15-multi-venue.md) | 14 | 对每个场所分别验证精度、只减仓、限频和对账，单腿失败时可追踪剩余敞口 |
| [16 云端执行与交接](16-edge-execution.md) | 14 | 在 Linux 云服务器部署 `velod`。CLI、桌面和策略宿主通过 TLS 连接同一服务，核对命令、订阅、断线恢复和本地与云端的执行权交接 |
| [17 商业云、模板同步与收费](17-cloud-commercial.md) | 15 | 用户可处理模板冲突，收费授权、成交账单和到账能核对。商业云独立部署，执行服务的授权和交易路径由各自的 `velod` 负责 |
| [18 全系统集成与交付](18-system-acceptance.md) | 16、17 | 从干净环境安装同一版本的各平台构建，贯穿本地、云端和多模块故障剧本，发布逐能力的通过与未验证清单 |

## 给开发 AI 的执行方式

每次只认领一个工单，或一项明确可独立验收的子任务。开始前先检查实际工作树、相邻模块和测试，再核对[架构与模块边界](../design/README.md)。工单中的路径和测试名是推荐落点；若仓库已有等价实现，复用它并在交接记录写明实际入口。交易语义以[订单与账本设计](../design/execution.md)为准；界面格式、DSL 和性能口径见[原设计](../velo_v2_0.md)。

可直接把下段交给下一轮 AI，将 `NN` 换为阶段编号：

> 请在当前仓库实施《Velo 分步开发手册》第 NN 阶段。先读 doc/implementation/README.md、progress.md、该阶段工单和它链接的设计，检查前置证据及现有代码。按工单的小步顺序实现正常入口，再覆盖失败、并发、重试和恢复用例。运行本阶段测试与受影响的前序回归，报告实际命令、测试数、关键结果及证据位置。需要外部条件的项目单列，并完成可离线验证的部分。完成后更新 progress.md，把可重复的下一步留给接手者。

## 共同工程约定

- **命名与运行入口。** Cargo workspace 根在仓库根目录，当前包含 8 个成员 crate：`apps/cli`（`velo-cli` / `velo`，零 V8）、`apps/velod`（`velod`，零 V8）、`apps/velo-runner`（`velo-runner`，唯一含 V8，取代已退役的 `crates/ts-strategy-host`）、`crates/velo-command`、`crates/velo-engine`、`crates/velo-ts-runtime`、`crates/velo-venues`、`crates/replay`（`velo-replay`），以及通过 `[patch.crates-io]` 引入的 `vendor/nautilus-hyperliquid`。本地 IPC 按 OS 用户与 `--environment`（`paper`、`testnet`、`mainnet`、`replay`，默认 `paper`）及可选 `VELO_IPC_NAMESPACE` 选择端点；离线回测通过无头 `velo backtest run` / `velo-runner run` 执行。持久化状态与后台日志统一收口至 `<velo_data_dir>`（`VELO_DATA_DIR`，默认 `~/.velo` / `%LOCALAPPDATA%\velo`）。
- **引擎构建与架构演进。** `apps/velod`、`crates/velo-engine`、`apps/velo-runner` 与 `crates/velo-venues` 直接集成锁定版本 NautilusTrader `=0.69.0`（`high-precision`）的 `LiveNode` 与 `BacktestEngine`，核心运行层零直接 Hyperliquid 耦合。历史阶段 01 曾使用 `crates/engine-dylib`（`dylib`）验证独立替换流程；该 crate 与 `-C prefer-dynamic` 已在 PR #4/PR #5 中退役清理。对外分发时随同提供锁定版本信息、`Cargo.lock` 与 `vendor/nautilus-hyperliquid` 补丁源码。[总体设计第 6.1 节](../velo_v2_0.md#61-nautilustrader-内核集成与分发)
- **传输和接口版本。** 本地 CLI 控制面使用 `crates/velo-command` 定义的 IPC **v7.0**（8 字节定长头 + 最大 64 KiB JSON 载荷，含同用户 `DaemonInfo` 与防死锁 `Shutdown`）。`velod` 与 `velo-runner`（`strategy-host`）策略子进程使用独立的 **`strategy_wire` v1** 混合二进制协议（8 字节帧头、4 MiB 上限、热路径紧凑小端二进制 + 控制路径具名 MessagePack）。交易数值沿用 NautilusTrader 高精度模型及其十进制字符串序列化，保留精确值和 `Money` 的币种。阶段 16 规划在 TCP 上接入 TLS 1.3，核验服务端与配对客户端身份。[命令与运行设计](../design/workspace-runtime.md)
- **一笔账的判据。** 共用纸面用例从 1,000.00 USDC、零仓位开始。买 0.010 BTC，限价 50,000，按该价成交 0.004 BTC，费用 0.10；撤余量 0.006。此时仓位 +0.004 BTC，抵押余额 999.90 USDC，无活动单或该单预占。随后按 51,000 卖出 0.004 BTC，费用 0.10，无资金费或其他流水。最终净仓为零，毛收益 4.00，抵押余额 1,003.80 USDC。保留成交唯一键，重复投递后结果应相同。测试中的报价和费用仅为夹具值。
- **测试命令。** 每个工单要求开发者随实现建立列出的测试目标或 npm 脚本。从仓库根运行，工作目录例外在工单内说明。首次引入或修改依赖时生成并审查锁文件；随后使用 `--locked` 或 `npm ci` 复验。离线用例指运行不连接交易所，依赖缓存准备好后可用 Cargo 的 `--frozen` 核实构建也无需网络。[Cargo 测试与锁文件](https://doc.rust-lang.org/cargo/commands/cargo-test.html)
- **分支与兼容。** 优先交付可演示的纵向切片。并行阶段对唯一键、协议或数据表的新要求，应在同一变更中更新拥有者的类型、消费方、迁移和回归样例。旧数据、旧客户端或旧代次不能安全处理时，返回带版本信息的拒绝并保留原始数据。

## 证据与接续

1. 本地用例用可注入时钟和固定夹具；测试网、目标 OS、真机外设、签名安装包及远端节点各自记录结果。自动测试应能明确显示非零用例已执行，单看退出码无法区分测试通过与过滤后零用例。
2. 每阶段在[实施进度](progress.md)登记代码版本、实际命令、环境、用例数、断言结果和证据路径。优先引用已有 CI 作业或仓库测试。需要留本机日志时，用独立临时目录保存脱敏输出，交接时注明是否可被下一人访问。
3. 执行真实外部操作前明确环境、授权账户及可用凭证。无测试额度、目标设备、商业协议或发布签名时，仍交付可验证的离线实现；在对应行留下未跑场景、影响范围和恢复步骤。完整产品的实现、验证和对外启用可分别审查。
