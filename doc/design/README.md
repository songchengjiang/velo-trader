# Velo 技术方案与精简 HFT 架构总览

Velo 采用面向 Hyperliquid 中高频交易（HFT）与量化回测的**极简三二进制解耦架构**，基于锁定版本 NautilusTrader `=0.69.0`（`high-precision`），生产代码规模目标为 **≤ 28,000 LOC**。本轮测量超过目标，详见[验收记录](../implementation/lean-hft-validation.md)。

详细重构规格见：[精简与中高频化重构执行规格书（Phase 0–5）](lean-hft-refactor-spec.md)。

## 进程拓扑与依赖边界

```mermaid
flowchart LR
    CLI["apps/cli (velo · 零 V8)\nclap 类型化命令 · REPL · 自动托管 velod"] <-->|"CLI IPC v8.0\n(持久连接 · NamedPipe/UDS)"| VELOD["apps/velod (零 V8)\nLive / Paper / Replay 守护进程"]
    RUNNER_H["apps/velo-runner (strategy-host · 唯一 V8)\nvelo-ts-runtime (V8 + Oxc + Indicators)"] <-->|"strategy_wire v3\n二进制行情、执行与查询"| SUP["velod::strategy_supervisor"]

    subgraph LivePath["Live / Paper (velod LocalSet · LiveNode)"]
        VELOD --> GATE["velo-engine-core\nOrderPlanner + RiskAdmissionGate + VeloManualDesk"]
        SUP <-->|"ConflatedMailbox + Fire-and-Forget"| BRIDGE["VeloStrategyBridge (Live)"]
        GATE --> NLIVE["Nautilus LiveNode\nDataEngine / RiskEngine / ExecEngine / Cache"]
        BRIDGE <--> NLIVE
        NLIVE <-->|"HyperliquidAdapter\n双队列 ActionWriter · BatchModify · DMS"| HL["vendor/nautilus-hyperliquid"]
        NLIVE <-->|"Paper: SimulatedExchange"| PSIM["velod::paper_sim"]
    end

    subgraph ReplayPath["Replay (实盘同构交互回放 · 零逐帧快照)"]
        RPL["crates/replay (单遍 RowGroup 裁剪 + 增量 L2 Diff)"] --> NRP["Nautilus BacktestEngine + FundingClock"]
        VELOD --> RPM["velod::replay_manager\n(直读 Cache · 手动下单/改单/Nuke)"] --> NRP
        SUP <--> NRP
    end

    subgraph HeadlessBT["Headless Backtest & In-Process Opt"]
        CLI_BT["velo bt run / velo bt opt"] --> RUNNER_BT["apps/velo-runner (run / opt)\nInMemoryDataSource + InProcessBacktestStepHandler"]
    end
```

## 核心 Crate 与职责

| Crate / App | 职责与核心特性 | 严格边界约束 |
| --- | --- | --- |
| `apps/cli` (`velo`) | 唯一用户入口：自动托管单环境单例 `velod`、持久 IPC v8.0 连接、交互 REPL、`--watch` 监看、透传 `bt run` / `bt opt` | 零 V8、零 Parquet、零交易所 SDK |
| `apps/velod` (`velod`) | 实盘（`testnet`/`mainnet`）、纸面（`paper`）与实盘同构交互回放（`replay`）宿主；无状态一键熔断清仓 `nuke_manager`（≤ 280 LOC）；策略进程监督 | 零 V8、零 SQLite |
| `apps/velo-runner` | 全仓唯一链接 V8 的二进制：隔离 `strategy-host` 子进程 + 无头 `run`（真实撮合/延迟/负 Maker 返佣/CSV 导出）+ 共享内存进程内并行 `opt` | 零 `nautilus-live` / `nautilus-hyperliquid` |
| `crates/velo-command` | 类型化 `clap` `Command` 语法、CLI IPC v8.0 协议、`strategy_wire` v3 全二进制热路径协议、`data_dir` 与工作区策略发现 | 零引擎 / 交易所依赖 |
| `crates/velo-storage` | 极简无 SQLite 持久化：`risk-<env>.json`（原子覆盖）+ 异步有界（8,192 槽非阻塞丢弃计数）`audit-<env>-YYYYMMDD.jsonl`（UTC 零点轮转） | 零 `rusqlite`、热路径零磁盘 I/O |
| `crates/velo-engine-core` | 四模式共享引擎核心，包含 `RiskAdmissionGate`、`OrderPlanner`、`VeloManualDesk`、`VeloStrategyBridge`（`MarketMailbox` 合并槽）、`BacktestHost`（真实 Sim 模型 + `FundingClock` + 零逐帧快照） | 零交易所 SDK 依赖 |
| `crates/velo-venues-core` & `crates/velo-venues` | 扁平 `HyperliquidAdapter`（≤ 900 LOC）、静态 `perpDexs`/`userAbstraction` 缓存、`SimExecutionParams` 与 L2 增量 Diff 解码器 | 单所极简适配，直接对接 `vendor/nautilus-hyperliquid` |
| `crates/velo-ts-runtime` | `deno_core` (V8) + Oxc TS 运行时：纯数值 V8 视图、`#[op2(fast)]` 二进制 `op_strategy_trade_bin`、同步 `ctx.book()`、64 MiB OOM 与代际 Watchdog | 仅被 `apps/velo-runner` 链接 |
| `crates/replay` | 单遍 Parquet `RowGroup` 统计裁剪、预缓存列索引、可选 `--verify-hash` 校验、多源归并与 `Dataset::decode_all_batches` | 零 `nautilus-live` / `nautilus-hyperliquid` |
| `vendor/nautilus-hyperliquid` | 锁定 `=0.69.0` 补丁：双队列 `ActionWriter`（Cancel/DMS 优先）、`BatchModify`、`ModifyChain` 连续改单、`scheduleCancel` DMS 与 `expiresAfter`、`recovery_gate` 指数退避自动重试 | 仅保留必要 HFT 补丁 |

## 已永久移除的旧子系统

为消除阻塞风险与维护膨胀，以下子系统已从代码库彻底删除（严禁重新引入）：
- SQLite `intent_db` / `rusqlite` / `IntentPersistenceFence` / 启动清理器
- 外部 IOC 成交取证引擎与多 DEX 临时 WS 监听
- `smart-orders`（TWAP/Chase/Bracket/Grid）与实盘策略热重载（`reload`）
- 云端执行权交接（`handover`）与手写 DSL 词法/语法编译器
