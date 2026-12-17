# Velo 技术方案与 Nautilus-Native 高频 TS 引擎架构总览

> [!NOTE]
> **现状与目标说明**　本页描述已获批准的 **Nautilus-Native 高频量化 TS 引擎目标架构**（正式规格见 [nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md)）。迁移起点为 [Lean HFT](../implementation/lean-hft-validation.md) 的 `0163b2a`。Windows 基线已建立，仿真与账户恢复已有部分实现。当前仍有三个二进制和交互式 Replay，进度及未通过项见 [迁移验收记录](../implementation/nautilus-native-validation.md)。

Velo 采用面向 Hyperliquid 高频量化与回测强一致的**双二进制纯 C/S 架构**（“Nautilus 为核、TS 为壳、CLI 为纯客户端、`velod` 为统一服务端”），基于锁定版本 NautilusTrader `=0.69.0`（`high-precision`）。全仓生产 Rust 代码以 `0163b2a`（`scripts/production_loc.py` 估算 44,959 LOC）为起点，阶段优化目标为 **≤ 24,000 LOC**、长期优化目标 **≤ 18,000 LOC**（安全与一致性门禁优先）。

详细执行约束与验收红线见：[Nautilus-Native 高频量化 TS 引擎框架约束设计规格（v1.0）](nautilus-native-hft-ts-engine-spec.md)。

## 进程拓扑与依赖边界

```mermaid
flowchart LR
    CLI["apps/cli (velo · 纯客户端 · 零 V8 · 零引擎)\nclap 强类型命令 · REPL · --watch · backtest|bt run/opt"] <-->|"CLI IPC v8.0\n(持久连接 · 同用户 NamedPipe/UDS)"| SERVE["velod --environment paper|testnet|mainnet [--live]\n单线程 Tokio LocalSet (实时服务端)"]
    CLI <-->|"CLI IPC v8.0 (DaemonInfo能力探测 · 单作业专用双向会话)\n最小白名单自动托管独立回测服务端"| BT_SRV["velod --environment backtest\n独立回测服务端 (零实盘凭据 · 零 LiveNode)"]

    subgraph LivePath["Live / Paper (实时 velod 进程 · Nautilus LiveNode)"]
        SERVE --> MANUAL["VeloManualDesk (impl Strategy)\nLive/Paper 手动下单·改撤·平仓"]
        SERVE --> NUKE["Stateless Nuke (账户级紧急处置)\n并发冻结 · 全域撤单 · 原归属强平"]
        SERVE --> GUARD["VeloRiskGuard (薄动态护栏 + OpenOrderReserve)\n直读 Portfolio/Cache · 派生汇总缓存"]
        MANUAL --> GUARD
        TS_L["TsStrategyBridge (impl Strategy)\nThreadIsolatedDriver (全有界协议)"] --> GUARD
        TS_L <-->|"有界输入/输出/控制 Channel (零序列化)\n冷查询限时接收"| TS_THR["专属 OS 线程 velo-strat-N\nTsStrategyCore (V8 Isolate + Watchdog + OomGuard)"]
        GUARD --> NLIVE["Nautilus LiveNode\nDataEngine / RiskEngine / ExecEngine / Cache / Portfolio"]
        NLIVE <-->|"Live: HyperliquidAdapter\nMass-Status 对账 · 双队列 ActionWriter · DMS"| HL["vendor/nautilus-hyperliquid"]
        NLIVE <-->|"Paper: 共享配置/模块工厂 + VirtualClock"| SIM_P["Nautilus SimulatedExchange\n+ 单一资金费结算模块"]
    end

    subgraph BacktestPath["Backtest / Opt (独立 backtest velod 进程 · Nautilus BacktestEngine)"]
        BT_SRV --> JM["BacktestJobManager\n有界宿主预算 · 协作取消 · 强哈希只读 LRU 缓存"]
        JM --> RPL["crates/replay (纯历史数据加载)\n单遍 RowGroup 裁剪 + L2 Diff"]
        RPL --> BENG["Nautilus BacktestEngine\n(单作业隔离 · 回收后归还配额)"]
        TS_B["同一份 TsStrategyBridge\nSyncDirectDriver (同线程同步)"] <--> BENG
        BENG --> SIM_B["同一套共享配置/模块工厂\nSimulatedExchange + 单一资金费结算模块"]
    end
```

## 核心 Crate 与职责（目标 9 成员 / 2 二进制）

| Crate / App | 职责与核心特性 | 严格边界约束 |
| --- | --- | --- |
| `apps/cli` (`velo`) | 100% 纯客户端：自动托管 4 环境单例 `velod`（`mainnet`/`testnet`/`paper`/`backtest`）、持久 IPC v8.0、REPL、`--watch`、`backtest`/`bt` 流式作业与原子分块导出 | 零 V8、零 Parquet、零引擎、零交易所 SDK |
| `apps/velod` (`velod`) | 全仓唯一服务端与唯一链接 V8 的二进制：实时模式（Live/Paper + `VeloManualDesk` + 账户 `nuke` + 组装独立线程 TS 驱动）与物理独立的 `backtest` 回测服务端模式 | 实时与回测按进程、端点与最小环境变量白名单硬隔离；零交互式 Replay 状态机 |
| `crates/velo-command` | 类型化 `clap` `Command`（无 Replay）、CLI IPC v8.0（`DaemonInfo` 能力协商与回测作业/流式/分块/取消消息）、`RolePlan`、`data_dir` 与工作区策略发现 | 零引擎、零 V8、零 `strategy_wire`、零直接 `rmp-serde` 依赖 |
| `crates/velo-storage` | 极简无 SQLite 持久化：`risk-<env>.json`（原子覆写）+ 异步有界（8,192 槽非阻塞丢弃计数）`audit-<env>-YYYYMMDD.jsonl`（UTC 零点轮转） | 零 `rusqlite`、热路径零阻塞磁盘 I/O |
| `crates/velo-engine-core` | 三模式共享引擎核心：`TsStrategyBridge`（仅依赖驱动 trait）、`VeloRiskGuard` + `OpenOrderReserve`、`VeloManualDesk` + `Amount` 换算、`BacktestRunner` + 单一资金费结算模块 | 零 `nautilus-live` / `nautilus-hyperliquid` / V8；零平行仓位账本 |
| `crates/velo-ts-runtime` | `TsStrategyCore`（`deno_core` V8 + Oxc + `nautilus-indicators` + 自定义指标 + `OomGuard` + `ExecutionWatchdog` + 数值 V8 视图 + `DataView` 二进制 op） | 零 `nautilus-live` / `nautilus-hyperliquid`；仅由 `apps/velod` 组装 |
| `crates/replay` | 纯历史数据加载器：Catalog v1、单遍 Parquet `RowGroup` 时间裁剪、预缓存列索引、可选 `--verify-hash`、多源归并与 L2 增量 Diff | 零 `nautilus-live` / `nautilus-hyperliquid` / V8；零交互回放状态机 |
| `crates/velo-venues-core` | 零网络依赖的 `SimExecutionParams`、Paper/Backtest 共享 `SimulatedVenueConfig` 与模块构造工厂、Hyperliquid L2 Parquet 解码 | 零 `nautilus-live` / `nautilus-hyperliquid` / V8 |
| `crates/velo-venues` | 极薄 `HyperliquidAdapter` + `CredentialsStore` + 账户余额规范化与同代校验 | 单所极薄适配，直接对接 `vendor/nautilus-hyperliquid` |
| `vendor/nautilus-hyperliquid` | 锁定 `=0.69.0` 薄补丁：Mass-Status 对账、双队列 `ActionWriter`（Cancel/DMS/`reduce_only` 优先）、`BatchModify`、`ModifyChain`、可选 `scheduleCancel` DMS 与 `expiresAfter`、代次隔离异步 `recovery_gate` 重试 | 仅保留 HFT 必需底层补丁，不堆 Velo 业务状态机 |

## 已永久移除或明确淘汰的子系统

为保持极简高频与回测-实盘强一致，以下子系统严禁引入或回流：
- SQLite `intent_db` / `rusqlite` / `IntentPersistenceFence` / 启动意图清理器
- 外部 IOC 成交取证引擎、平行 `AccountMirror` / 平行仓位账本与多 DEX 临时 WS 监听
- `smart-orders`（TWAP/Chase/Bracket/Grid）、实盘热重载（`reload`）、云端执行权交接（`handover`）与手写表达式 DSL
- 历史交互式 `Replay` 训练场、独立 `apps/velo-runner` 子进程二进制与跨进程 `strategy_wire` 策略总线
