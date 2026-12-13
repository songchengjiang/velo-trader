# 10 · 完整无头 CLI 验收与交付

**前置：07、09。** 交付一套可单独使用的命令行终端。在没有桌面壳、WebView 或显示器的环境里，操作者应能从空数据目录开始，使用本地纸面账户和已授权的 Hyperliquid 测试账户完成交易、查询、策略、研究和恢复。阶段通过后，11 才开始 VeloUI 开发。[工单依赖](README.md) · [交易契约](../design/execution.md) · [研究与策略契约](../design/market-quant.md)

## 先装一份只有 CLI 的候选版本

1. 从同一源码修订构建并列出 `velo`、`velod`、`velo-runner`、`velo-engine`、`velo-ts-runtime`、`velo-venues` 与 `velo-replay`（注：`engine-dylib` 与 `ts-strategy-host` 已退役，`velod` 直接集成锁定版 NautilusTrader `0.69.0` 且零 V8）。记录工具链、配置与样本的版本。提供一份可重跑的终端快速开始说明，包含启动、选择环境与账户、凭据引用、配对、执行预演、正常停机、恢复和导出诊断。
2. 在独立临时目录启动真实二进制。纸面账户从零建立；测试网使用单独的端点、账本和已授权凭据。用本机可信终端完成配对和需要的人工确认。将终端会话与第二个只读 CLI 同时接入，验证 CLI 自身提供能力发现、用法、出错原因和可机器读取的结果。
3. 在 `apps/velod/tests/step_10.rs` 新增跨进程验收，复用 04～09 的夹具和故障注入。驱动程序调用产品 CLI；场所一侧可以注入行情、成交、断连等测试输入。每个操作都从命令返回值、查询或订阅核对终态。直接读库只作定位问题的辅助证据。

## CLI 能力签收清单

下面按动作列出要从终端观察的结果。把实际命令和 `--help` 示例附在运行记录，供后续桌面开发复用相同契约。

| 能力 | 通过条件 |
| --- | --- |
| 配置、会话与诊断 | 发现服务和支持的能力，选择环境、场所、账户和合约，查看就绪状态、行情时效和恢复进度。分别测试交互终端和脚本调用：结构化结果写 stdout、诊断写 stderr；需要人工确认但没有可信交互端时，命令返回明确的非零退出状态。未配对或已撤权会话请求写入时，签发数为零 |
| 行情、账户和本地查询 | 从另一个 CLI 读取盘口、余额、仓位、活动委托、历史成交、费用及指定请求的状态。使用固定账户、品种和时间范围查询，账户变化的修订号可追踪，断线后取得一致快照 |
| 手动交易与风控 | 运行限价买卖、预演、带预期版本的改单、按单号撤单、只减仓、条件表达式和 `risk ... stop`。展示费用、滑点、规则版本和保护能力。纸面覆盖正常与拒绝；测试网逐项启用有场所证据的能力。没有有效点选来源的 `$click` 拒绝求值，终端可直接输入显式价格完成同一业务操作 |
| 算法与策略 | 用终端提交 TWAP、Chase、Scale、Swarm；查看父子单、预算和到期结果。通过 `strat start/pause/status/set`、本地 `handover` 和一个自定义策略命令，验证参数更新、调度移交、暂停及宿主异常。旧策略代次不能派发新单 |
| 历史与研究 | 导入或选择本地样本，执行交互回放 `replay`、无头并行回测 `velo bt run` 与统一参数寻优 `velo bt opt`（含 `--split` 训练/验证/留出切分与 `--metric sharpe` 等）。按运行 ID 或 `--json` 输出读取数据覆盖、假设、净收益、回撤与样本外结果；倍速和并行度变化后保持可重现。研究进程仅持有纸面能力 |
| 日常处置与恢复 | 对已受理单断线后按原 ID 查询；用 `nuke --all` 查看确认范围、撤单和只减仓的逐项进度、残仓及锁存，再按授权复位。通过终端执行备份或恢复操作、查看对账差异、导出脱敏诊断。恢复旧备份后，旧确认和旧代次均不能发单 |

## 三个贯穿场景

1. **纸面交易日。** 用 05 的 1,000 USDC 夹具，在主终端预演并提交买 0.010 BTC、限价 50,000。第二个 CLI 应看到相同的客户单号。成交 0.004 后撤余 0.006，再按 51,000 卖出 0.004。用两次独立查询核对最终状态：两笔成交、费用合计 0.20 USDC、净仓和活动挂单为零、抵押余额 1,003.80 USDC。另起一次运行，在发送后丢回执、终止服务并重启，验证场所未多一笔委托。
2. **量化工作日。** 用同一清单分别以 1 倍、10 倍回放，再运行单策略回测与 09 的 42 组参数寻优。用 CLI 读取两份规范化轨迹摘要及结果，辨别训练、验证和留出区间。加载同一策略版本到纸面账户，热调一项参数、暂停并查询已有子单，保留运行 ID、父单 ID 和参数版本。
3. **单所测试网。** 复用 07 的显式在线入口和限额（注：UX-1 已移除 `velo`/`velod` 的 `--execute` 参数，`testnet`/`mainnet` 默认以只读 `ro` 启动，用 `velo start --environment <testnet|mainnet> --connect` 启用实盘执行，用 `disconnect` 切回只读，执行状态落盘至 `<VELO_DATA_DIR>/state/` SQLite v3）。从终端完成真实的委托、查单、撤单、重启对账与 `nuke --all` 熔断，独立记录只减仓验证、最终敞口和仍处于未知的订单。原生保护单依场所证据单列。无测试账户时先完成纸面、研究与回环模拟测试网（`step_10`）场景，签收状态保持“部分验证”，待有授权测试网窗口时复跑 `scripts/acceptance-hyperliquid-testnet.mjs`。

## 验证入口与交接

### 三平台离线回归

[CI](../../.github/workflows/ci.yml) 在 Windows、macOS、Ubuntu 使用同一执行列表。Cargo 依赖锁定，交易所传输限于回环，测试串行运行。

| 业务链路 | 正常闭环 | 边界与失败 |
| --- | --- | --- |
| CLI 与 daemon | `pr4_single_entry_daemon` 验证启动/状态、同一端点上的多 CLI、停止/重启与环境隔离。`velo-command` 的 IPC 单测验证命名空间。 | `live_shutdown_regression` 验证启动超时和清理。`velod --bins` 验证连接失败后原端点恢复只读。 |
| 品种、行情与账户查询 | `step_02` 验证 CLI 行情及账户结果，`step_10` 场景 2 验证跨终端挂单、成交、持仓和余额。`velod --lib` 验证目录排序和翻页。 | 目录分页测试验证超出末页后返回末页。`velo-command` 校验非法页码，`step_02` 校验需要标的的查询，`velod --bins` 验证只读和断开后的写入拒绝。 |
| Paper 手动交易 | `step_02` 验证预演，`step_10` 场景 2 验证下单、成交、改单、撤单、平仓及另一个 CLI 的账户快照。 | `velo-engine` 的订单规划单测覆盖量价精度及非法参数，`step_10` 场景 2 验证暂停时拒绝开仓。`e2e_paper_amend_only_matches_available_quote_liquidity` 验证两个模拟限价单不能重复消费同一份流动性。 |
| 策略与行情回调 | `step_02` 验证策略文件发现、原生行情回调与指标实例状态，`t1_2_strategy_controls` 验证热参数与生命周期。`candle_burst_observability` 验证 1,000 根已收盘 K 线按序交付。 | `step_02` 覆盖策略超时和同名实例按 ID 控制。`candle_burst_observability` 验证暂停溢出计数和恢复收数，`velod --bins` 验证独立队列的优先顺序及关闭行为。 |
| 历史数据、回放与研究 | `velo-replay` 的 `step_08` 验证同时间戳行的稳定顺序，`step_10` 场景 3 验证交互回放，`headless_backtest` 和 `backtest_opt` 验证并行回测、寻优排序及留出区间。 | `phase4_e2e_backtest_replay_paper` 的指定用例验证错误输入保留原配置，极慢速回放可暂停、恢复和停止。`step_02` 的不同倍速回放对照带有 `#[ignore]`。 |
| 网关、重启与对账 | `step_06` 和 `step_10` 验证重启恢复。`hyperliquid_phase1` 验证终态 IOC 报告归一化，`phase2_live_node` 的两条启动对账用例验证挂单、历史及实际成交，并保留真正开放的部分成交 GTC。 | `step_06` 覆盖读取异常时封闭，`velod --bins` 覆盖降级期间拒绝新风险及恢复就绪。 |

`candle_burst_observability` 全部执行。`phase2_live_node` 和 `phase4_e2e_backtest_replay_paper` 按工作流列出的用例执行。真实场所的重连与对账、授权测试网委托、限流和 Release 性能抽测继续由第 07 和第 10 阶段验收。

以下是实现阶段要建立的验收目标。从仓库根目录执行，使用同一构建的 `velo`、`velod` 与 `velo-runner` 二进制（单入口守护进程通过 `velo start -d` / `velo status` / `velo stop` 托管，无头回测与寻优通过 `velo bt run` / `velo bt opt` 执行）。

```powershell
cargo build --locked --workspace --bins
cargo test --locked -p velod --test step_03 -- --test-threads=1
cargo test --locked -p velod --test step_06 -- --test-threads=1
cargo test --locked -p velod --test t1_2_strategy_controls -- --test-threads=1
cargo test --locked -p velod --test t1_1_smart_orders -- --test-threads=1
cargo test --locked -p velod --test phase2_live_node
cargo test --locked -p velod --test phase3_controller_bridge
cargo test --locked -p velod --test phase4_backtest_engine
cargo test --locked -p velod --test phase4_paper_node
cargo test --locked -p velod --test phase4_e2e_backtest_replay_paper
cargo test --locked -p velo-replay --test step_08
cargo test --locked -p velod --test step_10 -- --list
cargo test --locked -p velod --test step_10 -- --test-threads=1
```

为每个动作保存实际命令、环境、构建版本、正常与失败输出、退出状态、关联 ID 及证据位置。对关键能力只有 AST、帮助文字、测试替身或尚未执行的用例时，回到对应 CLI 工单补齐。将 07 的真实测试网记录与本阶段候选版本核对；适配、签名或订单链发生变化时复跑受影响的在线用例。把支持范围、接口样例、可复用的纸面夹具和已通过的结果写入[实施进度](progress.md)，作为 11～14 的桌面对照基线。
