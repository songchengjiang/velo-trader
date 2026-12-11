# Velo

Velo 的首个交付目标是单交易所的本地命令行工具。`velod` 是无头 Rust 服务，直接集成锁定版本 NautilusTrader `0.69.0`（`high-precision`）的 `LiveNode` 与 `BacktestEngine`，通过 `crates/velo-venues` 隔离交易所插件并驱动 `Live`、`Paper`、`Backtest` 与 `Replay` 全模式同构执行。开发顺序、架构设计与当前实现状态分别见 [分步开发手册](doc/implementation/README.md)、[模块架构总览](doc/design/README.md)、[总体设计第 6.1 节](doc/velo_v2_0.md#61-nautilustrader-内核集成与分发) 和 [开发进度](doc/implementation/progress.md)。

当前本地 IPC 使用 v7.0 协议，由 `velo` CLI 连接 `velod` 支持 `paper`、`testnet`、`mainnet`、`replay` 与 `backtest` 五种隔离环境。阶段 16 规划将同一 `velod` 服务部署到 Linux 云主机，验收 CLI、桌面和独立策略宿主通过 TLS 接入，以及本机与云端之间的账户执行权交接。[云端部署工单](doc/implementation/16-edge-execution.md)

## 构建和检查

在仓库根目录运行。Rustup 通过 `rust-toolchain.toml` 使用 Rust 1.100.1（Edition 2024）。Windows 构建需要 MSVC C++ 工具和 Windows SDK。交易类型、数值范围和品种规则沿用 NautilusTrader `0.69.0` 的高精度 Rust 模型（`high-precision`）。

```powershell
cargo build --locked --workspace
cargo build --locked -p velo-cli -p velod -p ts-strategy-host
cargo fmt --all -- --check
cargo test --locked --workspace
cargo run --locked -p velo-cli -- --help
cargo run --locked -p velod -- --help
```

> 注：原 `crates/engine-dylib` 动态库包装层已在 PR #4（Nautilus 原生架构重构）退役，`velod` 与 `velo-venues` 现直接集成 NautilusTrader `0.69.0` crate；无需再单独构建或拷贝 `engine_dylib.dll`。

## 本地运行

在仓库根目录打开两个终端窗口。第一个窗口启动服务。`--environment paper` 为默认环境：默认连接 Hyperliquid 测试网公开行情并挂载本地 Nautilus `SimulatedExchange`（初始余额 `100000 USDC`）执行模拟撮合；加上 `--offline` 可进入纯离线模拟与固定 3-tick 夹具模式（或搭配 `VELO_PAPER_SIM=1` 启动离线夹具 `LiveNode` + `SimulatedExchange`）。内核初始化且 IPC 端点就绪后，服务会输出 `process_ready`。

```powershell
# 离线 Paper 模拟（无需外部网络）
cargo run --locked -p velod -- --offline

# 在线公开行情 + 本地 Nautilus SimulatedExchange 纸面撮合
cargo run --locked -p velod
```

第二个窗口启动交互 CLI。

```powershell
cargo run --locked -p velo-cli
```

CLI 启动后在 `velo>` 提示符等待输入。用 `query instruments` 查看可用品种。下单时可用 `for <symbol>` 指定本次交易的品种。用 `use <symbol>` 可为会话设置默认品种。离线模拟可交易 `BTC` 永续。

```text
velo> help
velo> help limit
velo> query instruments
velo> use BTC
velo[BTC]> limit buy 500$ at 50000
velo[BTC]> limit sell 500$ at 50000
velo[BTC]> limit buy 500$ at $click
velo[BTC]> exit
```

`help` 在 CLI 窗口列出命令、语法和示例。用 `help limit` 查询单个命令。服务尚未启动时也可以查询。

命令缺少参数时，按回车即可看到该命令的语法和示例。输入 `query` 会列出查询选项，输入 `query order` 会提示订单编号，输入 `limit buy` 会显示完整的限价单写法。CLI 显示诊断和帮助后继续等待输入。服务未启动时，CLI 根据本地语法提供同样的帮助。

```powershell
cargo run --locked -p velo-cli -- help
```

收到成功回复后，CLI 输出包含模拟状态和原命令的确认日志，并用表格显示可用的结果。两条数值限价的结果表展示固定 BTC 永续合约、数量 `0.010 BTC`、限价 `50000` 和名义金额 `500.00000000 USDC`。`velod` 在第一个窗口输出完整的 `command_result` JSON，带 `$click` 的限价在 `result.command` 中保留表达式及其依赖。命令出错时，CLI 将诊断写入标准错误并继续等待输入。输入 `exit`、按 `Ctrl+C` 或发送 EOF 可结束 CLI。在第一个窗口按 `Ctrl+C` 停止服务。[更多买卖示例](doc/implementation/02-command-session.md#买卖命令示例)

可把常用命令保存为本地别名。`alias etc20 buy 20% for ETC` 保存命令，随后单独输入 `etc20` 执行。CLI 发送展开后的命令，使用当前连接的环境和正常风控。用 `alias list` 查看，用 `unalias etc20` 删除，重复保存同名别名会更新命令。别名按用户保存在本地，重启 CLI 后仍可使用。Windows 默认保存到 `%APPDATA%\Velo\aliases.json`，也可通过 `VELO_ALIASES_FILE` 指定文件位置。

脚本可用 `--instrument <symbol>` 指定品种，并将命令写在启动参数中。CLI 收到回复并输出结果后退出。单次调用缺少参数时也会显示相关帮助，并返回非零退出码。PowerShell 中用单引号包住 `500$`。

```powershell
cargo run --locked -p velo-cli -- --instrument BTC limit buy '500$' at 50000
```

两个入口默认选用 `paper` 环境（传入 `--offline` 禁用公开行情，运行离线干跑与固定夹具模式）。Windows 以当前用户和环境选择命名管道，Unix 使用当前用户的私有运行时 socket，可通过 `VELO_IPC_NAMESPACE` 隔离多实例测试端点。进程监督器可在启动服务时传入 `--shutdown-on-stdin-eof`，通过关闭标准输入停机。[阶段 02 工单](doc/implementation/02-command-session.md)

CLI 与 `velod` 使用 IPC v7.0（8 字节定长帧头 + 最大 64 KiB JSON 载荷）。升级时请停止旧进程，使用同一构建版本的 CLI、`velod` 和 `ts-strategy-host`。

## 历史回测（`backtest`）与 L2 行情回放（`replay`）

`backtest` 与 `replay` 共用 `crates/replay`（`velo-replay`）三层流式 Parquet 管线（`reader` → `decode` → `batch`）与 `velod` 内的 Nautilus `BacktestEngine`（`BookType::L2_MBP`，通过 `VenueRegistry::build_simulated_venue` 复用与实盘一致的净额持仓、保证金及 1.5 bps Maker / 5.0 bps Taker 费率模型）。

- **`--environment backtest`**：全速分块流式回测（`backtest` / `bt` 命令），完成后输出结构化 `BacktestSummary`（起止时间、帧数、期初/期末余额与权益、已实现/未实现盈亏、总手续费、成交笔数、最大回撤、期末未提交指令数）。
- **`--environment replay`**：按倍速节流的逐帧流式回放（`replay` 命令），支持 `pause` / `resume` / `stop` 以及交互式手工下单与 TS 策略挂载。

输入 Parquet 文件的 `time` 列为 Unix 毫秒 `int64`，`levels` 列依次包含买档和卖档，每档包含 `px`、`sz` 小数字符串及 `n` 整数。输入行须按 `time` 升序排列，相同毫秒按文件行序推进。

```powershell
cargo build --locked -p velo-cli -p velod -p ts-strategy-host

# 全速历史回测服务
cargo run --locked -p velod -- --environment backtest --execute

# 或按倍速交互回放服务
cargo run --locked -p velod -- --environment replay --execute
```

在另一个终端窗口启动对应环境的客户端：

```powershell
# 回测客户端
cargo run --locked -p velo-cli -- --environment backtest
```

```text
velo> backtest input "C:\Market Data\hyperliquid-btc-perp-l2-2024-01-01-time-levels.parquet" from 1704067200000 to 1704153600000 latency 0
velo> backtest account 10000.00
velo> strat start observe_btc for btc
velo> backtest start
velo> backtest status --watch
velo> query positions
velo> query fills
```

```powershell
# 回放客户端
cargo run --locked -p velo-cli -- --environment replay
```

```text
velo> replay status
velo> replay input "C:\Market Data\hyperliquid-btc-perp-l2-2024-01-01-time-levels.parquet" from 1704067200000 to 1704153600000 speed 1000
velo> replay account balance 10000.00
velo> replay start
velo> replay status
velo> replay status --watch
velo> query quote
```

`velod` 启动 `backtest` 或 `replay` 时初始化 `BacktestJobManager`，初始状态为 `idle`，默认模拟初始余额为 `10000 USDC`（可通过 `backtest account [balance] [USDC] <金额>` 或 `replay account balance [USDC] <金额>` 覆盖）。`input` 校验文件结构和 `[from, to)` 左闭右开时间窗口后进入 `ready`。建议在 `backtest start` / `replay start` 前先用 `strat start` 预挂载 TS 策略，由 `BacktestEngine::add_strategy` 在首帧前装配完成以保证零漏帧（含 Frame 0 与 `on_start` 指令）。回放暂停期间也可挂载策略或受理手工委托。

`replay pause` 在完整帧边界冻结行情进度；`replay resume` 从下一帧继续，等待节奏扣除暂停时间，暂停期间产生的回执会被缓存不丢失。`stop` 可停止运行或暂停中的作业并保留输入配置，再次 `start` 从窗口起点按当前余额和空仓重新运行。`status --watch` 在作业结束后返回提示符，按 `q` 或 `Ctrl+C` 可退出观察而服务端继续运行。

历史执行路径与实盘/纸面共用同一套 `VeloManualDesk` + `VeloStrategyBridge` + `OrderPlanner` + `RiskAdmissionGate`。`BridgeMode::Backtest` 严格执行**两阶段帧边界 + `NextFrameCommandBuffer` 下一帧撮合协议**：

- **Phase A（`on_book_deltas`）**：将上一帧（或满足可选 `latency <ms>` 延迟）缓冲在 `NextFrameCommandBuffer` 中的指令提交给应用了当前帧 L2 盘口的 `BacktestEngine` / `SimulatedExchange` 撮合，并暂存当前帧盘口增量。
- **Phase B（`on_quote`）**：向 TS 策略同步交付 Phase A 的订单/仓位回调以及当前帧盘口与报价，并将本帧新发出的委托缓存在 `NextFrameCommandBuffer` 中等待下一帧（同时在 `RiskAdmissionGate` 预占敞口）。
- **期末防虚构成交**：数据流结束时，留在 `NextFrameCommandBuffer` 中的末帧指令绝不提交撮合，释放对应风险预占并在摘要 `pending_unsubmitted_commands` 中如实计数。

回测与回放均支持手工与 TS 策略的市价单、GTC/IOC/ALO 限价单、条件触发单、批量 `ctx.trade.batch`（`SubmitOrderList`）、改单、`cancel` 与 `cancel all`，并通过 `query order <ID>`、`query orders`、`query history`、`query fills`、`query positions` 和 `query balance` 返回标准 Nautilus 报告与账户状态。`velod` 的 `--max-order-notional`、`--max-market-exposure`、`halt`、`resume` 与 `query risk` 同样适用于历史作业。原生 TWAP、杠杆/保证金调整等仅实盘扩展命令在历史模拟环境会返回明确不支持错误。

## 运行 TypeScript 策略

在仓库根目录运行 `cargo build --locked --workspace`。示例 `observe_btc` 是只读策略，可以在 `paper`、`testnet` 和 `mainnet` 运行。`paper` 按顺序回放三组固定的 BTC 报价和公开成交。测试网和主网支持订阅所选 Hyperliquid 永续或现货品种的公开行情。

如果此前用同一版本的代码只构建了 `velod`，在同一 Cargo 目标目录和构建配置下执行 `cargo build --locked -p ts-strategy-host` 即可补齐宿主。升级代码后，用同一次构建生成的 `velod` 和宿主启动策略。

Paper 服务就绪后，在仓库根目录打开另一个 PowerShell 窗口，用 `--workdir examples` 启动 CLI。

```powershell
cargo run --locked -p velo-cli -- --workdir examples
```

`--workdir <目录>` 为当前 CLI 会话或单次命令指定一个已有的目录。Velo 从其中的 `strategies/*.ts` 发现策略，从 `indicators/*.ts` 发现自定义指标。用 `strat list` 和 `indicator list` 查看可用文件。启动策略时，把去掉 `.ts` 的文件名传给 `strat start <name>`。

```text
strat list
indicator list
strat start observe_btc for btc candle 1m
strat status
strat pause observe_btc
strat resume observe_btc
strat stop observe_btc
```

使用测试网或主网公开行情时，为 `velod` 和 CLI 加上同一个 `--environment testnet` 或 `--environment mainnet`。公开行情无需提供账户信息。

按策略名启动时，若当前 CLI 已通过 `use <symbol>` 选中品种，可以直接运行 `strat start observe_btc`。同时指定 `for <symbol>` 时使用显式品种。两者都未指定时会提示选品，策略不会启动。后续的 `use` 只改变 CLI 会话选中的品种，已运行策略沿用启动时的品种。

每次 `strat start` 都创建一个实例，由同目录的独立 `ts-strategy-host` 子进程运行。可以并行启动同一策略的多个实例。同品种的在线实例共用一条 Hyperliquid WebSocket 连接，各自接收已订阅的回调及指标输入。

`strat status` 显示活跃实例和留存故障实例的状态快照，包括 Run ID、绑定品种和回调计数。`Quotes`、`Trades`、`Books` 和 `Bars` 分别统计实例成功处理的报价、公开成交、盘口更新和收盘 K 线。`Candle Interval` 显示实例订阅的周期。用 `strat status <run-id>` 查看单个实例的最近日志。

`strat status --watch` 每秒刷新一次，可以按策略名或 Run ID 筛选，例如 `strat status <run-id> --watch`。全屏监看时按 `q` 立即退出。按 `:` 打开带闪烁光标的单行命令栏，按 `Esc` 返回监看，用 `:q` 加回车退出。行模式下，标准输入可用时，输入 `q` 并回车退出。`Ctrl+C` 也可停止监看。交互式 CLI 返回提示符，单次命令调用退出。

可以用 Run ID 精确执行 `strat pause`、`strat resume` 和 `strat stop`，用 `*` 批量操作符合条件的实例。按策略名控制时需要只有一个同名活跃实例。

`strat stop` 成功时会等到宿主退出，再将该实例从状态列表和按名称或 Run ID 的查询结果中移除。停止命令的回执会显示最终的 `stopped` 状态和日志。`velod` 在内存中合计保留最近 32 个已结束实例的记录。已停止实例保留策略名、品种、周期和原 Run ID 供重启，故障实例保留状态和诊断日志。

用 `strat start <run-id>` 重新启动仍有记录的已停止或故障实例。启动时从原工作目录读取当前的策略文件、沿用原品种和周期，并分配新 Run ID。添加 `for <symbol>` 或 `candle <interval>` 可更换本次运行的品种或周期。Run ID 在保存它的 `velod` 进程内有效。

`velod` 通过 Nautilus `LiveNode`（实盘与在线 Paper）的 `Controller` 动态热插拔挂载 `VeloStrategyBridge`，或在历史模式下通过 `BacktestEngine::add_strategy` 预挂载同一桥接策略。行情经 Nautilus `DataEngine` 分发至桥接策略，按 TS 宿主启动时上报的回调及指标订阅筛选，再通过子进程管道按回调顺序转发。每个在线实例独立消费，分发队列有界保护，慢消费者不会阻塞 `LiveNode` 事件循环；某个实例落后超限时进入 `faulted`，其他实例继续运行。行情断开时通过 `OrderGate`（`market_gate`）及时反映并阻止依赖新鲜行情的新开仓，从暂停恢复后从下一条新事件开始接收。CLI 报价查询和下单换算读取 Nautilus `Cache` 与场所扩展查询。

CLI 退出后策略继续由 `velod` 管理。省略 `--workdir` 时，策略目录由 `VELO_STRATEGY_DIR` 指定，默认为 `examples/strategies`。自定义指标目录由 `VELO_INDICATOR_DIR` 指定，默认先查 `.velo/indicators`，再查 `examples/indicators`。两个默认目录存在同名指标时，沿用 `.velo/indicators` 中已注册的文件。[策略模块实施方案](doc/implementation/09-strategies-algos.md)

### 策略行情

四种行情回调都是同步的。`on_quote` 接收买一卖一，`on_trade` 接收公开成交，`on_book_deltas` 接收 NautilusTrader 的 L2 盘口事件，`on_bar` 接收已收盘的 K 线。开盘时刻保存在 `Bar.ts_event`，周期包含在 `Bar.bar_type` 中，例如 `BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL`。

盘口默认使用 `l2Book`。可用 `--book-feed l2` 改用紧凑盘口。两种盘口都由适配器输出以 `CLEAR` 开始的完整价位快照。

```powershell
cargo run --locked -p velod -- --environment mainnet --book-feed l2
```

定义 `on_bar` 并在启动时传入 `candle <interval>`，即可为实例订阅一个 K 线周期。同品种同周期的多个实例共用一条交易所订阅，最后一个订阅实例停止后取消订阅。支持 `1m`、`3m`、`5m`、`15m`、`30m`、`1h`、`2h`、`4h`、`8h`、`12h`、`1d`、`3d`、`1w`、`1M`。

```typescript
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_book_deltas(ctx, book) {
    ctx.log(`${book.instrument_id} book=${book.deltas.length}`);
  },
  on_bar(ctx, bar) {
    ctx.log(`${bar.bar_type} close=${bar.close} volume=${bar.volume}`);
  },
});
```

把示例保存为 `observe_market.ts` 后，可以启动两个实例，分别接收 BTC 的 1 分钟和 5 分钟 K 线。

```text
strat start observe_market for btc candle 1m
strat start observe_market for btc candle 5m
```

### 策略指标

在策略顶部的 `indicators` 中声明指标。SDK 的 `Indicators.` 提供 NautilusTrader 0.69.0 原生指标的名称、参数和结果类型补全。宿主在调用策略回调之前更新对应指标，预热完成后可通过 `ctx.indicators.<名称>.read()` 读取结果。

```typescript
import { Indicators, VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  indicators: {
    ema20: Indicators.ema({ input: "bar", period: 20 }),
    rsi14: Indicators.rsi({ input: "bar", timeframe: "1h", period: 14 }),
    spread: Indicators.spread_analyzer({ input: "quote", capacity: 100 }),
  },
  on_bar(ctx) {
    const ema = ctx.indicators.ema20.read();
    const rsi = ctx.indicators.rsi14.read();
    if (ema && rsi) ctx.log(`EMA20=${ema.value} RSI14=${rsi.value}`);
  },
});
```

用 `strat start <name> for btc candle 1m` 启动时，EMA 继承分钟周期，RSI 使用小时周期。指标和策略回调共用匹配的订阅，每个策略实例维护各自的指标状态。小时线更新 RSI，主周期分钟线触发 `on_bar`。如果策略没有指定 `candle`，为每个 K 线指标显式填写 `timeframe`。

把下列代码保存到 `--workdir` 指定目录的 `indicators/quote-spread.ts`，即可在 `indicator list` 中看到该指标。

```typescript
import { VeloIndicator } from "@velo/strategy-sdk";

export default VeloIndicator({
  input: "quote",
  create() {
    return {
      update(quote) {
        return { value: Number(quote.ask_price) - Number(quote.bid_price) };
      },
    };
  },
});
```

在同一工作目录的策略中写 `import QuoteSpread from "@velo/indicators/quote-spread"`，然后在 `indicators` 中加入 `spread: QuoteSpread()`。启动策略时，宿主按名称加载该指标。也可用 `indicator register <name> <file.ts>` 导入外部文件，保存到 `--workdir` 下的 `indicators`，或省略 `--workdir` 时使用 `VELO_INDICATOR_DIR` 或 `.velo/indicators`。

`VeloIndicator` 支持 `bar`、`quote`、`trade` 和 `book_deltas` 输入。指标可以使用 `inputs` 声明多路具名输入，此时同步的 `update(name, event)` 收到输入名称和对应的行情。自定义指标返回 `undefined` 时保留最近一次结果，首次产出前 `read()` 返回 `undefined`。

单路 K 线自定义指标可以在调用工厂时用 `{ timeframe: "1h" }` 覆盖周期。多路指标可以用 `{ timeframes: { slow: "1h" } }` 覆盖名为 `slow` 的 K 线输入。每个宿主最多维护 64 个原生指标，指标窗口上限为 16384，各指标的原生限制仍适用。

#### 均线交叉示例

[`sma_crossover.ts`](examples/strategies/sma_crossover.ts) 使用 SMA3 和 SMA5。上穿时买入，下穿时仅减去本实例买入且仍持有的数量。独立的 [`close-change.ts`](examples/indicators/close-change.ts) 计算相邻收盘价的百分比变化。

Paper 服务就绪后，从仓库根目录用 `cargo run --locked -p velo-cli -- --workdir examples` 启动 CLI，再依次运行以下命令。

```text
strat list
indicator list
strat start sma_crossover for btc candle 1m
strat status sma_crossover --watch
```

示例默认每次买入 `0.001` BTC。Paper 的内置回放只有三根 K 线，状态日志会显示收盘变化和均线预热进度。策略在慢均线完成预热、观察到真实交叉后才发送交易请求。连接实盘账户时，示例会在启动时检查所选品种为空仓，以便按本实例的成交记录计算只减仓卖出的数量。

### 策略查询

`ctx.query` 在同步回调内直接返回查询结果。用 `strat start inspect_market for btc` 运行查询示例。

```typescript
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const instrument = ctx.query.instrument();
    ctx.log(`${instrument.instrument} tick=${instrument.price_increment}`);
  },
});
```

| 查询 | 方法 | 省略品种时 |
| --- | --- | --- |
| 报价、品种资料、资金费、杠杆和原生 TWAP 历史 | `quote`、`instrument`、`funding`、`leverage`、`twap` | 实例绑定的品种 |
| 余额、仓位、挂单、单笔委托、历史委托和成交 | `balance`、`positions`、`orders`、`order`、`history`、`fills` | 服务配置的整个账户 |
| 品种列表、服务状态、未决操作和风控状态 | `instruments`、`status`、`pending`、`risk` | 分页品种列表或服务状态 |

账户查询使用 `velod` 当前环境的账户。价格、数量、纳秒时间戳和大型数字 ID 以字符串传递。查询失败时抛出异常，服务错误带有 `code`。同一回调的查询等待总预算为 5 秒，耗尽后抛出 `strategy_query_timeout`。策略代码和 IPC 响应另有 1 秒预算，超时后实例进入 `faulted`。等待查询期间，其他策略可以继续运行，当前实例随后按顺序处理等待交付的行情。[SDK 类型定义](packages/strategy-sdk/index.ts)

### 策略交易

策略交易使用实例绑定的品种和 `velod` 当前账户。测试网和主网以 `--execute` 启动服务后可提交交易。以公开行情模式启动时，策略仍可运行、接收行情并查询当前环境可用的数据。Paper 的交易请求始终走模拟执行路径，回执中的 `simulated` 为 `true`。

`ctx.trade` 的方法全部返回 `Promise`。在同步的 `on_start`、行情、订单和仓位回调中可以发出交易请求，并用 `.then()` 和 `.catch()` 处理回执。停止时先处理该实例已发送请求的回执，再调用同步的 `on_stop`。`on_stop` 支持用 `ctx.trade.cancel({ order_id })` 撤销实例绑定品种的一笔指定委托，停止流程会等待撤单结果。

`order_preview` 在 `on_start` 中提交一次 Stop Limit 买单。示例数量为 `0.001`，触发价为 `51000`，触发后的买入限价为 `51100`，三个参数均可在源码中修改。Paper 记录模拟委托回执。测试网和主网以 `--execute` 启动时，由交易所等待触发并处理限价单，策略日志记录提交回执中的状态和订单 ID。[示例源码](examples/strategies/order_preview.ts)

```text
strat start order_preview for btc
strat status <run-id>
strat stop <run-id>
```

`strat stop` 会让 `order_preview` 按提交回执中的交易所订单 ID 检查并尝试撤销本次运行的挂单。已结束的委托记录交易所状态。Paper 只记录模拟提交。若提交结果未知且缺少已确认的交易所订单 ID，或交易所未确认撤单，宿主仍会退出，`strat stop` 返回 `strategy_stop_failed`。用 `query order <order-id> for btc` 核对已知委托的交易所状态，仍在挂单时可用 `cancel <order-id> for btc` 撤销。

下单方法包括 `market`、`limit`、`stop`、`take`、`scale`、`batch`、`twap` 和 `trailing`。`batch` 将 1–50 笔独立订单打包为单条 WebSocket 批量动作发送（仅消耗 1 枚 WS 速率令牌），但各腿在交易所独立撮合或拒单（非全有或全无原子成交）；批量止损腿必须显式指定 `amount`（需要动态整仓止损时使用单笔 `ctx.trade.stop` 并省略 `amount`），批量市价腿的 `slippage_bps` 与单笔一致限制为 `0..=10000` bps 并按滑点上限计入本地敞口预算。订单和仓位管理使用 `amend`、`cancel`、`cancelAll`、`cancelTwap`、`close` 和 `protect`。`cancelAll` 会撤销绑定品种的挂单，`close` 和 `protect` 操作该品种的账户净仓。

一次回调正常结束后，在线和 Paper 模式会并发派发已就绪的交易（线上单实例默认最多缓冲 128 个待处理请求，模拟模式默认 8 个，可通过 `VELO_STRATEGY_PENDING_TRADES` 调整）。回测和回放模式按请求顺序串行派发并缓冲至下一帧，保持模拟盘口深度的确定性分配。要让第二笔等第一笔成功返回，在第二笔的选项中传入 `after: first`，其中 `first` 是同一实例里 `ctx.trade` 直接返回的 Promise。

```typescript
const first = ctx.trade.limit({ side: "BUY", price: firstPrice, amount: "0.001" });
const second = ctx.trade.limit({ side: "BUY", price: secondPrice, amount: "0.001", after: first });
```

限价单已挂单即可满足依赖。要根据实际成交派发后续委托，可以在 `on_order_event` 收到对应的 `OrderFilled` 后提交。依赖失败、结果未知或批量请求存在拒单、未确认或 IOC 余量被撤销（包含部分成交后余量取消的 `canceled` 腿）而未全部确认时，后续请求返回 `strategy_trade_dependency_failed`。等待交易所回执期间，策略可继续接收行情。暂停会拒绝尚未派发的请求，已派发的请求继续由服务跟踪。收到 `order_outcome_unknown` 时，使用错误中的委托标识及订单查询核对结果。[交易类型定义](packages/strategy-sdk/index.ts)

Hyperliquid 执行连接断开或正在对账时，CLI 和 TS 的新委托会分别收到 `execution_disconnected` 或 `execution_recovering`，包括减仓、平仓和改单或保护单替换。订阅行情回调或指标输入的 TS 实例在行情流断开时也会收到 `strategy_market_disconnected`。TS Promise 拒绝携带对应的 `request_id`。排队的未发送委托在连接丢失时作废，恢复后仅接受新请求。已交给传输层且结果未知的请求沿用原标识对账。普通撤单仍沿用其独立回执。

### 订单和仓位回调

在实盘（`testnet` / `mainnet` `--execute`）、在线 `paper` 以及 `backtest` / `replay` 模式下，策略实例均通过同一 `VeloStrategyBridge` 接收 Nautilus 原生执行回调：同步的 `on_order_event` 接收订单事件，同步的 `on_position_event` 接收仓位事件。所有事件都按运行 ID（`StrategyId`）和绑定品种路由，在对应回调里按 `event.type` 区分。

| `event.type` | 触发条件 |
| --- | --- |
| `OrderAccepted` | 收到交易所接受报告，或由已确认的后续状态或成交确认接受 |
| `OrderTriggered` | 收到 Nautilus 支持的限价条件单触发状态 |
| `OrderFilled` | 收到归属该委托的一笔私有成交，每笔部分成交单独触发 |
| `OrderCanceled` | 交易所确认取消，包括可确认的 IOC 未成交余量 |
| `OrderRejected` | 交易所明确拒绝提交 |
| `OrderDenied` | 执行连接、对账或实例的行情连接在本地阻止提交 |
| `PositionOpened`、`PositionChanged`、`PositionClosed` | 归属该策略的成交使其净仓打开、变化或归零。反向穿过零仓时依次触发关闭和打开 |

例如，在 `on_order_event(ctx, event)` 中用 `if (event.type === "OrderFilled")` 收窄类型后，就能读取本次成交的 `event.last_qty` 和 `event.last_px`。价格、数量、纳秒时间和 ID 使用字符串。公开行情 `on_trade` 接收市场成交流。`ctx.query.positions()` 查询账户仓位，仓位回调反映该次运行从已归属成交推导的仓位。[SDK 事件类型](packages/strategy-sdk/index.ts)

策略暂停时跳过回调，服务继续更新该实例的成交与仓位状态，回放/回测中暂停期间的订单回执会保留并在恢复后结算。重连时按成交 ID 去重，现有近期成交核对可以补入新发现的成交，这些 `OrderFilled` 的 `reconciliation` 为 `true`。回调范围取决于交易所提供的委托标识与私有报告。TWAP、交易所原生追踪委托以及无法归属的外部手工成交没有这条策略事件路径。[事件来源和限制](doc/implementation/09-strategies-algos.md#订单与仓位事件)

## Hyperliquid 测试网行情模拟

在第一个窗口启动测试网服务。NautilusTrader 0.69.0 适配器通过测试网公开 HTTP API 加载可用市场及其规格。服务通过 WebSocket 持续订阅 BTC 永续的最优买卖报价，其他市场在需要报价时读取公共盘口。公开行情无需账户。[NautilusTrader 适配器](https://nautilustrader.io/docs/latest/integrations/hyperliquid/) · [Hyperliquid WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket)

```powershell
cargo run --locked -p velod -- --environment testnet
```

服务先输出 `process_ready`，收到可用 BTC 报价后输出 `market_data_ready`。在第二个窗口启动同一环境的 CLI。

```powershell
cargo run --locked -p velo-cli -- --environment testnet
```

```text
velo> use BTC
velo[BTC]> query quote
velo[BTC]> buy 500$
velo[BTC]> sell 0.01
```

`query quote` 在 CLI 用表格显示品种、买一和卖一的价格与数量，以及行情时间戳。上述市价买卖显示估算结果，使用买入卖一价、卖出买一价及测试网合约规格。`velod` 将报价和估算分别记录为 `result.quote` 和 `result.market_estimate`。连接失败或已有报价失效时留意 `market_data_unavailable`，待新鲜报价恢复后重试。要在 `testnet` 的本地端点运行离线模拟，在 `velod` 启动命令后加 `--offline`。[测试网行为与验证](doc/implementation/07-hyperliquid-testnet.md#公开行情模拟)

### 选择测试网市场

测试网行情模拟和下单共用市场目录。CLI 默认以未选品种的状态启动，可以先用 `query instruments [页码]` 列出品种，也可以用 `query instrument <symbol>` 按名称查看价格和数量的最小步长。品种名称忽略大小写。列表把标准永续和 HIP-3 永续排在现货前面，每页最多 50 项，默认第 1 页。用 `use <symbol>` 选中品种，用 `use --clear` 清除当前选择并回到账户查询范围。每个 CLI 窗口独立记住自己的选择。

```text
velo> query instruments
velo> query instrument bTc
velo> use ETH
velo[ETH]> query instrument
velo[ETH]> query quote
velo[ETH]> use --clear
velo> query positions
```

上例使用目录中可用的 `ETH`。也可在启动时用 `--instrument <symbol>` 选择品种，交互和单次命令均支持。离线 `paper` 及 `testnet --offline` 只提供 BTC 永续。[测试网市场语义](doc/implementation/07-hyperliquid-testnet.md#选择市场)

```powershell
cargo run --locked -p velo-cli -- --environment testnet --instrument ETH query quote
```

## Hyperliquid 测试网下单

在仓库根目录的 `.env` 中填写已授权的测试网 API 钱包私钥和实际交易账户的公开地址。这份本地文件已加入 Git 忽略规则。

```dotenv
HYPERLIQUID_TESTNET_PK=<测试网 API 钱包私钥>
HYPERLIQUID_ACCOUNT_ADDRESS=<交易账户的公开地址>
```

从仓库根目录启动服务。`velod` 每次启动测试网下单模式时读取当前目录的 `.env`。已设置的同名进程环境变量优先。

```powershell
cargo run --locked -p velod -- --environment testnet --execute
```

如果启动日志显示测试网 `/info` 返回 `HTTP 403`，可用不带钱包信息的公开请求核对当前连接。账户校验成功后才启用下单通道。 [官方测试网 API](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api)

```powershell
Invoke-RestMethod -Method Post -Uri 'https://api.hyperliquid-testnet.xyz/info' -ContentType 'application/json' -Body '{"type":"meta"}'
```

在另一个窗口直接运行 `cargo run --locked -p velo-cli -- --environment testnet`。未选品种时，`query balance`、`query positions`、`query orders`、`query history`、`query fills` 和 `query order <ID>` 按账户查询。通过 `use <symbol>` 或 `--instrument <symbol>` 选中品种后，这些查询使用所选品种。加上 `for <symbol>` 可为本次查询指定品种，例如 `query orders for BTC`。CLI 以 `ok (testnet)` 确认测试网回复，并用表格显示订单回执或查询结果。[测试网委托与查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

`cancel <OID>` 或 `cancel <0xCLOID>` 撤销当前市场的一笔委托。CLI 收到场所成功回执才显示 `CANCELED`。撤单被拒或结果未知时，用 `query order <原订单编号>` 核对。`query fills` 按查询范围显示最多 50 笔近期成交，从新到旧列出价格、数量和手续费。`query fills for BTC` 查询 BTC 成交。[撤单与成交查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

带 `$` 的下单金额按所选品种的报价币种计算。例如 BTC 永续的 `500$` 表示 500 USDC 的名义金额。永续的保证金和结算币种以交易所规格为准。未选品种时，`query balance` 显示账户余额概览。选中品种或用 `for <symbol>` 指定后，永续使用对应的保证金或抵押品余额口径，现货和结果市场显示钱包币种余额与持有量。`close`、`protect`、只减仓、随单保护、杠杆和保证金操作适用于永续。现货和结果资产的持有量通过买卖调整。

`buy 100$ for BTC` 直接买入 BTC 永续，`limit buy 100$ at 2500 for ETH` 直接提交 ETH 永续限价单，`close 25% for BTC` 按比例减 BTC 永续仓位。显式品种适用于本条命令，并优先于当前会话的默认品种。`cancel all for ETH` 只撤 ETH 永续挂单。

`close all` 在未选品时平掉账户的永续仓位，选中品种时只平该品种。`close all for BTC` 明确只平 BTC 永续。服务提交只减仓市价单并逐品种报告成交；处理结果可通过 `query positions` 确认。撤销已有挂单或原生 TWAP 使用相应的 `cancel` 命令。

可用 `buy 10%`、`limit buy 10% at 50000` 或 `sell 25% reduce` 指定下单比例。普通永续委托按 Hyperliquid 返回的买入或卖出可交易量计算。现货买入按可用报价币余额计算，卖出按可用持币量计算。永续带 `reduce` 时按当前仓位大小计算。下单比例须大于 0% 且不超过 100%，换算数量按品种步长向下取整，继续执行现有风控检查。

以下委托价格和数量以选中 BTC 永续为例。

| 操作 | 命令示例 |
| --- | --- |
| 限价单执行方式 | `limit buy 0.01 at 50000 tif alo` 只挂单。也可指定 `tif ioc` 或 `tif gtc`，省略时默认 GTC |
| 市价单滑点 | `buy 500$ slippage 0.5%` 或 `market sell 0.01 slippage 50bps` |
| 触发单 | `stop sell 0.01 at 49000 limit 48990 reduce` 是止损限价；`take sell 0.01 at 53000 limit 52990 reduce` 是止盈限价。省略 `limit <价格>` 时，触发后按市价执行 |
| 阶梯限价 | `scale buy 0.03 into 3 from 45000 to 47000` 通过交易所批量接口同时提交三个 GTC 限价单。支持 2 至 20 档，价格端点须为符合交易所精度的正数，永续可加 `reduce` |
| 原生 TWAP | `twap buy 0.03 over 10 randomize` 提交由 Hyperliquid 执行的 10 分钟 TWAP。可选 `randomize`，永续可加 `reduce` |
| 追踪止损 | `trailing sell 0.01 by 1.5% activate 52500 reduce` 提交永续只减仓追踪止损。回撤可用百分比或绝对价差，激活价可省略 |
| 订单历史 | `query history` 在当前查询范围内显示最近最多 50 条委托，`query history for BTC` 指定 BTC |

阶梯限价按数量步长分配合约数量。填写报价币名义金额（如 `300$`）时，预算先按档数均分，再按各档价格和数量步长向下取整。CLI 逐档显示成交量、拒单或未确认状态。遇到未确认项，可在所选市场用 `query order <CLOID>` 核对。[阶梯限价规则](doc/implementation/07-hyperliquid-testnet.md#阶梯限价原生-twap-与追踪止损)

原生 TWAP 回执返回 TWAP ID。用 `query twap` 查询所选市场的 TWAP，用 `cancel twap <TWAP ID>` 撤销。追踪止损回执返回普通订单号，可用 `query order <OID>` 和 `cancel <OID>` 管理。两种委托都接受显式数量、报价币金额或百分比。金额在提交时按买一或卖一换算为固定数量，实际成交额随执行价格变化。[原生 TWAP 与追踪止损](doc/implementation/07-hyperliquid-testnet.md#阶梯限价原生-twap-与追踪止损)

| 操作 | 命令与结果 |
| --- | --- |
| 批量撤单 | `cancel all` 撤销当前账户快照中所选市场的挂单，显示确认、拒绝、未知和未发送的数量。 |
| 限价改单 | `amend <OID或CLOID> at <价格> size <数量>`。只改价格或只改数量也可以，`size` 指修改后的剩余数量。CLI 返回新 CLOID 供查单。 |
| 全仓保护 | `protect sl 5% tp 10%` 创建或更新随所选永续净仓变化的全仓保护。 |
| 固定数量保护 | `protect 0.01 sl 5% tp 10%` 或 `protect 25% sl 5% tp 10%` 每次新增一组固定数量的只减仓止盈止损单。 |
| 随单保护 | 在市价或限价开仓命令末尾加 `sl <止损价>`、`tp <止盈价>`，可单独指定任一项。 |
| 收益率保护 | `protect sl 5% tp 10%` 或在开仓命令末尾加 `sl 5% tp 10%`。`sl`、`tp` 后的百分比按 Gain／Loss 收益率换算成触发价。 |

`protect` 的仓位百分比必须大于 `0%` 且至多为 `100%`。服务按提交时所选永续的净仓计算数量，并按合约步长向下取整。取整为零时拒绝命令。填写 `100%` 会新增一组固定为当时净仓数量的保护单。

省略数量的 `protect` 只更新全仓保护单。固定数量保护和随开仓单保护各自保留。需要换单时，服务先等待原单的撤单确认，新单可能使用不同的订单号。[仓位保护规则](doc/implementation/07-hyperliquid-testnet.md#批撤改单与仓位保护)

`buy 500$ sl <止损价> tp <止盈价>` 按确认成交数量提交保护单。`limit sell 0.01 at <限价> sl <止损价> tp <止盈价>` 提交交易所原生随单保护，CLI 标记等待成交的保护单。[随开仓单设置止盈止损](doc/implementation/07-hyperliquid-testnet.md#随开仓单设置止盈止损)

服务输出 `testnet_execution_ready` 后可以查询账户。市价单和平仓需要所选市场的有效报价。`close` 提交全仓只减仓 IOC 市价单，`close 0.001` 指定所选合约的数量，`close 25%` 按当前净仓的 25% 换算并向下取整到合约步长。输入 `query positions` 核对成交后的剩余仓位。[平仓规则](doc/implementation/07-hyperliquid-testnet.md#平仓)

| 仓位和账户操作 | 命令示例 |
| --- | --- |
| 查看仓位 | 未选品种时，`query positions` 显示账户仓位和现货持有量。选中永续时查看该品种的标记价、未实现盈亏、保证金方式和杠杆等详情，也可直接用 `query positions for BTC` |
| 查看和设置杠杆 | `query leverage`、`leverage 10`、`leverage 10 isolated`。省略方式时沿用所选永续当前全仓或逐仓设置 |
| 切换保证金方式 | `margin cross`、`margin isolated`。沿用所选永续当前杠杆 |
| 增减逐仓保证金 | `margin add 50$`、`margin remove 50$`。适用于以 USDC 抵押的永续，金额单位为 USDC |
| 按时间查成交和资金费 | `query fills from 1767225600000 to 1767312000000`、`query funding from 1767225600000`。起止时间用 Unix 毫秒；省略 `to` 时查询到当前。无参数的资金费查询使用最近 7 天 |

变更杠杆或保证金方式后，CLI 分别显示请求值和从交易所回读的值。回执显示 `Pending` 时，可用 `query leverage` 核对。[仓位和账户操作](doc/implementation/07-hyperliquid-testnet.md#仓位和账户操作)

测试网下单模式通过实现 Nautilus `CacheDatabaseAdapter` 的极简 SQLite WAL 存储（`VeloIntentDatabase`，内置 `rusqlite 0.44.0` / SQLite `3.55.0`），在启动目录的 `.velo-testnet.sqlite3` 按 `account_id` 隔离维护 3 张最小表（`order_intents`、`account_risk_settings`、`native_order_attempts`）。主网使用同样的文件布局（`.velo-mainnet.sqlite3`）。热路径的行情、仓位与订单状态更新零写盘，由专用后台 FIFO 批量写入线程与独立后台 `PASSIVE` checkpoint 线程落盘，并通过 `IntentPersistenceFence` / `PersistenceBarrier` 异步栅栏保证每笔订单（含 `NormalTpsl` 随单保护与 `SubmitOrderList` 批量单）在发出 WS 帧前其预提交意图已持久化，同时与 EIP-712 签名重叠执行。服务重启和下单 WebSocket 重连后按统一派生的 128 位 `cloid` 核对未决委托，查到状态变化时输出 `order_recovered`。收到结果未知的回执时，用返回的 CLOID 执行 `query order <0xCLOID>`，也可加 `for <symbol>` 指定原品种。自动恢复只查询原单。[恢复行为](doc/implementation/07-hyperliquid-testnet.md#恢复未决委托)

`query status` 显示执行 WebSocket、对账状态及未确认数量。`query pending` 列出当前账户尚无明确场所受理或拒单回执的请求（含普通 CLOID 委托与 `TWAP-UNKNOWN-<seq>` 未确认原生 TWAP 尝试），最多显示 50 条。普通委托可按原 CLOID 核对。原生 TWAP 在场所线缆上不携带 `cloid`，丢失回执（`OutcomeUnknown`）后服务会保守保留未知敞口而绝不启发式自动认领或篡改 SQLite；操作者在所列市场用 `query twap`（或 `query history for <symbol>`）人工核对场所结果后，使用 `resolve twap <seq> <venue-twap-id>` 绑定已确认的真实 TWAP ID（随后按正常终态 + 静默权威仓位同步释放），或使用 `resolve twap <seq> none` 显式确认场所未受理后核销未知预留并标记 SQLite 终态。[丢回执与重启验收](doc/implementation/06-recovery-halt.md#测试网订单恢复切片)

### 开仓限额与账户暂停

测试网执行模式可为当前账户配置单次委托名义金额上限和单品种总敞口上限。两个参数接受正十进制数，以每个品种的报价币种计算。例如 BTC 永续按 USDC 计价。

```powershell
cargo run --locked -p velod -- --environment testnet --execute --max-order-notional 250 --max-market-exposure 1000
```

限额保存在当前账户的本地 SQLite 日志中。新账户默认未设置限额，每次启动可独立更新任一限额，省略的限额沿用保存值。使用 `--clear-risk-limits` 可以清除两个金额限额。品种总敞口计入现有仓位、场所挂单的未成交开仓部分、尚未在场所快照确认的本地开仓委托和本次委托。配置品种限额后，场所数据不可用时拒绝新增敞口。

在 CLI 输入 `query risk` 查看两个限额以及账户是否暂停。`halt` 暂停该账户通过 Velo 发起的新开仓，所有连接到同一服务的 CLI 共用暂停状态。此前已获准提交的委托仍可发往交易所，暂停期间仍可查询、撤单、`close` 和提交 `reduce` 委托。`resume` 恢复开仓许可，未确认委托继续计入敞口。这三条命令选品前即可使用，暂停状态随同一日志跨服务重启保存。[敞口计算与故障验收](doc/implementation/06-recovery-halt.md#测试网风控切片)

## Hyperliquid 主网

开启主网公开行情，另开一个窗口连接 CLI。`use BTC` 后可用 `query quote` 查询报价，`query instruments` 可在选品前使用。

```powershell
cargo run --locked -p velod -- --environment mainnet
cargo run --locked -p velo-cli -- --environment mainnet
```

要启用实盘下单，将主网 API 钱包私钥和授权它的交易账户公开地址填入仓库根目录的 `.env.mainnet`。进程环境中的同名变量优先。API 钱包用于签单，账户地址用于查询余额和仓位。[Hyperliquid API 钱包](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

```text
HYPERLIQUID_PK=<主网 API 钱包私钥>
HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS=<主网交易账户地址>
```

```powershell
cargo run --locked -p velod -- --environment mainnet --execute
```

启动时会在主网核对钱包授权。等 `velod` 输出 `mainnet_execution_ready` 后，CLI 可直接运行 `query balance`、`query positions`、`query orders` 等账户查询。委托可通过 `for <symbol>` 指定单次交易品种，或使用 `use <symbol>` 设置的会话默认品种。主网 CLI 使用 `velo>` 或 `velo[品种]>`，成功回复显示 `ok`。主网订单、风控限额与暂停状态存入 `.velo-mainnet.sqlite3`。主网与测试网各用独立的凭据文件、IPC 端点和日志。`--max-order-notional`、`--max-market-exposure`、`halt` 和 `resume` 同样适用。

主网和测试网的每个 `velod` 执行通道默认最多有 24 个 WS 交易 POST 等待回执，可在启动时用 `--ws-action-inflight <1–100>`（或环境变量 `VELO_WS_ACTION_INFLIGHT`）调整；在 20ms 及以上实盘网络 RTT 的高频并发场景中，可按 `目标吞吐 × RTT` 调高至如 `64` 槽（不超过场所 100 在途上限）以避免窗口成为瓶颈。本地风控提交速率上限默认为 `100/00:00:01`（按**订单腿数**统一计数：单笔、`close`、`close all` 逐仓平仓、原生 `twap` 均计 1 腿，批量 `SubmitOrderList` 按实际腿数 N 腿计入，避免批下单或特殊入口绕过提交速率限额），改单速率默认同样为 `100/00:00:01`，可通过 `--max-order-submit-rate`（`VELO_MAX_ORDER_SUBMIT_RATE`）与 `--max-order-modify-rate`（`VELO_MAX_ORDER_MODIFY_RATE`）按 `<limit>/<HH:MM:SS>` 格式调整；若高频批量策略需要更高稳态订单腿吞吐（例如 10 笔/批 × 33 批/秒 ≈ 333 腿/秒），请同步调高 `--max-order-submit-rate`（如 `400/00:00:01`）。CLI 和所有策略实例共享窗口。一个批量下单（如 TS 策略 `ctx.trade.batch({ orders })` 经 `SubmitOrderList` 打包为单条 WS `order` 动作）、改单或撤单的 WS POST 仅占 1 个名额并消耗 1 枚场所 2,000 msg/min 消息令牌，原生 TWAP、追踪止损及保证金操作的 WS POST 也计入。场所的 100 笔路由上限与消息限速继续独立生效。每个线上 TS 实例最多缓冲 128 个待处理交易，等待 `after` 的交易在依赖成功后才可申请 WS 名额。执行通道待发队列满或等待超时会明确返回未发送。断线时旧连接的待发请求会被拒绝，已发但回执不明的订单按原标识对账。

已发送或写出结果不确定的 POST 在调用方回执超时后继续占用原名额，直到收到对应的场所回执或原连接代次结束。窗口里若全是这类请求，后续请求继续等待各自的发送截止时间。

## 工作区架构与集成测试

当前 Cargo workspace 包含 6 个核心成员 crate 与 1 个 patched 上游适配层：

- `apps/cli`（`velo-cli` / `velo`）：交互式 REPL、单次命令、本地别名与 `--watch` 全屏监看客户端。
- `apps/velod`（`velod`）：基于单线程 `LocalSet` 托管 Nautilus `LiveNode` 与独立线程 `BacktestEngine` 的无头交易服务，内置 `live_host`、`paper_sim`、`backtest_host`、`backtest_manager`、`bridge`、`strategy_supervisor`、`manual_desk`、`order_planner`、`risk_gate`、`intent_db` 等核心模块。
- `crates/velo-command`：DSL 词法/语法解析器、IPC v7.0 分帧与当前用户本地传输、命令/策略/工作区协议。
- `crates/velo-venues`：多交易所插件隔离层（`VenueRegistry` / `VenuePlugin` / `VenueExtension` / `CredentialsStore`），当前内置 `HyperliquidPlugin` 与 `HyperliquidExtension`。
- `crates/replay`（`velo-replay`）：`backtest` 与 `replay` 共用的三层流式历史数据管线（`reader` / `decode` / `batch`）。
- `crates/ts-strategy-host` + `packages/strategy-sdk`：基于 `deno_core`（V8）+ `oxc` + `nautilus-indicators` 的独立 TypeScript 策略与指标运行宿主。
- `vendor/nautilus-hyperliquid`：基于锁定版 `nautilus-hyperliquid = 0.69.0` 的本地 patch（集中于 `src/velo.rs` 钩子：共享 WS 窗口、四道 `OrderGate`、异步 `IntentPersistenceFence` / `PersistenceBarrier`、全仓 `PositionTpsl`、原生 `TrailingStop` 与买单签名限价上限）。

```powershell
# 运行全工作区单元测试与集成测试（含 phase1/2/3/4 架构集成与 E2E 回归）
cargo test --locked --workspace
```

各阶段架构演进与验收实测记录见 [开发进度](doc/implementation/progress.md)。
