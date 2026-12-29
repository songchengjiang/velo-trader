> [!NOTE]
> **Archived Legacy Product/Architecture Document**: This v2.0 document predates both the Lean HFT refactor and the approved Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](design/README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](design/nautilus-native-hft-ts-engine-spec.md) for the current authoritative architecture specification.

# Velo 量化交易终端技术架构设计文档（v2.0）

| 文档属性 | 内容 |
| :--- | :--- |
| **文档版本** | v2.0 技术评审修订稿（待原型验证） |
| **核心命名规范** | CLI 命令：`velo` ｜ 界面描述语言：`VeloUI v1.0` ｜ 脚本后缀：`*.velo.yaml` |
| **架构范式** | CLI-First Headless Core（基于 NautilusTrader 的无头 Rust 内核） + Tauri v2 声明式渲染投影 |
| **目标用户群** | 专业衍生品高频交易员、跨所套利大户、独立量化开发者 |
| **最后更新** | 2026 年 12 月 |

开发时按十个模块拆分。模块职责、部署边界、跨模块接口和端到端联调样例见[技术方案与模块划分](design/README.md)；本文保留产品范围、CLI 语法、VeloUI 格式和发布指标。

开发顺序为单场所完整 CLI（01～10）、单场所 UI（11～14）、多交易所与云端执行等扩展及综合验收（15～18）。阶段 10 和 14 分别签收可独立使用的命令行产品和单所工作台。阶段 16 验收同一套 `velod` 服务在云端运行。工单、交接提示词和实际记录见[分步开发手册](implementation/README.md)。

---

## 一、 产品定位与核心架构演进

Velo 面向加密衍生品交易员和策略开发者，在一个桌面终端中提供手动执行、本地量化和声明式界面。本文描述目标架构、性能与验收条件，已实现能力见[实施进度](implementation/progress.md)。

### 技术评审结论与优先级

**首个交付物从单机、单账户、单交易所起步。** 通过 `velo` 和 `velod` 操作一个 Hyperliquid BTC 线性永续账户，覆盖行情与账户查询、交易、风险处置、恢复、策略和历史研究。纸面用例与测试网接入分别取证。CLI、桌面和独立策略宿主使用同一套命令与订阅协议。首期连接本机 `velod`，阶段 16 增加同一服务的云端部署及远程连接。

| 优先级 | 原方案的关键缺口 | 交付判据 |
| :--- | :--- | :--- |
| P0 资金正确性 | 超时重试可能重复下单；熔断时仍可能成交；端云断线可能出现两个执行者 | 在丢回报、重启和部分成交演练中逐笔对账；未知状态锁住相关风险额度；失去执行权的一端不能签发新单（第三、六章） |
| P0 接入可行性 | 上游版本、二进制边界、盘口语义和 Builder 收费均需独立验证 | 在锁定依赖上跑通订阅、下单、撤单与恢复；首期允许关闭收费（第二、六、七章） |
| P1 界面与性能 | 布局示例须与真实反序列化一致；行情帧、持仓事件和可执行价格精度不同 | 同一份样例通过编译、预览与回读；慢窗口可重同步，交易账本不丢事件；分平台记录延迟分位数（第四、五、八章） |

### 目标产品形态

1. **CLI 作为统一控制入口（CLI-First）：** 下单、拆单、熔断、数据查询、策略控制与界面构建共用 `velo` 命令模型。快捷键、策略和外设只能调用获准的动作；外部 AI 工具只能读取授权上下文与提交界面草稿。
2. **Tauri v2 桌面渲染：** 通过 VeloUI Runtime 将 `.velo.yaml` 映射为原生窗口、布局和分层 Canvas 2D。以 60 Hz 为 UI 阶段的基线，120 Hz 多屏按目标设备单独验证。
3. **第三方 AI 辅助设计：** 从 Rust 类型导出 JSON Schema，供编辑器和模型生成界面草稿。用户可离线校验、预览、审查交易动作，再启用绑定。

---

## 二、 总体系统架构：控制面与数据面严格分离

系统划分为四个逻辑层。改变交易状态的操作统一进入强类型命令处理器。高频行情走批量二进制帧，低频状态与结果可使用带版本的结构化消息。二进制表示可降低编码开销，跨进程复制次数和端到端延迟由原型测量。

```mermaid
flowchart TB
    subgraph Entry["1. 多源交互入口层（统一驱动 CLI 总线）"]
        E1["系统终端 CLI / 内置命令栏"]
        E2["多屏安全快捷键 / Stream Deck"]
        E3["第三方 AI (Prompt Kit / MCP)"]
    end

    subgraph Control["2. 控制面与编译中枢（闭源 Rust）"]
        C1["crates/velo-command\nchumsky DSL · 上下文求值 · Dry-Run · 意图路由"]
        C2["crates/velo-ui\nVeloUI 编译器 · 安全审计 · LayoutDiff · 频道编排"]
    end

    subgraph Kernel["3. 金融与量化无头内核（端云同构 · 共享 crates/velo-engine · 零 V8 的 velod）"]
        K0["apps/velod (零 V8)\nLiveNodeHost / PaperSim / ReplayJobManager / StrategySupervisor"]
        K_ENG["crates/velo-engine\nOrderPlanner / RiskGate / IntentDB / ManualDesk / Bridge / BacktestHost"]
        K1["crates/velo-venues\nVenueRegistry / VenuePlugin / VenueExtension\n(+ vendor/nautilus-hyperliquid/src/velo.rs)"]
        K3["crates/replay (velo-replay)\nreader -> decode -> batch 流式管线"]
        K4["[规划中] crates/local-storage & smart-orders\nDuckDB 分析 / 本地 Chase・Swarm 调度"]
    end

    K2["apps/velo-runner (唯一含 V8 · 依赖 crates/velo-ts-runtime)\n① strategy-host 隔离策略子进程 ② run 无头多核并行回测"]

    subgraph Render["4. 表现与渲染层（[规划中] apps/desktop · Tauri v2）"]
        R1["VeloUI Runtime\n极薄 React 布局投影器 (row / col / tabs)"]
        R2["闭源原子金融组件库\n分层 Canvas 2D (K线 / DOM / 绩效曲线)"]
    end

    E1 -->|"单入口托管 (IPC v7.0) / velo backtest run"| C1
    E2 -->|"已授权绑定"| C1
    E3 -->|"只读上下文 / UI 草稿"| C2
    C1 -->|"ui 子命令 (规划中)"| C2
    C1 <-->|"命令与查询 · 本地 IPC v7.0 或 TLS (规划)"| K0
    C1 -->|"无头回测透传 (零 IPC)"| K2
    C2 -.->|"获准的指标、L2 盘口与 DuckDB 订阅"| K0
    C2 -.->|"低频 LayoutDiff & Tauri Window API"| R1
    K0 <-->|"strategy_wire v1 二进制专线 (专用 UDS/NamedPipe) / 后续 TLS"| K2
    K0 -.->|"订阅 → Tauri 壳 → Channel 展示帧"| R2
    K0 --> K_ENG
    K2 --> K_ENG
    K0 --> K1
    K0 --> K3
    K2 --> K3
    K0 -.-> K4
```

### 架构分层职责明细

| 架构层级 | 核心模块 | 职责与通信机制 |
| :--- | :--- | :--- |
| **1. 多源交互入口层** | `apps/cli`（`velo`，已落地，零 V8）；命令栏、快捷键、Stream Deck、MCP Server（M8 规划中） | 唯一本地用户入口：对实时/预演域先连后启自动托管单例 `velod`（支持多窗口共享与 `velo start|stop|status`），对离线回测通过 `velo backtest run` / `velo bt run` 透传至 `velo-runner run` |
| **2. 控制面与编译中枢** | `crates/velo-command`（已落地）；`crates/velo-ui`（M8 规划中） | 解析 DSL、编解码 CLI IPC v7.0 与 `strategy_wire` v1、管理 `<velo_data_dir>` 与工作区发现；后续 `velo-ui` 编译布局并交给桌面壳 |
| **3. 金融与量化无头内核** | `crates/velo-engine`、`crates/velo-ts-runtime`、`apps/velod`、`apps/velo-runner`、`crates/velo-venues`、`crates/replay`、`vendor/nautilus-hyperliquid`（均已落地）；`local-storage`/`smart-orders`（规划中） | `velod`（零 V8）专注 `mainnet`/`testnet`/`paper`/`replay`；`velo-runner`（唯一含 V8，取代原 `ts-strategy-host`）提供隔离策略子进程与无头全速并行回测；二者共享 `velo-engine` 与锁定版 NautilusTrader `0.69.0`（`high-precision`） |
| **4. 表现与渲染层** | `apps/desktop`（M8 规划中，未启动） | Tauri Rust 壳连接所选 `velod`，向 WebView 投影获准数据。盘口和图表合帧推送，持仓和订单视图订阅带修订号的状态 |

### 2.1 进程、账户与命令入口

`velod` 持有执行状态、签名凭据引用和数据库写连接。同一服务可以运行在交易员本机，也可以部署为云端 Linux 服务器上的无头进程。CLI 发出命令与查询，Tauri Rust 壳维护桌面会话及订阅，独立策略宿主以受限身份订阅行情及账户状态并提交意图。策略宿主可以和云端 `velod` 同机，也可以从另一台机器连接。服务取得单实例锁后恢复账本并和交易所对账，期间显示“恢复中”。风控预占和订单写入按 `(环境, 交易所, 账户/子账户)` 串行处理。执行权覆盖范围取决于签名凭据的实际权限，见 6.3。

阶段 02 用 Windows named pipe 或 Unix domain socket 接通本地 CLI 与 `velod`，传输离线命令和处理结果。接通账户执行时扩展命令、查询和订阅协议。阶段 16 加入显式启用的 TLS 1.3 TCP 入口，沿用消息长度上限和请求语义。在客户端配置中选定端点及预期节点身份。远程握手校验服务证书和服务身份，客户端随后证明持有与目标节点配对的身份凭据，应用请求在 TLS 握手完成后发送。连接与配对相互独立，连接到某个端点只决定会话访问的服务，账户执行权按 6.3 交接。[TLS 1.3](https://www.rfc-editor.org/rfc/rfc9846.html#section-8) · [TLS 服务身份](https://www.rfc-editor.org/rfc/rfc9525.html)

由所有者通过可信的管理入口批准配对，`velod` 按客户端身份、环境、账户、动作与期限签发可撤销的授权。服务端从会话推导权限及账户范围，逐次检查角色与能力。Tauri 按窗口设置 capabilities；策略宿主使用独立身份及策略运行授权。需人工批准的动作仍须在可信终端或受信任桌面界面核对并确认。恢复连接后先用原 `request_id` 核查未确认操作，再按账户修订号和行情订阅代次续订，游标失效时重取快照。签名材料只由取得执行权的 `velod` 读取。[命令、会话与传输设计](design/workspace-runtime.md) · [Tauri 窗口权限](https://v2.tauri.app/security/capabilities/)

### 2.2 交易所适配器与行情有效性

每个适配器提供版本化合约元数据与能力表。NautilusTrader 品种模型和适配器提供原生标识、合约类型、乘数、计价币、结算币、精度、下单约束及场所能力。Velo 记录环境及元数据版本。UI 别名由注册表解析，例如 `HL:BTC-USDC` 映射到 Hyperliquid 的 BTC 线性永续。规则缺失、品种下架或能力不支持时拒单并显示原因。

首期使用 Hyperliquid `l2Book`，每条消息是双边聚合快照，按订阅代次整体替换；不从快照推导逐笔排队位置。后续增量型交易所分别实现快照衔接、序号连续性与重订阅。适配器记录交易所时间和本地单调接收时间。断线、缺序或超过该数据源配置的新鲜度阈值时标记行情过期，终止依赖该行情的开仓预演和提交；重新取得有效快照后恢复。撤单使用订单标识，保留独立通路。[Hyperliquid WebSocket 数据定义](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket/subscriptions) · [Hyperliquid 品种标识](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint)

按场所实际计费口径在同一出站调度器计量 API 配额，给撤单和恢复查询预留预算，界面刷新复用订阅。遇到限频先限制普通下单和轮询，按场所指示退避并报告等待时间。可能已被场所受理的写请求进入 3.5 的查单流程。

### 2.3 展示订阅、精度与背压

行情展示帧头至少含协议版本、订阅 ID、订阅代次、帧序号、快照/增量标志、载荷长度和合约元数据版本。帧格式约定小端、字段宽度与长度上限。前端先验版本、长度和代次，再建立类型化视图。价格与数量仅在绘图时转换为浮点；点击价按品种的价格规则转回定点并在内核重验。窗口重开、切币或检测到增量缺口时丢弃旧代次并请求快照。

每窗口维持有界队列。慢窗口只保留最新完整盘口展示帧；增量积压时合成新快照。成交、委托与资金事件先入账，前端按修订号消费，跳号时取一致快照和后续事件。窗口阻塞不能拖住交易所接收、风控或撤单线程。Tauri Channel 适合有序流式投递；8/16 ms 是可调的显示合批周期，行情源本身的更新频率另行记录。[Tauri Channel 文档](https://v2.tauri.app/develop/calling-frontend/#channels)

### 2.4 高频微交互边界

十字光标、K 线平移、缩放和挂单线拖动预览均在前端按屏幕刷新节奏重绘。用户确认改单时，窗口提交一条绑定订单版本和新价格的命令，显示处理中直至内核回传结果。调整分屏或新增指标只更新布局版本。帧率按 8.3 的设备和负载验收。

---

## 三、 核心引擎一：`velo` 原生 CLI 与策略联动系统

`crates/velo-command` 是所有手动下单、算法拆单、策略控制与风控熔断的唯一调度总线。

### 3.1 量化 DSL 语法与核心能力

采用 Rust `chumsky` 构建强类型 DSL。补全可以返回不完整语法树，提交只接受完整且类型匹配的命令。下表覆盖目标语法，适配器与当前版本开放的能力决定哪些命令可以提交。

| 能力维度 | 语法与机制设计 | 典型命令示例 |
| :--- | :--- | :--- |
| **混合数值表达** | 支持绝对值、相对偏移（`+100`）、百分比（`-1.5%`）、美元名义价值（`5000$`）混合使用 | `velo scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25` |
| **实时行情与指标常量** | 从账户与行情快照读取 `$size`、`$entry`、`$click`、`$atr(14)`、`$ema(20)`、`$vwap`、`$funding`、`$imb(5)`。`$spread` 为买卖价差，`$spread_bps` 为相对中间价的价差 | `velo stop sell at $entry - 1.5 * $atr(14)`<br>`velo limit buy 5000$ at $vwap - 2 * $spread` |
| **以损定仓与条件断言** | 用 `risk`、止损位及品种规则估算数量，`if` 条件在提交时重新求值，失败即拒绝该次请求 | `velo buy risk 500$ stop $click`<br>`velo buy 10000$ if $funding < 0.01% and $spread_bps < 3bps` |
| **算法单与执行域路由** | 支持 `scale`、`chase`、`swarm`、`twap`。命令提交至显式选定的 `velod`，初始配置为本机。阶段 16 的 `--edge` 选择已绑定的云端执行节点，服务按账户的实际执行权受理 | `velo chase buy 50000$ to 0.12% --edge`<br>`velo swarm sell 100% into 40 irregular reduce` |
| **紧急熔断** | `nuke` 锁住增加风险的指令，随后逐账户撤单、平仓并核验，部分失败及剩余敞口持续可见（见 3.5） | `velo nuke --all` |

示例假定当前会话已选定环境、账户、交易所和合约，提交时将它们固化到命令中。独立 CLI 支持显式输入限价和止损价；`$click` 需要有来源、有效期和品种匹配的点选上下文，缺失时提示改用显式价格。桌面窗口焦点或点击价发生变化后，旧确认失效。价格偏移以预演显示的买卖中间价为基准，`reduce` 的仓位百分比以该合约对应方向的可减持仓为基数。缺少数量的保护性止损仅可针对已有持仓，默认使用可减数量并设为只减仓。系统 Shell 下可用单引号按字面传递表达式，例如 `velo limit buy '5000$' at '$vwap - 2 * $spread'`。

### 3.2 Dry-Run 与提交时风控

1. **预演无副作用。** `preview_command` 只读行情、账户与品种规则快照，返回候选语法、求值结果、快照版本、取数时间与有效期。输入时合并请求并丢弃过期响应。按深度估算吃单均价、手续费和滑点，未覆盖的数量单独标示。强平价仅在已覆盖该保证金模式和风险档位时估算，其余显示“不可估算”。
2. **沿用交易模型和单位。** 价格、数量、金额和币种使用 NautilusTrader 类型，数量步长、价格步长、合约乘数、名义价值计算和最小名义额沿用品种模型及适配器规则。Velo 预演明确区分价格、张数、名义金额、比例与 bps，并按用户限价和风险预算选择可执行的价格与数量。线性合约的 `risk` 数量上限为风险预算除以每张的预计止损损失（进出价差的绝对值 × 合约乘数，加双边费用与滑点预算）。止损方向错误、计算溢出、规则缺失或换算汇率过期均拒单。界面显示触发价与估算损失，跳空可能扩大实际损失。
3. **提交重新取数。** 内核在同一账户执行队列内复核会话授权、品种能力、行情和账户新鲜度、价格保护、保证金、单笔及累计敞口、挂单和限频，并将已受理在途单计入敞口。超硬限额直接拒单。人工确认绑定账户、品种、方向、数量和价格保护范围，过期或超出范围需重新预演。价格依赖型开仓在缺数时阻断，撤单仍走独立优先通道。
4. **保护单能力。** 带 `risk ... stop` 的订单只在已验证的交易所原生随单保护能力可用时开放，须验证部分成交后保护数量的覆盖。其他适配器返回“不支持该保护类型”。例如 `chase buy risk @risk_usd stop $click to @chase_bps` 用允许追价的最差入场价计算风险数量，每个子单沿用父单的价格边界。重新连接后分别查询开仓单、保护单及其成交，标出“待触发”“已触发未成交”或“待核实”，并显示未覆盖的持仓量。

### 3.3 与独立 TS 策略宿主（V8 / Rayon）的三向联动

1. **CLI 操控策略与零重启热调参（Command → V8）：**
   * 通过 `velo start` 或 `velo --stdin` 进入会话后，输入 `strat start ./hl_grid -s BTC`、`strat pause *`、`strat status` 管理实例。
   * 参数热更新以版本化快照为单位。执行 `strat set hl_grid -p skew=0.35 -p max_inv=20000` 时，内核一次校验整批参数的类型、单位、边界和预期版本，持久化成功后在两个事件之间整体切换并调用 `onParamChange()`。交易金额沿用 NautilusTrader 的精确十进制字符串表示，策略与 UI 都通过受限接口提交修改。
   * `velo handover BTC-USDC to trailing_atr_exit` 由当前 `velod` 暂停旧策略，核对已有保护单及剩余持仓，再把合约管理权连同新版本号交给目标策略。状态未核清时保持暂停，拒绝旧版本提交的子单。阶段 16 使用云端执行域时，策略交接仍由该域的 `velod` 控制。
2. **策略反向注册原生 CLI 指令（V8 → Command）：**
   开发者通过 `@velo/strategy-sdk` 扩展终端指令。Oxc 转译后，在独立低权限策略进程中加载脚本，由宿主进程通过协议注册命令声明。名称冲突和内置保留字直接拒绝。修改脚本重新生成版本并先在纸面验证，实盘授权绑定具体版本与账户。宿主向脚本提供行情、持仓、参数和提交意图接口，禁止脚本访问任意模块、网络、文件、子进程及密钥。宿主负责管理与 `velod` 的连接和重连，脚本只接收经授权交付的状态。限制进程内存、回调时长和待处理事件数，超限时终止策略、锁住后续意图并报告现存订单。

```typescript
import { registerCommand, type StrategyContext } from "@velo/strategy-sdk";

// 注册后可直接执行: velo delta_hedge 50% --venue bybit
registerCommand({
  name: "delta_hedge",
  description: "按当前 Hyperliquid 净敞口在目标交易所开立等值对冲单",
  args: [
    { name: "ratio", type: "percent", default: "100%" },
    { name: "venue", type: "enum", values: ["bybit", "binance"], default: "bybit" }
  ],
  execute(ctx: StrategyContext, args) {
    // 金额使用 NautilusTrader 的精确十进制表示。解析后的 50% 为 0.5。
    const netDeltaUsd = ctx.portfolio.netExposureUsd("BTC", { venue: "hyperliquid" });
    const notionalUsd = netDeltaUsd.abs().mul(args.ratio);
    if (notionalUsd.isZero()) return;
    return ctx.submitOrder({
      venue: args.venue,
      symbol: "BTCUSDT",
      side: netDeltaUsd.isPositive() ? "sell" : "buy",
      notionalUsd,
      algo: "chase"
    });
  }
});
```

3. **一键多核无头回测、参数寻优与历史演练：**
   * **无头并行回测（已落地）**：`velo backtest run --parquet <path> --from <ms> --to <ms> --strategy <file.ts> [--json]`（别名 `velo bt run ...`）直接透传至无状态 `velo-runner run`，在进程内通过 V8 + Nautilus `BacktestEngine` 全速执行，零 IPC、零 Daemon、跑完即退释放全部内存，天然支持脚本/寻优多核多进程完全并行化（原交互式回测模式与交互式 `backtest` DSL 已移除）。同一时刻先交付已可见数据，再经 `NextFrameCommandBuffer` 在下一帧或设定 `--latency-ms` 延迟之后撮合。
   * **参数寻优（规划扩展）**：`velo opt hl_grid @fast=5..30:5 @slow=50..200:25 --metric sharpe` 将基于无头多进程 `velo-runner run` 按时间划分训练与样本外验证区间。报告记录数据清单与缺口、品种规则、引擎及策略版本、参数、费用模型、时钟与随机种子。候选参数经纸面复验和用户确认后按版本提交到实盘。
   * **交互倍速回放（已落地）**：`velo start --environment replay` 自动托管单例 `velod`（免 `--execute`，零实盘签名权限），通过 `replay input/account/start/pause/resume/stop` 节流回放并支持隔离 `velo-runner` 子进程策略与手工演练。同一份输入重放两次，订单、成交、持仓及摘要须一致。

### 3.4 多屏快捷键、硬件外设与防误触机制

全局快捷键、窗口焦点和物理外设随 UI 阶段交付。独立 CLI 的人工确认使用受信终端展示请求摘要，绑定一次操作和目标范围；阶段 10 用终端完成熔断和复位验收。

* **绑定即编译（Compile-at-Bind）：** SQLite 保存规范化 DSL 和语法版本，绑定与启动时校验并缓存 `CompiledAst`；版本或参数类型变化后重新编译。每次触发按当时的权限和账户状态复核。
* **四级作用域优先级：** `当前窗口/币种局部绑定` > `当前策略专属绑定` > `应用全局绑定` > `可选系统级全局热键`（默认关闭，仅建议绑定紧急 `nuke`）。
* **焦点与武装状态：** 失焦、切换账户或进入输入框时解除窗口武装，拦截交易热键。按 `Esc` 退出编辑后，用户显式武装当前窗口，边框显示已选账户及环境。热键忽略操作系统长按重复事件。
* **原生 Stream Deck 双向联动：** 通过 Rust `elgato-streamdeck`（`hidapi`）直连物理宏键盘，按键直通 `CompiledAst`，并每 250ms 将当前 `@risk_usd`、实时未实现盈亏与策略启停状态渲染至物理按键 LCD 屏。
* **胖手指保护与审计：** 超过人工确认阈值、执行 `nuke --all` 等高影响操作须在受信任界面明确确认目标范围。双击确认绑定同一预览摘要，并要求 1.5 秒内两次独立按下及中间的释放事件。禁止后台自动确认；适用的硬风控限制仍由内核强制执行。审计记录请求标识、来源、脱敏命令与求值、规则版本、处理状态及随后收到的交易所订单号。

### 3.5 订单生命周期、对账与熔断验收

**受理与去重。** 调用方在每次独立操作前生成 `request_id`，请求携带受权的执行代次和截止时间，重试保留原值。在当前执行域，账户执行者按（环境、交易所、账户）串行执行风控，将请求的规范化参数摘要、风险预占和待发送意图放入同一 SQLite 事务。事务成功才能发往交易所。同一作用域、同一 ID 和同一载荷可查询原有处理结果，同 ID 不同载荷报冲突。过期或旧代次请求只可查询，不能启动新发送；去重记录至少覆盖允许的重试窗口，未决意图一直保留到核清。每笔场所订单在发送前分配并持久化稳定的 `client_order_id`，算法子单另关联父命令和子单序号，收到回报后绑定交易所订单号。失联重试沿用原执行域，禁止静默切换。

| 事件 | 账户执行者的处理要求 |
| :--- | :--- |
| 准备发送、请求已递交 | 将准备中、已尝试发送、场所受理和交易成交分别记录。发送前先持久化尝试标记；标记后崩溃、超时或回执丢失均进入 `Unknown` 待对账，保留风险预占。 |
| 接到订单或成交事件 | 按适配器定义的账户及成交唯一键去重，成交、费用、持仓与对应预占在同一事务更新。允许成交先于订单确认、部分成交后撤单或撤单回执后收到迟到成交；持仓根据逐笔成交变动，撤单请求本身不能释放额度。 |
| 拒单、部分成交、撤单或到期 | 记录累计已成交量、剩余量和终态原因。核实订单终态且补齐相关成交后，释放剩余预占。算法子单从父单已预占预算划拨额度，计算可派量时扣除已成交与在途量，账户层避免重复计入父子额度。 |
| 断线、重启或账户快照与账本不一致 | 暂停受影响账户新增风险，按稳定客户单号查询，补取挂单、成交、持仓与余额并与本地账本核对，覆盖断线窗口后再恢复。查询暂未找到、历史窗口不足或数据冲突时保留 `Unknown` 和人工处置入口，禁止盲目重发或直接用快照覆盖历史。 |

**算法单的取消与替换。** 父单记录总预算、最差成交价、截止时间和活动子单。追单只在场所支持并经验证的改单语义下原地改单；撤旧挂新须先确认旧单终态及撤单间的补成交，再按可派余量发新单。TWAP 按剩余时间和数量重算下一片，停机恢复不突发补发错过的全部切片。用户取消、到期或熔断均停止继续调度，并向用户展示仍在场或状态未知的子单。

适配器须以交易所原生能力验证以上流程。Hyperliquid 的 `orderStatus` 可按账户及订单号或客户单号查询；Bybit 的下单回执为异步受理，最终状态需由订单流等渠道确认。[Hyperliquid 订单查询](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/info-endpoint#query-order-status-by-oid-or-cloid) · [Bybit 下单接口](https://bybit-exchange.github.io/docs/v5/order/create-order)

**`nuke --all` 的完成条件。** 受信终端在确认时冻结当前环境及已授权目标账户清单，列明撤单范围和拟平持仓。后续桌面确认复用同一摘要。账户级全平要求账户由 Velo 独占执行；发现外部挂单或持仓归属冲突时，锁住本系统、撤自己的挂单并提示人工核对。先在各可达执行者持久化熔断状态，提高代次并停止策略及算法继续派单，再撤活动单、查回成交，并针对各持仓方向按最新余量发送有价格保护的 `reduce-only` 平仓单。场所限频时优先调度撤单与减仓。远端失联、保护价内流动性不足、尾仓低于最小下单量或仍有未决订单时返回分账户进度、残余量和失败原因。每个目标均已锁存、无活动或未决订单、场所证实所有持仓方向为零时才报告完成，并注明核验时间。锁存跨重启保持，对账通过后须经授权显式复位。

**最小故障演练。** 在纸面适配器注入以下事件，测试网验证场所支持的查询与只减仓路径。

| 场景 | 验收断言 |
| :--- | :--- |
| 两个独立 CLI 客户端同时提交会超过账户总限额的订单 | 串行预占后超限的一笔被拒绝。相同请求重试不会生成第二组子单；UI 阶段用两窗口复验。 |
| 交易所已收到订单，丢弃回执后重启；成交与撤单回报乱序、重复 | 原客户单号可追踪，新增订单为零，成交只入账一次，最终持仓、费用、剩余挂单与场所一致。 |
| 算法正在拆单时熔断，撤单期间发生成交或执行者失联 | 已锁存账户新增开仓子单为零。未抵达的执行域显示未确认，部分成交和残余敞口可见，重启后继续原熔断任务。 |

---

## 四、 核心引擎二：`VeloUI v1.0` 声明式界面描述语言

`crates/velo-ui` 以 Rust 序列化类型定义文件格式，用 `schemars` 导出编辑器与 AI 共用的 `veloui.v1.schema.json`。构建时由该 Schema 生成前端 TypeScript 类型，CI 检查导出物是否与源码同步。Rust 编译器还需解析命令和 SQL、解析引用并检查运行能力。JSON Schema 只覆盖结构契约。

### 4.1 Rust 强类型 Schema 契约

```rust
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// VeloUI v1.0 顶层文档契约 (*.velo.yaml)
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct VeloUiSpec {
    pub veloui: SpecVersion,
    pub name: String,
    #[serde(default)]
    pub vars: BTreeMap<String, VarDef>,
    #[serde(default)]
    pub groups: BTreeMap<String, GroupDef>,
    pub windows: Vec<WindowSpec>,
    #[serde(default)]
    pub hotkeys: BTreeMap<String, String>, // 键位 -> velo CLI 指令
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub enum SpecVersion {
    #[serde(rename = "1.0")]
    V1,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum VarDef {
    Literal(String), // 如 "300$"、"0.08%"
    Bound {
        bind: String, // 策略注册的参数地址，如 "strat:hl_grid.@skew"
        min: String,  // 十进制字符串，语义校验后转换为策略参数类型
        max: String,
        step: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GroupDef {
    pub symbol: String, // 如 "HL:BTC-USDC"、"BYBIT:ETHUSDT"
    pub tf: String,     // 如 "1m", "5m", "1h"
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WindowSpec {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub monitor: Option<String>, // "primary" | "secondary" | 字符串形式的索引
    pub layout: LayoutNode,
}

/// 容器仅有一个键。叶子节点直接使用 widget 作为判别字段。
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum LayoutNode {
    Row { row: Vec<PaneChild> },
    Col { col: Vec<PaneChild> },
    Tabs { tabs: Vec<TabItem> },
    Widget(WidgetSpec),
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PaneChild {
    pub size: String, // 如 "68%" 或 "320px"
    pub node: LayoutNode,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TabItem {
    pub title: String,
    pub node: LayoutNode,
}

/// 封闭的原子金融组件白名单（绝不允许任意 HTML/JS）
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "widget", rename_all = "snake_case", deny_unknown_fields)]
pub enum WidgetSpec {
    Chart {
        group: String,
        #[serde(default)]
        overlays: Vec<String>, // 如 "ema(21, color=#f59e0b)", "positions(draggable=true)"
    },
    Dom {
        group: String,
        #[serde(default = "default_depth")]
        depth: u16,
        #[serde(default)]
        imbalance_bar: bool,
    },
    Positions {
        #[serde(default)]
        venue: Option<String>,
    },
    Orders {
        #[serde(default)]
        venue: Option<String>,
    },
    Controls {
        group: String,
        title: Option<String>,
        items: Vec<ControlItem>,
    },
    SqlTable {
        query: String,   // 仅允许只读 DuckDB 视图查询
        refresh: String, // 如 "5s", "60s"
    },
    StratMonitor {
        #[serde(default)]
        names: Vec<String>,
    },
    BacktestReport {
        run_id: String,
    },
    CliBar {},
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlItem {
    Slider {
        label: String,
        var: String,
    },
    Button {
        label: String,
        style: ButtonStyle,
        cmd: String, // 编译期检查语法与动作类别，提交前按当前账户状态风控
        #[serde(default)]
        confirm: ConfirmMode,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ButtonStyle { Buy, Sell, Neutral, Danger }

#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ConfirmMode { #[default] None, DryRun, DoubleTap }

fn default_depth() -> u16 { 20 }
```

文件仅接受可映射为 JSON 的单文档 YAML。解析器拒绝重复键、非字符串键、自定义标签、锚点、别名与合并键，然后按 JSON 对象语义解码枚举。保留字段路径到源位置的映射，结构诊断按容器键或 `widget` 选择具体分支，避免只返回枚举匹配失败。初始资源上限为每文件 256 KiB、容器深度 16、窗口 8 个、布局节点 256 个，超限在解析过程中终止。子面板和标签页使用显式 `node`，便于逐层拒绝未知字段。Serde 的 `flatten` 与严格字段检查存在兼容限制。[Serde 字段属性](https://serde.rs/field-attrs.html)

静态检查要求窗口 ID 唯一、容器非空、尺寸为正数且带 `%` 或 `px`、组名和变量引用可解析、规范化后的热键无冲突。滑块要求有限数值、`min < max`、`step > 0`，刻度按十进制步长量化。指标及叠加层使用受限语法和注册表。检测到账户或策略依赖时，编译产物列出所需能力，加载时逐项核对。

当前仓库仅有设计稿。若已按旧草案保存模板，可离线将子面板的 `size` 或标签页的 `title` 留在原层，把相邻布局字段移入 `node`，将滑块范围和步长写成十进制字符串，并为 `controls` 指定组。转换结果另存，重新执行 `validate` 和草稿审批；遇到多个候选组或混合布局键时由作者明确选择。

### 4.2 原子金融组件与数据通道映射

| 组件 (`widget`) | 前端渲染技术 | 数据面通道 | 核心特性 |
| :--- | :--- | :--- | :--- |
| **`chart`** | 分层 HTML5 Canvas 2D | Tauri v2 Channel 二进制展示帧 | 在前端将数值区映射为类型化数组。拖拽结束时提交命令，由内核重新校验价格、数量和订单版本 |
| **`dom`** | 分层 Canvas 2D / 虚拟列表 | 同一行情通道的 L2 展示帧 | 与主图共享 `group`。从适配器实际提供的深度取最多 `depth` 档，缺档不补零 |
| **`positions` / `orders`** | 轻量 React 表格 | 按账户和授权窗口投递带游标的状态投影 | 首次订阅取快照，游标断档重新取快照。平仓、改单仍走统一命令入口 |
| **`controls`** | React 滑块与按钮 | 订阅参数版本，提交带预期版本的参数命令 | 拖动时本地预览，松手后由宿主检查参数类型、边界和权限，成功回执后显示生效值 |
| **`sql_table`** | 虚拟滚动表格 | 异步读取隔离查询进程的有界结果集 | 展示行情统计与本地聚合，刷新周期与查询配额见 5.2 |
| **`strat_monitor`** | 状态看板 | 策略宿主投递运行状态摘要 | 展示策略延迟、PnL 与净持仓，启停须经命令授权 |
| **`backtest_report`** | Canvas 2D 净值图 + 指标卡 | 通过 `run_id` 分页读取已完成的回测报告 | 在报告内选择成交可定位历史图表，交易上下文保持在回放环境 |
| **`cli_bar`** | 轻量命令行输入框 | 通过桌面壳的授权会话请求补全与预览 | 支持 Tab 补全、历史回溯与 Dry-Run 浮窗，执行结果按请求 ID 回查 |

### 4.3 标准 `.velo.yaml` 完整界面脚本范例

以下是扩展工作台。完整交互依赖 `hl_grid` 策略及其参数定义、跨所费率只读视图、Chase 算法和授权的边缘执行器。单所 UI 验收时可加载图表、盘口、持仓及已授权的本地策略，并对缺少对应能力的跨所或边缘动作显示禁用原因。按钮继承所属 `controls` 的 `group`，热键使用触发窗口当前聚焦的组。账户、交易环境和执行域在操作前显式展示。`$click` 必须来自该组当前品种的有效点选，切组、切账户或点选过期时清空。

```yaml
# yaml-language-server: $schema=./schemas/veloui.v1.schema.json
veloui: "1.0"
name: "Hyperliquid 跨所高频执行台"

vars:
  risk_usd: "300$"
  chase_bps: "0.08%"
  grid_skew: { bind: "strat:hl_grid.@skew", min: "-0.5", max: "0.5", step: "0.05" }

groups:
  A: { symbol: "HL:BTC-USDC", tf: "1m" }

windows:
  - id: main
    title: "主屏 · 执行与盘口"
    monitor: primary
    layout:
      row:
        - size: "68%"
          node:
            col:
              - size: "72%"
                node:
                  widget: chart
                  group: A
                  overlays:
                    - "ema(21, color=#f59e0b)"
                    - "vwap(session=utc)"
                    - "positions(draggable=true)"
                    - "orders(draggable=true)"
              - size: "28%"
                node:
                  tabs:
                    - title: "当前持仓"
                      node: { widget: positions, venue: all }
                    - title: "跨所费率差 (DuckDB)"
                      node:
                        widget: sql_table
                        refresh: "60s"
                        query: |
                          SELECT symbol,
                                 round(hl_funding - bn_funding, 6) AS spread
                          FROM local_funding_latest
                          ORDER BY abs(spread) DESC LIMIT 10
        - size: "32%"
          node:
            col:
              - size: "60%"
                node: { widget: dom, group: A, depth: 10, imbalance_bar: true }
              - size: "40%"
                node:
                  widget: controls
                  group: A
                  title: "快捷执行 & 策略微调"
                  items:
                    - slider: { label: "网格偏度 Skew", var: "@grid_skew" }
                    - button: { label: "边缘追多 (以损定仓)", style: buy, cmd: "chase buy risk @risk_usd stop $click to @chase_bps --edge" }
                    - button: { label: "边缘追空 (以损定仓)", style: sell, cmd: "chase sell risk @risk_usd stop $click to @chase_bps --edge" }
                    - button: { label: "全局熔断全平", style: danger, confirm: double_tap, cmd: "nuke --all" }

hotkeys:
  "b": "chase buy risk @risk_usd stop $click to @chase_bps"
  "s": "chase sell risk @risk_usd stop $click to @chase_bps"
  "ctrl+shift+x": "nuke --all"
```

### 4.4 `velo ui` 生命周期指令与双向闭环

| 命令 | 行为与失败语义 |
| :--- | :--- |
| `velo ui validate <file.velo.yaml>` | 离线解析文件，校验结构、跨节点引用、命令及 SQL 的受限语法；返回所需能力清单。失败返回非零退出码和字段路径。 |
| `velo ui preview`、`velo ui commit <draft_id>` | 预览从文件或标准输入读取，在只读窗口生成草稿和摘要。提交时在可信本地界面展示账户、环境、路由、热键、滑块和可执行动作，由用户确认对应内容哈希。预览和提交本身均不产生交易。 |
| `velo ui apply <file.velo.yaml>` | 对当前账户与环境已批准的同一内容恢复布局。未获批的内容走草稿流程，返回草稿 ID。缺少执行域、策略或数据集时禁用相关控件并解释原因。 |
| `velo ui watch <file.velo.yaml>` | 合并连续文件事件，完整读取后复用同一条编译和提交路径。新的内容哈希进入草稿。保留现有布局并报告差异，直到新版本获批。 |
| `velo ui export > my_desk.velo.yaml` | 导出当前布局、拖拽后的比例、参数绑定与快捷键。排除账户授权、实时报价、凭据和本地批准记录。 |
| `velo ui prompt --copy` | 输出当前语言版本、Schema 和最小模板。默认使用示例品种和参数；显式选择后可加入本机能力名，复制前显示范围。 |

布局切换以 `base_revision` 检测并发写入。预先创建隐藏窗口、建立订阅并等待首帧或可解释的禁用状态。准备失败时释放候选资源，当前工作区继续可用；就绪后提交新 revision，再释放旧订阅。命令总线只接受活动 revision 的交互，旧热键、迟到帧与迟到确认自动失效。断开的显示器回落至主屏，权限仍绑定原工作区。无桌面进程时 `validate` 可运行，渲染命令返回桌面不可用错误。

---

## 五、 第三方 AI 生成式 UI 接入与安全沙箱体系

### 5.1 标准化 AI 接入与错误自愈

1. **Prompt Kit** 输出与本机版本一致的格式说明，外部模型可以离线生成草稿。凭据、账户标识、持仓和成交记录不进入提示词。
2. **本地 MCP 服务** 只向显式启用的客户端开放，通过本机标准输入输出提供 `get_veloui_schema`、`apply_veloui_draft` 以及经用户选定的能力名查询。服务端持有只读与草稿权限，草稿工具只返回 ID、诊断和能力摘要。交易、策略启停、参数写入、实盘激活与确认不在 MCP 工具集内。
3. **错误修复** 返回错误码、YAML 字段路径、源行列与合法值提示。示例：`UNKNOWN_WIDGET at windows[0].layout.widget: orderbook`。调用方可修订后重验，失败草稿不能替换活动工作区。

### 5.2 四道资金与执行安全铁闸

* **窗口权限。** 文字字段按纯文本渲染，布局不提供脚本、HTML、外部页面或任意样式入口。预览窗口使用独立的宿主生成标签和 Tauri capability。自定义 IPC 命令显式登记进权限清单，Rust 根据调用窗口和会话授权逐次检查，预览只允许模拟、受权读取及草稿操作。[Tauri Capabilities](https://v2.tauri.app/security/capabilities/)
* **动作权限。** 加载、订阅、定时刷新和数据回调均无交易副作用。按钮、热键、图表拖动、表格行操作、命令栏和策略滑块都经同一命令总线。实盘确认由宿主显示实际命令、账户、品种、数量和执行域；模板的按钮文字仅作标签。`confirm` 仅可追加确认要求，默认 `none` 仍应用宿主的武装状态、风控和确认要求。策略变量的允许范围由注册策略和账户风险策略共同约束。
* **查询隔离。** `sql_table` 只接受从已发布只读视图查询的单条 `SELECT`。编译器递归校验 SQL AST 的数据源、函数、运算和行数，默认拒绝未注册语法。查询进程只获得已物化的行情或回测快照，与交易进程及凭据隔离；用操作系统限制文件与网络访问，关闭外部访问和扩展自动加载并锁定配置。初始配额为每工作区同时 2 个查询、每次 2 秒、结果最多 1,000 行及 1 MiB、刷新间隔至少 5 秒。超限取消，无法及时取消时回收查询进程，界面保留上次结果并标注时间。[DuckDB 安全指南](https://duckdb.org/docs/stable/operations_manual/securing_duckdb/overview)
* **批准与撤权。** 新模板统一预览，来自文件、模板分享、剪贴板与 MCP 的草稿遵循相同检查。批准记录绑定规范化内容哈希、账户、交易环境、执行域和能力版本。切换上下文、提高权限或修改模板后，原批准不能激活新内容。实盘确认和预演绑定同一命令及上下文，超时或行情变化超限时重新预检。

### 5.3 组件与沙箱验收用例

| 输入或故障 | 可观察的通过条件 |
| :--- | :--- |
| 用本章完整示例执行 validate → preview → commit → export → validate | 两次静态校验均通过；规范化布局一致，模拟账户中生成同一组绑定。缺少 SQL、策略或 edge 能力时对应操作显式禁用，核心行情窗仍可用。 |
| 在 DOM 节点增加未知字段、引用缺失的组、重复窗口 ID 或提交不支持的 `veloui` 版本 | 分别给出嵌套字段或引用位置，退出码非零；活动布局、快捷键及订阅数保持原值。 |
| 用预览窗口分别点击下单、触发热键、拖动挂单线和修改策略变量；随后由 MCP 提交同一草稿 | 交易适配器的提交／撤单调用数及策略参数写入数均为零。实盘激活须有匹配内容及上下文的本地批准。 |
| 查询非白名单视图、发起超时查询，并在新布局准备过程中关闭一个候选窗口 | 非授权查询在执行前拒绝；超时查询释放配额；布局准备失败后旧版仍可交互，重试成功后每个热键只路由一次。 |

---

## 六、 底层金融内核、本地三级存储与端云同构

### 6.1 NautilusTrader 内核集成与分发

NautilusTrader 是 Velo 实盘、纸面、回测与回放共用的交易引擎。当前锁定上游 Rust crate 系列 `=0.69.0`（对应 `v2.0.0rc10` 修订 `09d9233f`，显式启用 `high-precision`），通过根 `Cargo.lock` 固定全部依赖，并通过 `[patch.crates-io]` 引入本地补丁版 `vendor/nautilus-hyperliquid`（将 Velo 生产钩子集中于 `src/velo.rs`）。

- **内核直接集成与运行时解耦（架构演进）**：项目在初始阶段 01 曾以 `crates/engine-dylib`（`crate-type = ["dylib"]`）验证原生 Rust 动态库边界；PR #4 退役 `engine-dylib` 改为直接集成 NautilusTrader `0.69.0`；随后 `strategy-runtime-v2`（PR #7/#9/#8/#10 与 PR 5）进一步抽取共享引擎库 `crates/velo-engine` 与共享 TS 运行时 `crates/velo-ts-runtime`，引入全仓唯一含 V8 的 `apps/velo-runner`（取代已退役的 `crates/ts-strategy-host`），保持 `apps/velod` 与 `apps/cli` 零 V8 依赖，实现 Live / Paper / Replay（隔离 `velo-runner` 子进程 + `strategy_wire` v1）与无头 Backtest（`velo-runner run` 进程内 V8 + `guard.rs`）100% 同构。
- **单线程 `LocalSet` 与独立回测线程**：实盘与在线 Paper 在 `velod` 的单线程 `tokio::task::LocalSet` 上协同运行 `LiveNode`（`DISPATCHES_PER_YIELD = 64`）、本地 IPC 与 `VeloStrategySupervisor`；交互 `replay`（在 `velod` 内）与无头并行 `backtest`（在 `velo-runner run` 独立进程内）均在独立 OS 线程运行 `BacktestEngine`，独占线程本地 `ACTOR_REGISTRY` 与 `MessageBus`。
- **高精度数值契约**：交易标识、价格、数量、金额和币种复用锁定版本的 `nautilus-model`（`high-precision`），IPC v7.0 与 SQLite 均以精确十进制字符串保存交易数值并携带币种。
- **上游许可与对外分发边界**：上游 NautilusTrader 与 `vendor/nautilus-hyperliquid` 遵循 LGPL-3.0-or-later。对外二进制分发时须依据对应许可条款提供与随附二进制匹配的上游源码、补丁（`vendor/nautilus-hyperliquid`）、构建配置与许可证文本（GPL v3 / LGPL v3），并在正式发行阶段按所选分发方案完成合规复核。[上游版本与 Rust crate](https://nautilustrader.io/open-source/) · [锁定版本的上游许可证](https://github.com/nautechsystems/nautilus_trader/blob/09d9233f940a52eeba235063367dc3338cd15313/LICENSE)

### 6.2 本地三级存储架构

| 层级 | 数据与写入职责 | 重启、缺口与校验 |
| :--- | :--- | :--- |
| 热内存（RingBuffer） | 内核按交易所与合约维护最新完整盘口、时间和有效性。渲染读取快照，Dry-Run 读取带版本的同一盘口。 | 首期 Hyperliquid 默认 `l2Book` 推送完整 L2 快照，无交易所行情序号。断连或过期先标记失效，收到新鲜完整快照后恢复。后续增量型来源按各自序号规则检测缺口并重新同步。[适配器订单簿说明](https://nautilustrader.io/docs/latest/integrations/hyperliquid/#order-books) |
| 事务账本（SQLite WAL） | 当前执行域单写。发送前以同一事务提交命令幂等键、规范化订单意图、客户订单 ID 和风控占用。成交事件按交易所、账户及适配器定义的成交唯一键去重，与仓位投影同步提交。审计记录追加事件、来源与状态变更。 | 交易写连接启用 `synchronous=FULL`。启动后先恢复日志和未决意图，核对交易所挂单、近期成交与仓位，再开放增仓。遇到磁盘满、损坏或历史窗口覆盖不足，暂停新增风险并显示未决订单及交易所人工处置入口。[WAL](https://sqlite.org/wal.html) · [持久化语义](https://sqlite.org/pragma.html#pragma_synchronous) |
| 历史分析（DuckDB + Parquet） | 从本地录制或有授权的历史来源生成按交易所、合约、UTC 日期分区的不可变文件。清单记录格式版本、时间覆盖、数据缺口与内容校验和。临时文件校验后再原子发布清单，回测固定清单版本。 | 下载中断可续传或重下，旧清单持续可读。首期以有覆盖记录的本地样本验收。Hyperliquid 官方历史盘口归档为压缩快照，可能缺期，需转换并核算传输成本。[官方历史数据说明](https://hyperliquid.gitbook.io/hyperliquid-docs/historical-data) |

**账本起点与核对口径。** 新账户先订阅并缓冲私有回报，再读取场所的挂单、仓位和分币种余额作为期初基线，记录覆盖时间与已知成交键。按适配器的游标或重叠时间窗回补和去重，核对第二次快照；无法确定边界则保持恢复中。此后分别记账成交、手续费、资金费、外部充提/划转、强平及其他场所调整。每条记录保留资产、精确金额、源标识及时间。按资产核对余额、按合约核对数量、按订单核对累计成交；差异记录来源和未覆盖区间。手工交易或资金变动需明确归属，禁止以调平差额冒充成交。

事务库只放在执行节点的本地磁盘，定期 checkpoint，监测剩余空间和积压。升级迁移前用 SQLite 在线备份生成一致快照并演练还原。故障验收覆盖发送前、发送中及回执落盘前强制结束进程，重复成交只入账一次。**恢复旧备份按新执行代次启动并默认锁存**：在受控还原流程中生成新的随机代次，使旧会话、待确认命令和算法调度授权失效，防止用备份后已经成交的请求再发单。重新获取场所现状并回补历史，对无法回补的记录列出缺口，解决影响当前敞口的未决项后由操作者显式恢复。若无法证明签名方 nonce 高水位连续，先禁用旧授权并换用新签名身份。[SQLite 在线备份](https://sqlite.org/backup.html)

### 6.3 执行节点凭据与执行权交接

**交易签名授权。** 用户用外部主钱包授权专用 Hyperliquid Agent Wallet，主私钥留在用户钱包。`velod` 通过所属节点的系统凭据库或密钥服务取得交易凭据，SQLite 只存凭据引用、环境和账户地址。查询使用真实账户地址，签名使用 Agent 地址。每个签名方独立串行分配 nonce，重启继续使用其持久化高水位并校验时钟。按交易所返回的授权状态和可用的到期时间提示续期，失效即停止签名，重新授权生成新地址。测试网与主网凭据隔离，日志、崩溃报告、MCP 及配置同步均排除密钥。后续中心化交易所适配器只接受可核验的交易权限，并拒绝具备提币或转账权限的凭据。[Hyperliquid 签名地址、nonce 与撤权](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

**云端执行在阶段 16 开放（规划中）。** 云端部署运行同一套 `velod` 及其对应平台构建，使用该节点独占的持久化存储。用户为节点单独授权可撤销的交易凭据，确认账户范围、最大敞口、执行期限与断连行为。节点的服务身份独立管理凭据及签名。CLI、桌面和策略通过同一个命令协议访问活动节点，远程请求同样绑定账户、执行权代次、幂等键和截止时间，已批准的远程任务还绑定计划版本及预算。商业 `cloud-api` 独立部署，负责身份、模板和结算等业务。[阶段 16 云端执行工单](implementation/16-edge-execution.md)

同一 Hyperliquid 主账户授予的 Agent 可能有多个子账户的签名权限。若交易所不能限定凭据只操作某个子账户，按整组可签账户交接执行权，或使用独立主账户隔离。用户授权页须显示凭据的实际作用范围。[Hyperliquid API 钱包](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/nonces-and-api-wallets)

| 场景 | 生效规则 |
| :--- | :--- |
| 正常委派或收回 | 按凭据覆盖的账户范围切换。冻结新意图，终止旧域调度，处理并核对在途订单，确认旧交易凭据已在交易所侧失效。移交未结挂单、仓位、风险预占、熔断状态、重试窗口内的幂等记录及子单映射，新域校验清单并启用新代次。旧代次请求保留查询入口。 |
| 用户端掉线或节点失联 | 客户端标记连接中断，重连后按原请求和订阅游标确认结果。云端节点在自身交易所连接、行情、授权和状态健康时可继续已批准的任务。原节点不可达时，由用户在场所侧撤销旧凭据，确认失效并核清挂单、仓位和未决意图后再接管。 |
| 云端功能验收 | CLI、桌面与策略宿主连接同一云端 `velod`，核对同一账户的订单、仓位和修订。演练客户端断连、节点重启、交易所断连、延迟请求与撤权，确认每组可签账户仅一个活动执行域。针对候选部署区分别测客户端到节点、节点内部处理、签名发送到场所确认的延迟。 |

---

## 七、 商业化接入、授权与上线边界

### 7.1 双轨收入模型与性质拆分

产品保留 Hyperliquid Builder Code 和 Binance / Bybit 合作分成两条路径。执行内核按场所单独启用，纸面和测试网验收不依赖商业签约。

| 对比维度 | Binance / Bybit 返佣（API Broker / Link） | Hyperliquid 分润（Builder Code） |
| :--- | :--- | :--- |
| **收入依据** | 按已签署的渠道协议配置客户、费率与生效范围 | 用户以主钱包对指定 builder 地址签署费率上限，订单可携带该地址与费率 |
| **对账凭证** | 场所、渠道标识、合作协议版本、结算单与到账流水 | 用户授权、订单费率、成交费用、归集交易及对应期间；具体科目由财务确认 |

Hyperliquid 的订单字段 `f` 以 0.1 bp 为单位，`f=10` 表示 1 bp。启用收费前，钱包应向用户展示网络、builder 地址和上限，由用户在自己的主钱包签署；执行器只取得授权结果。提交时核对实际费率与上限，在预演中分列场所费和 builder 费。若授权缺失、被撤销或配置改变，拒绝原收费意图，用户可重新确认符合配置的订单。收款按成交和归集凭证核销，不从报单金额推算收入。[Hyperliquid Builder Codes](https://hyperliquid.gitbook.io/hyperliquid-docs/trading/builder-codes)

**适配器限制直接影响交付。** 上游文档中的主网适配器默认附带 NautilusTrader 的零费率归属，测试网省略 builder。阶段 07 在锁定版本中离线构造主网模式的订单载荷，断言归属开启时的地址和费率、关闭时字段缺省；单独用测试网验证下单与撤单。Velo 自有 builder 的地址替换、签名载荷、用户撤权和成交账单核对在阶段 17 单独验收，在这些条件满足前关闭收费功能。[NautilusTrader 的 Builder 归属说明](https://nautilustrader.io/docs/latest/integrations/hyperliquid/#builder-code-attribution)

### 7.2 主体与地区策略的依赖

原方案中的巴拿马、阿联酋自由区，以及后期将 IP / 渠道合作与前端收费分别归属两个主体，可保留为商业备选。选址、业务许可、税务及服务地区由业务方取得针对实际运营模式的专业意见和场所批准后定案。审核材料须写明谁控制交易签名、谁运营 edge、费用如何收取，以及哪些地区的用户能使用哪些功能。例如，迪拜 VARA 的规则分别列出受监管活动和许可要求，注册地名称本身不足以确定业务范围。[VARA 官方规则](https://rulebooks.vara.ae/rulebook/virtual-assets-and-related-activities-regulations-2023)

### 7.3 工程执行边界

1. **签名权限。** 主钱包授权在外部钱包完成。商业 `cloud-api` 的业务权限和 `velod` 的交易授权分别管理，实际签名由当前获准的执行节点完成。云端执行节点的授权、撤销和停机条件见 6.3。
2. **费用透明。** 以版本化配置记录合同主体、builder、费率、适用产品和生效时间，关联用户确认与成交；营销承诺和收费定性由业务方审核。
3. **地区和功能开关。** 将批准的“地区 × 场所 × 功能”矩阵版本化，在分发、在线服务和受控执行入口分别执行。主网开仓、远程执行、收费默认关闭，直到取得对应批准。记录规则版本与决策原因。纯本地软件可离线运行，IP 检查无法单独证明用户所在地或覆盖直连交易所的行为；下线流程应显示已有订单和场所原生管理入口。
4. **后续产品范围。** 跟单、信号分发和按业绩收费各自增加交易权限或结算关系，须独立评估后立项。首期仅交付用户自行操作的执行和验证环境。

---

## 八、 Monorepo 工程目录与分阶段交付

### 8.1 Monorepo 核心目录结构

下方目录树明确区分**当前已落地的工作区成员**与**后续阶段规划目录**（原 `crates/engine-dylib`、`crates/velo-types` 与 `crates/ts-strategy-host` 已退役）：

```text
velo-trader/
├── apps/
│   ├── cli/                     # [已落地 · 零 V8] 唯一用户入口 `velo`：自动托管单例 velod、start/stop/status、REPL、别名、--watch 与 backtest run 透传
│   ├── velod/                   # [已落地 · 零 V8] 实盘与预演守护进程（mainnet / testnet / paper / replay）
│   │   └── src/
│   │       ├── live_host.rs     #   LocalSet 托管 LiveNode、Controller、启动/TWAP 对账
│   │       ├── paper_sim.rs     #   VeloPaperExecClientFactory (SimulatedExchange) + 离线夹具
│   │       ├── replay_manager.rs #  交互式倍速 replay 作业管理与策略预挂载（免 --execute）
│   │       ├── strategy_supervisor.rs # 经 strategy_wire v1 管理 velo-runner 隔离策略子进程
│   │       ├── local.rs         #   IPC v7.0 监听、DaemonInfo 与防死锁 Shutdown
│   │       ├── command.rs       #   离线干跑求值与限价/市价估算
│   │       └── reporting.rs     #   非阻塞 JSON stdout 报告线程
│   ├── velo-runner/             # [已落地 · 唯一含 V8] 双模式运行时：VELO_RUNNER_MODE=strategy-host 子进程 + 无头并行 `velo-runner run`
│   │   └── src/
│   │       ├── strategy_host.rs #   sync connect_sync + strategy_wire v1 隔离策略宿主主循环
│   │       ├── backtest_cli.rs  #   无头并行回测 CLI（多 --strategy、风控限额、--json 契约）
│   │       └── in_process_ts.rs #   引擎线程内单次初始化 V8 + 零 unsafe Cache 查询 + guard.rs 防线
│   ├── desktop/                 # [规划中 · M8] Tauri v2 原生多屏壳 + VeloUI Runtime + 分层 Canvas 2D
│   ├── edge-executor/           # [规划中 · M10] 云端边缘节点部署与监督入口，运行同一 velod
│   └── cloud-api/               # [规划中 · M10] 轻云中台（鉴权、.velo.yaml 同步、返佣账务）
├── crates/
│   ├── velo-command/            # [已落地] DSL 解析、CLI IPC v7.0、strategy_wire v1、data_dir、命令/策略协议与工作区发现
│   ├── velo-engine/             # [已落地 · 零 V8] 共享核心引擎（order_planner / risk_gate / intent_db / manual_desk / bridge / backtest_host / backtest_strategy_core / strategy_staging）
│   ├── velo-ts-runtime/         # [已落地 · 仅此库依赖 V8] V8 (deno_core) + Oxc + nautilus-indicators + StrategyHostChannel + guard.rs
│   ├── velo-venues/             # [已落地] 多交易所插件隔离层（VenueRegistry/Plugin/Extension/CredentialsStore）
│   ├── replay/                  # [已落地] 三层流式 Parquet 管线（reader / decode / batch）
│   ├── velo-ui/                 # [规划中 · M8] VeloUI v1.0 编译器、Schema 导出、安全审计与 LayoutDiff
│   ├── local-storage/           # [规划中] 扩展本地历史分析与 DuckDB/Parquet 同步
│   └── smart-orders/            # [规划中] 本地 Chase / Swarm / 本地 TWAP 父单调度器
├── vendor/
│   └── nautilus-hyperliquid/    # [已落地] [patch.crates-io] 上游 0.69.0 补丁及集中于 src/velo.rs 的生产钩子
├── packages/
│   └── strategy-sdk/            # [已落地] 释放给用户编辑器的 @velo/strategy-sdk TypeScript 类型包
├── examples/                    # [已落地] 示例 TS 策略与自定义指标（--workdir examples）
├── scripts/                     # [已落地] Hyperliquid 测试网端到端验收脚本
└── schemas/                     # [规划中 · M8] 编译期自动导出的 veloui.v1.schema.json
```

### 8.2 开工顺序与签收条件

以本地、单账户、Hyperliquid BTC 线性永续和独立的纸面、测试网环境为基线。阶段 10 签收后开始 UI，阶段 14 签收后开始多交易所和云端执行。90 天作为资源和工期的复盘窗口，排期按各阶段的实际完成量调整。每次签收记录构建版本、输入数据、期望及实测结果。缺少测试网账户或设备时登记受影响的场景，同一阶段内其余工作可继续。

| 阶段 | 必交范围 | 退出条件 |
| :--- | :--- | :--- |
| **01～10 · 无头 CLI** | 01～07 实现会话、行情、订单、账本、风控、对账及 Hyperliquid 测试网接入；08～09 增加历史数据、确定性回放、TS 策略热调参、算法单和参数寻优 | 10 在无图形桌面的环境从命令行验收。可从配对、预演走到下单、改单、撤单、查询与恢复；可核实熔断与残仓，运行本地策略、`bt`、`opt`、`replay` 并读出结果。分别列出纸面演练与测试网核对证据 |
| **11～14 · 单所 UI** | 10 签收后，11 实现 VeloUI Schema、模板与编译器，12 完成单所桌面操作，13 接入分析、草稿、热键与外设，14 验收发行包 | 从实际安装包操作并用独立 CLI 对照账户修订和账本；验证布局回退、升级恢复、单所 GUI 性能和诊断。按设备分别记录验证范围 |
| **15～18 · 扩展与综合验收** | 14 签收后，15 扩展 Bybit/Binance 等场所，16 交付云端 `velod`、三类客户端远程连接和执行权交接，两条线可并行。17 接入商业云及费用核对，18 在同一候选版本复验 | 按场所验证精度、限频及账户隔离。验证远程三类客户端的读写一致性及本机与云端交接。按租户核对授权、模板和结算记录 |

CLI 验收使用单所单账户的真实交易接口与独立纸面研究环境。属于 UI 的 `velo ui` 指令随 11～13 实现；需要跨所或边缘授权的示例在对应扩展阶段单独验证。Builder 收费、Broker 签约和主网上线各有自己的开放条件。

### 8.3 故障演练、性能与发布验收

| 演练 | 验收结果 |
| :--- | :--- |
| 同一请求重复提交、发送前后分别杀进程、交易所已收单但响应丢失、重复/乱序成交 | 相同请求可查询原结果；每笔场所成交只记一次；未查明意图保留预占和未知状态。重启后以订单、成交和净仓三者核对 |
| 活动委托部分成交时撤单或熔断；模拟拒绝、限频和断网 | 熔断锁存后无新增开仓委托；已成交数量照实入账；展示残仓和未完成撤单。只有场所核验完结才报告成功，重启保持熔断 |
| 行情中断、切币收到旧帧、暂停消费的窗口恢复 | 界面显示过期状态，禁止按旧价开仓；旧帧不串品种；窗口取得新快照，账本与无慢窗口的对照运行一致 |
| 磁盘满、凭证撤销、升级中断；备份后下单成交，恢复旧备份并重放原请求 | 意图无法持久化时不发新单；显示错误和仍在场的委托。在空目录恢复后保持锁存，旧请求不生成订单；对账完成并显式解锁才接受新意图 |
| 外部模板、热键、纸面适配器、未经授权的本机客户端尝试交易写入 | 草稿、纸面和无权会话均不能调用真实签名；同用户客户端自报交易权限也被拒。失败的布局更新保留上一有效版本 |

CLI 签收覆盖历史回放的实盘隔离、TS 宿主超时和算法单撤旧挂新时的迟到成交。UI 签收增加 MCP 草稿权限、SQL 查询配额、窗口和设备场景；原有 CLI 回归仍须通过。边缘阶段覆盖网络分区及旧域成交后在新域重试，场所新增订单均须符合 3.5、6.3 的执行权和幂等规则。

基准使用 release 构建，固定设备型号、操作系统、WebView 版本、刷新率、数据集和可见组件。起始负载取一窗一图一盘口、1 倍录制行情连续 30 分钟，再以同一录制的 5 倍速和双窗口测队列峰值。候选目标为 60 Hz 屏上正常负载的可见帧间隔 p95 ≤ 18 ms、本地预演从提交完整输入到结果 p95 ≤ 20 ms；首轮实测后保留基线与偏差。120 Hz 屏另报跨越 8.33 ms 帧预算的比例。执行单独计量“命令入队→持久化→发往场所→场所回执”，使用本机单调时钟报告每段 p50/p95/p99、样本量和超时率。纸面、测试网、主网和不同地区不可混算。

运行时记录输入行情年龄、队列深度、展示帧合并数、未知订单数及最老年龄、最近对账时间/差异、SQLite 提交延迟、磁盘余量和凭证状态。控制台按请求 ID 联查命令、子单及交易所回报；异常可导出脱敏诊断包。签名安装包与动态库记录版本和校验值。升级时暂停新意图、备份账本并验证迁移；失败则进入只读恢复，保留失败现场。发布负责人按上表记录通过项、未决项及可启用的环境。
