# Velo 独立策略工程体系与回测分析架构设计（v2.0 终稿）

> [!NOTE]
> **文档状态**：v2.0 架构与验收规范终稿（已全面锁定用户拍板的 **方案 A · 彻底切新版**，待用户指令即可按 PR 1 → PR 5 启动研发与独立测试验收闭环）  
> **已确认决策清单**（`dm-ai-matrix+usr_1624d0bf77014f17b22524346461d217#975` / `#977` / `#987` / `#995` / `#1001` / `#1007` / `#1019`）：  
> 1. **第三方包运行边界**：`pure_js_sandbox`（内置纯 Rust OXC 打包器覆盖 ESM + 标准静态 CJS + JSON 纯计算包，零外部 `esbuild` 依赖，严格保留同步 V8 确定性沙箱）  
> 2. **确定性时钟红线**：静态严格拒绝 `Date.now()` / 零参 `new Date()`（含 `node_modules` 可达路径），放行有参 `new Date(ts)` 确定性构造，不设静默放行开关  
> 3. **回测分析输出形态**：`metrics_csv_html`（投研指标 + 版本化 CSV/JSON 导出 + 零外网离线单文件 HTML 报告）  
> 4. **本期范围边界**：`strategy_and_bt_only`（聚焦策略工程与回测分析；不含公网资金费回测闭环、Walk-Forward 寻优）  
> 5. **全链路 `velo strat` 前缀统一**：策略初始化（`init`）、SDK 同步（`sdk sync`）、单测（`test`）、构建（`build`）、回测与寻优（`bt run` / `bt opt`）、启动运行（`start`）、状态与控停（`status` / `set` / `pause` / `resume` / `stop`）及日志排查（`logs`）**全部以 `velo strat` 开头**  
> 6. **单工程单策略 + 根目录唯一入口**：每次 `velo strat init` 仅生成单个策略工程，同工程不支持多策略；`velo strat bt run/opt --strategy` 与 `velo strat start` **只接受策略工程根目录**，严禁直传 `.velo.mjs` 产物文件或工程子文件  
> 7. **区分目录内与目录外操作**：目录内（含子目录）向上探测 `velo.strategy.json` 免路径/免策略名；目录外显式指定工程根目录/目标，多活跃实例强制消歧防误操作  
> 8. **方案 A · 彻底切新版（零双轨包袱）**：全面移除非工程单 `.ts` 文件、旧工作区纯策略名、全局 `indicator list/register` 与顶层 `velo bt`/`velo backtest`；退役 4 个旧加载模块，同步迁移仓内 5 个样例、2 个 Fixture、24 个集成测试、`README.md` 与辅助脚本  
> **源码基线**：`origin/main` @ `daac12153e203cf3cbdf070c6d0b35aa421814b6`（9 成员工作区、双二进制 `velo` / `velod`，锁定 `NautilusTrader =0.69.0`、`oxc =0.101.0`、`oxc_sourcemap =6.1.1`、`deno_core =0.371.0`）

---

## 1. 现状实证与架构红线

### 1.1 `origin/main` 关键现状核实

以下结论均经 `origin/main`（`daac121`）源码逐行核实（注意仓内实际路径为 `crates/velo-ts-runtime` 与 `apps/velod`）：

| 域 | 实际源码位置 | 现状事实 | 本期需解决的核心短板 |
| --- | --- | --- | --- |
| 策略模块加载 | `crates/velo-ts-runtime/src/runtime.rs:1530-1595` (`StrategyLoader`) | 仅允许 `velo:strategy.ts`、`@velo/strategy-sdk`、`@velo/indicators/<name>`；相对路径与 npm 包均被直接拒绝 | 无法多文件拆分，无法引入纯 JS/TS 计算类第三方包 |
| SDK 与指标 | `packages/strategy-sdk/index.ts`、`crates/velo-ts-runtime/src/runtime.rs:51` | SDK 为私有文件，经 `include_str!` 嵌入 `velo-ts-runtime`。**40 个原生 Rust 指标（`Indicators.*`）由 `@velo/strategy-sdk` 导出**；`@velo/indicators/<name>` 为自定义 TS 指标命名空间 | 仓外独立工程无法获得 `@velo/strategy-sdk` 类型补全；缺脚手架 |
| 策略暂存与体积 | `crates/velo-engine-core/src/strategy_staging.rs:19`、`crates/velo-ts-runtime/src/runtime.rs:53` | `stage_source` / `stage_strategy_file` 硬限单 `.ts` 文件 **256 KiB**（`runtime.rs` 为 **1 MiB**）；`strat start` 仅认 `[A-Za-z0-9_-]+` 文件名；`bt run` 仅认单文件 | 不支持目录/产物包运行、无构建期打包与版本哈希固化、无 SourceMap 堆栈还原 |
| 沙箱与确定性 | `crates/velo-ts-runtime/src/bootstrap.js:11-39`、`runtime.rs:703-714`、`guard.rs` | 运行时已删除 `Deno`/`console`/`WebAssembly`/`SharedArrayBuffer`/`ShadowRealm` 并锁死固定 `ArrayBuffer`（64 MiB 堆 + 16 MiB Buffer + Watchdog）；回测已注入确定性 `Math.random`，但**未拦截 `Date.now()` / 无参 `new Date()`** | 第三方包或策略代码若误用挂钟/Node API 缺少静态拦截与明确报错 |
| 策略单测与日志 | `bootstrap.js:599-605`、`crates/velo-engine-core/src/strategy_status.rs`、`apps/velod/src/strategies/live_loop.rs` | 仅有 `ctx.log(string)`（每回调限 16 行×512 字符），进入 `StrategyStatus.recent_logs`（内存环形 16 行×256 字符）且**不落盘**；无 `strat logs` 命令；无脱离 `velod` 的单测工具 | 复杂策略无法做独立单测，运行期超过 16 行的日志永久丢失且无级别/过滤/追踪 |
| 回测指标与导出 | `crates/velo-command/src/protocol.rs:365-398`、`crates/velo-backtest/src/execution/host.rs`、`backtest_cli.rs`、`crates/velo-command/src/jobs.rs` | `BacktestSummary` 已有 24 个字段（含 `avg_hold_ms`、`max_drawdown` 绝对值）；`BacktestReturnStats` 仅在显式 `--return-bucket-ms` 时计算 `sharpe`/`peak_drawdown_pct`；`calmar` 仅在 `bt opt` 计算；导出仅有 `StreamKind::Trades` 成交 CSV | 缺闭合交易胜率/盈亏比/PF/Expectancy/连盈亏/Sortino/Calmar/回撤时长/滑点拆解、缺资金曲线序列导出与离线 HTML 报告 |
| CI 与依赖边界 | `.github/workflows/ci.yml`、`.github/scripts/check-production-dependencies.sh` | 三平台（Windows/macOS/Linux）纯 Rust **离线 CI**（`VELO_CI_LOOPBACK_ONLY=1`、`CARGO_NET_OFFLINE=true`，**无 Node.js / esbuild 预装依赖**）；`velo-cli` 严禁依赖 `v8`/`deno_core`/`velo-ts-runtime`/`parquet`/`velo-engine-core`/`velo-backtest`；`velo-backtest --no-default-features` 严禁依赖 V8 | 打包、单测与报告生成必须严格遵守双二进制与零 V8 客户端边界，且全部自动化测试可离线运行 |

### 1.2 不可变架构红线（一票否决）

1. **保持双二进制拓扑与严格依赖门禁**：全仓仍仅输出 `velo`（纯客户端，零 V8/Parquet/Nautilus 引擎）与 `velod`（唯一链接 V8 的服务端/执行器）；`.github/scripts/check-production-dependencies.sh` 既有 10 项检查保持严格约束，并为新增纯 Rust 打包库增加同等隔离规则。
2. **热路径零退化与「回测 = Paper = 实盘」同构**：打包与静态校验全部前移至构建/加载期，**严禁在运行期解析 `node_modules`**；实盘与回测执行同一份自包含 ESM 产物，热路径回调延迟（回测 ~5 µs、实盘 ~31–45 µs）与 `OomGuard` / `ExecutionWatchdog` / `BufferBudget` 防线不得退化。
3. **纯同步确定性沙箱不可突破**：严禁放开 Node I/O、原生插件、WASM、`eval`/`Function`、动态 `import()`/`require(expr)`、无界 `console`、异步生命周期钩子或非确定性挂钟；任何外部传入或预构建的产物在 `velo-ts-runtime` 加载前必须再次通过静态校验与哈希核验（纵深防御）。
4. **彻底切新版（方案 A）与报告数据接口稳定**：全面退役旧单 `.ts` 文件执行、旧工作区纯策略名、全局 `indicator list/register` 与顶层 `velo bt`/`velo backtest` 路径（预计净减 ~500–700 LOC 旧代码），全仓只保留唯一清晰的独立策略工程范式；同时保持 `BacktestSummary` 既有 24 个字段、`RunFile` v1 结构（`strategy` 指向策略工程根目录）与 `--export-trades` 10 列 CSV 格式稳定。
5. **诚实口径与零外网依赖**：所有新增指标必须有明确无歧义的数学公式与不可用原因（严禁序列化 `NaN`/`Infinity` 或虚构滑点）；离线 HTML 报告必须内置严格 CSP 并保证 0 外网请求；全部自动化测试在 `VELO_CI_LOOPBACK_ONLY=1` 离线环境全绿。

---

## 2. 板块一：独立策略工程规范、SDK 独立分发与脚手架

### 2.1 独立策略工程目录结构与配置清单（严格「单工程单策略」）

**设计铁律（`#1001`）**：**1 个策略工程 = 1 个策略**。每次 `velo strat init` 仅生成单个策略工程，拥有唯一的 `velo.strategy.json` 与唯一的入口文件 `entry`；**同一工程内不支持创建多个策略、不支持多入口映射，也禁止在已有工程目录内嵌套新建策略工程**。用户可在 `velo-trader` 仓库之外的任意路径独立管理多个策略工程目录（各自支持多文件拆分、自定义 TS 指标与纯 JS npm 依赖）：

```text
my-strategy/
├── velo.strategy.json          # Velo 策略工程清单（schema_version = 1，唯一权威入口配置）
├── package.json                # 标准 ESM 包清单（"type": "module"，支持 npm/pnpm/bun 安装纯 JS 计算包）
├── tsconfig.json               # 严格 TS 配置（moduleResolution: "Bundler"，含 .velo/sdk 与指标路径映射）
├── .gitignore                  # 忽略 node_modules/、dist/、.velo/cache/（保留或按需同步 .velo/sdk/）
├── .velo/
│   ├── sdk/                    # 由 `velo` 二进制离线同步的本地 SDK 镜像（零网络即可 IDE 补全与类型检查）
│   │   ├── package.json        # { "name": "@velo/strategy-sdk", "version": "<SDK_VER>", "exports": { ".": "./index.ts", "./testing": "./testing.ts" } }
│   │   ├── index.ts            # 与当前 velo/velod 二进制逐字节一致的 SDK 源码
│   │   ├── testing.ts          # 策略独立单测纯 TS Harness（供 IDE / Vitest / node --test 复用）
│   │   └── .sdk-meta.json      # { "sdk_version": "0.1.0", "sdk_sha256": "<hex>", "velo_version": "0.1.0" }
│   └── cache/                  # 自动打包的内容寻址缓存（<fingerprint>.velo.mjs + .map + .meta.json）
├── src/
│   ├── index.ts                # 默认导出策略对象（export default defineStrategy({ ... })）
│   ├── signals/
│   │   └── momentum.ts         # 用户自定义多文件模块
│   └── risk/
│       └── sizing.ts
├── indicators/                 # 可选：工程本地自定义 TS 指标（@velo/indicators/<name>）
│   └── spread-zscore.ts
├── tests/
│   └── strategy.test.ts        # 独立单元测试（支持 `velo strat test` 与 `npm test`）
└── dist/                       # `velo strat build` 默认产物目录
    ├── my-strategy.velo.mjs    # 确定性单文件自包含 ESM 产物
    ├── my-strategy.velo.mjs.map # 外部 SourceMap v3（永不载入 V8 堆）
    └── my-strategy.velo.meta.json # 哈希固化、依赖清单、体积分级与沙箱审计元数据
```

#### `velo.strategy.json`（Schema v1，强校验 `#[serde(deny_unknown_fields)]`）

```json
{
  "schema_version": 1,
  "name": "my-strategy",
  "version": "0.1.0",
  "entry": "src/index.ts",
  "indicators_dir": "indicators",
  "bundle": {
    "out_dir": "dist",
    "tier": "standard",
    "sourcemap": true
  },
  "sandbox": {
    "deterministic_clock": "deny"
  }
}
```

字段约束：
- `schema_version`：固定为 `1`。
- `name`：满足既有 `valid_strategy_name`（`[A-Za-z0-9_-]+`，1..=64 字符），唯一标识该工程的单个策略（用于默认产物名、`StrategyStatus.name` 与 `RunHistory.name`）。
- `entry`：**单一**工程内相对 POSIX 路径（单工程仅允许 1 个策略入口），禁止越界（不得逃逸出 `project_root`）。
- `indicators_dir`（可选，默认 `"indicators"`）：工程本地自定义 `@velo/indicators/<name>` 搜索目录。
- `bundle.tier`（可选，默认 `"standard"`）：`"standard"`（1 MiB 产物 / 64 MiB V8 堆）或 `"extended"`（4 MiB 产物 / 128 MiB V8 堆）。
- `bundle.sourcemap`（可选，默认 `true`）：是否生成外部 `.velo.mjs.map`。
- `sandbox.deterministic_clock`（可选，默认 `"deny"`）：严格禁止挂钟调用（详见 §3.3）。

### 2.2 `@velo/strategy-sdk` 离线分发与公网 npm 平滑迁移设计

为解决「当前尚未发布公网 npm 时的独立工程类型补全」与「未来发布公网 npm 后的零痛迁移」，采用 **“二进制内嵌权威源 + 本地镜像 + 运行期虚拟外部模块”** 三段式契约：

1. **仓内单一真相源**：
   - 将 `packages/strategy-sdk/{index.ts, testing.ts, package.json}` 的只读源码常量与 `SDK_VERSION` / `SDK_SHA256` 统一收口到共享基础 crate（`crates/velo-command/src/sdk_assets.rs`，零额外依赖），供 `apps/cli`（脚手架与同步）和 `crates/velo-ts-runtime`（运行期 `velo:strategy-sdk` 加载）共同引用，彻底消除双份拷贝漂移。
2. **公网发布前的离线补全双保险**：
   - `velo strat init <dir>` 离线写出 `.velo/sdk/{package.json, index.ts, testing.ts, .sdk-meta.json}`。
   - 在生成的 `package.json` 中写入：
     ```json
     {
       "name": "my-strategy",
       "private": true,
       "type": "module",
       "scripts": {
         "build": "velo strat build",
         "test": "velo strat test",
         "typecheck": "tsc --noEmit"
       },
       "devDependencies": {
         "@velo/strategy-sdk": "file:./.velo/sdk"
       }
     }
     ```
   - 在生成的 `tsconfig.json` 中同时写入 `"paths"` 回退：
     ```json
     {
       "compilerOptions": {
         "target": "ES2022",
         "module": "ESNext",
         "moduleResolution": "Bundler",
         "strict": true,
         "noEmit": true,
         "paths": {
           "@velo/strategy-sdk": ["./.velo/sdk/index.ts"],
           "@velo/strategy-sdk/testing": ["./.velo/sdk/testing.ts"],
           "@velo/indicators/*": ["./indicators/*"]
         }
       },
       "include": ["src/**/*.ts", "indicators/**/*.ts", "tests/**/*.ts"]
     }
     ```
   - **效果**：用户即使完全不执行 `npm install`（纯多文件 TS 策略），打开 VS Code / 运行 `tsc --noEmit` 立即获得完整类型提示；一旦用户执行 `npm install decimal.js` 等安装第三方包，`file:./.velo/sdk` 会自动将 `node_modules/@velo/strategy-sdk` 链接到 `.velo/sdk`，Vitest / `node --test` / `tsc` 全部无缝工作。
   - 升级 `velo` 二进制后，若构建检测到 `.velo/sdk/.sdk-meta.json` 与当前二进制 `SDK_SHA256` 不一致，输出提示并支持一键 `velo strat sdk sync` 刷新本地类型。
3. **未来发布公网 npm 后的平滑迁移**：
   - 未来发布 `@velo/strategy-sdk` 到 npm 后，用户仅需将 `package.json` 中的 `"file:./.velo/sdk"` 改为 `"^0.2.0"`（并可选移除 `tsconfig.json` 中的 `.velo/sdk` 路径映射），**策略业务代码零修改**。
   - **关键安全不变量**：无论用户使用 `.velo/sdk` 还是公网 npm 包，在构建与运行期 `@velo/strategy-sdk` **始终作为运行期虚拟外部模块（`velo:strategy-sdk`）保留**——打包器绝不把用户 `node_modules/@velo/strategy-sdk` 的 JS 代码打进产物，而是记录 `sdk_version` 并在 `velo-ts-runtime` 加载时绑定宿主权威 SDK 并校核主次版本兼容性（防篡改、零体积浪费、运行期行为完全一致）。

### 2.3 四类模块导入共存与精确解析规则

首先澄清仓内实证语义：**40 个原生 Rust 指标**（`ama`/`ema`/`sma`/`rsi`/`macd`/`atr`/`bb`/`imbalance`/`vpin`/`spread_analyzer` 等，由 `nautilus-indicators` 提供）均从 **`@velo/strategy-sdk`** 导出（`import { Indicators } from "@velo/strategy-sdk"`）；**`@velo/indicators/<name>`** 为用户自定义 TS 指标命名空间（使用 `VeloIndicator(...)` 声明）。

四类导入在打包器内的解析优先级与规则如下表（严格按顺序匹配；方案 A 下所有策略一律经打包器生成单产物，`velo-ts-runtime` 运行期 `StrategyLoader` 彻底精简为仅解析 `velo:strategy.ts` 与 `velo:strategy-sdk`）：

| 优先级 | 导入形态 | 示例 | 解析与静态打包行为 |
| --- | --- | --- | --- |
| 1 | 精确匹配 `@velo/strategy-sdk` | `import { defineStrategy, Indicators } from "@velo/strategy-sdk"` | 标记为**唯一允许的外部虚拟导入**；产物顶部合并为 `import * as __velo_sdk from "@velo/strategy-sdk"`（类型导入在 TS 转译期擦除），运行期固定绑定宿主权威 `velo:strategy-sdk` |
| 2 | 测试专用子路径 `@velo/strategy-sdk/testing` | `import { createTestHarness } from "@velo/strategy-sdk/testing"` | **生产构建硬拒绝**（`ERR_SANDBOX_TEST_ONLY_IMPORT`）；仅在 `velo strat test` 测试入口图中允许 |
| 3 | 自定义指标 `@velo/indicators/<name>`（`<name>` 满足 `[a-z][a-z0-9_-]{0,63}`） | `import SpreadZ from "@velo/indicators/spread-zscore"` | 仅解析当前工程内 `<project>/<indicators_dir>/<name>.ts`，**构建期静态内联打入单产物**（其内部同样支持相对导入与纯 JS npm 包，并计入 `bundle_sha256`）；彻底移除运行期动态文件系统加载与全局 `indicator register` |
| 4 | 工程内相对导入 / `tsconfig` `paths` / `#imports` | `import { calcSignal } from "./signals/momentum"` | 按 `.ts` → `.mts` → `.js` → `.mjs` → `.cjs` → `.json` → `/index.*` 顺序解析；**强制校验规范化路径严格位于 `project_root` 内**（禁止 `../` 或符号链接逃逸）；内联打入单产物 |
| 5 | 第三方 npm 裸模块名 | `import Decimal from "decimal.js"`、`import { quantile } from "simple-statistics"` | 按 Node/Bundler 规范沿 `node_modules` 解析（支持 pnpm 符号链接与 scoped `@org/pkg`），`package.json` `exports` 条件严格限定为 **`["velo", "import", "module", "default"]`**（**显式排除 `"node"` 与 `"browser"`**，优先命中最纯净的 ESM 入口），回退 `module` → `main`；经沙箱静态校验后内联打入单产物 |
| 禁止 | Node 内置模块 / 协议导入 / 非 JS 资产 | `fs`、`node:crypto`、`http://`、`./a.wasm`、`./x.node` | **构建期直接硬拒绝**（详见 §3.3 黑名单） |

### 2.4 统一 `velo strat` 命令规范、单工程单策略根目录契约与目录内/外上下文规则

遵循用户确定的四项核心交互铁律（`#987`、`#995`、`#1001`、`#1007`、`#1019`）：
1. **统一前缀全收口（零历史别名）**：所有策略工程（`init` / `sdk sync` / `build` / `test`）、策略回测与寻优（`bt run` / `bt opt`）及策略运行运维（`start` / `status` / `set` / `pause` / `resume` / `stop` / `logs` / `list`）命令一律以 `velo strat` 开头；**彻底移除**顶层 `velo init`、顶层 `velo bt`/`velo backtest`、全局 `indicator list/register` 及冗余 `deploy`/`run` 命名。
2. **严格「单工程单策略」+ 根目录唯一入口**：每次 `velo strat init` 只生成单个策略工程，同一工程内不支持创建多个策略；`velo strat bt run/opt --strategy` 与 `velo strat start` **只接受策略工程根目录**，**不支持直接指定 `.velo.mjs` 产物文件、不支持裸单 `.ts` 文件、不支持旧工作区纯策略名**。构建产物的定位、复用、增量重打与 SHA-256 校验全部由命令基于工程根目录在内部自动完成。
3. **明确区分「目录内操作」与「目录外操作」**：在策略工程目录内（含 `src/`、`tests/` 等子目录）自动感知当前工程上下文，**无需重复指定工程根目录或策略名**；在目录外则必须显式指定**策略工程根目录**或运行目标，并对多运行实例施加严格消歧护栏防止误操作。
4. **退役 4 个旧加载模块（方案 A 减负）**：在 PR 3 一次性退役 `crates/velo-command/src/strategy_workspace.rs`（80 LOC）、`crates/velo-command/src/indicator_registry.rs`（76 LOC）、`apps/cli/src/indicators.rs`（126 LOC）及 `crates/velo-engine-core/src/strategy_staging.rs` 的单 `.ts` 双分支（收口为单一的 Bundle 校验暂存），并同步升级仓内 5 个样例、2 个 Fixture、24 个测试文件（+ 采集器 1 处可选跨程序用例）、`README.md` 与辅助脚本。

#### A. 工程上下文自动发现算法（`discover_project_root`）与优先级

```text
解析优先级（由高到低，严禁静默冲突）：
1. 显式命令参数（显式传入的 <project-dir> / <target> / --strategy <project-dir> / --manifest）
   - 显式传入工程路径时，必须直接指向含 velo.strategy.json 的策略工程根目录（严禁传 .velo.mjs、单 .ts 文件或工程子目录）
2. 目录内隐式上下文：从当前 cwd 规范化路径开始，逐级向上查找常规文件 velo.strategy.json
   - 命中首个常规文件（拒绝 symlink 越界）即锁定唯一的 project_root 与 manifest（读取 name、entry、bundle.out_dir）
   - 向上最多查找 32 层，遇到文件系统根或无权限父目录即止
3. 目录外全局模式：未命中 velo.strategy.json，必须显式提供策略工程根目录或运行目标（run_id / 策略名 / *）
```

- **REPL 交互会话继承**：在策略工程目录内启动 `velo start` 时，会话自动记住启动时的 `ProjectContext`，REPL 内直接输入 `strat start -s BTC`、`strat status`、`strat set -p ...`、`strat logs -f`、`strat stop` 享受与单次 CLI 完全一致的免路径/免目标体验。

#### B. 「目录内 vs 目录外」全命令对照表

| 命令 | 目录内操作（`cwd` 或父目录含 `velo.strategy.json`，`name = <N>`） | 目录外操作（无 `velo.strategy.json`） | 显式覆盖、消歧与安全护栏 |
| --- | --- | --- | --- |
| **`velo strat init`** | **硬拒绝**（`ERR_ALREADY_IN_PROJECT`）：严禁在已有工程及其子目录内再次初始化或嵌套创建第二个策略 | **`velo strat init <dir>`**（必填 `<dir>`，支持 `.` 初始化当前空目录；每次只生成单个策略） | `--force` 仅允许重生成已有模板文件，绝不静默清空非空 `src/` |
| **`velo strat sdk sync`** | **`velo strat sdk sync`**（免路径，自动刷新 `project_root/.velo/sdk/`） | **`velo strat sdk sync <project-dir>`**（必填工程根目录，缺省报 `ERR_NOT_IN_STRATEGY_PROJECT`） | 显式传 `<project-dir>` 覆盖 `cwd` |
| **`velo strat build`** | **`velo strat build`**（免路径，在 `project_root` 或 `src/` 子目录内均自动构建输出至 `project_root/<out_dir>/`） | **`velo strat build <project-dir>`**（必填工程根目录） | 显式传 `<project-dir>` 覆盖 `cwd` |
| **`velo strat test`** | **`velo strat test`**（免路径，自动发现 `project_root/tests/**/*.test.ts`）；也可指定单测文件 `velo strat test tests/risk.test.ts` | **`velo strat test <project-dir\|test-file>`**（必填工程根目录或工程内单测文件） | 指定单个 `.test.ts` 时自动向上解析其所属唯一 `project_root` |
| **`velo strat bt run` / `velo strat bt opt`** | **免写 `--strategy`**：`velo strat bt run --data-dir ~/velo-data --symbols BTC [--prebuilt] --report-dir ./reports/run-01`<br>`velo strat bt opt --data-dir ~/velo-data --symbols BTC --param fast=3:10:1`（未传 `--strategy` 且未传 `--manifest` 时自动定位 `project_root`） | **`velo strat bt run --strategy <project-dir> [--prebuilt] ...`**<br>**`velo strat bt opt --strategy <project-dir> [--prebuilt] ...`**（或 `--manifest <file>`，必填） | **唯一回测/寻优入口**（已移除顶层 `velo bt`/`velo backtest`）；只认策略工程根目录，严禁传 `.velo.mjs`、单 `.ts` 或子目录；`--json` stdout 纯净 |
| **`velo strat start`** | **`velo strat start -s BTC`**（免路径，自动定位 `project_root` 并复用/增量构建产物启动）<br>严谨实盘：**`velo strat start --prebuilt -s BTC`**（免路径，严格复用 `project_root/dist/<N>.velo.mjs` + `.velo.meta.json` 并校验 SHA-256，**拒绝隐式重打包**） | **`velo strat start <project-dir> [--prebuilt] -s BTC`**（必填**策略工程根目录**） | **只认工程根目录**（拒绝 `.velo.mjs`、裸单 `.ts` 与旧纯策略名）；显式 `<project-dir>` 必须直接包含 `velo.strategy.json` |
| **`velo strat status`** | **`velo strat status [--watch]`**（免目标，自动聚焦当前工程 `<N>` 的运行实例，提示可用 `--all` 或 `*` 看全环境） | **`velo strat status [<target>] [--watch]`**（省略时展示全环境全部运行实例） | 传 `*` 或 `--all` 查看全环境所有运行实例 |
| **`velo strat logs`** | **`velo strat logs [-f]`**（免目标，自动匹配当前工程 `<N>` 实例） | **`velo strat logs <target> [-f]`**（必填 `<target>`：`run_id` / 策略名 / `*`） | 若当前工程同时存在 **≥2 个活跃实例**，拒绝猜测，返回 `ambiguous_strategy_target` 并列出候选 `run_id` + 品种 |
| **`velo strat set`** | **`velo strat set -p spread_bps=8`**（免目标，自动作用于当前工程 `<N>` 唯一活跃实例） | **`velo strat set <target> -p spread_bps=8`**（必填 `<target>`） | **实盘防误改护栏**：仅当匹配到恰好 1 个本工程活跃（Running/Paused）实例时生效；≥2 个实例强报 `ambiguous_strategy_target` 并列候选 `run_id` |
| **`velo strat pause` / `resume` / `stop`** | **`velo strat pause` / `resume` / `stop`**（免目标，自动作用于当前工程 `<N>` 唯一符合状态的实例） | **`velo strat pause\|resume\|stop <target>`**（必填 `<target>`：`run_id` / 策略名 / `*`） | **实盘防误停护栏**：仅当匹配到恰好 1 个处于合法前置状态的本工程实例时执行；**≥2 个实例严禁猜测或群停**，强报 `ambiguous_strategy_target` 要求指定 `run_id` 或显式 `*` |
| **`velo strat list`** | 展示当前工程清单摘要（`name` / `version` / `entry` / `tier` / `dist` 状态） | `velo strat list [<parent-dir>]`（扫描目录下直接包含 `velo.strategy.json` 的独立策略工程列表） | 彻底退役旧 `examples/strategies/*.ts` 单文件扫描 |

#### C. CLI 本地直通路由规则（`apps/cli/src/main.rs`）
- 在连接或自动拉起 Paper/Live `velod` 之前，统一新增 `try_strat_passthrough` 路由分发（与既有 `try_data_passthrough` 对齐，并**移除**旧 `try_backtest_passthrough` 与 `indicators.rs`）：
  - `velo strat init`、`velo strat sdk sync`、`velo strat build`、`velo strat test`、`velo strat list`、`velo strat logs --offline` 全部在本地直接完成并退出，**绝不触发 `ensure_daemon_running()`**；
  - `velo strat bt <run|opt>` 在 CLI 预处理阶段识别工程根目录（目录内自动省略 `--strategy`，目录外校验 `--strategy <project-dir>` 根清单），内部完成产物复用/增量构建（或 `--prebuilt` 验真）与哈希固化后提交至独立回测服务（`velod --environment backtest`），**绝不拉起 Paper/Live `velod`**；
  - `velo strat start` 在本地解析工程根目录并在内部自动定位/校验/复用产物（默认走 `.velo/cache/` 增量构建，传 `--prebuilt` 时严格核验 `dist/<name>.velo.mjs` + `.velo.meta.json` 哈希），再通过内部 IPC 仅传递已暂存/校验的产物路径与 `expected_sha256` 交由 `velod` 复核加载（用户全程只面对工程根目录，不接触产物路径）；
  - `velo strat pause/resume/stop/set/status/logs`（在线模式）在目录内省略 `<target>` 时，由 CLI 解析 `manifest.name` 并标记为 `project_scoped: true` 发往 `velod`，由 `velod` 执行精确匹配与多实例消歧；
  - 若用户输入已退役的顶层 `velo bt ...` / `velo backtest ...` / `indicator ...`，返回明确迁移错误提示（例如 `Command 'velo bt' has been replaced by 'velo strat bt'`，退出码 2），不保留旧执行分支。

#### D. 显式目标唯一校验规则（方案 A · 单轨无歧义）

当用户显式传入策略目标（`velo strat start <TARGET>`、`velo strat bt run/opt --strategy <TARGET>`、`RunFile.strategy`）时，仅接受**策略工程根目录**：
1. **命中策略工程根目录**（`<TARGET>` 为目录且直接包含常规文件 `velo.strategy.json`）→ **合法通过**：基于根目录内部自动复用/增量构建产物（或 `--prebuilt` 锁死 `dist/` 产物）并执行哈希校验；
2. **误传产物文件**（`<TARGET>` 为 `.velo.mjs` / `.velo.meta.json` / `.velo.mjs.map`）→ **硬拒绝**（`ERR_BUNDLE_FILE_NOT_ACCEPTED`），明确提示传入策略工程根目录（锁死已构建版本时附加 `--prebuilt`）；
3. **误传裸单 `.ts` 文件、旧纯策略名或工程子目录**（例如 `foo.ts`、`sma_crossover`、`~/my-mm-strategy/src`、`~/my-mm-strategy/src/index.ts`）→ **硬拒绝**（`ERR_EXPECTED_PROJECT_ROOT`），明确提示传入包含 `velo.strategy.json` 的策略工程根目录（或使用 `velo strat init <dir>` 创建新策略工程）。

> **说明**：`crates/velo-ts-runtime` 内部的底层 Rust API（`TsStrategyCore::new` 等）仍接收内存源码字符串供引擎自身单元测试使用，与用户侧 CLI 策略工程规范完全解耦，因此 ~1,300+ 底层单测不受影响。

#### E. 端到端研发体验流对比（目录内 vs 目录外）

**场景一：策略工程目录内日常研发与实盘（全链路 `velo strat`，免重复工程根目录与策略名）**

```bash
# 在目录外创建单个策略工程，随后进入工程目录
velo strat init ~/my-mm-strategy
cd ~/my-mm-strategy

# 以下命令均在工程目录内（或其 src/、tests/ 子目录内）执行，无需再写路径或策略名
npm install decimal.js simple-statistics
velo strat test
velo strat build
velo strat bt run --data-dir ~/velo-data --symbols BTC --report-dir ./reports/run-01
velo strat bt opt --data-dir ~/velo-data --symbols BTC --param fast=3:10:1

# 研发调试自动增量构建启动，或严谨实盘通过 --prebuilt 锁定 dist 已构建产物
velo strat start -s BTC
# 严谨实盘：velo strat start --prebuilt -s BTC

# 运行态观测、热改参、追踪日志与停机均免写策略名（多实例时强消歧防误操作）
velo strat status --watch
velo strat set -p spread_bps=8
velo strat logs -f --level info
velo strat stop
```

**场景二：目录外操作（全链路 `velo strat`，只指定策略工程根目录，不指定产物文件）**

```bash
velo strat init ~/my-mm-strategy
velo strat test ~/my-mm-strategy
velo strat build ~/my-mm-strategy
velo strat bt run --data-dir ~/velo-data --symbols BTC --strategy ~/my-mm-strategy --report-dir ./reports/run-01
velo strat bt opt --data-dir ~/velo-data --symbols BTC --strategy ~/my-mm-strategy --param fast=3:10:1
velo strat start ~/my-mm-strategy -s BTC
# 严谨实盘（锁死已 build 产物，依然只传工程根目录）：
velo strat start ~/my-mm-strategy --prebuilt -s BTC
velo strat status my-mm-strategy --watch
velo strat logs my-mm-strategy -f --level info
velo strat stop my-mm-strategy
```

---

## 3. 板块二：构建/打包工具链、沙箱静态校验、版本哈希固化与堆栈映射

### 3.1 打包工具链方案对比与选型

结合 Velo 三平台（Windows/macOS/Linux）纯 Rust 离线 CI、`.github/scripts/check-production-dependencies.sh` 边界门禁与控制代码/二进制膨胀的要求，对比三类方案：

| 评估维度 | 方案 A（推荐）：内置纯 Rust 打包器 `crates/velo-strategy-bundler`（复用已锁 `oxc =0.101.0` + `oxc_sourcemap =6.1.1` + `oxc_resolver`） | 方案 B：内嵌 `rolldown` Rust crate | 方案 C：子进程调用外部 `esbuild` / `bun` |
| --- | --- | --- | --- |
| 外部运行依赖 | **零外部二进制依赖**（无需安装 Node/esbuild/bun 即可打包与离线测试） | 零外部二进制依赖 | 强依赖用户本机及 CI 预装特定版本 `esbuild`/Node |
| 三平台离线 CI 契合度 | **原生 100% 离线通过**（`cargo test --locked --offline`） | 编译极重且常与现有 `oxc =0.101.0` 版本冲突 | **破坏现有纯 Rust 离线 CI**（三平台须另装工具并面临版本漂移） |
| 依赖门禁与二进制体积 | 仅新增 1 个轻量纯 Rust crate `oxc_resolver`（`default-features = false`），零 V8/Nautilus/网络依赖，可被 `velo-cli` 与 `velod` 安全共享；代码量可控（~1,500–2,000 LOC） | 拉入 ~150+ 传递依赖、Rust API 尚未稳定、二进制与编译耗时大幅膨胀 | `velo-cli` 虽轻，但需跨平台进程管理、路径转义与版本对齐，且 Rust 侧仍须再用 `oxc` 做沙箱静态校验 |
| 确定性构建（跨 OS 同哈希） | **完全可控**（POSIX 相对模块 ID、固定遍历序、无时间/绝对路径泄漏） | 可控 | 不同平台/小版本 `esbuild` 输出字节可能差异，破坏 `bundle_sha256` 跨机一致性 |
| 生态覆盖与边界 | 覆盖全部 ESM、标准静态 CJS（`module.exports`/`require("literal")`）与 JSON 纯计算包；不支持动态 `require(expr)`/奇异 UMD（而动态 `require` 本就违背沙箱红线） | 全量 JS 打包能力 | 全量 JS 打包能力 |

**最终选型**：**方案 A —— 新增纯 Rust crate `crates/velo-strategy-bundler`**。

#### 核心架构：基于模块闭包表的确定性单文件链接（零脆弱 Scope-Hoisting）

为兼顾实现简洁、零重名污染与热路径零开销，打包器采用 **“依赖图拓扑发现 → `oxc` AST 沙箱校验与 TS 转译 → 确定性模块注册表封装 → `oxc_sourcemap` 级联映射”** 四阶段管线：

```mermaid
flowchart LR
    IN["velo.strategy.json + src/**\n+ indicators/** + node_modules/**"]
    R["1. 模块图发现\noxc_resolver\n(conditions: velo/import/module/default\n禁用 node/browser · 拓扑排序)"]
    A["2. 解析与静态沙箱审计\noxc_parser + oxc_semantic\ntypeof 全局常量折叠 + 死分支裁剪\n黑/白名单 + indicators 重复键校验"]
    T["3. 转译与模块封装\noxc_transformer + oxc_codegen\nESM 活绑定包装 / 静态 CJS 包装 / JSON\n仅保留 @velo/strategy-sdk 外部导入"]
    L["4. 确定性链接与映射\nConcatSourceMapBuilder (oxc_sourcemap)\nSHA-256 固化 · 体积分级校验"]
    OUT[".velo.mjs (单产物)\n.velo.mjs.map (外部 SourceMap v3)\n.velo.meta.json (哈希与审计清单)"]

    IN --> R --> A --> T --> L --> OUT
```

关键工程细节：
1. **依赖边界隔离**：`crates/velo-strategy-bundler` 仅依赖 `oxc`（复用 workspace 锁定 `=0.101.0`）、`oxc_sourcemap`（已锁 `6.1.1`）、`oxc_resolver`（`default-features = false`）、`sha2`、`serde`、`serde_json`、`thiserror`、`velo-command`。在 `.github/scripts/check-production-dependencies.sh` 中新增对其的独立检查，禁止任何 V8、Nautilus、Parquet 与网络库进入其依赖树。
2. **ESM / CJS / JSON 互操作**：
   - **ESM 模块**：重写 `import` 为 `__velo_import(depId)`，重写 `export` / `export * from` 为模块命名空间上的 `Object.defineProperty` getter（支持 ESM 活绑定与模块循环引用）；`@velo/strategy-sdk` 统一提升至文件顶部作为唯一外部 `import * as __velo_sdk from "@velo/strategy-sdk"`。
   - **CJS 模块**（`.cjs` 或 `package.json` 非 `"type": "module"` 且含 `module.exports`/`exports`/`require`）：封装为 `function(module, exports, require)`，仅允许字面量 `require("...")` 静态重写为 `__velo_require(depId)`；提供 `__velo_interop_cjs` 兼容 ESM `import Decimal from "decimal.js"` 默认导入与具名导入（实测覆盖 `decimal.js`、`bignumber.js`、`fast-deep-equal`、`simple-statistics`、`zod`、`lodash-es`、`ml-matrix` 等主流纯 JS 计算包）。
   - **JSON 模块**：构建期用 `serde_json` 规范化序列化并受单文件体积限制，无可执行代码。
   - **热路径零损耗**：模块初始化仅在 `mod_evaluate` 执行一次；策略回调 `on_quote`/`on_bar` 等直接运行在 V8 TurboFan 编译的普通闭包上，热路径**零模块表查表开销**。
3. **诚实说明已知不支持边界**：
   - 不支持动态 `require(expr)`、动态 `import(expr)`、JSX/TSX、CSS/WASM/二进制资源导入、以及高度动态改写 `require.cache` 的老旧 UMD 包；命中时给出精确文件路径、行号与可操作替代建议（如优先选用该包的 ESM 入口或纯 JS 替代库）。

### 3.2 显式构建、自动打包运行、产物格式、哈希固化与分级配额

#### A. 显式构建 vs 自动打包运行契约

| 操作 | 命令 | 行为契约 |
| --- | --- | --- |
| **显式构建** | 目录内：`velo strat build`<br>目录外：`velo strat build <project-dir>` | 面向单个策略工程根目录，完整执行打包与沙箱校验，原子写出 `dist/<name>.velo.mjs`、`.velo.mjs.map`、`.velo.meta.json`（先写临时文件再 `sync_all` + rename）。 |
| **自动打包回测** | 目录内：`velo strat bt run/opt --data-dir ... [--prebuilt]`<br>目录外：`velo strat bt run/opt --strategy <project-dir> [--prebuilt] ...` | **只接受策略工程根目录**（拒绝 `.velo.mjs`、裸单 `.ts` 与工程子目录）。默认基于 `project_root` 源码树与依赖指纹自动命中/增量构建 `<project>/.velo/cache/<fp>.velo.mjs`；传 `--prebuilt` 时强制复用并校验 `dist/<name>.velo.mjs` + `.velo.meta.json`（拒绝隐式重打包），随后以内部产物路径与 `expected_sha256` 提交至 `velod --environment backtest`。 |
| **自动打包启动 / 预构建运行** | 目录内：`velo strat start [--prebuilt] -s BTC ...`<br>目录外：`velo strat start <project-dir> [--prebuilt] -s BTC ...` | **只接受策略工程根目录**（拒绝直接传 `.velo.mjs` 产物文件）。目录内省略路径自动定位 `project_root`；默认增量打包至 `.velo/cache/<fp>.velo.mjs`，传 `--prebuilt` 时强制校验复用 `dist/<name>.velo.mjs` + `.velo.meta.json`。CLI 内部通过 IPC v8 `StratCmd::Start` 传递内部产物路径、`expected_sha256` 与 `sourcemap_path`（避免突破 IPC 64 KiB 帧上限）。 |
| **运行期防 `node_modules` 漂移** | `velod` / `velo-backtest` 加载阶段 | 1. 仅读取单个 `.velo.mjs` 字节并暂存至私有 `NamedTempFile`（**永不访问 `node_modules`**）；<br>2. 实时计算 `SHA-256(bundle_bytes)` 并强校验 `== expected_sha256`（篡改即拒 `bundle_hash_mismatch`）；<br>3. 对产物字节再跑一遍快速 `oxc` 静态沙箱复核（纵深防御）；<br>4. `StrategyStatus.version`、`RunHistory.source_sha256`、回测 JSON `manifest` 与 HTML 报告全部固化记录该 `bundle_sha256`。 |

#### B. 单产物格式（`.velo.mjs` + `.velo.meta.json`）

- `.velo.mjs` 第 1 行为机器可读规范化头注释（不含易变时间戳或绝对路径，确保跨平台逐字节一致）：
  ```js
  // @velo-bundle {"schema":1,"name":"my-strategy","sdk_version":"0.1.0","tier":"standard","source_tree_sha256":"9f3a...","sourcemap":"my-strategy.velo.mjs.map"}
  import * as __velo_sdk from "@velo/strategy-sdk";
  // ... deterministic module registry & entry export ...
  ```
- `bundle_sha256` 定义为 **`.velo.mjs` 整文件字节的 SHA-256 十六进制摘要**，记录在伴生 `my-strategy.velo.meta.json` 中：
  ```json
  {
    "schema_version": 1,
    "name": "my-strategy",
    "version": "0.1.0",
    "bundler_version": "0.1.0",
    "sdk_version": "0.1.0",
    "tier": "standard",
    "bundle_file": "my-strategy.velo.mjs",
    "bundle_sha256": "e3b0c442...",
    "bundle_bytes": 84210,
    "source_tree_sha256": "9f3a8c10...",
    "sourcemap_file": "my-strategy.velo.mjs.map",
    "sourcemap_sha256": "7b21d9e0...",
    "module_count": 14,
    "dependencies": [
      { "name": "decimal.js", "version": "10.4.3", "files": ["decimal.mjs"] }
    ],
    "sandbox_audit": {
      "passed": true,
      "warnings": []
    }
  }
  ```

#### C. 产物尺寸与 V8 内存配额分级策略（两级极简档位）

方案 A 退役 256 KiB 旧单文件档位后，结合 `guard.rs`（64 MiB 堆 / 16 MiB ArrayBuffer）与 `crates/velo-backtest/src/budget.rs`（`lane_bytes` 内存预占），统一精简为清晰的**两级配额**：

| 级别 | 产物字节上限 | V8 Heap 上限 | ArrayBuffer 上限 | 启动超时 (`start_timeout`) | `bt opt` 单 Lane 内存预算 | 声明与告警 |
| --- | --- | --- | --- | --- | --- | --- |
| **`standard`（默认）** | **`1 MiB`**（> `512 KiB` 构建期 `WARN`） | `64 MiB` | `16 MiB` | `4s`（实盘）/ `5s`（回测） | ~96 MiB/isolate | 默认，无需声明 |
| **`extended`（重计算显式）** | **`4 MiB`**（硬顶，不可突破） | `128 MiB` | `32 MiB` | `6s` / `8s` | **自动提升至 ~176 MiB/isolate**（`budget.rs` 自动下调 `velo strat bt opt` 并行 lane 数，防止宿主机 OOM） | 须在 `velo.strategy.json` 显式设 `"tier": "extended"`，且启动/回测摘要显式标出 |

### 3.3 沙箱静态校验黑/白名单与两级纵深防御

#### 白名单（允许）
- 纯 ECMAScript（ES2022+）语法与内建数值/集合/类型化数组/正则/JSON/BigInt/Math API；
- 有参确定性 `new Date(timestampMs)` 与 `Date.UTC(...)`（允许基于 `bar.ts_event` / `tick.ts_event` 解析 UTC 时段；使用本地时区方法如 `getHours()` 时输出构建 `WARN` 建议使用 `getUTCHours()`）；
- `@velo/strategy-sdk`、`@velo/indicators/<valid-name>`、工程内相对路径模块及通过下述校验的纯 JS/TS/JSON 第三方包。

#### 强制黑名单（构建期 + 加载期双阶段静态拦截，命中即报错拒绝）

| 类别 | 拦截规则（AST / 模块解析级） | 错误码与提示策略 |
| --- | --- | --- |
| **Node 内置与外部协议** | 任何 `node:*`、`bun:*`、`deno:*`、`http(s):`、`file:`、`data:` 及全部 Node 内置裸名（`fs`/`fs/promises`/`net`/`http`/`https`/`http2`/`dgram`/`tls`/`dns`/`child_process`/`worker_threads`/`cluster`/`os`/`process`/`crypto`/`stream`/`zlib`/`vm`/`v8`/`inspector`/`perf_hooks`/`async_hooks`/`readline`/`repl`/`tty`/`module`/`path`/`url`/`util`/`querystring`/`buffer`/`events`/`timers`/`diagnostics_channel`/`assert`/`wasi`/`sqlite`） | `ERR_SANDBOX_FORBIDDEN_IMPORT`：标出源文件路径、行号及整个 `import` 引用链 |
| **原生插件与 WASM/共享内存** | `.node`/`.wasm`/`.dll`/`.so`/`.dylib` 文件；任意可达的 `WebAssembly`、`SharedArrayBuffer`、`Atomics`、`ShadowRealm`、`Worker` 访问 | `ERR_SANDBOX_NATIVE_OR_WASM` |
| **动态代码与动态加载** | `eval(...)`、`new Function(...)`、`Function(...)`、`import(...)` 表达式、非常量 `require(expr)`、`import.meta.resolve`、`with` 语句 | `ERR_SANDBOX_DYNAMIC_CODE` |
| **异步与定时逃逸** | 顶层 `await`（TLA）；策略生命周期钩子（`on_start`..`on_stop`）声明为 `async`；可达的 `setTimeout`/`setInterval`/`setImmediate`/`queueMicrotask`/`fetch`/`XMLHttpRequest`/`WebSocket`/`EventSource` | `ERR_SANDBOX_ASYNC_OR_IO` |
| **无界宿主全局** | 可达的自由标识符 `Deno`、`process`、`Buffer`、`__dirname`、`__filename`、`global`、`console`（**注意下述 `typeof` 折叠豁免**） | `ERR_SANDBOX_FORBIDDEN_GLOBAL`（`console` 提示改用 `ctx.log`） |
| **非确定性挂钟** | `Date.now()`、**零参数** `new Date()`、函数调用 `Date()`、`performance.now()`、`Intl.DateTimeFormat().resolvedOptions()`（宿主时区依赖） | `ERR_SANDBOX_NONDETERMINISTIC_CLOCK`（提示使用回调参数的 `event.ts_event` / `now_ms`） |
| **测试专用模块泄漏** | 生产打包图引用 `@velo/strategy-sdk/testing` | `ERR_SANDBOX_TEST_ONLY_IMPORT` |

> [!IMPORTANT]
> **关键编译器工程细节 —— 第三方包环境探测 `typeof` 常量折叠与死分支消除（DCE）**：  
> 绝大多数真实纯 JS npm 包（如 `decimal.js`、`zod`、`lodash-es`、`simple-statistics`）都包含 UMD/跨环境探测代码，例如 `if (typeof process !== "undefined" && process.versions?.node) { ... }` 或 `if (typeof Buffer !== "undefined") { ... }`。若粗暴拦截所有 `process`/`Buffer` 标识符，会导致大量合法纯计算包误报不可用。  
> **解法**：打包器在沙箱审计前先执行确定性常量折叠：将自由变量的 `typeof <blocked_global>`（如 `typeof process`/`typeof Buffer`/`typeof WebAssembly`/`typeof window`/`typeof Deno`/`typeof console`）折叠为字面量 `"undefined"`，对由此产生的恒假 `if`/`&&`/`?:` 分支执行死代码裁剪（DCE），再对**剩余可达 AST**执行严格黑名单检查。同时，对 `Math.random()` 在构建期输出 `WARN`（告知回测期将由 `--seed` 确定性接管，实盘使用 V8 PRNG），并在 `velo-ts-runtime` 历史回测模式（`historical_seed.is_some()`）的 `bootstrap.js` 中对 `Date.now` 和零参 `new Date()` 施加运行期兜底拦截（抛出 `DeterminismError`），形成真正的“静态 + 运行时”双重闭环。

### 3.4 运行时错误堆栈的源码位置还原（Rust 侧懒加载 SourceMap v3）

1. **生成**：`crates/velo-strategy-bundler` 使用 `oxc_codegen`（`CodegenOptions { source_map_path: Some(...) }`）为每个模块生成局部映射，再经 `oxc_sourcemap::ConcatSourceMapBuilder` 按最终拼接行偏移合成为标准 **SourceMap v3**（`<name>.velo.mjs.map`），源路径一律使用规范化 POSIX 相对路径（`src/signals/momentum.ts`、`npm:decimal.js@10.4.3/decimal.mjs`），默认省略 `sourcesContent` 控制体积。
2. **零 V8 堆占用 & 热路径零开销**：
   - `.velo.mjs.map` **绝不注入 V8 Isolate 堆内存**，也不做内联 `data:` URL（避免侵占 64 MiB 策略堆）；
   - 由 `StagedStrategy`（`velo-engine-core/src/strategy_staging.rs`）在宿主机侧保留可选 `sourcemap: Option<NamedTempFile>`，传入 `TsStrategyCore` 的 Rust 结构体字段中**懒加载**（正常运行时完全不解析）。
3. **异常路径还原**：
   - 仅当 `TsStrategyCore` 捕获到加载错误、运行期抛出异常或超时中断时，在 `format_v8_exception()`（`crates/velo-ts-runtime/src/runtime.rs:1487`）中懒解析 `.map`（单文件硬限 ≤ 8 MiB），匹配 V8 堆栈帧 `velo:strategy.ts:<line>:<col>`，调用 `SourceMap::lookup_token(line - 1, col - 1)` 还原为原始文件与行列号：
     ```text
     Error: spread_bps must be positive
         at computeQuotes (src/quoting/engine.ts:42:11)
         at Object.on_quote (src/index.ts:88:19)
     ```
   - **短摘要优先保留顶帧**：鉴于 `StrategyStatus.last_error`（256 字符上限）与 `driver.rs`（2048 字符上限）存在截断，格式化时将最顶层用户源码帧（`src/quoting/engine.ts:42:11: Error: ...`）置于首行，完整还原堆栈写入策略结构化日志（§4.2）与回测错误输出。

---

## 4. 板块三：策略独立单测与日志排查（`strat logs`）

### 4.1 脱离 `velod` 守护进程的轻量策略单测方案

为同时满足「**零守护进程、零外部 Node 依赖、100% 真实 V8 + 40 原生 Rust 指标验证**」以及「**支持用户在 VS Code / Vitest / `node --test` 中原生断点调试**」，设计 **双运行器同构单测方案**：

```mermaid
flowchart TB
    TEST["用户单测文件 tests/strategy.test.ts\nimport { describe, test, assert, createTestHarness } from '@velo/strategy-sdk/testing'\nimport strategy from '../src/index.ts'"]
    TEST -->|"路径 1（推荐 · 零守护进程 · 零 Node）\nvelo strat test [dir|file] [--filter] [--json]"| V8T["velo CLI 打包测试图\n→ 拉起一次性无状态 velod --run-strategy-tests\n(不绑定 IPC · 不读凭据 · 不连网 · 跑完即退)\n真实 V8 沙箱 + 40 个真实 Rust 原生指标 + SourceMap 还原"]
    TEST -->|"路径 2（可选 · IDE 断点调试）\nnpm test (node --test / vitest / bun test)"| NODET["纯 TS 轻量 Harness (.velo/sdk/testing.ts)\n纯内存模拟 ctx.trade / ctx.query / ctx.book / 自定义指标\n原生指标支持 mock 注入"]
```

#### 核心设计要点
1. **为何用无状态一次性 `velod --run-strategy-tests` 而非守护进程或第三二进制？**
   - 保持全仓**双二进制架构**（`velo` 仍零 V8，`check-production-dependencies.sh` 零妥协），参照 `apps/velod/src/main.rs` 已有的 `--build-info` 快速退出分支，新增 `--run-strategy-tests` 一次性本地子模式：
   - **完全脱离守护进程**：不获取 `.lock`、不监听 IPC、不创建 `LiveNode`、不加载凭据、不触碰 `<velo_data_dir>`，通过临时 JSON 清单或 stdin 接收打包好的测试 bundle，跑完所有用例输出结构化报告后立即退出释放全部资源。
   - **离线三平台 CI 原生可测**：`velo strat test` 在 Windows/macOS/Linux 上完全不依赖 Node.js/Vitest，可直接作为 Velo 自身与用户策略工程的 CI 门禁。
2. **`@velo/strategy-sdk/testing` 统一测试 API**：
   ```ts
   import { describe, test, assert, createTestHarness } from "@velo/strategy-sdk/testing";
   import strategy from "../src/index";

   describe("momentum strategy", () => {
     test("buys when fast EMA crosses above slow EMA", () => {
       const h = createTestHarness(strategy, {
         instrument: "BTC-USD-PERP.HYPERLIQUID", // 或 roles: { leader: "BTC-...", trade: "ETH-..." }
         barInterval: "1m",
         params: { fast: 3, slow: 5 },
         fixtures: {
           instrument: { symbol: "BTC", price_increment: "0.1", size_increment: "0.001" },
           balance: { total: "10000", free: "10000" },
           positions: [],
         },
       });
       h.start();
       h.setBook({ bids: [[50000, 2]], asks: [[50001, 2]], ts_ms: 1_700_000_000_000 });
       for (const close of [100, 101, 102, 104, 108, 112]) {
         h.emitBar({ open: close, high: close, low: close, close, volume: 10, ts_ms: 1_700_000_000_000 });
       }
       assert.equal(h.trades.length, 1);
       assert.equal(h.trades[0].kind, "market");
       assert.equal(h.trades[0].side, "BUY");
       h.stop();
     });
   });
   ```
   - **能力清单**：
     - 完整支持单品种 Form A 与多角色 Form B（`roles` 权限隔离：`observe` 角色下单必抛 `unauthorized_instrument`）；
     - 驱动全部回调：`start()`、`emitQuote()`、`emitTrade()`、`emitBookDeltas()`、`emitBar()`、`emitTimer(ms)`、`emitMarkFunding()`、`emitOrderEvent()`、`emitPositionEvent()`、`updateParams()`（含只读 `on_param_change` 与异常回滚验证）、`stop()`；
     - 在 `velo strat test` 下使用**真实的 `bootstrap.js` 二进制下单编码**与**真实的 40 个 `nautilus-indicators` 原生 Rust 指标**，以及真实的 OOM/Watchdog（可单测验证超时/内存超限）；
     - 内置断言库（`assert.ok`、`equal`、`deepEqual`、`throws`、`approxEqual`）与简洁终端/JSON 输出（`PASS`/`FAIL`、耗时、SourceMap 还原后的错误位置与策略日志）。
3. **CLI 参数**：
   - 目录内：`velo strat test [<test-file>] [--filter <pattern>] [--timeout-ms <ms>] [--bail] [--json]`（省略路径时自动发现 `project_root/tests/**/*.test.ts`）
   - 目录外：`velo strat test <dir|test-file> [--filter <pattern>] [--timeout-ms <ms>] [--bail] [--json]`（必填路径；按 POSIX 路径排序执行，每个测试文件独立 V8 Isolate 强隔离，避免用例间全局状态污染）。

### 4.2 沙箱可控结构化日志与 `velo strat logs` 实时追踪

#### A. 沙箱内可控结构化日志接口（严禁放开 `console`）

在 100% 向后兼容既有 `ctx.log(message: string)` 的前提下，将 `ctx.log` 升级为可调用的冻结结构化日志对象（`globalThis.console` **继续保持删除状态**）：

```ts
export type LogLevel = "debug" | "info" | "warn" | "error";
export type LogFieldValue = string | number | boolean | null;
export type LogFields = Readonly<Record<string, LogFieldValue>>;

export interface StrategyLogger {
  /** 向后兼容：等价于 ctx.log.info(message, fields) */
  (message: string, fields?: LogFields): void;
  readonly debug: (message: string, fields?: LogFields) => void;
  readonly info: (message: string, fields?: LogFields) => void;
  readonly warn: (message: string, fields?: LogFields) => void;
  readonly error: (message: string, fields?: LogFields) => void;
}
```

#### B. 微秒热路径与防日志风暴四道防线

| 防线层级 | 机制 | 性能与安全保障 |
| --- | --- | --- |
| **1. JS 入口级短接（热路径核心）** | `bootstrap.js` 持有整数阈值 `minLogLevel`（默认 `1=info`，启动可通过 `--log-level` 配置）。调用 `ctx.log.debug(...)` 时若 `level < minLogLevel`，**单次整数比较立即 `return`**；且仅当本回调内至少有 1 条日志通过级别门禁时才懒分配 `logs` 数组（优化掉现状 `bootstrap.js:970` 每次回调无条件创建空数组的开销）。 | 未触发日志的 `on_quote` 回调**零额外分配、零 op 跨越**<br>屏蔽的 `debug` 日志耗时 **< 10 ns** |
| **2. 单回调有界配额与原始值约束** | 沿用每回调上限 `16` 条；`message` 截断 `512` 字符并去除控制字符；`fields` 仅接受自有属性且最多 **8 个键**（键名 ≤ 32 字符），值仅限 `string`（≤ 128 字符）/ 有限 `number` / `boolean` / `null`（**拒绝嵌套对象、数组与函数**，防止误传整本 L2 盘口造成序列化卡顿或堆暴涨）；单条序列化后硬顶 `1024` 字节。 | 杜绝单回调日志膨胀破坏 1s Watchdog 与 4 MiB 步帧上限 |
| **3. Rust 宿主滑动令牌桶限流** | 每个策略运行实例持有独立令牌桶：**持续 50 条/秒、突发 100 条**（`error` 与 `source="runtime"` 生命周期事件享有独立预留突发额度，不被低级别刷屏挤掉）。超限日志 O(1) 直接丢弃并累加原子计数 `suppressed`，每 5 秒最多注入 1 条 `source="runtime", level="warn", msg="log_rate_limited", fields={suppressed: N}` 提示。 | 策略死循环/每 tick 狂打日志时 CPU/磁盘零风暴，实盘交易不受丝毫影响 |
| **4. 异步非阻塞落盘与有界轮转** | 新增 `crates/velo-storage/src/strategy_log.rs`，复用 `audit_log.rs` 成熟的异步 `SyncSender`（4,096 槽 `try_send` 非阻塞，满队列原子计 `dropped_count`）+ `BufWriter` + `O_NOFOLLOW` / `0o600` 私有权限。<br>路径：`<velo_data_dir>/logs/strategies/<env>[.<ns_hash>]/<run_id>.jsonl`。<br>单运行文件达 **10 MiB** 自动轮转至 `.1`（上限 20 MiB/run）；历史已完成运行日志最多保留 **32 份**（对齐 `run_history.rs` `MAX_FINISHED_RUNS`）。`RunHistory` 依然严守隐私边界不写入日志文本。 | 磁盘占用严格有上界，热路径零同步磁盘 I/O |

#### C. 统一日志记录 Schema（JSONL v1）

将策略主动日志与运行时生命周期/故障事件（启动、暂停、恢复、改参、异常与 SourceMap 还原堆栈、停机、限流摘要）统一收口到同一流：

```json
{"v":1,"seq":42,"ts_ms":1766900000123,"run_id":"1234-1766900000000","strategy":"my-strategy","source":"strategy","level":"info","hook":"on_quote","msg":"quote skewed","fields":{"skew_bps":2.5,"inv":0.12}}
```

#### D. `velo strat logs` CLI 与增量游标 IPC 契约

- **CLI 语法**：
  ```text
  # 目录内（自动锁定当前工程策略；多活跃实例时要求显式指定 run_id 或 *）
  velo strat logs [--follow | -f] [--level <debug|info|warn|error>]
                  [--source <all|strategy|runtime>] [--since <duration|ts_ms>]
                  [--grep <text>] [--tail <N>] [--offline] [--json]

  # 目录外（必填 <target>：run_id / 策略名 / *）
  velo strat logs <target> [--follow | -f] [--level <debug|info|warn|error>]
                           [--source <all|strategy|runtime>] [--since <duration|ts_ms>]
                           [--grep <text>] [--tail <N>] [--offline] [--json]
  ```
  - `<target>` 支持 `run_id`、策略名（按 `select_run` 匹配）或 `*`（多策略按 `ts_ms` 合并输出并前缀 `[strategy|run_id]`）；目录内省略 `<target>` 时自动绑定当前工程 `manifest.name`，若同一工程存在 ≥2 个活跃运行实例则强报 `ambiguous_strategy_target` 并列出候选 `run_id`；默认 `--tail 100`。
  - 回测模式同步支持 `velo strat bt run --log-level <debug|info|warn|error|off> [--export-logs <path.jsonl>]`（`velo strat bt opt` 默认 `off` 保证多核寻优零额外开销）。
- **IPC 增量游标设计（零协议破坏、REPL 与单次命令全兼容）**：
  - 扩展 `StratCmd::Logs { target, after_seq, tail, limit, min_level, source, since_ms, grep }` 与 `ExchangeResult::StrategyLogs(StrategyLogPage)`（`entries`、`next_seq`、`dropped_total`、`has_more`、`run_state`、`log_path`），复用既有 IPC v8 请求-响应模型，**无需占用长连接信号量或改写 `local.rs` 帧状态机**。
  - `velod` 在每个 `ManagedRun` 内维护轻量 512 条内存环形缓冲（服务实时增量追踪，零磁盘读）；查询更早历史时经 `spawn_blocking` 读取对应 `.jsonl` 文件。
  - `-f` / `--follow` 模式复用 `apps/cli/src/strategy_watch.rs` 的中断处理与自适应轮询（活跃 200 ms、空闲退避至 500 ms），以单调 `after_seq` 精确去重；目标单策略进入 `Stopped`/`Faulted` 且尾帧排空后优雅退出。
  - `--offline`（或守护进程未运行时自动提示）可直接只读解析 `<velo_data_dir>/logs/strategies/<env>/<run_id>.jsonl` 排查崩溃后遗留日志。

---

## 5. 板块四：回测分析指标体系、序列导出与离线单文件 HTML 报告

### 5.1 现有 `velo-backtest` 字段与输出盘点

| 现有载体 | 现有字段（`origin/main` 实证） | 缺口 |
| --- | --- | --- |
| `BacktestSummary`（24 字段） | `start_time_ms`, `end_time_ms`, `frames`, `initial_balance`, `final_balance`, `final_available_balance`, `final_equity`, `realized_pnl`, `unrealized_pnl`, `gross_pnl` (`= realized_pnl + total_fees`), `total_fees`, `funding_cashflow`, `total_funding`, `funding_disabled`, `fill_count`, `maker_fills`, `taker_fills`, `maker_volume_ratio`, `order_count`, `cancel_count`, `order_to_trade_ratio`, `turnover_notional`, `avg_hold_ms`, `max_drawdown`（USDC 绝对值）, `pending_unsubmitted_commands` | 缺闭合交易统计（胜率/盈亏比/PF/Expectancy/连盈亏/持仓分位数）、缺默认回撤百分比与回撤时长、缺 Maker/Taker 费用拆解与滑点拆解 |
| `BacktestReturnStats` | 仅显式传 `--return-bucket-ms` 时输出：`bucket_ms`, `sample_count`, `mean_return`, `std_dev`, `annualization_periods_per_year`, `sharpe`, `sharpe_unavailable_reason`, `peak_drawdown_pct` | 缺 `sortino`、`calmar`（仅在 `bt opt` 计算）；未传 `--return-bucket-ms` 时 `bt run` 不算风险收益比 |
| 导出与报告 | 仅 `--export-trades <PATH>`（10 列 `FillReport` CSV） | 无资金曲线/回撤序列导出、无闭合持仓明细导出、无离线可视化 HTML 报告 |

> **向后兼容承诺**：`BacktestSummary` 与 `BacktestJsonOutput` 既有字段名称、类型和语义**100% 保持不变**；全部新增分析能力作为增量顶层字段 `analytics`（`schema_version: 1`）追加至 `--json` 与独立导出文件。

### 5.2 严谨指标定义口径与边界规则

#### A. 交易胜率与盈亏分布（基于「闭合持仓周期 Closed Position Cycle」）

由于 Hyperliquid 模拟撮合采用 `OmsType::Netting`（`crates/velo-venues-core/src/simulation.rs:205`），单笔开平仓可能由多笔部分成交组成，**严禁按原始 `FillReport` 逐条计算胜率**。统一复用并扩展 `host.rs:1500` `average_hold_ms(&cache)` 的去重闭合周期提取逻辑（遍历 `cache.positions_refs` + `cache.position_trade_snapshots(&current.id)`，按 `(position_id, ts_opened, last_fill, opening_order_id)` 去重），按 `ts_closed` 升序排列得到 $N_{\text{closed}}$ 个闭合周期 $c_1, \dots, c_N$。回测结束仍未平仓的头寸单独记入 `open_position_count` 与 `unrealized_pnl`，**不混入闭合交易统计**。

每个闭合周期 $c_i$ 的净盈亏记为 $p_i = \text{position.realized\_pnl}$（Nautilus 口径已扣除该周期手续费），手续费之和为 $f_i = \sum_{e \in c_i.\text{events}} e.\text{commission}$，毛盈亏为 $g_i = p_i + f_i$。将闭合周期严格划分为三类：盈利 $W = \{i : p_i > 0\}$、亏损 $L = \{i : p_i < 0\}$、平手 $B = \{i : p_i = 0\}$（$|W| + |L| + |B| = N_{\text{closed}}$）：

| 指标字段 | 严谨数学定义 | 单位 | 边界与 `null` 规则（严禁输出 `NaN`/`Infinity`） |
| --- | --- | --- | --- |
| `win_rate`（胜率） | $\frac{|W|}{N_{\text{closed}}}$ | 比例 `[0, 1]`（CLI/HTML 渲染 `%`） | $N_{\text{closed}} = 0 \Rightarrow \text{null}$（`"no_closed_trades"`） |
| `avg_win`（平均盈利） | $\frac{1}{|W|}\sum_{i \in W} p_i$ | USDC | $|W| = 0 \Rightarrow \text{null}$ |
| `avg_loss`（平均亏损幅） | $\frac{1}{|L|}\sum_{i \in L} |p_i|$（正数幅值） | USDC | $|L| = 0 \Rightarrow \text{null}$ |
| `payoff_ratio`（盈亏比） | $\frac{\text{avg\_win}}{\text{avg\_loss}}$ | 倍数 | $|W|=0$ 或 $|L|=0 \Rightarrow \text{null}$（`"no_winning_trades"` / `"no_losing_trades"`） |
| `profit_factor`（获利因子） | $\frac{\sum_{i \in W} p_i}{\sum_{i \in L} |p_i|}$ | 倍数 | $N_{\text{closed}}=0$ 或 $\sum_{i \in L}|p_i|=0 \Rightarrow \text{null}$（`"no_losing_trades"`） |
| `expectancy`（单笔期望） | $\frac{1}{N_{\text{closed}}}\sum_{i=1}^{N_{\text{closed}}} p_i$ | USDC/笔 | $N_{\text{closed}} = 0 \Rightarrow \text{null}$ |
| `max_consecutive_wins` / `losses` | 按 `ts_closed` 排序的最长连续 $p_i > 0$ / $p_i < 0$ 长度（$p_i = 0$ 打断双方连胜/连亏） | 整数 | $N_{\text{closed}} = 0 \Rightarrow 0$ |
| `largest_win` / `largest_loss` | $\max_{i \in W} p_i$（正数）/ $\min_{i \in L} p_i$（保留负号） | USDC | 对应集合为空时 `null` |
| `avg_hold_ms` / `median_hold_ms` / `p95_hold_ms` / `min_hold_ms` / `max_hold_ms` | 闭合周期 `duration_ns / 1_000_000` 的算术均值与最近秩分位数 | ms | $N_{\text{closed}} = 0 \Rightarrow \text{null}$（现有 `summary.avg_hold_ms` 保持 `0` 兼容） |

#### B. 组合收益、Sortino、Calmar 与回撤时长（O(1) 在线统计）

- **默认收益分桶**：`analytics.performance` 默认以 `bucket_ms = 3_600_000`（1 小时，与 `bt opt` `SHARPE_BASIS` 完全对齐；若用户显式传 `--return-bucket-ms` 则覆盖），年化因子 $N_{\text{year}} = \frac{365 \times 86{,}400{,}000}{\text{bucket\_ms}}$（24×7 加密市场 365 天口径），无成交空桶沿用 `carry_forward_zero_return_buckets`。
- **`net_pnl` & `total_return_pct` & `annualized_return_pct`**：
  - $\text{net\_pnl} = E_{\text{final}} - E_{\text{init}}$（含已实现、未实现、手续费与资金费现金流）；
  - $\text{total\_return\_pct} = \frac{\text{net\_pnl}}{E_{\text{init}}} \times 100$；
  - $\text{annualized\_return\_pct} = \text{total\_return\_pct} \times \frac{365 \times 86{,}400{,}000}{T_{\text{end}} - T_{\text{start}}}$（与 `bt opt` `CALMAR_BASIS` 一致；当回测跨度 $< 24\text{h}$ 时额外置位 `annualized_unreliable: true` 并在 CLI/HTML 标注警示）。
- **`sharpe`**：沿用 `ReturnBucketAccumulator` Welford 公式（$r_f = 0$，样本标准差分母 $n - 1$）：
  $$\text{Sharpe} = \frac{\bar{r}}{s_r}\sqrt{N_{\text{year}}}$$
- **`sortino`（索提诺比率，O(1) 内存）**：采用标准机构口径 **MAR = 0**，分母取**全部 $n$ 个周期**的目标下行偏差（Target Downside Deviation）：
  $$\text{DD}_{\text{down}} = \sqrt{\frac{1}{n}\sum_{t=1}^{n}\min(0, r_t)^2}, \qquad \text{Sortino} = \frac{\bar{r}}{\text{DD}_{\text{down}}}\sqrt{N_{\text{year}}}$$
  空桶补零对 $\min(0, 0)^2 = 0$ 贡献为零，仅递增 $n$，故可在 `ReturnBucketAccumulator` 中以单个 `downside_sum_sq: f64` 字段 O(1) 精确累积。若 $n < 2$、非正权益或 $\text{DD}_{\text{down}} = 0$，返回 `null` 并给明 `sortino_unavailable_reason`（`"zero_downside_deviation"` 等）。
- **`calmar`**：$\frac{\text{annualized\_return\_pct}}{\text{max\_drawdown\_pct}}$（`max_drawdown_pct > 0` 且有限，否则 `null` 并说明原因）。
- **回撤深度与时长（在 `PortfolioSampler::record` 中逐时间步精确追踪）**：
  - `max_drawdown_abs`（USDC）与 `max_drawdown_pct`（相对峰值的最大百分比回撤）；
  - `max_drawdown_peak_ts_ms`、`max_drawdown_trough_ts_ms`、`max_drawdown_recovery_ts_ms: Option<u64>`（若至回测结束仍未创出新高，则为 `null` 且 `max_drawdown_recovered: false`）；
  - `max_drawdown_duration_ms`：任意连续水下区间（严格低于前高 $E < E_{\text{peak}}$ 至恢复 $E \ge E_{\text{peak}}$ 或至回测结束）的最大持续毫秒数；
  - `underwater_pct`：总水下时长占回测总时长的百分比。

#### C. 费用与滑点拆解（基于到达基准价的诚实归因）

1. **费用拆解（100% 精确）**：
   - 依据每条 `FillReport.liquidity_side` 分别累加 `maker_fees`（支持负值即 Maker 返佣）与 `taker_fees`，满足 `total_fees = maker_fees + taker_fees`；
   - 结合 `funding_cashflow`（区分 `funding_paid` / `funding_received` 与 `funding_disabled` 标记），输出 `fee_to_gross_profit_ratio`。
2. **滑点拆解（诚实测量，绝不虚构）**：
   - 在 `BacktestHost` 订阅订单提交事件时，对每个 `client_order_id` 记录提交瞬间的决策基准价 `ArrivalRef { touch_px, mid_px, ts_submit_ms, basis }`（L2/Quote 数据下：买单 `touch_px = ask_price`、卖单 `touch_px = bid_price`、`mid_px = (bid + ask) / 2`；仅 Trade/Bar 数据下退化为 `last_px`/`bar.close`，并如实记录 `slippage_basis`）。
   - 每笔成交产生后，令方向符号 $s = +1$（BUY）或 $-1$（SELL）：
     - **执行滑点（vs 到达对手盘一档，正值表示不利滑点成本，负值表示价格改善）**：
       $$\text{slippage\_usdc} = s \cdot (p_{\text{fill}} - p_{\text{touch}}) \cdot q_{\text{fill}}, \qquad \text{slippage\_bps} = s \cdot \frac{p_{\text{fill}} - p_{\text{touch}}}{p_{\text{touch}}} \times 10000$$
     - **Taker 与 Maker 分列统计**（防止被动挂单拉低 Taker 真实滑点）：
       - `taker_slippage_usdc`、`taker_avg_slippage_bps`（按成交名义额加权，完整反映插入延迟偏移 + L2 扫盘深度消耗 + `prob_slippage` 仿真模型）；
       - `taker_half_spread_and_slippage_usdc`（相对 `mid_px` 的冲击 + 半价差总成本）；
       - `maker_price_improvement_usdc`（Maker 成交相对到达一档的价差改善，独立列示）。
   - **总执行拖累公式**：$\text{total\_cost\_drag\_usdc} = \text{taker\_fees} + \text{maker\_fees} + \text{taker\_slippage\_usdc} - \text{funding\_cashflow}$。

### 5.3 资金曲线采样、版本化 CSV/JSON 导出与多流 IPC 协议

#### A. 保峰谷有界资金曲线采样（大样本性能与内存护栏）
- 仅在启用导出/HTML 报告时开启采样（`bt opt` 零开销）；
- 默认采样步长自适应：`sample_ms = snap_to_grid(max(1_000, duration_ms / 10_000))`（档位 `1s/5s/10s/30s/1m/5m/15m/1h`，可通过 `--equity-sample-ms` 显式覆盖），单次作业硬上限 **100,000 点**（~6.4 MiB，完整计入 `crates/velo-backtest/src/budget.rs` `JobHistory` 内存租约）。
- **桶内保峰谷规则**：每个采样桶内记录桶末点与桶内最高/最低净值；凡触及**全局新高、全局最大回撤新低、或桶内波幅 > 0.1%**，按严格时间顺序同时发射极值点，数学上保证导出曲线的最大回撤与精确 `analytics.drawdown.max_drawdown_pct` **零误差对齐**。

#### B. CLI 导出参数与版本化 Schema

新增 `velo strat bt run` 参数（与现有 `--export-trades` 并存；在策略工程目录内且未传 `--manifest` 时可省略 `--strategy` 自动使用当前工程，并支持 `--prebuilt` 锁定 `dist/<name>.velo.mjs`）：
- `--export-equity <PATH>`：导出资金曲线与回撤 CSV（RFC 4180，无注释头，直接兼容 pandas/Excel）；
- `--export-positions <PATH>`：导出闭合持仓周期明细 CSV；
- `--export-json <PATH>`：导出完整版本化 JSON 分析包（含 `analytics_version: 1`、完整 `summary`/`analytics`/`equity_curve`/`closed_positions`/`provenance`）；
- `--export-html <PATH>`：导出零外网自包含单文件 HTML 可视化报告；
- `--report-dir <DIR>`：一键批量导出目录（原子写入 `summary.json`、`equity.csv`、`trades.csv`、`positions.csv`、`report.html`）。

CSV Schema v1 列定义：
- **`equity.csv`（11 列）**：`ts_ms,equity,balance,unrealized_pnl,realized_pnl,cum_fees,cum_funding,drawdown_abs,drawdown_pct,gross_exposure,open_positions`
- **`positions.csv`（13 列）**：`cycle_id,instrument,side,ts_opened_ms,ts_closed_ms,duration_ms,peak_qty,avg_px_open,avg_px_close,gross_pnl,commission,net_pnl,return_bps`
- **`trades.csv`（既有 10 列，100% 保持不变）**：`trade_id,ts_event_ms,instrument,side,liquidity_side,qty,price,commission,client_order_id,venue_order_id`

#### C. 多流 IPC 扩展（`backtest_jobs_v2` 向后兼容）
- 在 `crates/velo-command/src/jobs.rs` 扩展 `StreamKind` 枚举：`Report`, `Trades`, `Equity`, `Positions`, `AnalyticsJson`, `HtmlReport`, `StrategyLogs`，并在 `DaemonInfo.capabilities` 中同时通告 `["backtest_jobs_v1", "backtest_jobs_v2"]`。
- 服务端 `apps/velod/src/backtest_service.rs` 沿用现有 64 KiB `ChunkWriter` + SHA-256 校验流式回传；客户端 `apps/cli/src/backtest.rs` 仅在收到 `Finished { code: 0 }` 且全部流哈希验真后，在目标目录原子 `NamedTempFile::sync_all() + persist()` 落盘（维持服务端绝不越权写客户端任意路径的安全模型）。

### 5.4 离线自包含单文件 HTML 报告设计

- **严格零外网依赖与安全防线**：
  - `<head>` 强制嵌入严格 CSP：
    `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:;">`
  - 零外部 CDN（无 Chart.js / ECharts / Google Fonts 外链），内置纯 Rust 生成的轻量 CSS + 零依赖 Canvas/SVG 交互绘图引擎（~15 KiB 原生 JS，支持 HiDPI、十字准线 Hover 读数、鼠标拖拽缩放、明暗主题切换与打印友好排版）；
  - 所有注入到 `<script type="application/json" id="velo-report-data">` 的 JSON 载荷强制转义 `<`、`>`、`&`、`\u2028`、`\u2029`（防 `</script>` 闭合与 XSS 注入），HTML 文本节点严格实体转义。
- **大样本 M4 保峰谷降采样**：
  - 无论原始回测产生多少帧，HTML 内嵌绘图序列由 Rust 在生成阶段按 **M4（每时间像素桶保留首/极小/极大/末四点，且强制锁定全局峰值点与最大回撤谷值点）** 降采样至 **≤ 2,000 绘图桶**，保证单文件 HTML 体积稳定在 **60 KiB – 400 KiB**、浏览器秒开且绝不抹平任何闪崩回撤针尖。
- **六大报告模块**：
  1. **溯源顶栏（Provenance）**：策略名、运行状态、回测时间窗（UTC）、绑定品种/角色、**`bundle_sha256`（短哈希 + 一键复制完整 64 位）**、`source_tree_sha256`、`catalog_sha256`、`seed`、撮合参数（费率/延迟/排队模型）、策略 `params` 明细；若 `funding_disabled = true`，顶部展示显眼警示条；
  2. **核心投研 KPI 卡片**：净盈亏与总收益率、年化收益（<24h 标示提示）、Sharpe / Sortino / Calmar、最大回撤（% / USDC / 持续时长 / 是否恢复）、胜率 / 盈亏比 / Profit Factor / Expectancy、总成本拖累；
  3. **交互式图表区**：① 净值曲线（叠加 High-Water Mark 虚线与买卖聚合标记）、② 水下回撤曲线（高亮最大回撤峰谷与恢复区）、③ 单笔闭合盈亏分布直方图、④ 毛利→费用→滑点→资金费→净利成本拆解柱图、⑤ 日/小时收益柱图；
  4. **完整指标与计算口径表**（附 `365d 24x7`、`MAR=0`、`arrival_bbo_touch_vs_fill_px` 等精确口径脚注）；
  5. **闭合持仓周期与成交明细交互表**（支持排序、筛选与分页；大样本内置前 5,000 行并注明总条数与对应 CSV 文件名）；
  6. **策略诊断、告警与错误摘要**（含 SourceMap 还原后的故障堆栈）。

---

## 6. 板块五：实施拆分（PR 计划）与代码膨胀控制

严格遵循「每个 PR 独立可编译、独立过三平台离线 CI 与生产依赖门禁、严控代码膨胀」原则，拆分为 **5 个渐进式 PR**（因方案 A 退役 4 个旧模块净省 ~500–700 LOC，整体净增生产代码可控在 ~4,000–5,400 LOC）：

| PR | 主题与目标模块 | 核心交付物 | 预估净增量 | 依赖关系 |
| --- | --- | --- | --- | --- |
| **PR 1** | 独立策略工程清单（单工程单策略）、上下文发现、嵌入式 SDK 统一源与脚手架<br>`crates/velo-command`、`packages/strategy-sdk`、`apps/cli` | `velo.strategy.json` v1 schema（严格单策略单 `entry`）；`discover_project_root`（目录内向上探测 + 目录外根目录强校验 + 防嵌套校验）；SDK 单一真相源（含 `testing.ts` 类型桩）；`velo strat init`（`basic` + `multi-role` 模板，每次仅单策略）；`velo strat sdk sync`；CLI 本地 `velo strat` 直通路由（不设顶层 `velo init`） | ~750 LOC | 无（基线 `origin/main`） |
| **PR 2** | 纯 Rust 打包器、沙箱静态校验、哈希固化与 SourceMap 还原<br>`crates/velo-strategy-bundler`（新）、`crates/velo-ts-runtime`、`crates/velo-engine-core`、`apps/cli`、`.github/scripts/check-production-dependencies.sh` | ESM/静态 CJS/JSON 打包器；`typeof` 折叠 + DCE；黑/白名单静态审计；`.velo.mjs`/`.map`/`.meta.json` 确定性构建；`velo strat build`（目录内免路径 / 目录外工程根目录）；`velo-ts-runtime` 载入复核 + 挂钟运行期兜底 + Rust 侧懒加载 `oxc_sourcemap` 堆栈还原 + `standard`/`extended` 两级配额 | ~1,750 LOC | 依赖 PR 1 |
| **PR 3** | **方案 A 全面切新版**：`velo strat bt run/opt` 主入口、工程根目录运行、旧模块退役、全量样例/测试/文档迁移与脱离守护进程单测<br>`apps/cli`、`apps/velod`、`crates/velo-backtest`、`crates/velo-engine-core`、`crates/velo-ts-runtime`、`crates/velo-command`、`examples/`、`scripts/`、`README.md`、`tools/velo-collector/tests/resilience.rs` | ① 确立 `velo strat bt run/opt` 为唯一回测/寻优入口并移除顶层 `velo bt`/`velo backtest`；② `velo strat bt run/opt` & `velo strat start`（含 `--prebuilt`）只接受工程根目录（目录内免路径/免 `--strategy`，拒绝 `.velo.mjs`、裸 `.ts`、纯策略名与工程子文件）；③ `velo strat pause/resume/stop/set/status` 目录内自动聚焦 + 多实例强消歧护栏 + REPL 继承；④ **退役 4 个旧模块**（`strategy_workspace.rs`、`indicator_registry.rs`、`apps/cli/src/indicators.rs`、`strategy_staging.rs` 单文件双分支）并精简 `StrategyLoader`（移除运行期 `@velo/indicators/*` 读盘，净减 ~500–700 LOC）；⑤ **全量迁移**：5 个 `examples/strategies/*` 工程化、2 个 Fixture 工程化、提供 10 行 `write_test_strategy_project` 辅助函数批量迁移 24 个集成测试文件（219 测试）+ `tools/velo-collector/tests/resilience.rs` 1 处跨程序调用（采集器生产代码 0 改动）、同步 `README.md` 与 4 个脚本；⑥ `bt opt` `lane_bytes` 联动 `extended` 档；⑦ 无状态一次性 `velod --run-strategy-tests` + `velo strat test` + 完整 `@velo/strategy-sdk/testing` | ~900 LOC（净增，已抵扣旧模块删减） | 依赖 PR 2 |
| **PR 4** | 沙箱可控结构化日志与 `velo strat logs` 实时追踪<br>`packages/strategy-sdk`、`crates/velo-ts-runtime`、`crates/velo-storage`、`crates/velo-command`、`apps/velod`、`apps/cli` | `ctx.log.{debug,info,warn,error}(msg, fields?)`（零分配级别短接 + 懒分配 + 8 键原始值限制）；`strategy_log.rs` 非阻塞轮转/限流落盘；`StratCmd::Logs` 增量游标 IPC；`velo strat logs [-f] [--level] [--grep] [--since] [--offline]`（支持目录内免目标与多实例消歧）；`velo strat bt run --log-level/--export-logs` | ~1,000 LOC | 依赖 PR 2（可与 PR 3 并行） |
| **PR 5** | 回测投研指标体系、版本化序列导出与离线单文件 HTML 报告<br>`crates/velo-backtest`、`crates/velo-command`、`apps/velod`、`apps/cli` | `analytics.rs`（闭合周期统计 + O(1) Sortino/回撤时长 + 到达基准价滑点与费用拆解 + 保峰谷资金曲线采样）；`backtest_jobs_v2` 多流分块校验传输；`--export-equity`/`--export-positions`/`--export-json`/`--export-html`/`--report-dir`；`report_html.rs`（严格 CSP、零 CDN、M4 降采样、XSS 转义） | ~1,400 LOC | 依赖 PR 3 |

---

## 7. 独立验收规范（Acceptance Criteria）

全部 16 项验收标准均须在 **离线环境**（`VELO_CI_LOOPBACK_ONLY=1`、`CARGO_NET_OFFLINE=true`）下由测试独立复现验证；严禁改动主工作区 `C:\Dev\velo-trader` 与任何线上服务。

| 编号 | 验收项 | 独立验证方法与必须满足的通过条件 |
| --- | --- | --- |
| **AC-S01** | 单工程单策略脚手架与离线 SDK 补全 | 在仓库外临时目录执行 `velo strat init /tmp/demo-strat`（及 `--template multi-role`）：生成合法单入口 `velo.strategy.json`、`package.json`（含 `"@velo/strategy-sdk": "file:./.velo/sdk"`）、`tsconfig.json`、`.velo/sdk/{index.ts,testing.ts,package.json,.sdk-meta.json}`、`src/`、`tests/`；`.velo/sdk/index.ts` SHA-256 与二进制内嵌 SDK 严格一致；验证零守护进程触发、不存在顶层 `velo init`；验证在已有工程根目录或其 `src/` 子目录内再次执行 `velo strat init`（无论无参或传子目录）均报 `ERR_ALREADY_IN_PROJECT` 拒绝同工程创建多策略；零网络下进入工程目录即可免参通过 `velo strat build` 与 `velo strat test`。 |
| **AC-S02** | 多文件 + 自定义指标 + 纯 JS 第三方包共存打包 | 构造含多级相对导入（`./signals/*.ts`）、本地自定义指标（`@velo/indicators/my-ind`）、40 原生 Rust 指标（`Indicators.ema`）、本地 JSON 导入以及真实纯 JS **ESM 包**与**静态 CJS 包**（含 `typeof process !== "undefined"` 防御判断）的独立工程：`velo strat build` 成功产出 `dist/<name>.velo.mjs` + `.map` + `.meta.json`，打包后删掉 `node_modules/`，通过 `--prebuilt` 指向工程根目录运行回测仍成功并得到一致结果。 |
| **AC-S03** | 跨平台构建确定性、SHA-256 防漂移/防篡改与拒绝非法目标直传 | ① 同一策略工程在不同绝对路径、不同时间构建两次（含 Windows/Unix 路径分隔符归一化单测）：两次产出的 `.velo.mjs` **逐字节完全一致**、`bundle_sha256` 相同；② `velo strat build` 后修改或删除 `node_modules/`，通过工程根目录 + `--prebuilt` 运行不受影响；③ 手动篡改 `project_root/dist/<name>.velo.mjs` 任意 1 字节后执行 `--prebuilt` 启动/回测，必须以 `bundle_hash_mismatch` 拒绝加载；④ 在 `velo strat bt run --strategy` 或 `velo strat start` 直接传入 `.velo.mjs` 产物路径报 `ERR_BUNDLE_FILE_NOT_ACCEPTED`，传入裸单 `.ts`、旧纯策略名、工程内 `src/index.ts` 或 `src/` 子目录均报 `ERR_EXPECTED_PROJECT_ROOT` 拒绝。 |
| **AC-S04** | 沙箱静态拦截全覆盖（构建期 + 加载期纵深防御） | 逐一构造恶意/违规样本并在**构建期**（`velo strat build`）与**加载期**（`velo-ts-runtime` 直接载入恶意产物字节单测）双重验证均硬拒绝且返回对应错误码：① `fs`/`node:http`/`child_process` 导入；② `.wasm`/`.node` 及 `WebAssembly`/`SharedArrayBuffer`；③ `eval`/`new Function`/动态 `import()`/非字面量 `require(x)`；④ 顶层 `await` 与 `async on_quote`；⑤ 可达 `process.env`/`Buffer.from`/`console.log`/`fetch`/`setTimeout`；⑥ `Date.now()` 与零参 `new Date()`（同时验证有参 `new Date(bar.ts_event).getUTCHours()` 与 `typeof process === "undefined"` 合法放行）；⑦ 生产构建导入 `@velo/strategy-sdk/testing`。 |
| **AC-S05** | 两级体积与内存配额联动 | 验证：① `standard`（默认）工程产物 512 KiB~1 MiB 发出告警并构建成功、> 1 MiB 拒绝；② `extended` 工程支持 1~4 MiB 产物且运行时享有 128 MiB 堆 / 32 MiB Buffer、> 4 MiB 硬拒绝；③ `velo strat bt opt` 运行 `extended` 工程时 `budget.rs` 按 176 MiB/isolate 预占并相应收敛并发 lane 数。 |
| **AC-S06** | SourceMap 运行时错误堆栈精确还原 | 构造多文件策略（`src/index.ts` → `src/signals/deep.ts:17` 抛错，以及 CJS 第三方包内部抛错），分别在 `velo strat bt run`、`velo strat start`（Paper）与 `velo strat test` 下触发异常：错误输出与日志中的堆栈**精确指向原始相对路径、行号与列号**（而非 `velo:strategy.ts` 打包行号），且正常执行期间零 SourceMap 解析、V8 堆内存无 `.map` 占用。 |
| **AC-S07** | 全量新版迁移、旧轨退役与回归验证（方案 A） | ① 仓内 5 个样例工程（`examples/strategies/{observe-btc,sma-crossover,multi-mm,inspect-market,order-preview}/`）与 2 个 Fixture 全部通过 `velo strat build` / `velo strat test` / `velo strat bt run`；② 全部 24 个迁移后的集成测试文件（219 项）与 1,300+ 底层单测全绿；③ 验证旧顶层 `velo bt` / `velo backtest`、`indicator list/register` 与旧单 `.ts` / 纯策略名入口已彻底移除并给出清晰迁移提示；④ `StrategyLoader` 运行期已移除 `@velo/indicators/*` 读盘逻辑；⑤ `BacktestSummary` 既有 24 字段与 `trades.csv` 10 列格式保持不变。 |
| **AC-S08** | 脱离 `velod` 的独立策略单测 | 在**未启动任何 `velod` 守护进程**（验证无 IPC 端点监听、无进程残留）下，对多文件策略工程运行 `velo strat test`：验证真实 40 原生 Rust 指标计算结果、自定义指标、Form B 角色越权拦截、`on_param_change` 只读与回滚、`OomGuard`/超时故障断言、失败用例退出码非零且附还原堆栈；同时验证 `--json` 输出结构合规。 |
| **AC-S09** | 结构化日志与防日志风暴 | 验证：① `ctx.log("plain")` 与 `ctx.log.{debug,info,warn,error}(msg, {k: v})` 均可正常工作；② `fields` 超 8 键或传入嵌套对象被安全截断/拒绝，`globalThis.console` 仍为 `undefined`；③ `info` 级别下高频 `ctx.log.debug` 零输出且微秒热路径基准无显著退化；④ 策略每回调狂打 16 条日志持续压测（模拟日志风暴），令牌桶准确丢弃并输出 `log_rate_limited` 摘要、交易通道零阻塞、单运行日志文件严格遵守 10 MiB 轮转与 32 份保留上限、`RunHistory` 仍不含任何日志/错误明文。 |
| **AC-S10** | `velo strat logs` 实时追踪与过滤 | 在 Paper 模式下启动多策略，验证 `velo strat logs <name|run_id|*>` 的 `--tail`、`--level`、`--source`、`--grep`、`--since`、`--json` 及 `-f` 实时增量追踪（无重复行、Ctrl-C 优雅退出）；守护进程停止后使用 `--offline` 仍可回查持久化 `.jsonl` 日志。 |
| **AC-S11** | 回测指标数学精度与边界黄金值测试 | 构造确定性微合成行情数据集覆盖 6 类场景：① 正常多笔盈亏混合（手工精确核算 Win Rate、Payoff Ratio、Profit Factor、Expectancy、连盈/连亏、中位/P95 持仓时长、Sharpe、Sortino MAR=0、Calmar、MaxDD % 与时长/恢复、Maker 返佣与 Taker 费用、到达一档 Taker 滑点）；② 零成交；③ 全胜零亏损；④ 全亏零盈利；⑤ 含精确盈亏为 0 的平手周期；⑥ 回测结束仍有未平持仓且未恢复回撤。断言所有字段精确匹配公式、边界场景准确返回 `null` 与 `unavailable_reason`、JSON 中零 `NaN`/`Infinity`。 |
| **AC-S12** | 版本化序列导出与多流原子落盘 | 运行 `velo strat bt run --report-dir <DIR>`（及分别使用 `--export-equity`/`--export-positions`/`--export-trades`/`--export-json`/`--export-html`）：校验所有 CSV 列头符合 Schema v1 且可被标准 CSV 解析器无错解析；校验 `equity.csv` 峰值与最大回撤谷值与 `summary.max_drawdown` / `analytics.drawdown.max_drawdown_pct` 完全一致；模拟取消/中断时目标目录不残留半截损坏文件。 |
| **AC-S13** | 离线单文件 HTML 报告与大样本 M4 保峰谷 | 构造 ≥ 100,000 帧含瞬时尖刺回撤的合成回测并导出 HTML：① 自动化扫描 HTML 源码确认严格 CSP 存在、**零 `http://`/`https://` 外部资源引用**；② 构造含 `</script><img onerror=alert(1)>` 的策略参数/名称验证完整 XSS 转义；③ 验证嵌入 JSON 含完整 `bundle_sha256`/`source_tree_sha256`/`params`/`funding_disabled` 溯源信息；④ 验证 M4 降采样后绘图点数 ≤ 2,000 桶且精确保留全局最高净值与瞬时最大回撤谷值，文件体积 ≤ 500 KiB。 |
| **AC-S14** | 依赖边界门禁与零回流检查 | 执行 `bash .github/scripts/test-production-dependencies.sh` 与 `bash .github/scripts/check-production-dependencies.sh` 全绿（含新增 `velo-strategy-bundler` 隔离规则）；`cargo test --locked --offline -p velo-backtest --no-default-features` 全绿；`tools/velo-collector/src/` 生产代码零改动且其离线全量测试（含更新后 `resilience.rs` 1 处 `velo strat bt run` 跨程序调用）全绿。 |
| **AC-S15** | 三平台离线全量质量门禁 | Windows / macOS / Linux 下 `cargo fmt --all -- --check`、`cargo clippy --locked --workspace --all-targets -- -D warnings`、`cargo test --locked --offline --workspace` 全绿，且无需任何网络访问或外部 Node/esbuild 预装。 |
| **AC-S16** | 目录内 vs 目录外上下文解析、根目录唯一入口与多实例消歧护栏 | ① 在工程根目录及其 `src/` 子目录内分别免参执行 `velo strat sdk sync` / `build` / `test` / `bt run` / `bt opt` / `start -s BTC` / `start --prebuilt -s BTC` / `status` / `set -p ...` / `logs` / `pause` / `resume` / `stop`（验证 `velo strat bt run --json` 模式下 stdout 纯净），均准确命中该工程；② 目录外仅接受策略工程根目录（`velo strat bt run/opt --strategy <project-dir>`、`velo strat start <project-dir> [--prebuilt]`），传入 `.velo.mjs` 报 `ERR_BUNDLE_FILE_NOT_ACCEPTED`，传入裸单 `.ts`、旧纯策略名、工程内 `src/` 或 `src/index.ts` 均报 `ERR_EXPECTED_PROJECT_ROOT`；③ 验证 `--prebuilt` 在未先执行 `build` 或产物被篡改时拒绝隐式重打包并报错；④ 同一工程同时启动 2 个活跃实例（BTC 与 ETH）后，在目录内免目标执行 `pause`/`stop`/`set`/`logs` 必须返回 `ambiguous_strategy_target` 并列出候选 `run_id`，严禁静默猜测或误停；⑤ 在目录外对上述命令省略 `<project-dir>`/`<target>`/`--strategy` 均明确报错（`strat status` 保持目录外全量列示），显式传参始终覆盖目录上下文。 |
