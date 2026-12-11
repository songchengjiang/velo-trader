# 01 · 从空仓库建立可复现的工程基线

> **架构演进说明**：阶段 01 初版曾通过 `crates/engine-dylib` 验证独立 Rust 动态库（DLL）加载与替换流程（历史实测哈希保留在 [开发进度](progress.md#历史接续与验收归档)）。自 PR #4（`e5a6303`）起，`crates/engine-dylib` 与 `scripts/verify-step-01-engine.ps1` 已退役；`apps/velod` 与 `crates/velo-venues` 现直接编译集成锁定版本 NautilusTrader `0.69.0`（`high-precision`），PR #5（`6281fe2`）同步移除 `.cargo/config.toml` 中过时的 `-C prefer-dynamic`。

**前置：无。** 本阶段建立无头构建入口并验证上游交易模型与本地 IPC 单实例互斥。先读[模块总览](../design/README.md)和[阶段地图](README.md)。

## 当前工程基线落点

| 路径 | 开发交付 |
| --- | --- |
| 根 `Cargo.toml`、`Cargo.lock`、`rust-toolchain.toml` | 虚拟 workspace（Rust `1.100.1`，Edition 2024），锁定 NautilusTrader `=0.69.0`（`high-precision`）及 `[patch.crates-io]` `vendor/nautilus-hyperliquid` |
| `crates/velo-venues` | 多交易所插件隔离层（`VenueRegistry`、`VenuePlugin`、`VenueExtension`、`CredentialsStore`），封装上游适配器并对外隔离交易所耦合 |
| `apps/cli` | 包 `velo-cli`，命令 `velo --version`、`velo --help`，解析全局环境选项（`paper`/`testnet`/`mainnet`/`replay`/`backtest`） |
| `apps/velod` | 无头服务，直接集成 Nautilus `LiveNode` 与 `BacktestEngine`，按 `--environment` 选择当前用户隔离的本地 IPC 端点并支持优雅停机 |
| `apps/velod/tests/step_01.rs` | 拉起真实服务，检查内核初始化、进程就绪、同环境端点互斥、凭据隔离及退出重启 |

## 按顺序开发

1. **建立无头构建入口及上游依赖锁定。** 锁定 NautilusTrader `=0.69.0`（`v2.0.0rc10`，修订 `09d9233f`），启用 `high-precision`。`apps/cli` 与 `apps/velod` 均可在工作区独立构建。首次解析生成根锁文件，后续使用 `--locked` 复验。[Cargo 工作区](https://doc.rust-lang.org/cargo/reference/workspaces.html) · [上游 Rust crate 版本](https://nautilustrader.io/open-source/)
2. **验证上游交易模型。** 使用 NautilusTrader 的 `InstrumentId`、`ClientOrderId`、`Price`、`Quantity`、`Money` 和 `Currency`。范围与精度由高精度模型校验，步长、计价币种和名义金额按上游品种定义与方法处理。交易数值在 JSON 中沿用上游的十进制字符串表示。[NautilusTrader 数值类型](https://nautilustrader.io/docs/latest/concepts/overview/#value-types) · [品种定义](https://nautilustrader.io/docs/latest/concepts/instruments/)
3. **贯通服务生命周期。** CLI 可独立解析启动选项。`velod` 默认选择 `paper`，按当前 OS 用户和环境（及可选 `VELO_IPC_NAMESPACE`）选择 IPC 端点。同一端点由操作系统保证独占，服务初始化引擎并成功绑定端点后报告 `engine_build_id`、`engine_version`、`high_precision`、`service_version`、`environment` 和 `process_ready`。重复启动返回 `ipc_setup_failed`，停机后允许新进程绑定原端点。
4. **验证配置与凭据隔离。** 验证未知环境、`--environment paper --execute`、`testnet`/`mainnet` 凭据隔离（主网绝不读取测试网 `.env`）以及跨进程精确数值无损往返。

## 样例与验收

| 输入或动作 | 期望结果 |
| --- | --- |
| 按上游 BTC/USDC 线性合约解析 `0.010 BTC` 和 `50000 USDC/BTC` | 用合约模型计算名义金额为 500 USDC。跨进程回读保留精确数值和单位 |
| 金额为 `0.9007199254740993 USDC`，费用为 `-0.02 USDC` | 使用十进制字符串无损往返。前者的高精度整数系数 `9007199254740993` 大于 JavaScript 安全整数上限 |
| 将 `9007199254740993` 作为整单位金额，提交负数量，给限价附加币种，或提交不符合品种步长的值 | 上游校验明确拒绝。限价的计价币种来自品种定义 |
| 同一用户和环境启动两个 `velod`，结束第一实例后再启动 | 第二实例报告端点占用（`ipc_setup_failed`），第一实例仍在工作。退出后可重新绑定端点 |
| 选择未知环境或给出缺少值的 `--environment` | 有可诊断错误、退出码非零，服务未进入就绪状态 |

```powershell
cargo metadata --locked --no-deps
cargo build --locked --workspace
cargo fmt --all -- --check
cargo test --locked -p velod --test step_01
cargo test --locked --workspace
cargo run --locked -p velo-cli -- --version
cargo run --locked -p velod -- --help
```

生成锁文件仅用于首次建仓或明确的依赖变更。验收记录工具链、目标平台、测试通过数及本地端点重启结果，并登记在[进度表](progress.md)中。
