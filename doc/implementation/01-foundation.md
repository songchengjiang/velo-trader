# 01 · 从空仓库建立可复现的工程基线

**前置：无。** 本阶段建立无头构建入口并验证上游交易模型。验收时，从干净检出构建 CLI、本地服务和 NautilusTrader 原生 Rust 动态库。实际启动隔离的服务进程，初始化离线 `NautilusKernel`，复验兼容库替换与订单样例的跨进程无损表示。先读[模块总览](../design/README.md)和[阶段地图](README.md)。

## 建议落点与边界

| 路径 | 开发交付 |
| --- | --- |
| 根 `Cargo.toml`、`Cargo.lock`、`rust-toolchain.toml` | 虚拟 workspace，锁定工具链和上游依赖。记录每个平台的 `rustc -Vv`、目标三元组、构建配置和链接选项 |
| `crates/engine-dylib` | Rust 原生 `dylib`。聚合固定版本的 NautilusTrader，通过普通 Rust API 初始化离线内核并提供版本和能力信息 |
| `apps/cli` | 包 `velo-cli`，命令 `velo --version`、`velo --help`，解析全局环境选项 |
| `apps/velod` | 可组合的库与薄二进制，通过 Rust 构建时链接使用引擎动态库。服务通过 `--environment paper` 或 `--environment testnet` 选择本地 IPC 端点，初始化后支持正常停机 |
| `apps/velod/tests/step_01.rs` | 拉起真实服务，检查内核初始化、进程就绪、同环境端点互斥及退出重启 |

## 按顺序开发

1. **建立无头构建入口及引擎链接。** 先锁定 NautilusTrader `=0.69.0`（`v2.0.0rc10`，修订 `09d9233f`），启用 `high-precision`，使用原生 Rust 路径构建 `engine-dylib`。检视 `velod` 的最终动态依赖，确认引擎库及其运行时依赖随服务可用。CLI 仍可单独构建和启动。首次解析生成根锁文件，后续使用同一锁文件复验。[Cargo 工作区](https://doc.rust-lang.org/cargo/reference/workspaces.html) · [Rust 链接方式](https://doc.rust-lang.org/reference/linkage.html) · [上游 Rust crate 版本](https://nautilustrader.io/open-source/)
2. **验证上游交易模型。** 使用 NautilusTrader 的 `InstrumentId`、`ClientOrderId`、`Price`、`Quantity`、`Money` 和 `Currency`。范围与精度由高精度模型校验，步长、计价币种和名义金额按上游品种定义与方法处理。交易数值在 JSON 中沿用上游的十进制字符串表示。[NautilusTrader 数值类型](https://nautilustrader.io/docs/latest/concepts/overview/#value-types) · [品种定义](https://nautilustrader.io/docs/latest/concepts/instruments/)
3. **贯通服务生命周期。** CLI 可独立解析启动选项。`velod` 默认选择 `paper`，按当前 OS 用户和环境选择 IPC 端点。同一端点由操作系统保证独占，服务初始化离线 `NautilusKernel` 并成功绑定端点后报告引擎构建标识、服务版本、环境和 `process_ready`。账户交易就绪在后续阶段独立报告。重复启动返回端点占用诊断，停机后允许新进程绑定原端点。
4. **建立回归与替换入口。** 在带空格的 Windows 临时路径启动原构建，记录 `velod.exe` 哈希和引擎输出。用交付的源码和构建配置独立重建引擎，改动一项不影响接口的引擎输出。停止服务、替换 DLL 后，用同一个 `velod.exe` 再次启动，观察新输出并跑通离线冒烟。测试也覆盖缺库和加载失败，分别记录操作系统与应用层可见的结果。macOS 对应产物和替换结果单独取证。

## 样例与验收

| 输入或动作 | 期望结果 |
| --- | --- |
| 从干净构建启动 `velod`，再换入独立重建的兼容引擎库 | 原 `velod` 二进制哈希保持一致。服务从替换库初始化真实离线内核并报告修改后的输出 |
| 缺少动态库或装入加载器判定为不兼容的库 | 启动失败，退出码非零。保留操作系统加载错误或启动诊断 |
| 按上游 BTC/USDC 线性合约解析 `0.010 BTC` 和 `50000 USDC/BTC` | 用合约模型计算名义金额为 500 USDC。跨进程回读保留精确数值和单位 |
| 金额为 `0.9007199254740993 USDC`，费用为 `-0.02 USDC` | 使用十进制字符串无损往返。前者的高精度整数系数 `9007199254740993` 大于 JavaScript 安全整数上限 |
| 将 `9007199254740993` 作为整单位金额，提交负数量，给限价附加币种，或提交不符合品种步长的值 | 上游校验明确拒绝。限价的计价币种来自品种定义 |
| 同一用户和环境启动两个 `velod`，结束第一实例后再启动 | 第二实例报告端点占用，第一实例仍在工作。退出后可重新绑定端点 |
| 选择未知环境或给出缺少值的 `--environment` | 有可诊断错误、退出码非零，服务未进入就绪状态 |

```powershell
cargo generate-lockfile
cargo metadata --locked --no-deps
cargo build --locked -p engine-dylib -p velod
cargo fmt --all -- --check
cargo test --locked -p velod --test step_01
cargo test --locked --workspace
cargo run --locked -p velo-cli -- --version
cargo run --locked -p velod -- --help
```

生成锁文件仅用于首次建仓或明确的依赖变更。验收记录工具链、目标平台、`velod` 动态依赖、库与可执行文件哈希、替换前后的输出及本地端点重启结果。在[进度表](progress.md)分别登记目标平台和未验证项目，供 02、03、04 复用已验证的基线。
