# Velo

Velo 的首个交付目标是单交易所的本地命令行工具。`velod` 是无头 Rust 服务，在构建时动态链接 `engine-dylib`，由独立的 Rust 动态库提供 NautilusTrader 内核。开发顺序、分发方式和当前实现状态分别见 [分步开发手册](doc/implementation/README.md)、[总体设计第 6.1 节](doc/velo_v2_0.md#61-nautilustrader-内核rust-动态链接与分发) 和 [开发进度](doc/implementation/progress.md)。

阶段 02 通过本地 IPC 将 CLI 命令发给 `velod`，由服务终端输出模拟结果。阶段 16 将同一 `velod` 服务部署到 Linux 云主机，验收 CLI、桌面和独立策略宿主通过 TLS 接入，以及本机与云端之间的账户执行权交接。[云端部署工单](doc/implementation/16-edge-execution.md)

## 构建和检查

在仓库根目录运行。Rustup 通过 `rust-toolchain.toml` 使用 Rust 1.100.1。Windows 构建需要 MSVC C++ 工具和 Windows SDK。交易类型、数值范围和品种规则沿用 NautilusTrader 0.69.0 的高精度 Rust 模型。

```powershell
cargo build --locked -p velo-cli
cargo build --locked -p engine-dylib -p velod
cargo fmt --all -- --check
cargo test --locked --workspace
cargo run --locked -p velo-cli -- --help
cargo run --locked -p velod -- --help
```

## 本地运行

在仓库根目录打开两个 PowerShell 窗口。第一个窗口启动服务。离线 NautilusTrader 内核初始化且 IPC 端点就绪后，服务会输出 `process_ready`。

```powershell
cargo run --locked -p velod
```

第二个窗口启动交互 CLI。

```powershell
cargo run --locked -p velo-cli
```

在 `velo>` 提示符后逐条输入命令，每输完一条按回车。

```text
velo> help
velo> help limit
velo> limit buy 500$ at 50000
velo: ok (simulated) | limit buy 500$ at 50000
velo> limit sell 500$ at 50000
velo: ok (simulated) | limit sell 500$ at 50000
velo> limit buy 500$ at $click
velo: ok (simulated) | limit buy 500$ at $click
velo> exit
```

`help` 在 CLI 窗口列出命令、语法和示例。用 `help limit` 查询单个命令。服务尚未启动时也可以查询。

```powershell
cargo run --locked -p velo-cli -- help
```

收到成功回复后，CLI 在标准输出写一行确认日志，显示模拟状态和原命令。`velod` 在第一个窗口输出完整的 `command_result`。两条数值限价使用固定 BTC 永续品种换算，`result.limit` 中的数量为 `0.010 BTC`，限价为 `50000`，名义金额为 `500.00000000 USDC`。带 `$click` 的限价在 `result.command` 中保留表达式及其依赖。命令出错时，CLI 将诊断写入标准错误并继续等待输入。输入 `exit`、按 `Ctrl+C` 或发送 EOF 可结束 CLI。在第一个窗口按 `Ctrl+C` 停止服务。[更多买卖示例](doc/implementation/02-command-session.md#买卖命令示例)

脚本可将命令写在启动参数中，收到回复并输出日志后退出。PowerShell 中用单引号包住 `500$`。

```powershell
cargo run --locked -p velo-cli -- limit buy '500$' at 50000
```

两个入口默认选用 `paper`。两端都传入 `--environment testnet` 可切换到另一个离线端点。Windows 以当前用户和环境选择命名管道，Unix 使用当前用户的私有运行时 socket。进程监督器可在启动服务时传入 `--shutdown-on-stdin-eof`，通过关闭标准输入停机。[阶段 02 工单](doc/implementation/02-command-session.md)

## Windows 引擎替换验收

`velod.exe` 在启动时加载 `engine_dylib.dll` 和锁定工具链的 Rust 标准库 DLL。`cargo run` 会配置开发环境的库搜索路径。直接启动构建产物时，将其所需的 DLL 放在同一目录。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify-step-01-engine.ps1
```

脚本在带空格的临时路径运行服务，以相同工具链和锁文件独立构建一个带新标识的引擎，再用原服务验证替换、缺库和无效库。脚本输出包含产物哈希、动态依赖、服务输出和退出码的验收记录。依赖已缓存时可加 `-Offline`。各平台的实测结果见[开发进度](doc/implementation/progress.md)。
