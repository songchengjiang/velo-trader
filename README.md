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
velo> limit sell 500$ at 50000
velo> limit buy 500$ at $click
velo> exit
```

`help` 在 CLI 窗口列出命令、语法和示例。用 `help limit` 查询单个命令。服务尚未启动时也可以查询。

命令缺少参数时，按回车即可看到该命令的语法和示例。输入 `query` 会列出查询选项，输入 `query order` 会提示订单编号，输入 `limit buy` 会显示完整的限价单写法。CLI 显示诊断和帮助后继续等待输入。服务未启动时，CLI 根据本地语法提供同样的帮助。

```powershell
cargo run --locked -p velo-cli -- help
```

收到成功回复后，CLI 输出包含模拟状态和原命令的确认日志，并用表格显示可用的结果。两条数值限价的结果表展示固定 BTC 永续合约、数量 `0.010 BTC`、限价 `50000` 和名义金额 `500.00000000 USDC`。`velod` 在第一个窗口输出完整的 `command_result` JSON，带 `$click` 的限价在 `result.command` 中保留表达式及其依赖。命令出错时，CLI 将诊断写入标准错误并继续等待输入。输入 `exit`、按 `Ctrl+C` 或发送 EOF 可结束 CLI。在第一个窗口按 `Ctrl+C` 停止服务。[更多买卖示例](doc/implementation/02-command-session.md#买卖命令示例)

脚本可将命令写在启动参数中，收到回复并输出确认和结果后退出。单次调用缺少参数时也会显示相关帮助，并返回非零退出码。PowerShell 中用单引号包住 `500$`。

```powershell
cargo run --locked -p velo-cli -- limit buy '500$' at 50000
```

两个入口默认选用离线的 `paper`。Windows 以当前用户和环境选择命名管道，Unix 使用当前用户的私有运行时 socket。进程监督器可在启动服务时传入 `--shutdown-on-stdin-eof`，通过关闭标准输入停机。[阶段 02 工单](doc/implementation/02-command-session.md)

## Hyperliquid 测试网行情模拟

在第一个窗口启动测试网服务。NautilusTrader 0.69.0 适配器通过测试网公开 HTTP API 加载 BTC 永续合约规格，再通过 WebSocket 订阅最优买卖报价。公开行情无需账户。[NautilusTrader 适配器](https://nautilustrader.io/docs/latest/integrations/hyperliquid/) · [Hyperliquid WebSocket](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/websocket)

```powershell
cargo run --locked -p velod -- --environment testnet
```

服务先输出 `process_ready`，收到可用报价后输出 `market_data_ready`。在第二个窗口启动同一环境的 CLI。

```powershell
cargo run --locked -p velo-cli -- --environment testnet
```

```text
velo> query quote
velo> buy 500$
velo> sell 0.01
```

`query quote` 在 CLI 用表格显示品种、买一和卖一的价格与数量，以及行情时间戳。上述市价买卖显示估算结果，使用买入卖一价、卖出买一价及测试网合约规格。`velod` 将报价和估算分别记录为 `result.quote` 和 `result.market_estimate`。连接失败或已有报价失效时留意 `market_data_unavailable`，待新鲜报价恢复后重试。要在 `testnet` 的本地端点运行离线模拟，在 `velod` 启动命令后加 `--offline`。[测试网行为与验证](doc/implementation/07-hyperliquid-testnet.md#公开行情模拟)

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

在另一个窗口直接运行 `cargo run --locked -p velo-cli -- --environment testnet`，然后用 `query balance`、`query positions` 和 `query orders` 核对账户。CLI 以 `ok (testnet)` 确认测试网回复，并用表格显示订单回执或查询结果。查询没有记录时，CLI 会显示提示。市价、限价和显式数量止损单的命令示例见阶段 07。[测试网委托与查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

`cancel <OID>` 或 `cancel <0xCLOID>` 撤销单笔 BTC 永续委托。CLI 收到场所成功回执才显示 `CANCELED`。撤单被拒或结果未知时，用 `query order <原订单编号>` 核对。`query fills` 按时间从新到旧显示最多 50 笔近期 BTC 永续成交，含价格、数量和手续费。[撤单与成交查询](doc/implementation/07-hyperliquid-testnet.md#测试网委托与查询)

服务输出 `testnet_execution_ready` 后可以查询账户。市价单和平仓还需要 `market_data_ready` 和仍然有效的报价。`close` 查询当前 BTC 永续仓位后提交只减仓 IOC 市价单，`close 0.001` 指定平仓数量。输入 `query positions` 可核对成交后的剩余仓位。[平仓规则](doc/implementation/07-hyperliquid-testnet.md#平仓)

测试网下单模式会在启动目录建立 `.velo-testnet.sqlite3`，按账户保存订单与成交。服务重启和下单 WebSocket 重连后按原 CLOID 查询未决委托，查到状态变化时输出 `order_recovered`。收到结果未知的回执时，可以用返回的 CLOID 执行 `query order <0xCLOID>`。自动恢复只查询原单。[恢复行为](doc/implementation/07-hyperliquid-testnet.md#恢复未决委托)

## Windows 引擎替换验收

`velod.exe` 在启动时加载 `engine_dylib.dll` 和锁定工具链的 Rust 标准库 DLL。`cargo run` 会配置开发环境的库搜索路径。直接启动构建产物时，将其所需的 DLL 放在同一目录。

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\verify-step-01-engine.ps1
```

脚本在带空格的临时路径运行服务，以相同工具链和锁文件独立构建一个带新标识的引擎，再用原服务验证替换、缺库和无效库。脚本输出包含产物哈希、动态依赖、服务输出和退出码的验收记录。依赖已缓存时可加 `-Offline`。各平台的实测结果见[开发进度](doc/implementation/progress.md)。
