# 02 · 本地 CLI 命令与服务输出

**前置：01。** 在 `velo` 中连续输入 DSL 命令，`velod` 在自己的终端逐条输出类型化模拟结果。数值限价使用固定 BTC 永续和 NautilusTrader 模型做离线换算。[阶段地图](README.md)

## 运行路径

在仓库根目录打开两个 PowerShell 窗口。第一个窗口启动 `velod`。

```powershell
cargo run --locked -p velod
```

看到 `process_ready` 后，在第二个窗口启动交互 CLI。

```powershell
cargo run --locked -p velo-cli
```

CLI 默认以未选品种的状态启动。在 `velo>` 提示符后逐条输入命令。用 `query instruments` 查看可用品种，或用 `query instrument <symbol>` 查看具体品种。下单和查询当前品种前，用 `use <symbol>` 选中品种。用 `use --clear` 清除本窗口的品种选择，回到账户查询范围。

```text
velo> help
velo> query instruments
velo> use BTC
velo[BTC]> limit buy 500$ at 50000
velo[BTC]> limit sell 500$ at 50000
velo[BTC]> limit buy 500$ at $click
velo[BTC]> exit
```

`help` 直接在 CLI 窗口显示完整命令表。输入 `help chase` 可查追价单的语法和示例，也可在服务尚未启动时通过 `cargo run --locked -p velo-cli -- help` 查看帮助。

输入缺少参数的命令并按回车，CLI 会显示诊断和对应的帮助。例如 `query` 会列出查询选项，`query order` 会提示所需的订单编号，`limit buy` 会显示限价单的完整写法。服务可用时，CLI 根据 `velod` 返回的诊断显示帮助。服务不可用时，CLI 根据本地语法显示同样的帮助。交互会话继续接收下一条命令。

收到成功回复后，CLI 输出包含模拟状态和原命令的确认日志，并用表格显示可用的结果。两条数值限价的结果表展示固定合约、数量 `0.010 BTC`、限价 `50000` 和名义金额 `500.00000000 USDC`。`velod` 在服务终端输出完整的 `command_result` JSON。`result.limit` 记录限价换算，`result.command` 保存类型化命令及 `$click` 等依赖。解析或换算失败时，服务输出 `command_error`，CLI 将诊断写入标准错误后继续接收下一条命令。输入 `exit`、按 `Ctrl+C` 或发送 EOF 可结束 CLI。

脚本可用 `--instrument <symbol>` 指定品种，并将命令写在启动参数中，执行一次后退出。单条命令失败时返回非零退出码。

```powershell
cargo run --locked -p velo-cli -- --instrument BTC limit buy '500$' at 50000
```

当前阶段验证所有已支持动作的解析和模拟输出。测试网公开行情可用于查询报价和本地市价估算。使用 `velod --environment testnet --execute` 可显式开启常用测试网委托和账户查询。[公开行情运行方式](../../README.md#hyperliquid-测试网行情模拟) · [测试网委托与查询](07-hyperliquid-testnet.md#测试网委托与查询) · [阶段 05 纸面交易](05-paper-execution.md)

## 买卖命令示例

在 CLI 中选中品种后输入这些示例。`500$` 表示计价金额，`100%` 表示比例。模拟结果保留 `risk`、`reduce`、`if`、`--edge` 和 `$click` 等命令选项与依赖。

| 动作 | 命令示例 |
| --- | --- |
| 市价买卖 | `buy risk 500$ stop $click` · `market sell 500$` |
| 限价 | `limit buy 5000$ at $vwap - 2 * $spread` |
| 止损 | `stop sell at $entry - 1.5 * $atr(14)` |
| 分档限价 | `scale buy 10000$ into 10 from -100 to -1.2% cubic 0.25` |
| 追价 | `chase sell risk @risk_usd stop $click to @chase_bps --edge` |
| 分散拆单 | `swarm sell 100% into 40 irregular reduce` |
| 定时拆单 | `twap buy 500$ into 4 over 60` |

## 实施位置

- `crates/velo-command` 定义 DSL、请求及结果类型。IPC 使用当前 OS 用户可访问的 Windows named pipe 或 Unix domain socket，按有界帧传输 UTF-8 消息，在解析前校验长度和协议版本。
- `apps/cli` 在同一进程中逐行接收命令文本，每条命令在服务回复后继续读入。启动时也可传入一条命令。IPC 端点由当前 OS 用户和环境选择。两端默认使用离线 `paper`，也可都传入 `--environment testnet`。给 `testnet` 的服务端加 `--offline` 可在同一 IPC 端点进行离线模拟。
- `apps/velod` 启动离线 NautilusTrader 内核，将每种已支持动作编译成类型化命令并输出模拟结果。输入均为直写数值的简单限价使用固定 BTC 永续补充换算结果。表达式和外部依赖保留在命令中，供后续行情和 VeloUI 复用。

## 可复现验收

| 操作 | 必须观察到的结果 |
| --- | --- |
| 启动 CLI 后直接输入数值限价命令或 `query instrument` | CLI 提示先用 `use <symbol>` 选中品种 |
| 在同一个 CLI 中用 `use BTC` 选中品种，再连续输入两条数值限价命令 | CLI 按顺序显示成功日志和两张限价换算表，再等待输入。`velod` 终端输出两条完整的模拟结果 JSON |
| 提交所有受支持的 DSL 动作，包括引用 `$click` 的命令 | 每种动作均输出类型化模拟结果，依赖保留为符号 |
| 输入 `query`、`query order` 或 `limit buy`，再输入完整命令 | CLI 在标准输出显示对应的语法和示例，在标准错误显示缺少参数的诊断。下一条完整命令可正常执行 |
| 输入量纲冲突的表达式，再输入合法命令 | CLI 在标准错误显示诊断，然后在标准输出打印合法命令的成功日志。服务处理两条命令，CLI 保持运行 |
| 在交互 CLI 中输入 `exit`，或通过启动参数提交一条命令 | 交互 CLI 正常退出。单条命令模式输出日志后退出，缺少参数时显示帮助并返回非零退出码 |
| 服务尚未启动时输入 `help`、`help limit` 或 `query order` | CLI 分别显示完整命令表、限价单帮助和查询帮助 |
| 离线编译设计 4.3 的按钮与热键 | DSL 保留动作、量纲和能力依赖 |
| 输入截断帧、超长帧或未知协议版本，再发正常命令 | 异常连接被拒或关闭，服务保持就绪 |
| 分别指定 `paper` 和 `testnet` | 命令发往对应环境的本地实例 |

```powershell
cargo build --locked -p velo-cli -p velod
cargo test --locked -p velod --test step_02
cargo test --locked -p velo-command
```

验收记录保留服务终端结果、CLI 确认日志及结果表、错误和退出状态。[实施进度](progress.md)
