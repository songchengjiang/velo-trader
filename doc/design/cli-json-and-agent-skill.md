# CLI JSON 契约与官方 Agent Skill

本规范适用于 `velo` 机器输出和[官方 velo-quant Skill](../../skills/velo-quant/SKILL.md)。安装或复制 Skill 时保留整个目录及 references。三个交付阶段依次统一非回测命令和管道、接入回测报告流、固化操作手册和离线契约检查。旧脚本需从信封的 `data` 读取原业务结果。

## 分层与权威来源

遵循[双二进制架构](nautilus-native-hft-ts-engine-spec.md)。客户端处理路由、工程解析、OXC 打包、输出和导出发布。服务端负责 V8、行情、撮合、账户和交易。CLI 不链接 V8、Parquet、回测引擎或交易所适配器。类型定义与错误分类在 [json_envelope.rs](../../crates/velo-command/src/json_envelope.rs)，命令语法在 [command.rs](../../crates/velo-command/src/command.rs)。信封仅用于 CLI 输出，IPC v8 的请求、回复和作业分块保持独立。

| 使用场景 | 接口 | 执行边界 |
| --- | --- | --- |
| 工程与历史数据 | `velo data ls`、`velo data pull`、`velo strat init`、`velo strat build`、`velo strat test` | 数据请求访问指定源，单测调用一次性本机 velot |
| 回放与寻优 | `velo strat bt run`、`velo strat bt opt` | 独立 backtest 服务、专用作业会话，禁止实时交易 |
| Paper | `velo start --environment paper` | 模拟执行，可选离线样本或主网公开行情 |
| Testnet / Mainnet | `velo status`、`velo start`、`velo stop`，显式指定环境 | 新服务默认只读，`--live` 才启用账户执行，附着时核对实际模式 |

部署和日志支持系统终端及会话双入口。运行控制、实例查询和工程列表使用交互或 `--stdin` 会话。顶层误用在拉起交易服务前拒绝。工程命令及回测输入以[策略与回测指南](../../skills/velo-quant/references/strategy-and-backtest.md)及工程里的 `.velo/sdk/index.ts`、`.velo/sdk/testing.ts` 为准。

## 目标和身份

用户可在自己的终端执行 `printf '%s\n' "$HL_AGENT_KEY" | velo auth check-agent --account-address "$HL_ACCOUNT" --offline --json`，仅从标准输入读取交易代理私钥。离线模式只检查地址与密钥，授权状态为 `not_checked`。移除 `--offline` 可核验主网授权，测试网请在 `auth` 前加 `--environment testnet`。切勿提供主钱包私钥。

`velo auth login`、`velo auth status`、`velo auth logout`、`velo profile ls`、`velo profile use local-dev` 与 `velo profile show` 使用同一版 JSON 信封。凭据独立保存，状态只返回预览。实时命令按 `--target`、`--profile`、激活配置、本机依次选择。回测、策略单测和历史数据操作不经过云端。连接远端后先校验服务身份、环境和协议。复用连接上的只读操作可重连一次。写入开始后若连接中断或超时，返回 `execution_incomplete` 且禁止自动重试。

## 输出与状态

[路由](../../apps/cli/src/main.rs)在首次 `--` 前提取独立 `--json`，支持前置、后置和单参数引号表达式。命令行帮助和版本标志优先展示文本，正常退出 0。命令 `help` 可用 JSON 读取。
[输出边界](../../apps/cli/src/response.rs)向 stdout 写一行紧凑 UTF-8 JSON 并刷新。常规 JSON 错误不写 stderr。文本模式可在 stderr 诊断。

| 字段 | 契约 |
| --- | --- |
| `schema_version`、`ok`、`command` | 当前为 1、成功布尔值、规范名称。解析前失败可用推断的命令路径 |
| `environment`、`warnings` | 环境已知时给出。警告为非空字符串数组，空数组省略 |
| `data` | 成功必有。普通结果含 simulated 和展平的 CommandResult。部分失败保留结果 |
| `error` | 仅失败必有。含 code、category、message、retryable 和可选 details，保留错误码与可用的 offset |

`status` 停机时成功并报告 `running: false` 和环境。运行时与启动成功均含 `running: true`、mode 及展平的 DaemonInfo。`stop` 返回环境、running、was_running、stopped。
规范名来自解析结果，例如 `market`、`cancel-all`、`risk.reset-drawdown`。详见[完整名称、错误分类与示例](../../skills/velo-quant/references/cli-json-contract.md)。

- 退出 0 表示成功。执行、构建、单测、业务拒绝或部分失败退 1。参数、语法与入口错误退 2。中断和协作取消退 130。
- `daemon_unavailable`、`canceled` 的 retryable 为真。`invalid_input`、`policy_denied`、`risk_denied`、`strategy_error`、`execution_incomplete`、`internal_error` 均为假。类别和进程退出码有各自的判定规则。
- `strategy_control_unavailable` 属于 `strategy_error`，`retryable: false`。先核对实例和参数版本，禁止盲目重提。
- `close`、`cancel-all`、`nuke` 未完成核验时，同一对象包含完整 data 与 execution_incomplete 错误。单测失败或无匹配也保留测试摘要。不要以 data 存在判断成功。

## 部署与一致性

本地客户端生成确定性产物。部署和启动在业务帧前校验本地回测服务、客户端及目标守护进程的 IPC、引擎和 SDK 指纹。服务端独立校验指纹、代码和映射哈希及沙箱规则，在 `artifacts/<name>/` 发布只读代码与映射，最后原子提交元数据。远程启动仅传产物标识，服务端对快照再次核验 SHA-256。部署响应省略上传内容，审计事件只保留身份和档位。

审计读取按环境和命名空间隔离。完整行采用 UTC 日号和物理行号作游标，跳过残行并报告计数。策略日志支持目标端历史回读。决策摘要按市场帧归并同步回执，对自动单号和报价精度归一化，客户端用相同行情的本地回放核对动作哈希。

## 会话与日志

`--stdin --json` 对每条命令输出一个信封，解析、连接、工程解析错误与本地命令同样对齐。忽略空白行和首个非空白字符为 # 的行，exit、quit 无响应并结束。普通失败继续处理，批次最终退 1。中断退 130。
`--no-autostart --stdin --json` 可执行本地命令，在线请求只接入已有服务。该选项不限制已连接会话的权限。

[策略日志](../../apps/cli/src/strategy_logs.rs)在 JSON 模式聚合到一个信封，含 run_id、run_state、entries、next_seq、has_more 和 truncated。`--tail` 默认 100，上限 10,000。继续读取时用 `--after-seq` 传回原游标。`--watch` 和 `-f` 需要交互文本，JSON 下返回 `interactive_only`。

## 回测数据路径

[回测客户端](../../apps/cli/src/backtest.rs)校验分块顺序、字节数和哈希，对 JSON 报告增量检查 UTF-8 与单行边界。先暂存和验证，再通过固定缓冲将报告复制到 `data`，封装辅助内存 O(1)。stdout 已开始写入时若写失败，不追加第二个信封。
`strat.bt.run` 和 `strat.bt.opt` 在有报告的策略或留出失败时返回 data 与 error，退 1。输入校验失败退 2，宿主资源、数据损坏等运行故障退 1。协作取消时，仅 run 的快照含合法无符号整数 `summary.frames` 才返回 data。

仅成功作业发布校验通过的导出。run 的 `--report-dir` 生成 summary.json、equity.csv、trades.csv、positions.csv 和 report.html。单独的 `--export-json` 和 summary.json 保持 analytics v1，无 CLI 信封。`--export-logs` 另写 JSONL。不要将终端信封的版本、`data.analytics.schema_version` 与文件的 analytics_version 混用。

## 实盘操作与验证

[运行手册](../../skills/velo-quant/references/paper-testnet-mainnet-ops.md)约束 Agent 的操作流程。禁止接触凭据。Testnet 和 Mainnet 写入前以 `--no-autostart --json` 依次核实服务模式、对账就绪和锁存、风险硬限额、仓位和挂单。列出目标范围、名义金额、产物摘要及影响，取得人类显式确认。无法核验就停止并交人处理。结果未知或不可重试时先对账并汇报，禁止自动重发。

[离线契约测试](../../apps/cli/tests/skill_contract.rs)校验文档链接、命令示例和选项、规范名、分类、退出码、SDK 导出及退役入口。修改接口时同步更新对应参考和测试。用 `cargo test --locked --offline -p velo-cli --test skill_contract` 复查。

## 未来演进预留

本阶段不实施 `velo mcp`、`VELO_CLI_EXECUTION_POLICY`、`VELO_CALLER_TAG` 或 `Request.caller`、`AuditRecord.caller` 字段。高频行情订阅也不在本次范围内。
