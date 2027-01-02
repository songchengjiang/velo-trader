# CLI JSON 契约 v1

## 调用和解包

`velo --json status` 与 `velo status --json` 等价。单个引号参数也可用，如 `velo --no-autostart "query balance --json"`。
独立的 `--json` 在首次 `--` 前提取，分隔符后按字面参数处理。命令行的 `-h`、`--help`、`-V`、`--version` 优先输出文本，退出 0。
要机器读取帮助用 `velo help query --json`，结果在 `data.text`。

常规 JSON 响应在 stdout 输出一行紧凑 UTF-8 JSON，末尾换行并刷新，stderr 为空。每条命令解析一次，不按字段顺序或文本消息分支。

```json
{"schema_version":1,"ok":true,"command":"status","environment":"paper","data":{"running":false,"environment":"paper"}}
```

```json
{"schema_version":1,"ok":false,"command":"query.balance","environment":"paper","error":{"code":"daemon_not_running","category":"daemon_unavailable","message":"velod unavailable","retryable":true}}
```

- `CliEnvelope<T>` 必含 `schema_version`（整数 1）、`ok`（布尔）、`command`（字符串）。`environment` 可省略，取值 `paper`、`testnet`、`mainnet`、`backtest`。空的字符串数组 `warnings` 省略，构建警告在这里读取。
- `ok: true` 必含 `data`，省略 `error`。`ok: false` 必含 `error`，若有 `data` 则保留完整结果一起处理。拒绝不支持的版本和缺失的必需字段。
- `CliError` 必含字符串 `code`、`category`、`message` 与布尔 `retryable`。保留底层错误码，`details` 可省略。若 `CommandError.offset` 存在，读 `details.offset`。

## 价格、金额和时间

价格、数量、手续费、余额和盈亏按十进制字符串读取。币种单独读 `currency`，成交手续费使用 `commission_currency`。时间戳是整数毫秒。保留完整的品种 ID 和订单 ID 字符串。

```json
{"schema_version":1,"ok":true,"command":"query.quote","environment":"paper","data":{"command":{"kind":"query","target":{"target":"quote","symbol":"BTC","positional":null}},"simulated":true,"quote":{"instrument_id":"BTC-USD-PERP.HYPERLIQUID","bid_price":"50000.0","ask_price":"50001.0","bid_size":"2.00000","ask_size":"2.00000","ts_event_ms":1700000000123}}}
```

- 盘口和报价读 `ts_event_ms`。账户按 `balances[].currency` 区分 `total`、`locked` 和 `free`，按 `margins[]` 读取初始和维持保证金。
- 订单读 `side`、`status`、`quantity`、`filled_qty`、`ts_accepted_ms` 和 `ts_last_ms`。状态采用小写下划线格式，如 `partially_filled`。仅当状态为 `filled` 且累计成交量达到订单数量时，才算全部成交。
- 成交读 `last_qty`、`last_px`、`commission` 和 `ts_event_ms`。持仓读 `side`（`long`、`short`、`flat`）、`signed_qty` 和 `ts_last_ms`。
- 回测摘要中的 `initial_balance`、`final_balance`、`final_available_balance` 和 `final_equity` 共用 `currency`，例如 `"final_equity":"100000.00","currency":"USDC"`。缺失的余额不能当作零。

## 规范命令名

解析成功的交易与会话命令由 `canonical_command_name` 决定。`buy`、`sell` 均为 `market`，`query balances` 对应 `query.balance`，`query recovery` 对应 `query.status`。别名展开后取规范名。

| 类型 | `command` |
| --- | --- |
| 标的和订单 | `use` `limit` `market` `stop` `take` `cancel` `cancel-all` `amend` `close` `leverage` |
| 控制 | `halt` `resume` `nuke` |
| 计划 | `twap.buy` `twap.sell` `twap.cancel` |
| 风控 | `risk.status` `risk.set` `risk.clear` `risk.reset-drawdown` |
| 行情 | `query.instruments` `query.instrument` `query.quote` `query.book` |
| 账户和状态 | `query.balance` `query.positions` `query.orders` `query.order` `query.twap` `query.fills` `query.funding` `query.leverage` `query.risk` `query.status` |
| 部署与审计 | `strat.deploy` `audit.logs` |
| 策略会话 | `strat.list` `strat.start` `strat.pause` `strat.resume` `strat.stop` `strat.set` `strat.status` `strat.logs` |

本地路由由 `Output::identify` 和各入口补充。`stop` 也用于停止守护进程，按调用参数和载荷区分。

| 本地入口 | `command` |
| --- | --- |
| 生命周期 | `start` `status` `stop` |
| 身份与路由 | `auth.check-agent` `auth.login` `auth.status` `auth.logout` `profile.ls` `profile.use` `profile.show` |
| 工具 | `help` `alias` `unalias` `data.ls` `data.pull` |
| 工程和作业 | `strat.init` `strat.build` `strat.test` `strat.bt.run` `strat.bt.opt` |

解析失败时名称只作诊断。默认 `velo`，输入流错误可见 `stdin`。按首词推断，`query`、`risk`、`twap`、`strat`、`data` 最多取两词，遇选项停止，用点连接。
`strat.bt` 仅在识别 run 或 opt 后追加第三词，环境为 backtest。数据子命令未识别时为 `data`。不要假定错误信封的名称一定在成功表中。

## 退出码和错误分类

| 退出码 | 进程结果 |
| --- | --- |
| `0` | 完全成功或展示帮助、版本 |
| `1` | 业务、运行、构建、单测、部分失败或批次含失败行 |
| `2` | 参数、语法、非法选项组合、回测窗口或网格错误、顶层入口拒绝 |
| `130` | Ctrl-C 或协作取消 |

`ErrorCategory` 按下表顺序由 `classify_command_error` 区分，区分大小写。尾星号匹配前缀，两侧星号匹配子串。退出码取决于失败阶段，不能由类别反推。

| category | retryable | code |
| --- | --- | --- |
| `invalid_input` | `false` | `invalid_command` `invalid_input` `invalid_binding` `invalid_strategy_target` `invalid_strategy_project` `instrument_required` `unknown_instrument` `wrong_environment` `unsupported_protocol_version` `retired_command` `session_only_command` `interactive_only` `remote_profile_not_configured` |
| `policy_denied` | `false` | `mainnet_account_not_configured` `testnet_account_not_configured` `account_not_configured` `read_only` `unauthorized_instrument` `remote_auth_required` `remote_auth_failed` `remote_auth_expired` `remote_auth_denied` `master_wallet_forbidden` `agent_wallet_unauthorized` `agent_wallet_expired` `remote_credentials_unavailable` |
| `daemon_unavailable` | `true` | `daemon_not_running` `daemon_unavailable` `ipc_timeout` `ipc_error` `too_many_requests` `market_data_unavailable` `reconciling` `recovering` |
| `execution_incomplete` | `false` | `execution_incomplete` `close_deadline_exceeded` `client_disconnected` `twap_unknown` `nuke_unverified` |
| `canceled` | `true` | `canceled` |
| `risk_denied` | `false` | `risk_*` `*notional*` `*exposure*` `*drawdown*` `*daily_loss*` `*spread*` `*adverse_price*` `*liquidation*` `*rate_limit*` `*stp*` `*dms*` `*halted*` `*paused*` `*opening_blocked*` |
| `strategy_error` | `false` | `strategy_control_unavailable` `no_matching_tests` `strategy_*` `bundle_*` `sandbox_*` `ERR_*` |
| `internal_error` | `false` | `*` |

`strategy_control_unavailable` 归 `strategy_error`，`retryable: false`。例如改参应答丢失，先查实例和参数版本。
`retryable: true` 只表示故障可能消退。只读请求可在恢复后有限重查，写操作按[运行手册](paper-testnet-mainnet-ops.md)对账、汇报、确认。

守护进程版本不兼容时，`daemon_version_mismatch` 归 `daemon_unavailable`，但 `retryable: false`。先用 `velo status --environment paper` 查看版本，确认环境和在途订单后执行 `velo stop --environment paper` 并以匹配版本重启。其他环境请替换示例中的 `paper`。

## 身份与路由

`velo auth status --json` 提供当前配置名、目标端点、凭据来源、脱敏预览和有效期。来源为 `env`、`credentials_file` 或 `none`。本地状态不保证远端已接受认证。注销后若环境变量仍存在，检查 `warnings`。
远程写入开始后若断连或超时，`execution_incomplete` 表示结果未知。先查询订单、成交、仓位、策略或风险状态，禁止自动重发。

## 载荷与部分失败

- 运行中的实例报告 `daemon_kind`、`daemon_version`、`ipc_schema_version`、`engine_parity_version`、`sdk_version` 和 `sdk_sha256`。业务命令要求 IPC 版本为 1 且守护进程版本非空。旧实例仍可查询状态和停止。

```json
{"schema_version":1,"ok":false,"command":"query.balance","environment":"paper","error":{"code":"daemon_version_mismatch","category":"daemon_unavailable","message":"Incompatible IPC schema. Run 'velo stop --environment paper' and restart.","retryable":false}}
```

- `status` 运行中和 `start --detach` 的 `data` 展开 `DaemonInfo`，附 `running: true` 及 `mode`（`live`、`read_only`、`simulated`、`offline`）。停机时 `status` 仍成功，仅返回 `running: false` 和 `environment`。停止成功另有 `was_running` 和 `stopped: true`。
- 常规 `CommandResult` 展开至 `data`，附 `simulated`。`data.command` 为类型化命令对象。按需读取 `limit`、`quote`、`market_estimate`、`exchange.kind` 和 `exchange.data`。`use --clear` 返回 `command` 和 `cleared: true`。
- `cancel-all` 有 rejected、unknown 或 not_sent，`close` 有 failed、unknown 或 unsubmitted，或 `nuke` 未完成锁存核验（含强平未证实清仓），均在同一对象返回 `data + error`，退出 1。错误码和类别均为 `execution_incomplete`，严禁重发。
- `strat test` 用例失败或无匹配时仍读取 `data.total/passed/failed/tests` 和 `error`，退出 1。`strat list` 返回工程数组。`alias` 列表读 `data.aliases`，定义别名返回 name 和 command，删除返回 name。

## 管道和日志游标

启动 `velo --environment paper --no-autostart --stdin --json`。向 stdin 逐行写入会话命令，省去二进制名。
`--stdin --json` 跳过空行与去除前导空白后以 `#` 开头的行，`exit` 或 `quit` 结束且无响应。其余输入与信封严格 1:1，包括本地帮助、别名、解析失败、工程定位失败和连接失败。无在途命令时中断不追加虚构响应。
`--no-autostart` 允许本地命令，在线请求在服务缺失时可返回 `daemon_not_running`。只需检查现有实例时务必加此选项。

- 在工程内用 `strat logs --after-seq <SEQ> --tail <N>`，工程外在 logs 后加运行 ID、策略名或 `*`。首次省略游标取最近 N 条，默认 100，允许 0 到 10,000。全量顺读从 0 开始，分页时 N 取正数。
- 每次只读一个 `strat.logs` 信封，内部按最多 256 条分批聚合。`data` 包含 `run_id`、`run_state`、`entries`、`next_seq`、`has_more`、`truncated`。无日志也返回一个信封。固定运行 ID、环境与过滤条件，处理成功后原样保存 `next_seq`，下次传给 `--after-seq`。
- `has_more` 为真继续取页，游标不前进则停止并排查。`truncated` 表示还有后页或发生过丢弃，不能据此无限循环。`--offline` 读取本地存档。`strat status --watch` 和 `strat logs -f`（`--follow`）在 JSON 模式返回 `interactive_only`。

## 部署、审计与回放

- `strat.deploy` 成功时 `data` 包含 `artifact_id`、`name`、`version`、`tier`、`bundle_sha256`、`bundle_bytes`、可选的 `sourcemap_sha256`、`engine_parity_version`、`sdk_version`、`sdk_sha256` 和 `verified`。核对哈希和验证状态后才能启动。相同代码再次部署会更新参数快照。
- `daemon_version_mismatch` 表示 IPC 不兼容。引擎或 SDK 漂移返回 `parity_version_mismatch`。升级两端，重新构建、回测和部署。遇到 `artifact_not_deployed` 先确认目标再部署，遇到 `bundle_hash_mismatch` 停止使用该产物并检查完整性，遇到 `bundle_too_large` 可关掉源码映射或精简模块。这四个策略错误都属于 `strategy_error`，均为 `retryable: false`。
- `audit.logs` 仅通过目标服务查询。每页最多 256 条、2 MiB，客户端按 `--tail` 汇总。每条含 `seq`、`ts_ms`、`event` 及事件字段。用相同筛选条件保存并续传 `next_seq`。审计游标按 UTC 自纪元天数乘十亿加当天行号计算，独立于策略日志游标。检查 `has_more`、`truncated`、`dropped_total` 和非零时出现的 `malformed_lines`。读取失败返回 `audit_log_failed`。
- 决策行的 `source` 为 `runtime`，`fields.event` 为 `step_decision`。两侧按顺序核对帧号、时间、报价、标记价、动作数、动作哈希和拒单码。缺帧或两侧均为空时不能确认一致。

## 回测与导出

`velo strat bt run --json` 和 `velo strat bt opt --json` 的报告直接位于 `data`。CLI 用临时文件接收分块，增量检查序号、长度、SHA-256、单行边界与 UTF-8，完成后流式写出信封。报告封装的辅助内存为 O(1)，消费端也应避免整行无界缓冲。
参数失败退 2，运行期故障退 1。有报告的策略或留出评估失败保留 `data`，同时返回 `strategy_error`。
`BacktestCanceled` 退 130，只有 run 的 partial 含有效无符号整数 `summary.frames` 时才将快照直接放入 `data`。opt 取消无 `data`。

仅成功且校验完成才发布导出文件。run 的 `--report-dir` 下的 `summary.json` 与 `--export-json` 均保留原生 analytics v1（`analytics_version: 1`），无信封。
终端按 `data.analytics.schema_version` 读取分析版本。五文件和独立日志见[策略与回测指南](strategy-and-backtest.md)。
