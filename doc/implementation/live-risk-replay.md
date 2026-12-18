# 实盘风控、运行指标与离线回放

## 启动和恢复

先查 `query status`、`query risk` 和账户实际挂单、仓位。连接和对账就绪后，账户或某一策略仍可能处于暂停状态。检查 `paused`、`recovering`、`halt_reason` 和每个策略的记录。恢复过程不会重启 TS 策略，也不会重放上次进程留下的开仓指令。

启用交易的主网、测试网服务把 UTC 日初权益、历史峰值、最近核实的账户样本时间、自动熔断和策略计数保存在配置目录的独立状态文件中。原来的限额配置文件名不变。权益状态按环境、IPC 命名空间及小写账户地址的哈希隔离。同一账户应保持原有数据目录和命名空间。首次升级没有旧水位时，从首个核实的账户样本建立基准，无法追溯此前的峰值。

- 正常停机写完最后一份状态后标记为干净退出。运行时异步合并写入，异常退出可能丢失最后一小段变化。下次启动会锁住开仓，需要人工核实账户、水位和订单后显式执行 `resume`。写盘失败同样阻止开仓。
- 重启后等待本轮对账和新权益。旧账户样本不能覆盖新水位，UTC 换日更新日初权益。若当前权益仍违反限额，`resume` 会被拒绝。
- `risk reset-drawdown` 会把日初和峰值都改为当前权益。它会改变风控基准，应当作为独立的人工决定。调整阈值和恢复开仓也是独立操作。
- Paper 和回测使用各自的模拟账户，不继承钱包的水位。

## 风控参数

以下是交互终端的语法示例，数值只用于说明参数。将 `<run_id>` 换为 `strat status` 显示的完整运行 ID。

```text
risk set --strategy VELO-STRAT-<run_id> --max-daily-loss 50 --max-consecutive-rejections 3
risk set --min-liquidation-buffer-bps 500
risk status
```

策略限额按 Nautilus 策略 ID 生效。停止后重新启动产生新的运行 ID，应为新实例配置限额。日损益从启用限额开始跟踪可归属的线性永续持仓变动、成交价差和 USDC 手续费，资金费没有单独归属到各个策略。拒单计数只统计已送审订单的首次 Rejected 或 Denied。下单前的本地参数校验失败单独计入 `local_denials`。受理或成交会重置连续计数。核实原因后用 `risk set --strategy VELO-STRAT-<run_id> --strategy-paused false` 恢复，仍超过日亏上限时无法恢复。

强平缓冲默认关闭。启用后按账户内每个非零净持仓的方向检查标记价到强平价的距离，以标记价为分母，单位为基点。任一持仓低于阈值、缺少权威标记价或强平价时，阻止新增风险，保留撤单和减仓。持仓数量变化会使旧强平价失效。全量对账提供全部 DEX 的价格，私有流仅增量更新默认 DEX。策略未订阅标记价格时，服务仍可从同一账户快照的持仓价值与数量取得标记价格。无清算所数据的仿真环境不能推算强平价。

## 交易通道

`query status` 的 `execution_health` 暴露 DMS 确认和到期时间、重连代次、账户快照状态及地址额度。DMS 默认关闭。显式设置 `--dms-timeout-secs` 至少 15 秒后，每次重连都要取得当前连接的新确认才能开仓。正常断开会尝试解除本会话已启用的定时撤单。异常断开时计时器可能继续生效。[DMS](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/exchange-endpoint#schedule-cancel-dead-mans-switch) 覆盖同一账户的全部挂单，不能替代平仓。

`address_quota` 的 `remaining` 是交易所最近一次返回的[地址额度](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits)扣除本地在途请求和新增消耗后的估计。批量操作按每条指令计数。普通额度剩余 256 及以下时开始节流，32 及以下预留给保护操作。两个阈值都是引擎的本地策略。未取到额度时只允许有限的初始突发，读取失败或快照过旧时收紧节流。紧急撤单、纯减仓和 DMS 可绕过该本地估算限制，交易所仍可能拒绝。

## 策略指标

`strat status <run_id>` 返回当前运行的累计分段统计，单位为微秒。P50、P95、P99 用 2 的幂次分桶上界估计，并以最大实测值为上限。只有具备相应事件的订单才计入订单样本。

联网报价和盘口的 `ts_init` 取自 WebSocket 读回调。收包至策略处理前的时长用同一台机器上的时间戳相减，跳过零值和未来时间戳。系统校时可能影响这段统计。后续阶段使用单调时钟。每批按输入类型取最早的有效接收时间，定时器和仅更新本地视图的盘口快照不单独贡献收包样本。

| 字段 | 口径 |
| --- | --- |
| `queue`、`queue_high_water` | 有序队列中等待出队的时长、出队时观察到的最大队列长度 |
| `quote_receive_to_step`、`book_receive_to_step` | 本机收到报价、盘口数据至准备调用策略，含适配器解码和队列等待 |
| `receive_to_step_done` | 收到本批最早的报价或盘口数据至成功取得策略处理结果，不含随后下发交易指令的时间 |
| `callback`、`cold_query` | 一次 TS 帧往返的总时长，以及宿主处理冷查询的时长。前者包含后者 |
| `ingress_to_dispatch`、`admission` | 行情帧入队至开始下发，以及本地规划、准入和提交调用耗时 |
| `dispatch_to_submit`、`submit_to_accept` | 本地下发至 Submitted，Submitted 至 Accepted |
| `ingress_to_accept` | 行情入队至同一实际子订单的 Accepted，不含交易所到本机的上行行情传输 |
| `pending_acks`、`untracked` | 等待回执的订单数，因重复 ID 或 4096 条容量限制未追踪的订单数 |

账户查询缓存只保存当前运行内已验证的余额、仓位、挂单、订单及风控投影。匹配条件包括账户来源、连接代次、状态版本和完整查询参数。缓存上限为 16 条、序列化后总计 256 KiB，最多保留相邻两个版本。无法提供相同版本时返回 `state_version_unavailable`，下一次版本仍然匹配的帧最多预读一次此前冲突的查询。策略可捕获该错误并跳过本轮决策。观察 `query_conflicts`、`query_timeouts`、`snapshot_hits` 了解冲突和复用情况。

## 行情与仿真

参见[盘口和逐笔成交录制](../../scripts/record_hyperliquid.md)与[撮合结果校准](../../scripts/calibrate_matching.md)。在 `bt run` 和 `bt opt` 使用 `--queue-position`，或在 v1 运行文件中设置 `"queue_position": true`。默认关闭。要求目录内每个绑定市场都有 L2 和逐笔成交流，且开启成交驱动撮合。单独的 L2 Parquet 文件不满足这一条件。结果清单记录开关值。

盘口深度与最优报价由独立流推送。深度落后或同一时刻顶档不一致时，策略与 Paper 只使用可核实的顶档，后续有效深度到达后恢复多档。排队模型基于聚合价位和成交量估计排在前方的数量，无法还原交易所内逐单队列。录制的标记价和资金费率观测保存在旁文件，不能作为结算依据。
