---
name: velo-quant
description: 使用 Velo CLI 开发和测试 Hyperliquid TypeScript 策略，审计历史数据、回测寻优、运行 Paper 仿真，或在 Testnet 和 Mainnet 查询行情、核验账户、管理订单、策略与风控。涉及实盘变更时先核验并取得人类显式确认。
---

# Velo 量化工作流

先确定任务、工程根目录、目标环境和 IPC 命名空间。只执行用户要求的阶段。缺少目标时留在离线研究阶段，绝不自行升级到实盘。

| 模式 | 可做的事 | 开始前检查 |
| --- | --- | --- |
| Offline / Backtest | 本地构建、单测、历史回放和寻优，离线列工程、查日志 | 回测用独立 `backtest` 服务。下载数据需要网络，可直接使用已有目录 |
| Paper | `paper` 模拟执行。`--offline` 用样本，在线可选 `--mainnet-data` | 用独立 `VELO_IPC_NAMESPACE`，核对行情来源与 `mode` |
| Testnet | 新服务默认只读，查公开行情和预演。`--live` 启用测试网账户交易、策略与风控 | 对测试网写操作也执行下方实盘规程 |
| Mainnet | 新服务默认只读。`--live` 启用真实资金交易、原生 TWAP、策略与风控 | 测试网授权不跨环境。未指定 `--live` 也可能接入已有实盘服务 |

## 选择运行位置

部署、启动与日志查询使用同一个目标和环境。先在本机回测，再用 `velo strat deploy ./demo --json` 发布已核对的版本。保存返回的 `artifact_id`，启动后核对运行版本与参数。复盘时用 `velo strat logs demo-1 --source runtime --grep step_decision --json` 取决策摘要，用 `velo audit logs --event strategy_deployed --json` 查发布记录。部署会上传代码、可选源码映射、清单和参数，发布前检查其中没有敏感信息。

实时命令先看 `velo profile show --json`。全局选项 `--target <local|cloud>` 优先于 `--profile <NAME>`，再看当前配置，未配置时默认本机。用 `velo --target local status --json` 明确查看本机。工程初始化、构建、单测、回测及历史数据操作始终在本机执行。
用户可在自己的终端执行 `printf '%s\n' "$HL_AGENT_KEY" | velo auth check-agent --account-address "$HL_ACCOUNT" --offline --json`，仅从标准输入读取交易代理私钥。离线模式只检查地址与密钥，授权状态为 `not_checked`。移除 `--offline` 可核验主网授权，测试网请在 `auth` 前加 `--environment testnet`。切勿提供主钱包私钥。

用 `velo profile ls` 列出配置，`velo profile use local-dev` 切回本机。身份管理用 `velo auth login`、`velo auth status` 和 `velo auth logout`。请用户自行授权，禁止在命令行、对话或日志里写入凭据。

## 读取结果

用 `--json`，每条命令从 stdout 读一个完整单行 `CliEnvelope`。核对 `schema_version: 1`、`command`、适用时的 `environment` 和 `ok`，保留 `warnings`。
成功读 `data`，失败读 `error.code/category/message/retryable` 和可能共存的 `data`。缺行、断连、无法解析都按结果未知处理。

- 退出码 `0` 表示成功，帮助和版本标志输出文本。`1` 表示执行、部分或批处理失败，`2` 表示用法错误，`130` 表示中断或取消。
- `--stdin --json` 每条有效输入行对应一个信封，失败后仍可能继续处理后续行。实盘写操作逐条发送并复核，禁止预排整批变更。
- 输出解析、错误分类、日志游标和报告格式见 [CLI JSON 契约](references/cli-json-contract.md)。

## 从工程到运行

1. 按[策略与回测指南](references/strategy-and-backtest.md)定位 `velo.strategy.json`。新工程用 `velo strat init`，读工程内 `.velo/sdk/index.ts` 和 `.velo/sdk/testing.ts` 后写策略与测试。
2. 用 `velo strat build` 核对警告和 `bundle_sha256`，用 `velo strat test` 核对通过数、失败数和用例。无匹配用例也要处理。
3. 需要补数据时用 `velo data ls` 审计连续区间和缺口，再用 `velo data pull` 拉取。核实每个标的的小时资金费证据。
4. 用 `velo strat bt run` 检查成交、费用、回撤与日志。用 `velo strat bt opt` 的 `--split` 区分训练、验证和留出窗口。固定候选再回放，报告失败和数据局限。
5. 按[运行手册](references/paper-testnet-mainnet-ops.md)在 Paper 核验相同产物、绑定、风险限额、订单和退出流程。策略运控输入会话，例 `strat status --all`。
6. 只在明确要求的环境核对只读行情。Testnet 演练后，单独核对 Mainnet 的身份、风险与授权。完成后对账并报告实际状态、未完成项与下一步。

## 实盘安全铁律

严禁读取、搜索、打印、复制或提交 `.env*`、私钥、`HYPERLIQUID_*PK*`、Token 或 `VELO_DATA_TOKEN`。不要转储环境变量。凭据配置交由人类在终端外完成，缺配置就停下说明。

**每次** Testnet / Mainnet 实盘变更前，按以下顺序使用同一环境、同一命名空间的 `--no-autostart --json` 只读命令。包括启停实盘、下单改撤平仓、杠杆、TWAP、策略控制、修改风控、熔断和紧急处置。

1. `status` 核对环境、进程、`running`、`mode` 和 DEX 范围。
2. `query status` 要求 `ready`、账户和执行连接正常、无未解除的 `nuke` 锁存，核对 DMS。
3. `risk status` 核实硬限额已配置、暂停及恢复状态和当前敞口。
4. `query positions` 和 `query orders` 核实仓位和挂单。涉及计划或策略再查 `query twap` 和 `strat status --all`。

检查缺失、失败或不一致时停止写入并报告。冷启动或只读态不能完成账户核验时，用运行手册的人工启动流程。不要以启动实盘来补齐检查。

向人类展示环境、标的、方向、数量、名义金额、价格约束、风险与余额影响、订单或运行 ID、策略 `bundle_sha256` 和拟执行命令。标明不适用项。
**取得针对本次变更的人类显式确认**后才可执行。参数或状态改变须重新核验确认。执行后复查四步及相关成交、计划和策略状态。

遇 `execution_incomplete`、`retryable: false` 或未知结果，严禁盲目重试。先只读对账并向人类汇报。即使 `retryable: true` 也不自动重发写操作。
