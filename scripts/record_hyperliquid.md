# Hyperliquid 永续行情录制

脚本每次录制一个永续合约。使用 Python 3.11 或更新版本，离线转换依赖 `pyarrow`，连接公开 WebSocket 时还需安装 `websocket-client`。从仓库根目录运行命令。

## 先用离线样本验证

仓库里的 BTC 样本为合成数据，包含三次双边两档盘口、两笔成交和一次标记价格及资金费率观测。下面的测试和转换命令不会连接交易所。

```powershell
python -B scripts/test_record_hyperliquid.py -v
python -B scripts/record_hyperliquid.py --input scripts/fixtures/hyperliquid_btc.jsonl --coin BTC --sz-decimals 5 --out target/btc-sample
velo strat bt run --data-dir target/btc-sample --symbols BTC --strategy scripts/fixtures/hyperliquid-observe --verify-hash --funding disabled --json
```

示例策略只读取报价、盘口和成交。示例用 `--funding disabled` 明确关闭资金费结算，适合检查行情回放。回测持仓收益时请按 [小时资金费文档](../doc/implementation/hourly-funding.md) 提供独立结算证据。

回测命令的 `--json` 标准输出是单行信封。先检查 `ok`，成功后从 `data.summary` 读取成交统计，从 `data.manifest` 检查回放配置。失败时查看 `error.message`，此时 `data` 可能包含部分结果。用 `--export-json` 或 `--report-dir` 保存的独立报告仍使用 analytics v1 格式。

## 录制公开行情

```powershell
python -B scripts/record_hyperliquid.py --live --seconds 60 --coin BTC --sz-decimals 5 --out target/btc-public
```

`--live` 只连接主网公开行情，订阅 `l2Book`、`trades`、`activeAssetCtx`。无需账户或私钥。请使用交易所合约元数据中的原始币名及 `szDecimals`。录制器收到三个订阅确认后才开始收集数据。连接中断、心跳超时、缺失订阅确认、数据不合法或没有有效盘口都会终止本次录制。请使用新的输出目录重新录制，避免把连接缺口拼接成连续行情。

离线输入为 UTF-8 JSONL，每行一条同币种 WebSocket 消息。盘口和成交使用交易所 `data.time` 或每笔成交的 `time`，单位为 UTC 毫秒。每个通道的时间应单调不减。`activeAssetCtx` 缺少交易所事件时间，离线输入须在消息顶层提供实际接收时间 `received_ms`。价格、数量及资金费率都用十进制字符串表示。

## 验证排队模型

构建本地二进制文件后，可运行带真实回测引擎的对照测试。它会使用临时目录和独立的 IPC 命名空间，退出时停止该测试的回测服务。合成样本在订单受理后只有 0.2 BTC 卖单击中买价，当时该价位前方仍有 0.8 BTC。默认模型成交一次，启用排队后没有成交。

```powershell
$env:VELO_TEST_CLI = (Resolve-Path target/debug/velo.exe).Path
python -B scripts/test_record_hyperliquid.py -v
```

## 输出与时间范围

- `catalog.json` 为 v1 目录，记录合约精度、别名、各行情分片的毫秒范围和 SHA-256。默认回放窗口从第一条盘口开始，到最后一条盘口时间加 1 毫秒为止，右端不包含。窗口外的成交仍保存在文件中。
- `l2_book.parquet` 保存完整盘口，`levels` 顺序为买盘和卖盘，每档有 `px`、`sz`、`n`。回放时由引擎生成报价及盘口增量。
- `trades.parquet` 保存成交时间、成交编号、价格、数量和主动方向。同一毫秒内重复且一致的成交编号只保留一次。离线样本未包含成交时，目录不声明成交流覆盖。
- `mark_funding.parquet` 单独保存接收时间、标记价格、预言机价格和观测到的资金费率。`recording.json` 记录数据来源、各通道行数及该文件的 SHA-256，并标记 `settlement=false`。当前 v1 回放器不会向策略分发此旁文件，也不会把它用作 `funding` 或 `settlement_oracle` 结算证据。

录制器每 1024 行写入一批，成功关闭文件并生成目录后才发布到指定路径。已有输出不会被覆盖。哈希用于检查文件完整性，无法证明上游没有漏推消息。
