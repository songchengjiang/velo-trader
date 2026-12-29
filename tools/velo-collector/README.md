# `velo-collector`

独立于 Velo 交易/回测引擎的原生 Rust 单二进制采集与分发工具（零 V8、零 `nautilus-*`、零引擎依赖），面向 Linux 服务器长期部署：

- 实时采集 Hyperliquid 主网永续公开行情（默认紧凑 `l2` 20 档盘口 ~2 Hz/500ms，可选 `--book-feed l2Book` + `trades` + 可选整点官方 `fundingHistory`），**免私钥**；
- 直接按 **NautilusTrader `=0.69.0` 原生 Arrow/Parquet 协议与目录约定**落盘（`data/order_book_depths/<ID>/*.parquet`、`data/trades/<ID>/*.parquet`）；
- 内置只读 HTTP v1 静态分发服务（`immutable`、`ETag`/`304`、`Range`/`206`、per-IP 限流、`/healthz`），支持 `velo data ls` / `velo data pull` 直接连接拉取，并可无缝前置 CDN 或同步至 S3/R2 支撑海量用户并发拉取。

## 独立编译（Linux / macOS / Windows）

```bash
cargo build --manifest-path tools/velo-collector/Cargo.toml --locked --release
```

## 采集、校验与费率补齐

```bash
# 1. 启动采集 + HTTP v1 分发
velo-collector run --out /var/lib/velo-collector/data --coins BTC,ETH,SOL --listen 127.0.0.1:8080
# 或使用 TOML 配置文件（推荐用于 Linux systemd）：
velo-collector run --config /etc/velo-collector/config.toml

# 2. 校验本地数据目录并查看连续可回放区间与缺口
velo-collector check /var/lib/velo-collector/data --verify-hash
```

`check` 和 `velo data ls --symbol ETH` 会分别检查盘口与成交分片。两条命令只比较同一数据流首尾分片之间的覆盖范围，扣除已登记的开放缺口，按 `unreported_gap` 列出剩余的半开区间（毫秒）。JSON 中对应 `unreported_gaps`，每项包含 `source`、`from`、`to`。资金费率不参与行情覆盖计算。该检查不会修改索引，也无法判断单个分片内部是否漏帧。

发现未登记区间时，`check` 会输出完整报告，设置 `valid=false` 并以非零状态退出。`data ls` 仍可正常列出数据。历史缺口已登记为 `open` 时，检查通过仅表示缺口有记录，回测仍需按连续区间分段。

默认每组两路 WS，每币占用四条订阅。所有组和两路连接共享滚动 60 秒限额，`conn_per_min` 统计建连尝试，`msg_per_min` 统计订阅与应用层心跳。重连不重置额度。单路部署可加 `--ws-redundancy single`。任一组全断时 `/healthz` 返回 503，单路降级时保持 200 并报告 `degraded_redundancy`。停机请发送 SIGTERM，等待写盘完成后再重启。

每个币种按毫秒时间和成交 ID 去重。同一毫秒的成交跨 WebSocket 消息、Parquet 行组和主备切换时保留完整的去重记录。若同一 ID 在同一毫秒出现不同价格、数量或方向，仍按冲突处理。

重启后，首条严格晚于已发布行情上界的合法盘口决定活跃路。备路成交被驱逐后，如无法逐笔确认主路已写入，切换时会封口并记录 `ws_failover_missed_trade`。同一币种写入任务内的盘口 `sequence` 从 1 递增，断路后继续计数。判断行情连续性请查看分片覆盖区间和缺口记录。跨日缺口按 UTC 日拆分，回填后每段保留原故障原因和所属日的修复版本号。

启用资金费率时，启动、重连和每小时 UTC 整点后 30 秒自动检查遗漏，默认回看 720 小时且受保留期限制。手工补齐需要停止同目录采集，使用本地已有品种的精度。时间接受毫秒或 RFC3339，包含首尾所在整点，最晚截至已结算小时。

```bash
velo-collector backfill --out ./data --coins BTC --stream funding --dry-run --json
velo-collector backfill --out ./data --coins BTC --stream funding --from 2026-12-25T00:00:00Z
```

预览不请求网络，也不修改数据。已校验的小时会跳过。只保存官方费率原件，不生成结算凭证。历史盘口和成交仅预留归档写入接口，未接入外部归档。

## 客户端拉取与回测

封口日允许事后修订。仅封口且版本匹配的 `?rev=N` 索引和分片可长期缓存。拉取会校验日索引版本与 SHA-256，通过 `.velo-pull-state.json` 和 `.pull_cache/` 复用未变日，保持 `catalog.json` 为 v1。加 `--live-only` 排除回填行情，保留官方费率。

```bash
export VELO_DATA_URL="https://data.velo.example/v1"
velo data ls
velo data pull --symbols BTC,ETH --last 24h --out ./datasets/hl-24h
velo strat bt run --data-dir ./datasets/hl-24h --symbols BTC,ETH --strategy ./alpha --verify-hash --funding disabled
```
