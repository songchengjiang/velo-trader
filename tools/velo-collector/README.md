# `velo-collector`

独立于 Velo 交易/回测引擎的原生 Rust 单二进制采集与分发工具（零 V8、零 `nautilus-*`、零引擎依赖），面向 Linux 服务器长期部署：

- 实时采集 Hyperliquid 主网永续公开行情（默认紧凑 `l2` 20 档盘口 ~2 Hz/500ms，可选 `--book-feed l2Book` + `trades` + 可选整点官方 `fundingHistory`），**免私钥**；
- 直接按 **NautilusTrader `=0.69.0` 原生 Arrow/Parquet 协议与目录约定**落盘（`data/order_book_depths/<ID>/*.parquet`、`data/trades/<ID>/*.parquet`）；
- 内置只读 HTTP v1 静态分发服务（`immutable`、`ETag`/`304`、`Range`/`206`、per-IP 限流、`/healthz`），支持 `velo data ls` / `velo data pull` 直接连接拉取，并可无缝前置 CDN 或同步至 S3/R2 支撑海量用户并发拉取。

## 独立编译（Linux / macOS / Windows）

```bash
cargo build --manifest-path tools/velo-collector/Cargo.toml --locked --release
```

## 仅有的 2 条命令

```bash
# 1. 启动采集 + HTTP v1 分发
velo-collector run --out /var/lib/velo-collector/data --coins BTC,ETH,SOL --listen 127.0.0.1:8080
# 或使用 TOML 配置文件（推荐用于 Linux systemd）：
velo-collector run --config /etc/velo-collector/config.toml

# 2. 校验本地数据目录并查看连续可回放区间与缺口
velo-collector check /var/lib/velo-collector/data --verify-hash
```

## 客户端拉取与回测

```bash
export VELO_DATA_URL="https://data.velo.example/v1"
velo data ls
velo data pull --symbols BTC,ETH --last 24h --out ./datasets/hl-24h
velo bt run --data-dir ./datasets/hl-24h --symbols BTC,ETH --strategy ./alpha.ts --verify-hash --funding disabled
```
