# Velo 独立实时行情采集与分发工具架构设计（`velo-collector` · v3）

> [!NOTE]
> **文档状态**：v3 架构修订稿（对齐 NautilusTrader `=0.69.0` 原生数据协议并极简化存储内容，已完成首期落地；防断连双 WS、重启恢复加固、费率自动补齐与安全修订协议见 v4 增量设计 [collector-resilience-and-backfill.md](collector-resilience-and-backfill.md)）  
> **核心定位**：完全独立于 Velo 交易/回测引擎的原生 Rust 单二进制 CLI 工具（`tools/velo-collector`，**零引擎 crate 依赖、零 V8、零 `nautilus-*` 依赖**），面向 Linux 服务器长期部署；命令极简，**直接按 Nautilus `=0.69.0` 原生 Arrow/Parquet 协议与目录约定落盘**，只存回测/研究所需的最精简内容，通过只读 HTTP v1 协议支持海量 `velo` CLI 并发拉取，且零摩擦对接 `velo-backtest` 与 Nautilus 原生 `ParquetDataCatalog` 生态。  
> **首期采集范围**：Hyperliquid 主网永续公开行情（`wss://api.hyperliquid.xyz/ws` + `https://api.hyperliquid.xyz/info`，**免私钥、零交易权限**），暂不做历史归档拉取、现货与 HIP-3。

---

## 1. 设计原则（v3 极简 + Nautilus 原生友好）

1. **完全独立，零引擎依赖**：
   - `tools/velo-collector/` 作为独立 Cargo 工程（列入根 [Cargo.toml](../../Cargo.toml) 的 `exclude`，自带独立 `Cargo.toml` / `Cargo.lock`），零依赖 `velo-*`、`nautilus-*`、`v8`、`rusqlite` 或 `rmp-serde`；可单独拷贝该目录至 Linux 服务器独立编译运行。
   - 根工作区既有 **9 成员 / 2 二进制（`velo` + `velod`）** 架构红线保持不变。
2. **Nautilus 原生数据协议友好（零依赖写出字节级兼容文件）**：
   - Parquet **列序、Arrow 数据类型、枚举字典、Schema 元数据、目录前缀与纳秒时间戳文件名**全部严格对齐锁定版本 `nautilus-serialization = "=0.69.0"` 与 `nautilus-persistence = "=0.69.0"`；
   - 仅使用标准 Apache Arrow（`arrow-array` / `arrow-schema` / `parquet`）即可写出可被 Nautilus 原生 `ParquetDataCatalog` / `OrderBookDepth::decode_batch` / `TradeTick::decode_batch` **零转换直读**的 Parquet 文件，同时免去 Hyperliquid 私有字符串格式解析开销，天然支持未来多交易所扩展。
3. **存储内容够用即可，砍掉一切冗余字段与旁文件**：
   - **默认仅落盘 2 个核心 Nautilus 原生流**：`OrderBookDepth`（20 档 L2 盘口，兼供深度撮合、派生 BBO 与 Quote/MID Bar 聚合）+ `TradeTick`（逐笔成交，兼供成交撮合、排队模型与 LAST Bar 聚合）；
   - **可选极简资金费原件**：整点官方 `fundingHistory` 原字节 JSON（每币每小时 ~100 字节，默认开启，`--no-funding` 可关）；
   - **默认不采集、不落盘 `activeAssetCtx`（`mark_funding.parquet`）**，移除 `midPx`/`openInterest`/`dayNtlVlm` 等回测不消费的宽列，同时将单品种 WS 订阅数从 3 降为 **2**（节省 1/3 订阅配额）；
   - **极简 2 层 JSON 索引**：砍掉 `collector_manifest.json`、`gaps.jsonl` 与所有派生/统计字段（`rows`、`bytes`、`session_id`、`continuous_segments`、`aliases`、`collector_version`），仅保留最精简的 `manifest.json` + `index/<INSTRUMENT_ID>/<YYYY-MM-DD>.json`。
4. **极简命令面**：
   - 服务端 `velo-collector` 仅 2 条命令：`run`（采集 + 落盘 + 可选 HTTP 分发）与 `check`（校验 + 区间概览）；
   - 客户端 `velo` CLI 仅 1 组薄命令：`velo data ls` 与 `velo data pull`。
5. **海量用户并发拉取演进**：
   - 不可变文件 + 按日不可变索引 + HTTP `ETag`/`Range`/`immutable` 缓存头，客户端协议不变即可从 **L1 单机 Linux（1~100 用户）→ L2 CDN 边缘缓存（100~5,000 用户）→ L3 对象存储 S3/R2 + 全球 CDN（5,000~100,000+ 用户）** 平滑扩展；读路径过载限流退让，绝不干扰 WS 采集。
6. **反静默丢帧、反伪连续与资金费边界诚实**：
   - 断线、心跳超时、背压满载、非法帧或崩溃恢复一律封口旧分片并强制 `next.from >= prev.to + 1`，在当日索引记录极简缺口 `{from, to, reason}`；绝不伪造 `settlement_oracle` 链上收据。

---

## 2. 系统拓扑、工程边界与极简 CLI

### 2.1 全链路拓扑

```mermaid
flowchart LR
    subgraph HL["Hyperliquid 主网公开接口（免私钥）"]
        WS_UP["wss://api.hyperliquid.xyz/ws\nl2 (2Hz) / trades"]
        INFO_UP["https://api.hyperliquid.xyz/info\nmeta / fundingHistory"]
    end

    subgraph Linux["Linux 采集服务器（完全独立：tools/velo-collector · 零 V8 · 零 Nautilus 依赖）"]
        INGEST["采集面（写路径隔离）\nMeta + WsPool + FundingPoller\nValidator + Blocking Parquet Writer"]
        FS[("Nautilus 原生目录 + 极简索引\ndata/order_book_depths/<ID>/*.parquet\ndata/trades/<ID>/*.parquet\ndata/funding/<ID>/*.json\nindex/<ID>/<DAY>.json · manifest.json")]
        HTTP["内置只读 HTTP v1（独立并发限额）\n流式无锁 · immutable · ETag · Range"]
        SYNC["(L3 演进) 异步同步 S3 / R2"]
    end

    subgraph Dist["分发层（协议不变，按规模接入）"]
        CDN["L1: Nginx/Caddy TLS\nL2: CDN 边缘缓存\nL3: S3/R2 + 全球 Edge CDN"]
    end

    subgraph Consumers["海量用户的本地环境"]
        VCLI["velo data ls / pull\n(apps/cli · 零 Parquet · 零引擎)\n增量去重 · Range续传 · SHA-256校验"]
        LOCAL[("本地目录\ncatalog.json v1 + data/*")]
        BT["velo bt run/opt --data-dir\n(velo-backtest 原生解码 Nautilus Parquet)"]
        NT["NautilusTrader 0.69.0\nParquetDataCatalog 零转换直读"]
    end

    INFO_UP --> INGEST
    WS_UP --> INGEST
    INGEST --> FS
    FS -.->|"无锁只读"| HTTP
    FS -.->|"L3"| SYNC
    HTTP --> CDN
    SYNC --> CDN
    CDN -->|"HTTPS GET /v1/*"| VCLI
    VCLI --> LOCAL
    LOCAL --> BT
    LOCAL --> NT
```

### 2.2 独立工程与仓库最小改动作业面

| 位置 | 变更内容 | 依赖红线 |
| --- | --- | --- |
| `tools/velo-collector/`（新增独立工程） | 完整实现采集、校验、Nautilus 原生 Parquet 写入、极简索引发布与只读 HTTP v1 服务（~1,800–2,400 LOC） | 列入根 `Cargo.toml` `exclude`；零 `velo-*`、零 `nautilus-*`、零 `v8`；仅依赖 `tokio`、`tokio-tungstenite`、`hyper`/`hyper-rustls`（`aws-lc-rs` + `webpki-roots`）、`parquet`/`arrow-array`/`arrow-schema`、`rust_decimal`、`serde`/`serde_json`/`toml`、`sha2`、`clap`、`chrono`、`tracing`、`flate2` |
| `apps/cli/src/data.rs`（薄客户端增量） | 新增 `velo data ls` / `velo data pull`（~350–450 LOC），下载不透明字节流、核验 SHA-256 并在本地拼装 `catalog.json` v1 | 仅增根 `Cargo.lock` 已锁定的 `hyper`/`hyper-util`/`hyper-rustls`/`http-body-util`；依然保持 **0 Parquet / 0 V8 / 0 引擎 / 0 交易所 SDK**，既有 `check-production-dependencies.sh` 零修改全绿 |
| `crates/velo-backtest/src/data/reader.rs`（轻量解码适配） | 在 `ReplayReader` 与 `Rows` 中增加 Nautilus 原生 `OrderBookDepth` / `TradeTick` Schema 自动识别与 `Decimal128(38,16)` + `Timestamp(ns, UTC)` 解码（~100 LOC），保留旧字符串格式向后兼容 | **零新增依赖**；`catalog.rs`（`catalog.json` v1）、撮合引擎、`velod` 与 `velo-command` 均**零改动** |

### 2.3 极简 CLI 契约

#### 服务端 `velo-collector`（仅 2 条子命令）

```text
velo-collector run   [--config <TOML>] [--out <DIR>] [--coins BTC,ETH,SOL] [--listen 127.0.0.1:8080] [OPTIONS]
velo-collector check <DIR> [--verify-hash] [--json]
```

核心参数（支持 TOML 配置文件，`CLI` 覆盖配置）：
- `--out <DIR>`：数据根目录（支持重启同目录续采）；
- `--coins <LIST|all>`：主网永续币名（如 `BTC,ETH,SOL,HYPE`，或 `all` 订阅全部活跃主网永续）；
- `--book-feed <l2|l2Book>`：盘口订阅源（默认 `l2` 紧凑盘口 ~2 Hz/500ms，对齐 `velod` 默认口径；可选 `l2Book` 全量快照）；
- `--listen <ADDR>`：可选开启只读 HTTP v1 与 `/healthz`（默认关闭，仅本地落盘；生产建议 `127.0.0.1:8080` + Nginx/Caddy）；
- `--rotate-secs <N>`：UTC 滚动周期（默认 `3600`，须整除 `3600`，如 `300/900/1800/3600`）；
- `--no-funding`：关闭整点官方 `fundingHistory` REST 拉取（默认开启）；
- `--token-env <VAR>`：可选 HTTP Bearer Token 鉴权（从环境变量读取，禁命令行明文）；
- `--retention-days <N>`：可选本地热数据保留天数（默认不清理）；
- `--min-free-disk-mb <N>`：磁盘余量保护阈值（默认 `2048` MiB，低于阈值封口并安全停采）；
- `--ws-url` / `--info-url`：测试用 Mock 地址覆盖。

#### 客户端 `velo data`（仅 2 条子命令）

```text
velo data ls   [--source <URL>] [--symbol <COIN>] [--json]
velo data pull [--source <URL>] --symbols <BTC,ETH> [--from <MS|ISO8601>] [--to <MS|ISO8601>] [--last <24h|7d>] --out <DIR> [OPTIONS]
```

- `--source <URL>` 回退环境变量 `VELO_DATA_URL`，鉴权 Token 读取 `VELO_DATA_TOKEN`；
- 默认强制 `https://`（仅 loopback 允许 `http://`，内网明文须显式 `--allow-insecure-http`）；
- `--streams <l2,trades,funding>`（默认全选）、`--concurrency <1..=8>`（默认 `4`）；
- 拉取完成后直接运行 `velo bt run --data-dir <DIR> --symbols BTC,ETH --strategy ./alpha.ts --verify-hash --funding disabled`。

---

## 3. Nautilus 原生存储协议与极简索引契约

### 3.1 Nautilus `=0.69.0` 标准目录布局与文件名

```text
<out_dir>/
├── .collector.lock                              # OS 排他锁（单目录单写者）
├── .staging/                                    # 活跃临时文件（绝不对外暴露）
├── data/                                        # 100% 对齐 Nautilus ParquetDataCatalog 目录结构
│   ├── order_book_depths/
│   │   └── BTC-USD-PERP.HYPERLIQUID/
│   │       └── 2026-12-24T00-00-00-120000000Z_2026-12-24T00-59-59-980000000Z.parquet
│   ├── trades/
│   │   └── BTC-USD-PERP.HYPERLIQUID/
│   │       └── 2026-12-24T00-00-00-120000000Z_2026-12-24T00-59-59-980000000Z.parquet
│   └── funding/                                 # 可选：官方 fundingHistory 原字节 JSON（~100B/h）
│       └── BTC-USD-PERP.HYPERLIQUID/
│           └── 1766534400000.json
├── index/                                       # 按品种 × UTC 日极简索引（~2–8 KB/文件）
│   └── BTC-USD-PERP.HYPERLIQUID/
│       └── 2026-12-24.json
└── manifest.json                                # 极简总入口（~1–5 KB）
```

**双生态无缝协同的文件名与区间规则**：
1. **Nautilus 标准命名**：严格遵循 `nautilus-persistence = "=0.69.0"` `timestamps_to_filename(first_ts_init, last_ts_init)`，格式为 `YYYY-MM-DDTHH-MM-SS-nnnnnnnnnZ_YYYY-MM-DDTHH-MM-SS-nnnnnnnnnZ.parquet`（将 ISO-8601 中的 `:` 与 `.` 替换为 `-`，天然不含冒号与反斜杠，完全满足 Windows 文件名与 [catalog.rs:194](../../crates/velo-backtest/src/data/catalog.rs#L194) 路径约束）。
2. **双区间零冲突**：
   - Parquet 文件名编码的是该分片内实际首/末行的**闭区间** `[first_ts_ns, last_ts_ns]`，因不同滚动桶/会话的时间戳严格不重叠，Nautilus `ParquetDataCatalog` 可直接按文件名做无重叠区间裁剪；
   - 索引 JSON 与合成的 `catalog.json` v1 记录的是分片覆盖的**半开区间** `[from_ms, to_ms)`：健康滚动相邻分片满足 `shard[k].to == shard[k+1].from == T_cut`，异常封口满足 `sealed_to = last_ts_ms + 1` 且重连后 `next.from >= sealed_to + 1`，与 `velo-backtest` 无缝衔接与缺口拦截逻辑 100% 吻合。
3. **UTC 不跨天不变量**：`rotate_secs` 整除 `3600`（整除 `86400`），任何分片永不跨 UTC 零点，归属唯一一个日索引 `index/<INSTRUMENT_ID>/<YYYY-MM-DD>.json`；每次发布仅重写 1 个日索引 + `manifest.json`（恒定 **O(1)** 开销）；跨日且完成末小时资金费拉取后标记 `sealed: true`，永久不可变。

### 3.2 Nautilus `=0.69.0` 原生 Arrow/Parquet Schema（零误差精确对齐）

以下列顺序、Arrow 类型、枚举字符串与文件级 Schema Metadata 逐项核实自锁定源码 `nautilus-serialization = "=0.69.0"`（`src/arrow/depth.rs`、`src/arrow/trade.rs`、`src/arrow/mod.rs`）。统一配置：`Compression::ZSTD(3)`、`max_row_group_size = 1024`、`EnabledStatistics::Chunk`（保留 `ts_event`/`ts_init` 的 `Int64` 统计供行组裁剪）。

#### ① `OrderBookDepth`（`data/order_book_depths/<INSTRUMENT_ID>/*.parquet`）

- **Parquet Schema Metadata**：`type_name = "OrderBookDepth"`、`instrument_id = "<ID>"`、`price_precision = "<6 - szDecimals>"`、`size_precision = "<szDecimals>"`
- **精确列序（7 列，够用无多余字段）**：

| 序号 | 列名 | Arrow 数据类型 | 可空 | 编码值说明 |
| --- | --- | --- | --- | --- |
| 0 | `bids` | `List<Field("item", Struct<price: Decimal128(38,16), size: Decimal128(38,16), count: UInt32, order_id: UInt64>, non-null)>` | 否 | 买盘严格降序，最多 20 档；`price/size` 按 `val * 10^16` 精确缩放；`count = n`；`order_id = 0`（L2 MBP，RLE 压缩近 0 字节） |
| 1 | `asks` | 同 `bids` | 否 | 卖盘严格升序，最多 20 档；`bids[0].price < asks[0].price` |
| 2 | `flags` | `UInt8` | 否 | 固定 `32`（`RecordFlag::F_SNAPSHOT`，对齐 `vendor/nautilus-hyperliquid`） |
| 3 | `sequence` | `UInt64` | 否 | 会话内从 1 单调递增帧序号 |
| 4 | `ts_event` | `Timestamp(Nanosecond, Some("UTC"))` | 否 | `exchange_time_ms * 1_000_000`（单调不减） |
| 5 | `ts_init` | `Timestamp(Nanosecond, Some("UTC"))` | 否 | 与 `ts_event` 一致（回放确定性、无采集机时钟漂移，同步满足 Nautilus `ParquetDataCatalog` 索引时钟） |
| 6 | `identifier` | `Utf8` | 是 | `<INSTRUMENT_ID>`（对齐 Nautilus `get_schema()` 与 DataFusion 查询，字典压缩近 0 开销） |

- **写入前校验**：买卖盘均非空、严序非交叉、`valid_perp_price` & `valid_perp_size` 通过、`0 <= n < 2^31`、严禁发布 0 行 `OrderBookDepth` 分片。

#### ② `TradeTick`（`data/trades/<INSTRUMENT_ID>/*.parquet`）

- **Parquet Schema Metadata**：`type_name = "TradeTick"`、`instrument_id = "<ID>"`、`price_precision = "<6 - szDecimals>"`、`size_precision = "<szDecimals>"`
- **精确列序（7 列，严格匹配 `TradeTick::decode_batch` 位置索引 0..6）**：

| 序号 | 列名 | Arrow 数据类型 | 可空 | 编码值说明 |
| --- | --- | --- | --- | --- |
| 0 | `price` | `Decimal128(38, 16)` | 否 | `px * 10^16`（过 `valid_perp_price`） |
| 1 | `size` | `Decimal128(38, 16)` | 否 | `sz * 10^16`（过 `valid_perp_size`） |
| 2 | `aggressor_side` | `Dictionary(Int8, Utf8)` | 否 | Hyperliquid `"B"` → `"BUY"`，`"A"` → `"SELL"`（匹配 `nautilus-model 0.69.0` `AggressorSide::to_string()`） |
| 3 | `trade_id` | `Utf8` | 否 | Hyperliquid `tid`（匹配 `^[0-9]{1,20}$`；同毫秒同 `tid` 一致去重，冲突触发缺口封口） |
| 4 | `ts_event` | `Timestamp(Nanosecond, Some("UTC"))` | 否 | `exchange_time_ms * 1_000_000`（单调不减） |
| 5 | `ts_init` | `Timestamp(Nanosecond, Some("UTC"))` | 否 | 与 `ts_event` 一致 |
| 6 | `identifier` | `Utf8` | 是 | `<INSTRUMENT_ID>` |

- 活跃会话中某时间桶若确实无成交，允许写入合法的 0 行 `TradeTick` Parquet 文件以证明成交覆盖连续性（`velo-backtest` 与 Nautilus 均安全读取 0 行表）。

#### ③ 可选整点 `funding`（`data/funding/<INSTRUMENT_ID>/<period_ms>.json`）

- 原字节保存官方 `POST /info {"type":"fundingHistory"}` 响应数组（仅 ~100 字节/小时/品种），校验 `coin` 匹配且 `time ∈ [T_hour, T_hour + 3_600_000)`；
- **边界声明**：`velo-collector` 仅提供官方费率与结算时点证据（`source: "funding"`），**不提供也不伪造**链上清算收据（`settlement_oracle`）；严格模式 `funding=required` 跨整点持仓须由外部链上原件补证，纯行情/撮合/排队回测直接使用 `--funding disabled`（或不跨结算时刻的子小时窗口可直接过默认校验）。

### 3.3 极简 2 层 JSON 索引（无任何冗余元数据）

**① `manifest.json`（全局总入口，~1–5 KB）**：
```json
{
  "version": 1,
  "instruments": [
    {
      "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
      "sz_decimals": 5,
      "from": 1766448000120,
      "to": 1766620800000,
      "days": [
        { "day": "2026-12-23", "sealed": true,  "sha256": "<64 hex>" },
        { "day": "2026-12-24", "sealed": false, "sha256": "<64 hex>" }
      ]
    }
  ]
}
```
> 品种别名（`BTC`）与日索引路径（`index/<instrument_id>/<day>.json`）由 `instrument_id` 和 `day` 确定性推导，不再重复存储。

**② `index/<INSTRUMENT_ID>/<YYYY-MM-DD>.json`（单币单日明细，~2–8 KB）**：
```json
{
  "instrument_id": "BTC-USD-PERP.HYPERLIQUID",
  "day": "2026-12-24",
  "sealed": true,
  "specs": [
    { "from": 1766534400120, "to": 1766620800000, "szDecimals": 5 }
  ],
  "shards": [
    {
      "source": "l2_book",
      "from": 1766534400120,
      "to": 1766538000000,
      "path": "data/order_book_depths/BTC-USD-PERP.HYPERLIQUID/2026-12-24T00-00-00-120000000Z_2026-12-24T00-59-59-980000000Z.parquet",
      "sha256": "<64 hex>"
    },
    {
      "source": "trades",
      "from": 1766534400120,
      "to": 1766538000000,
      "path": "data/trades/BTC-USD-PERP.HYPERLIQUID/2026-12-24T00-00-00-120000000Z_2026-12-24T00-59-59-980000000Z.parquet",
      "sha256": "<64 hex>"
    },
    {
      "source": "funding",
      "from": 1766534400000,
      "to": 1766538000000,
      "path": "data/funding/BTC-USD-PERP.HYPERLIQUID/1766534400000.json",
      "sha256": "<64 hex>"
    }
  ],
  "gaps": [
    { "from": 1766539120450, "to": 1766539123890, "reason": "ws_pong_timeout" }
  ]
}
```
> 连续可回放区间由 `l2_book` 分片的 `[from, to)` 合并实时推算，不单独持久化；不生成额外的 `collector_manifest.json` 或 `gaps.jsonl`。

### 3.4 `velo data pull` 本地合成 `catalog.json` v1（与 `velo-backtest` 零摩擦衔接）

`velo data pull` 拉取目标品种与时间窗口的分片到本地 `<out_dir>/data/...` 并逐个通过 SHA-256 校验后，在 `<out_dir>/catalog.json` 原子合成纯净 v1 目录：
1. 每条分片严格只输出 v1 合法键 `{source, time_unit: "ms", from, to, path, sha256}`（严守 `deny_unknown_fields`）；
2. `aliases` 自动从 `<COIN>-USD-PERP.HYPERLIQUID` 派生 `[<COIN>]`；
3. **跨日 `specs` 自动合并并重编严格唯一递增 `version: 1, 2, ...`**（按 `from` 排序合并相邻同 `szDecimals` 区间，避免跨日触碰 [catalog.rs:183](../../crates/velo-backtest/src/data/catalog.rs#L183) 重复版本报错）；
4. 启用 `funding` 时自动带回 `[floor_hour(from), ceil_hour(to))` 边缘小时分片；
5. 重复拉取至同一目录自动按本地文件 SHA-256 跳过已存在分片并增量合并 `catalog.json`。

---

## 4. WS 采集、限频背压与断线崩溃恢复

### 4.1 Hyperliquid 主网公开 IP 配额与安全预算

核实自 [consts.rs](../../vendor/nautilus-hyperliquid/src/common/consts.rs) 与 [http/rate_limits.rs](../../vendor/nautilus-hyperliquid/src/http/rate_limits.rs)：

| 维度 | 官方 IP 硬上限 | 默认安全上限 | 独立采集机可配置上限 |
| --- | --- | --- | --- |
| WS 连接数 / 建连速率 | 10 / IP · 30/min | **2** 连接 · **10**/min | **6** 连接 · **15**/min |
| WS 订阅数 / 发包速率 | 1,000 / IP · 2,000/min | **600**（**300 品种 × 2 频道**） · **600**/min | **750** · **1,000**/min |
| REST `/info` 权重 | 1,200 weight/min | **400** weight/min（整点 `fundingHistory` 单次 20 权重） | **600** weight/min |
| WS 心跳 | 60s 静默断连 | **20s `ping` + 10s `pong` 超时** | — |

### 4.2 连接、流水线与反伪连续机制

1. **按品种稳定分片与 ACK 门控**：启动调用 `meta` 过滤下线与 HIP-3 合约（拒绝 `szDecimals > 6`），同品种盘口（默认紧凑 `l2` ~2 Hz/500ms，支持首帧 `s` 快照与 base64+deflate 增量 `c` 无损重建完整 20 档，可选 `--book-feed l2Book`）与 `trades` 固定在同一 WS 连接；**全部 `subscriptionResponse` 收齐前不落盘**（紧凑 `l2` 允许在 ACK 期间同步基线快照，但仅在 `Active` 后落盘；基线错序/索引越界即触发 `ws_l2_resync` 缺口封口并重连重建），进入 `Active` 后以首条合法盘口帧的 `time` 作为会话起点（丢弃早于该时刻的旧 `trades`）。
2. **三段有界流水线**：`WS Reader (try_send) -> 有界 mpsc (4,096 帧/币) -> Validator & Rollover (2,000ms 跨边界宽限) -> spawn_blocking Parquet Writer`。
3. **满载/故障一律封口记缺口（反静默丢帧）**：
   - 触发 `ws_disconnect`、`ws_pong_timeout`、`ws_subscribe_failed`、`backpressure_overflow`、`validation_fault`、`empty_l2_window`、`spec_changed`、`process_crash_recovery` 或 `graceful_restart` 时，立刻按 `sealed_to = last_ts_ms + 1` 封口活跃分片（无 L2 帧则丢弃临时文件不发布）；
   - 恢复后强制要求 **`t_resume >= sealed_to + 1`**，在当日索引写入 `{from: sealed_to, to: t_resume, reason}`，使 `velo-backtest` 自动拦截跨缺口回测；Full-Jitter 指数退避重连（`250ms -> 30s`）。
4. **原子发布与崩溃恢复**：
   - 提交顺序：① Parquet 写页脚 + `sync_all()` -> ② 计算 SHA-256 -> ③ `rename` 移入 `data/...`（Unix `fsync` 父目录）-> ④ 原子替换 `index/<ID>/<DAY>.json` -> ⑤ 原子替换 `manifest.json`；
   - 重启获取 `.collector.lock` 排他锁 -> 校验既有索引 -> 清理残留 `.tmp` 与 `.staging/` 孤儿文件 -> 有孤儿则待首帧 L2 到达补记 `process_crash_recovery`（正常重启记 `graceful_restart`）。

---

## 5. Data Pull HTTP v1 协议与海量用户扩展

### 5.1 只读 HTTP 端点与缓存策略

仅暴露只读 `GET` / `HEAD`，零动态 Parquet 查询：

| 端点 | 用途 | 缓存与传输头 |
| --- | --- | --- |
| `GET /v1/manifest.json` | 全局品种与日期列表 | `Cache-Control: public, max-age=15, stale-while-revalidate=60`、`ETag`、`If-None-Match` (`304`)、`gzip` |
| `GET /v1/index/{instrument_id}/{yyyy-mm-dd}.json` | 单币单日分片与缺口 | `sealed=true`：`public, max-age=31536000, immutable`；当日：`max-age=15, stale-while-revalidate=60` + `ETag` + `gzip` |
| `GET /v1/data/{stream}/{instrument_id}/{file}` | 不可变 Parquet / Funding 文件 | `Cache-Control: public, max-age=31536000, immutable`、`ETag: "<sha256>"`、`Accept-Ranges: bytes`（支持 `Range` `206` 续传） |
| `GET /healthz` / `GET /metrics` | 健康检查 / 可选 Prometheus 指标 | `Cache-Control: no-store`（`/metrics` 默认关闭或仅 loopback） |

### 5.2 读写硬隔离、安全防御与 L1→L3 海量扩容

- **单机隔离**：HTTP 读服务无锁流式发包（64 KiB 缓冲，单连接常驻内存 < 128 KiB），设独立并发上限（默认 256 连接 / 64 并发下载 / per-IP 8 连接与 30 rps），过载直接返回 `429`/`503` + `Retry-After`，**绝不拖慢 WS 采集**。
- **三阶段无痛扩容（`velo` CLI 零协议改动）**：
  - **L1（1~100 用户）**：Linux 单机 `velo-collector run --listen 127.0.0.1:8080` + Nginx/Caddy 终结 HTTPS；
  - **L2（100~5,000 用户）**：前置 Cloudflare / CloudFront / Nginx 边缘缓存，98%+ 不可变文件与历史日索引命中边缘；
  - **L3（5,000~100,000+ 用户）**：采集机异步按 **① `data/*` 不可变文件 → ② `index/*` 日索引 → ③ `manifest.json`** 顺序推送至 Cloudflare R2 / S3 / OSS + 全球 Edge CDN（鉴权/配额上移至 Edge Worker），采集机彻底退出公网读流量。
- **客户端防御**：限制索引响应体积（`manifest <= 4 MiB`、单日索引 `<= 16 MiB`）；严格校验路径位于 `data/{order_book_depths,trades,funding}/<ID>/` 内且无 `..`/`\`/`:`；下载先写 `.part` 并支持 `Range` + `If-Range` 续传，强制通过 SHA-256 校验才原子落盘；跨域重定向自动剥离 `Authorization`；遇 `429`/`5xx` 遵守 `Retry-After` 退避重试。

---

## 6. Linux 服务器部署与核心运维指标

- **单二进制独立编译**：在任意 Linux（x86_64 / aarch64）环境无需拉取 V8 或 Nautilus 即可独立编译：
  ```bash
  cargo build --manifest-path tools/velo-collector/Cargo.toml --locked --release
  ```
- **`systemd` 托管要点**：低权限用户 `velo-collector`、`Restart=always`、`KillSignal=SIGTERM`、`TimeoutStopSec=15`（优雅刷盘封口）、`LimitNOFILE=65536`；前置 Nginx/Caddy 管 TLS 与缓存；配置 `--retention-days` 时按「先从 `manifest.json` 移除旧日 → 等 60s 宽限 → 删除旧文件」安全回收。
- **运维可观测性**：默认每 30s 输出结构化 JSON 摘要日志（适配 `journald`）；可选 `/metrics` 覆盖 4 组关键指标：WS 连接/重连/RTT、入帧/拒帧/延迟、队列水位/背压溢出/缺口数、HTTP 并发/限流/带宽及磁盘可用空间。

---

## 7. 分阶段实施路线与测试验收清单

### 7.1 分阶段实施计划

| 阶段 | 核心交付 | 退出门禁 |
| --- | --- | --- |
| **P0 · 独立工程、Nautilus 原生写盘与回测解码适配** | 新建 `tools/velo-collector/`（根 `exclude`），实现 `validate.rs`、Nautilus `=0.69.0` 原生 `OrderBookDepth`/`TradeTick` Parquet 写入、极简 2 层索引、`velo-collector check`；同步在 `crates/velo-backtest/src/data/reader.rs` 增加 Nautilus 原生 Schema 自动解码（~100 LOC，兼容旧字符串格式） | 同一份离线样本产出**同时通过**：① `nautilus_serialization` `OrderBookDepth::decode_batch` & `TradeTick::decode_batch` 原生反序列化验证；② `velo bt run --verify-hash --queue-position` 完整对照验证；`tools/velo-collector` 零 `velo-*`/`nautilus-*`/`v8` 依赖 |
| **P1 · 实时 WS 采集池、整点 `funding` 与只读 HTTP v1 服务** | 实现 `ingest/{meta,ws,funding}.rs`、`serve/http.rs`、`storage/recovery.rs` 与 `velo-collector run` | 本地 Mock WS/HTTP 全套离线测试通过（多品种无缝滚动、断线缺口、背压不静默丢帧、崩溃恢复、高并发 HTTP 读压测不干扰采集） |
| **P2 · `velo data ls/pull` 集成与 Linux 实机验收** | 在 `apps/cli/src/data.rs` 实现 `velo data ls` / `pull`（HTTPS、增量去重、`Range` 续传、SHA-256、跨日 `specs` 合并合成 `catalog.json` v1）；补齐 Linux `systemd` + Nginx/Caddy 部署文档 | 端到端链路「Mock WS -> `velo-collector run` -> `velo data ls/pull` -> `velo bt run --verify-hash`」三平台 CI 全绿；`check-production-dependencies.sh` 零修改全绿；Linux 实机 24h Soak 达标 |
| **P3 · 海量用户演进（L3 对象存储发布）** | 可选异步 S3/R2 发布器（分片 -> 日索引 -> `manifest.json` 顺序）与 `--retention-days` 热清理 | 模拟对象存储发布零 404 窗口、CDN 缓存头验证通过、客户端零代码修改直连 |

### 7.2 测试验收矩阵（QA Checklist）

> [!IMPORTANT]
> 全部自动化用例须在 CI 离线沙箱（`VELO_CI_LOOPBACK_ONLY=1`）通过本地 loopback Mock 服务运行，严禁在 `cargo test` 中连公网。

| 编号 | 验收场景 | 通过标准 |
| --- | --- | --- |
| **AC-01** | **完全独立编译与零引擎依赖** | 单独拷贝 `tools/velo-collector/` 在干净 Linux 环境 `cargo build --locked --release` 成功；`cargo tree --edges normal` 零 `velo-*`/`nautilus-*`/`v8`/`deno_core`/`rusqlite`/`rmp-serde`；根仓库 `check-production-dependencies.sh` 零修改全绿 |
| **AC-02** | **Nautilus `0.69.0` 原生协议零转换直读** | 用 `velo-collector` 产出的 `OrderBookDepth` 与 `TradeTick` Parquet 文件，分别经 ① `nautilus_serialization::arrow::DecodeFromRecordBatch` 原生解码、② Nautilus `parse_filename_timestamps` 文件名校验、③ `velo bt run --verify-hash --queue-position` 全部 100% 通过，且旧字符串格式回归测试全绿 |
| **AC-03** | **极简存储与命令面** | 确认服务端仅 `run`/`check`、客户端仅 `velo data ls`/`pull`；目录不含 `activeAssetCtx`/`mark_funding`/`collector_manifest`/`gaps.jsonl` 等冗余文件，单日索引无冗余派生字段 |
| **AC-04** | **多品种并发与跨整点无缝滚动** | Mock WS 推送 10 品种跨 2 个滚动周期（`rotate_secs=60`）；验证文件命名闭区间严格不相交、索引半开区间 `s[k].to == s[k+1].from`，经 `velo data pull` 后 `velo bt run --symbols BTC,ETH --verify-hash` 跨切分点回放通过 |
| **AC-05** | **断线重连、心跳超时与反伪连续** | 模拟单连接断开或停止回 `pong`（10s 超时）；未断连接品种持续无缺口，断连品种封口旧分片并重连（`next.from > prev.to`），当日索引准确记录 `gaps`；`velo bt run` 跨缺口**必须报错 `gap in coverage`**，连续段内回放通过 |
| **AC-06** | **订阅门控与非法帧隔离** | ACK 前数据帧全部丢弃；注入交叉盘口、逆序档位、超网格价量、负 `n`、时间倒退、冲突 `tid` 均不落盘，同毫秒重复一致 `tid` 正确去重 |
| **AC-07** | **背压满载不静默丢帧** | 慢写盘注入打满有界队列；内存有界不 OOM、立即封口并记 `backpressure_overflow` 缺口、水位回落后开新会话，已发布分片零静默漏帧 |
| **AC-08** | **崩溃恢复与排他锁** | 构造 `.staging/` 截断文件与残留 `.tmp` 后重启；验证 `.collector.lock` 阻断双写、旧索引保持可读、孤儿清理完成、新会话补记 `process_crash_recovery` 缺口 |
| **AC-09** | **`velo data pull` 增量、续传与跨日 `specs` 合成** | 模拟跨 2 UTC 日与 `szDecimals` 变更场景：① 合成 `catalog.json` v1（`version` 严格递增唯一）；② 重复拉取命中 SHA-256 零重下；③ 中途断连经 `Range` 续传并核验通过；④ 本地目录直接通过 `velo bt run --verify-hash` |
| **AC-10** | **客户端安全防御** | Mock 服务端返回 `../escape.parquet`、超大索引或单字节篡改分片；`velo data pull` 全部拒绝落盘、清理 `.part`、不破坏原 `catalog.json` |
| **AC-11** | **高并发拉取隔离与缓存头** | 64 并发拉取 + 触发单 IP 限流时：过载返回 `429`/`503` + `Retry-After` 且客户端退避恢复；不可变分片与历史日索引返回 `immutable` + `ETag`（二次请求 `304`）；压测期间 WS 采集零断连、零背压缺口 |
| **AC-12** | **整点 `funding` 边界与 Linux 24h Soak** | Mock `/info` 验证 `funding` 原件带回后通过 `velo-backtest` `funding_plan` 校验且零伪造 `settlement_oracle`；Linux 实机 `systemd` + Nginx/Caddy 运行 ≥ 24 小时，异地 `velo data ls/pull` + `velo bt run --verify-hash` 实测通过 |
