# Historical catalog v1 and strategy wire v2

## Catalog

`Catalog::load` reads a JSON object with `version: 1` and an `instruments` array.
Each entry declares one canonical Hyperliquid perpetual ID, globally unique
aliases, effective specifications and shards. The synthetic fixture in
`crates/replay/tests/catalog.rs` writes a complete example including the
Parquet files and their SHA-256 digests.

| Object | Required fields |
| --- | --- |
| Instrument | `instrument_id`, `aliases`, `specs`, `shards` |
| Specification | positive unique `version`, `from`, `to`, `szDecimals` in 0–6 |
| Shard | `source`, `time_unit: "ms"`, `from`, `to`, relative `path`, hex `sha256` |
| Bar shard | also requires `interval_ms` for a supported fixed period |

Use forward slashes in paths. Resolve files under the catalog directory.
Treat files as immutable during validation and playback. All ranges use UTC
milliseconds and include the lower endpoint only. Pass the earliest warm-up
time to `Catalog::open` as `from`. Each required stream must cover the full
window. Use `points_ms` for additional mandatory event timestamps. Validation
checks the selected streams to EOF before returning a merge cursor.

| Source | Parquet columns | Event and visibility |
| --- | --- | --- |
| `l2_book` | `time`, `levels: List<List<Struct<px: Utf8, sz: Utf8, n: Int32>>>` | One snapshot with deltas and quote at `time` |
| `trades` | `time`, `tid`, `side`, `px`, `sz` | At `time`. Preserve the Utf8 ID and map aggressor B to buy and A to sell |
| `bars` | `t`, `T`, `ts_visible`, `closed: Boolean`, `o`, `h`, `l`, `c`, `v` | Require a complete interval from `t` through inclusive `T`. Close at `T + 1` and publish at `ts_visible >= T + 1` |
| `funding` | Reserved | Cannot be requested in this version |

Time columns are Int64. Prices and sizes are exact Utf8 decimals. Size
precision follows the effective specification. Noninteger prices allow up to
five significant digits and at most `6 - szDecimals` decimal places.

Bar coverage uses close times. A close inside the window must have a row,
even if publication is delayed beyond the upper bound. Delivery windows use
visibility. Since v1 has no upper bound on publication lag, readers check
earlier close shards of required bar streams for pending publications.
Weekly boundaries use Monday UTC. Other periods use the Unix epoch. Trade shards can be empty.
For L2 and trades, rows exactly at an adjacent shard boundary may span both
files. Read the predecessor at the lower edge to retain those rows. Deduplicate
trades within a stream by timestamp and ID, rejecting conflicting values.

Compare stream heads by visibility, then source (L2, trades, bars), canonical
ID and interval. Preserve physical row order within a stream. A single L2
event owns both deltas and quote and shares a one-based sequence across
shards for that instrument. The sequence belongs to this playback. This API
does not feed the multi-instrument merge into execution.

## Bindings and transport

Normalize single symbols or role pairs with the same resolver. Keep role
pairs as a list until duplicate validation. Derived binding IDs hash the
serialized logical strategy ID and canonical targets with SHA-256, ordering
role mappings by name. Explicit IDs must be unique within the manifest.

The host authenticates the child and sends bytes `56 02` (hex) before the
runner loads strategy source. Ready reports hooks, indicator requirements,
parameters and commands. Start installs one session. Its subscriptions are
parallel to the unique instrument table. Tradable indices are an independent
allowlist. Role names map to indices. A role-free binding has one instrument.
Bar inputs in multi-instrument sessions use `<canonical ID>/<timeframe>`.

Quote, trade and book payloads begin with a little-endian u16 instrument
index. Bar payloads begin with a little-endian u16 bar type index. All four
end with the first eight bytes of SHA-256 over the named MessagePack encoding
of the session and bar table. This stamp detects stale routing information.
TradeResult and QueryResult carry the same stamp in their named payloads.
The runner discards stale results before resolving any promise or query.
An in-process trade queue carries the originating session ID into settlement.
The local process channel provides authentication. Control messages keep
their account or instance scope.

Only single-symbol strategies may omit a trade target. A batch carries one
canonical target for every leg. Use `ctx.trade.cancelAll({ instrument: "target" })`
for a tradable role or `ctx.trade.cancelAll({ all_owned: true })` for the
instance. A missing scope is an error in every session. The bridge routes
individual cancellations by client order ID, checking the submitting strategy
and, when mounted with epochs, the exact owner and run stamps.

Historical single-order cancels and amendments check cached ownership when
planning and recheck the instance at dispatch. The strategy core keeps each
request and its dependents pending until the bridge records dispatch success
or failure. An order that is already pending cancellation rejects another
cancel or amend. For non-local orders the bridge verifies the new pending
event because the simulator API can return success without dispatch on an
invalid state transition. Local orders route directly without this event.
Success acknowledges dispatch to the simulator. Unsubmitted
actions fail at the end of the run.

Before loading strategy code, the TypeScript parser checks duplicate alias
keys on the default strategy export. It follows local const bindings,
shorthand, direct factory returns and the SDK strategy wrapper. Unrelated
objects may have an indicators field with arbitrary keys. Dynamic expressions
remain outside this static check.

Indicator inputs resolve at Start. Bar continuity uses the full bar type
and event time. Queue drops invalidate the affected feed before its next
delivery. Incremental books resume after a snapshot. Other indicators keep
their state.
