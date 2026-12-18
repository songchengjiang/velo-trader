> [!NOTE]
> **Archived Pre-Refactor Design Document**: This document predates the Nautilus-Native HFT TS Engine architecture. See [doc/design/README.md](README.md) and [doc/design/nautilus-native-hft-ts-engine-spec.md](nautilus-native-hft-ts-engine-spec.md) for the current architecture.

# Historical catalog v1 and strategy wire v2

## Catalog

`Catalog::load` reads a JSON object with `version: 1` and an `instruments` array.
Each entry declares one canonical Hyperliquid perpetual ID, globally unique
aliases, effective specifications and shards. Full canonical IDs are reserved.
A legacy alias shaped like an absent market's canonical ID cannot select
another instrument. An alias that duplicates an entry in the same catalog
invalidates the load. The synthetic fixture in
`crates/velo-backtest/tests/catalog.rs` writes a complete example including the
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
shards for that instrument. The sequence belongs to this playback.

## Running independent strategies on one account

Place `catalog.json` and its shards in the data directory. The following
commands mount one independent instance of `alpha` per market in one engine.
Both instances use the same venue account and risk gate.

```sh
velo bt run --data-dir ./data --strategy ./alpha.ts --symbols BTC,ETH --from 59000 --to 62000 --json
velo bt run --manifest run.json --json
velo bt opt --manifest run.json --param qty=0.01,0.02 --jobs 2 --json
```

The corresponding v1 run file resolves paths relative to its own directory.

```json
{
  "version": 1,
  "data_dir": "./data",
  "strategy": "./alpha.ts",
  "symbols": ["BTC", "ETH"],
  "from": 59000,
  "to": 62000
}
```

The runner also accepts `params` as an array of `KEY=VALUE` strings,
`indicators`, `balance`, `max_order_notional`, `max_market_exposure`,
`latency_ms`, `seed` and `warmup_ms`. Warm-up extends the playback window
backwards for market state and indicators only. The interval
`[from - warmup_ms, from)` updates the exchange, books, quotes, trades, bars
and native and custom indicators without market callbacks or order dispatch.
Only events visible in `[from, to)` count toward frames, trading, fees,
equity samples and drawdown. Each train, validation and holdout window
starts with its own account and pre-roll. Supply both time bounds for
optimization. The output manifest
reports normalized bindings in binding ID order and a SHA-256 digest of the
parsed catalog in canonical order, including each shard digest. Changing
the order of symbols or catalog instruments leaves these values unchanged.

In Replay, `replay load ./data` selects the catalog. Loading a run file with
`replay load run.json` selects its markets, window, latency and optional
starting balance. A load validates the new dataset before replacing the
current input. Stop running or paused playback first. Start the strategies
explicitly with `strat start alpha for BTC qty=0.02` and
`strat start alpha for ETH qty=0.02`, then issue `replay start`.
Paper and Live use the same strategy commands. Use a run ID to distinguish
the instances for controls such as `handover <run-id> to beta for ETH`.

Each session owns its selection. `use BTC` sets it, `use --clear` clears
it, and `for ETH` overrides it for one command. Replay keeps the canonical
ID so a replacement catalog cannot silently redirect an old selection.
If that ID leaves the run, implicit instrument queries and trades return
`unknown_instrument` until the user reselects or clears it. A mounted
strategy whose exact ID or subscriptions would be lost blocks the load.
The previous dataset, job state and bindings remain available on failure.
Use `velo --environment replay --stdin` to read a session from a pipe.
It continues after command errors and returns a failing status at EOF if
any command failed. A new strategy requires its own explicit market.
For one role-free (Form A) instance, `--bind BTC` is equivalent to `--symbols BTC` in Backtest and Opt, while Replay/Paper/Live use `--symbol BTC`.
Multi-instrument strategies (Form B) declare an explicit `roles` list and bind every role via `--bind leader=BTC,target=ETH` across Backtest, Opt, Replay, Paper, and Live.

## Multi-role strategies (Form B)

A Form B strategy declares `roles`:

```ts
export default VeloStrategy({
  roles: [
    { name: "leader", permission: "observe", inputs: ["bar:1m"] },
    { name: "target", permission: "trade", inputs: ["quote"], depends_on: ["leader/bar:1m"] },
  ],
  indicators: {
    fast: Indicators.ema({ period: 5, input: "bar", instrument: "leader", timeframe: "1m" }),
  },
  on_bar(ctx, bar) {
    ctx.trade.market({ instrument: "target", side: "BUY", amount: ctx.params.qty });
  },
});
```

- Each role owns one unique canonical instrument; role names cannot collide with canonical IDs (`*-USD-PERP.HYPERLIQUID`).
- `permission` is `"observe"` (read-only) or `"trade"` (tradable; automatically subscribes the target's two-sided quote).
- `inputs` declares per-role market feeds (`"quote"`, `"trade"`, `"book_deltas"`, `"bar:<tf>"`). Fixed bar intervals use exclusive close timestamps (`ts_event = T + 1 ms`) consistently across Historical Catalog and Hyperliquid Live WS/REST.
- `depends_on` (allowed on `trade` roles only) lists `role`, `role/input`, or `indicator:<alias>`. Opening orders check target quote freshness, declared book deltas, and every dependency via `RoleGate` (`Quote`/`BookDeltas` TTL = 5s, `Trade` = 30s, `Bar` = interval period); independent legs fail independently (`stale_dependency`, `cold_indicator`, `unauthorized_instrument`, `feed_disconnected`) via Fire-and-Forget `OrderDenied` without rolling back sibling legs. Reductions (`reduce_only`) and cancels remain allowed.
- `ctx.roles` exposes a frozen `{ [role]: canonicalInstrumentId }` map. Synchronous queries resolve role names before canonical IDs and catalog/venue aliases (restricted to bound markets; unbound targets throw `unknown_instrument`). `ctx.query.fills("ETH")` accepts a string shorthand.
- `ctx.trade.cancelAll({ instrument })` cancels open orders for one tradable role; `ctx.trade.cancelAll({ all_owned: true })` cancels all open orders owned by that strategy instance across all bound markets without touching manual desk or sibling strategy orders.
- Launch syntax:
  - Backtest/Opt: `velo bt run --data-dir ./data --strategy ./pair.ts --bind leader=BTC,target=ETH ...` (or `--manifest pair.json` with `"bind": "leader=BTC,target=ETH"`).
  - Replay/Paper/Live: `strat start pair --bind leader=BTC,target=ETH -p qty=0.02` (`--symbol` and `--bind` cannot be combined; `--candle` cannot be combined with Form B roles).

The bridge pairs each historical book with its quote using the canonical
instrument and source frame sequence. A decision visible at time D can
first dispatch on a book for its own instrument at time T when
`T > D && T >= D + latency`. This rule also applies across chunk and shard
boundaries. A delayed bar uses publication time for D. Quotes, trades
and bars can produce decisions. Only the target book advances matching.
For a deferred `on_start`, D is the opening time of that Backtest, Opt or
Replay window, even when there are no warm-up events. Before the first
active Replay frame, manual orders use the same opening time for admission
and scheduling. Subsequent controls use the current Replay clock.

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
Replay uses a compact warmup control (type `0x06`, one byte `1` to enter
or `0` to leave, followed by the same stamp). Between these controls the
runner updates indicators without invoking market callbacks.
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
