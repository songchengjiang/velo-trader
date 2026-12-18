"""Capture one Hyperliquid perpetual to a Velo replay catalog. See record_hyperliquid.md."""

import argparse
import hashlib
import json
import re
import tempfile
import time
from contextlib import ExitStack, closing
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq


CHANNELS = ("l2Book", "trades", "activeAssetCtx")
LEVEL = pa.struct([("px", pa.string()), ("sz", pa.string()), ("n", pa.int32())])
SCHEMAS = {
    "l2_book": pa.schema([("time", pa.int64()), ("levels", pa.list_(pa.list_(LEVEL)))]),
    "trades": pa.schema([
        ("time", pa.int64()), ("tid", pa.string()), ("px", pa.string()),
        ("sz", pa.string()), ("side", pa.string()),
    ]),
    # activeAssetCtx carries observations, not verified hourly cashflows.
    "mark_funding": pa.schema([
        ("received_ms", pa.int64()), ("markPx", pa.string()),
        ("oraclePx", pa.string()), ("funding", pa.string()),
    ]),
}


def live_frames(coin, seconds, url):
    import websocket  # websocket-client is optional for offline conversion

    with closing(websocket.create_connection(url, timeout=10)) as ws:
        for channel in CHANNELS:
            ws.send(json.dumps({"method": "subscribe", "subscription": {
                "type": channel, "coin": coin,
            }}))
        ws.settimeout(1)
        pending = set(CHANNELS)
        deadline = time.monotonic() + seconds
        ping = time.monotonic() + 20
        pong_due = None
        while time.monotonic() < deadline:
            if pong_due is not None and time.monotonic() >= pong_due:
                raise ConnectionError("market stream missed heartbeat")
            if time.monotonic() >= ping:
                ws.send('{"method":"ping"}')
                pong_due = time.monotonic() + 10
                ping = time.monotonic() + 20
            try:
                text = ws.recv()
            except websocket.WebSocketTimeoutException:
                continue
            if not text:
                raise ConnectionError("market stream closed before the end of capture")
            received = time.time_ns() // 1_000_000
            frame = json.loads(text)
            if frame["channel"] == "pong":
                pong_due = None
            elif frame["channel"] == "subscriptionResponse":
                sub = frame["data"]["subscription"]
                if frame["data"]["method"] == "subscribe" and sub["coin"] == coin:
                    pending.discard(sub["type"])
            elif not pending or frame["channel"] == "error":
                yield {**frame, "received_ms": received}
        if pending:
            raise ValueError(f"unconfirmed subscriptions: {sorted(pending)}")


def offline_frames(path):
    with path.open(encoding="utf-8-sig") as source:
        for line in source:
            if line.strip():
                yield json.loads(line)


def timestamp(value):
    # Both t and the exclusive upper bound t+1 must fit UnixNanos.
    if type(value) is not int or not 0 <= value < (2**64 - 1) // 1_000_000:
        raise ValueError(f"expected UTC milliseconds, got {value!r}")
    return value


def number(text, *, signed=False):
    if not isinstance(text, str) or not re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", text):
        raise ValueError(f"expected a decimal string, got {text!r}")
    value = Decimal(text)
    if len(value.as_tuple().digits) > 28 or value.as_tuple().exponent < -28:
        raise ValueError(f"value exceeds replay decimal precision: {text!r}")
    if not signed and value <= 0:
        raise ValueError(f"expected positive value, got {text!r}")
    return value


def check_level(row, decimals):
    price, size = number(row["px"]), number(row["sz"])
    # Match valid_perp_price and valid_perp_size in velo-venues-core.
    normalized = price.normalize().as_tuple()
    if normalized.exponent < 0 and (
        -normalized.exponent > 6 - decimals or len(normalized.digits) > 5
    ):
        raise ValueError(f"off-grid price {price}")
    if -size.normalize().as_tuple().exponent > decimals:
        raise ValueError(f"off-grid size {size}")
    return price


def check_book(levels, decimals):
    if not isinstance(levels, list) or len(levels) != 2 or not all(levels):
        raise ValueError("expected nonempty bids and asks")
    for side, rows in enumerate(levels):
        previous = None
        for row in rows:
            px = check_level(row, decimals)
            if type(row["n"]) is not int or not 0 <= row["n"] < 2**31:
                raise ValueError("invalid L2 order count")
            if previous is not None and (px <= previous if side else px >= previous):
                raise ValueError("levels must be strictly best-price first")
            previous = px
    if Decimal(levels[0][0]["px"]) >= Decimal(levels[1][0]["px"]):
        raise ValueError("crossed or locked book")


class Stream:
    """Write bounded row groups and retain only per-stream coverage."""

    def __init__(self, root, name, stack):
        self.path = root / f"{name}.parquet"
        self.schema = SCHEMAS[name]
        self.writer = stack.enter_context(pq.ParquetWriter(self.path, self.schema))
        self.rows = []
        self.count = 0
        self.first = self.last = None

    def append(self, at, row):
        if self.last is not None and at < self.last:
            raise ValueError(f"decreasing timestamp in {self.path.name}")
        if self.first is None:
            self.first = at
        self.last = at
        self.rows.append(row)
        self.count += 1
        if len(self.rows) == 1024:
            self.flush()

    def flush(self):
        if self.rows:
            self.writer.write_table(pa.Table.from_pylist(self.rows, schema=self.schema))
            self.rows.clear()

    def metadata(self):
        with self.path.open("rb") as f:
            return {"path": self.path.name, "sha256": hashlib.file_digest(f, "sha256").hexdigest()}


def write_capture(root, frames, coin, decimals, origin):
    with ExitStack() as stack:
        streams = {name: Stream(root, name, stack) for name in SCHEMAS}
        book, trades, context = streams["l2_book"], streams["trades"], streams["mark_funding"]
        seen = {}
        for index, frame in enumerate(frames, 1):
            try:
                channel = frame["channel"]
                if channel in ("subscriptionResponse", "pong"):
                    continue
                if channel not in CHANNELS:
                    raise ValueError(f"unexpected channel: {channel!r}")
                data = frame["data"]
                for row in data if channel == "trades" else [data]:
                    if row["coin"] != coin:
                        raise ValueError(f"expected coin {coin}")
                    if channel == "l2Book":
                        t = timestamp(row["time"])
                        check_book(row["levels"], decimals)
                        book.append(t, {"time": t, "levels": row["levels"]})
                    elif channel == "trades":
                        t = timestamp(row["time"])
                        check_level(row, decimals)
                        tid = str(row["tid"])
                        if not re.fullmatch(r"[0-9]{1,20}", tid) or row["side"] not in ("A", "B"):
                            raise ValueError("invalid trade id or side")
                        if t != trades.last:
                            seen.clear()
                        signature = Decimal(row["px"]), Decimal(row["sz"]), row["side"]
                        if tid in seen:
                            if seen[tid] != signature:
                                raise ValueError("conflicting trade id")
                            continue
                        seen[tid] = signature
                        trades.append(t, {**row, "tid": tid})
                    else:
                        t = timestamp(frame["received_ms"])
                        ctx = row["ctx"]
                        number(ctx["markPx"])
                        number(ctx["oraclePx"])
                        number(ctx["funding"], signed=True)
                        context.append(t, {**ctx, "received_ms": t})
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"frame {index}: {error}") from error
        if not book.count:
            raise ValueError("capture contains no L2 snapshots")
        for stream in streams.values():
            stream.flush()

    # The replay window is anchored on L2. Include outlying trades on disk,
    # without widening the replay window beyond the observed books.
    start, end = book.first, book.last + 1
    shards = []
    for source, stream in [("l2_book", book), ("trades", trades)]:
        if source == "trades" and not trades.count and origin == "offline":
            continue  # no evidence the offline input contains this channel
        if stream.count:
            start, end = min(start, stream.first), max(end, stream.last + 1)
        shards.append({
            "source": source, "from": start, "to": end, "time_unit": "ms",
            **stream.metadata(),
        })
    instrument = f"{coin}-USD-PERP.HYPERLIQUID"
    catalog = {"version": 1, "instruments": [{
        "instrument_id": instrument, "aliases": [coin],
        "specs": [{"version": 1, "from": start, "to": end, "szDecimals": decimals}],
        "shards": shards,
    }]}
    recording = {
        "instrument_id": instrument, "origin": origin,
        "rows": {name: stream.count for name, stream in streams.items()},
        "mark_funding": {
            "channel": "activeAssetCtx", "clock": "received_ms", "settlement": False,
            **context.metadata(),
        },
    }
    for name, payload in [("recording", recording), ("catalog", catalog)]:
        (root / f"{name}.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return recording


def record(out, frames, coin, decimals, origin="offline"):
    if not re.fullmatch(r"[a-zA-Z0-9_:]+", coin) or not 0 <= decimals <= 6:
        raise ValueError("invalid perpetual symbol or szDecimals")
    if out.exists():
        raise FileExistsError(f"destination already exists: {out}")
    out.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out.parent) as staging:
        result = write_capture(Path(staging), frames, coin, decimals, origin)
        Path(staging).rename(out)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--input", type=Path, help="offline JSONL of public WS frames")
    source.add_argument("--live", action="store_true", help="connect to public mainnet WS")
    parser.add_argument("--out", type=Path, required=True, help="new replay directory")
    parser.add_argument("--coin", required=True, help="perpetual coin, e.g. BTC")
    parser.add_argument("--sz-decimals", type=int, choices=range(7), required=True)
    parser.add_argument("--seconds", type=int, default=60, help="live duration (default 60)")
    args = parser.parse_args()
    if args.seconds <= 0:
        parser.error("--seconds must be positive")
    origin = "wss://api.hyperliquid.xyz/ws" if args.live else "offline"
    frames = live_frames(args.coin, args.seconds, origin) if args.live else offline_frames(args.input)
    with closing(frames):
        result = record(args.out, frames, args.coin, args.sz_decimals, origin)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
