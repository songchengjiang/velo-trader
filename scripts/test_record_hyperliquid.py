"""Offline contract tests for the public Hyperliquid recorder."""

import hashlib
import json
import os
import subprocess
import uuid
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path
from unittest.mock import Mock, patch

import pyarrow as pa
import pyarrow.parquet as pq

import record_hyperliquid as recorder
from calibrate_matching import read_backtest


FIXTURE = Path(__file__).parent / "fixtures" / "hyperliquid_btc.jsonl"


class RecorderTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.out = Path(tmp.name) / "capture"
        self.frames = list(recorder.offline_frames(FIXTURE))

    @unittest.skipUnless(os.environ.get("VELO_TEST_CLI"), "set VELO_TEST_CLI to a built velo binary")
    def test_replay_queue_holds_an_order_behind_visible_size(self):
        # After the order is acknowledged a 0.2 sell prints into 0.8 ahead.
        later = deepcopy(self.frames[1])
        for trade in later["data"]:
            trade["time"] += 100
            trade["tid"] += 2
        self.frames.insert(-1, later)
        recorder.record(self.out, self.frames, "BTC", 5)
        strategy = self.out.parent / "queue-probe"
        strategy.mkdir()
        (strategy / "velo.strategy.json").write_text(json.dumps({
            "schema_version": 1, "name": "queue-probe", "version": "0.1.0", "entry": "index.ts"
        }), encoding="utf-8")
        (strategy / "index.ts").write_text("""
let placed = false;
export default {
  on_quote(ctx) {
    if (placed) return;
    placed = true;
    ctx.trade.limit({side: "BUY", amount: "0.01000", price: "50000", tif: "gtc"});
  },
  on_order_event(ctx, event) { ctx.log(event.type); },
};
""", encoding="utf-8")
        cli = os.environ["VELO_TEST_CLI"]
        env = dict(os.environ, VELO_IPC_NAMESPACE="queue-" + uuid.uuid4().hex,
                   VELO_DATA_DIR=str(self.out.parent / "backtest"))
        args = [cli, "strat", "bt", "run", "--data-dir", str(self.out), "--symbols", "BTC",
                "--strategy", str(strategy), "--funding", "disabled", "--verify-hash", "--json"]
        try:
            for queued in [False, True]:
                export = self.out.parent / "analytics.json"
                result = subprocess.run(args + ["--export-json", str(export)]
                                        + (["--queue-position"] if queued else []),
                                        env=env, timeout=60, capture_output=True, check=True)
                self.assertEqual(result.stderr, b"")
                raw = result.stdout
                self.assertTrue(raw.endswith(b"\n") and raw.count(b"\n") == 1)
                envelope = json.loads(raw)
                self.assertIs(envelope["ok"], True)
                self.assertEqual(envelope["command"], "strat.bt.run")
                report = envelope["data"]
                native = json.loads(export.read_bytes())
                self.assertNotIn("data", native)
                self.assertEqual(native["summary"], report["summary"])
                read_backtest(export, None, "BTC-USD-PERP.HYPERLIQUID")
                self.assertEqual(report["status"], "completed")
                self.assertEqual(report["manifest"]["queue_position"], queued)
                self.assertIn("OrderAccepted", report["strategies"][0]["recent_logs"])
                self.assertEqual(report["summary"]["maker_fills"], 0 if queued else 1)
                result = self.out.parent / "output.json"
                result.write_bytes(raw)
                metrics = read_backtest(result, None, "BTC-USD-PERP.HYPERLIQUID").metrics()
                self.assertEqual(metrics["filled_order_count"], 0 if queued else 1)
                self.assertEqual(metrics["submit_to_ack_ms"]["n"], 1)
                self.assertEqual(metrics["submit_to_first_fill_ms"]["n"], 0 if queued else 1)
        finally:
            subprocess.run([cli, "stop", "--environment", "backtest"], env=env,
                           stdout=subprocess.DEVNULL, timeout=30, check=True)

    def test_replay_schema_hashes_and_separate_context(self):
        summary = recorder.record(self.out, self.frames, "BTC", 5)
        catalog = json.loads((self.out / "catalog.json").read_text())
        self.assertEqual(catalog["version"], 1)
        instrument, = catalog["instruments"]
        self.assertEqual(instrument["instrument_id"], "BTC-USD-PERP.HYPERLIQUID")
        self.assertEqual(instrument["specs"], [{
            "version": 1, "szDecimals": 5, "from": 1704083260000, "to": 1704083260201,
        }])
        self.assertEqual([s["source"] for s in instrument["shards"]], ["l2_book", "trades"])
        self.assertEqual(summary, json.loads((self.out / "recording.json").read_text()))
        self.assertFalse(summary["mark_funding"]["settlement"])
        for shard in [*instrument["shards"], summary["mark_funding"]]:
            contents = (self.out / shard["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(contents).hexdigest(), shard["sha256"])
        book = pq.read_table(self.out / "l2_book.parquet")
        self.assertEqual(book.num_rows, 3)
        self.assertEqual(book.schema.field("time").type, pa.int64())
        self.assertEqual(book["levels"][0].as_py(), self.frames[0]["data"]["levels"])
        self.assertEqual(book.schema.field("levels").type.value_type.value_type.field("n").type, pa.int32())
        trades = pq.read_table(self.out / "trades.parquet")
        self.assertEqual(trades["tid"].to_pylist(), ["7001", "7002"])
        self.assertEqual(trades["side"].to_pylist(), ["B", "A"])
        self.assertEqual(trades["sz"].to_pylist(), ["0.10000", "0.20000"])
        self.assertEqual(pq.read_table(self.out / "mark_funding.parquet").to_pylist(), [{
            "received_ms": 1704083260080, "markPx": "50000.5", "oraclePx": "50000",
            "funding": "-0.00001",
        }])
        with self.assertRaises(FileExistsError):
            recorder.record(self.out, self.frames, "BTC", 5)

    def test_conflicts_and_malformed_frames_never_publish_catalog(self):
        book, trades, context, later, _ = self.frames
        wrong = deepcopy(trades)
        wrong["data"][0]["side"] = "A"
        for frames in (
            [book, trades, wrong],
            [later, book],
            [trades],
            [book, {"channel": "error", "data": "subscription failed"}],
            [book, {"channel": "activeAssetCtx", "data": context["data"]}],
        ):
            with self.subTest(frames=frames), self.assertRaises(ValueError):
                recorder.record(self.out, frames, "BTC", 5)
            self.assertFalse(self.out.exists())
        for change in ({"px": "50001"}, {"px": "50000.1"}, {"sz": "0.000001"}, {"n": -1}):
            invalid = deepcopy(book)
            invalid["data"]["levels"][0][0].update(change)
            with self.subTest(change=change), self.assertRaises(ValueError):
                recorder.record(self.out, [invalid], "BTC", 5)
            self.assertFalse(self.out.exists())

    def test_repeated_trade_and_multiple_row_groups(self):
        book, trades = self.frames[:2]
        result = recorder.record(self.out, [book] * 1025 + [trades, trades], "BTC", 5)
        self.assertEqual(result["rows"], {"l2_book": 1025, "trades": 2, "mark_funding": 0})
        self.assertEqual(pq.ParquetFile(self.out / "l2_book.parquet").num_row_groups, 2)

    def test_websocket_adapter_uses_public_subscriptions_and_stops_on_disconnect(self):
        socket = Mock()
        subscriptions = [{"type": name, "coin": "BTC"} for name in recorder.CHANNELS]
        acknowledgements = [
            json.dumps({"channel": "subscriptionResponse", "data": {
                "method": "subscribe", "subscription": s,
            }}) for s in subscriptions
        ]
        socket.recv.side_effect = [*acknowledgements, json.dumps(self.frames[0]), ""]
        fake = Mock(create_connection=Mock(return_value=socket))
        fake.WebSocketTimeoutException = TimeoutError
        with patch.dict("sys.modules", {"websocket": fake}):
            stream = recorder.live_frames("BTC", 60, "mock")
            first = next(stream)
            self.assertEqual(first["channel"], "l2Book")
            self.assertGreater(first["received_ms"], 0)
            with self.assertRaises(ConnectionError):
                next(stream)
        self.assertEqual([json.loads(c.args[0]) for c in socket.send.call_args_list], [
            {"method": "subscribe", "subscription": s} for s in subscriptions
        ])
        socket.close.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
