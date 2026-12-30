"""Synthetic Velo audit and bt run output. No user files or network are accessed."""

import json
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path

from calibrate_matching import compare


BTC = "BTC-USD-PERP.HYPERLIQUID"


def audit(path, delay):
    events = [
        dict(ts_ms=100, event="order_submitted", client_order_id="A", strategy_id="S-01",
             side="buy", qty="0.010", price="50010"),
        dict(ts_ms=102, event="order_accepted", client_order_id="A", venue_order_id="1"),
        dict(ts_ms=100 + delay, event="order_filled", client_order_id="A", venue_order_id="1",
             last_qty="0.004", last_px="50000", liquidity="maker"),
        dict(ts_ms=105 + delay, event="order_filled", client_order_id="A", venue_order_id="1",
             last_qty="0.006", last_px="50000", liquidity="maker"),
        dict(ts_ms=200, event="order_submitted", client_order_id="B", strategy_id="S-01",
             side="sell", qty="0.030", price="50020"),
        dict(ts_ms=210, event="order_canceled", client_order_id="B", reason=None),
    ]
    path.write_text("".join(json.dumps({"instrument_id": BTC, **e}) + "\n" for e in events))


class CalibrationTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.audit = root / "observed.jsonl"
        self.paper = root / "paper.jsonl"
        self.bt = root / "bt.json"
        self.csv = root / "fills.csv"
        audit(self.audit, 8)
        audit(self.paper, 4)
        self.bt.write_text(json.dumps({
            "status": "completed", "manifest": {"bindings": [{"instrument": BTC}]},
            "summary": {"order_count": 2, "fill_count": 3, "maker_fills": 2},
        }))
        self.csv.write_text(
            "trade_id,ts_event_ms,instrument,side,liquidity_side,qty,price,commission,client_order_id,venue_order_id\n"
            f"101,104,{BTC},BUY,MAKER,0.005,50005,0.01,A,1\n"
            f"102,106,{BTC},BUY,MAKER,0.005,50005,0.01,A,1\n"
            f"103,201,{BTC},SELL,TAKER,0.010,50020,0.02,B,2\n"
        )

    def test_cli_envelope_and_native_analytics(self):
        data = json.loads(self.bt.read_bytes())
        envelope = dict(schema_version=1, command="strat.bt.run", environment="backtest",
                        ok=True, data=data)
        native = dict(analytics_version=1, summary=data["summary"],
                      provenance=dict(status="completed", **data["manifest"]))

        def metrics(report):
            self.bt.write_text(json.dumps(report))
            return compare(self.audit, BTC, [("run", self.bt, self.csv)])["simulations"]["run"]

        expected = metrics(data)
        self.assertEqual(metrics(envelope), expected)
        self.assertEqual(metrics(native), expected)
        for ok in (False, 1, "true"):
            with self.assertRaisesRegex(ValueError, "unsuccessful backtest"):
                metrics(dict(envelope, ok=ok))
        with self.assertRaisesRegex(ValueError, "invalid backtest envelope"):
            metrics(dict(envelope, command="strat.bt.opt"))
        native["provenance"]["bindings"][0]["roles"] = {"hedge": "ETH"}
        with self.assertRaisesRegex(ValueError, "single matching instrument"):
            metrics(native)
        native["provenance"]["status"] = "failed"
        with self.assertRaisesRegex(ValueError, "incomplete backtest"):
            metrics(native)

    def test_cli_two_simulations_and_partial_fills(self):
        result = subprocess.run([
            sys.executable, "-B", str(Path(__file__).with_name("calibrate_matching.py")),
            "--audit", str(self.audit), "--instrument", BTC,
            "--sim", "paper", str(self.paper), "--sim", "bt", str(self.bt), str(self.csv),
            "--pair-by-client-id",
        ], check=True, capture_output=True, text=True)
        report = json.loads(result.stdout)
        reference = report["reference"]
        self.assertEqual(reference["order_count"], 2)
        self.assertEqual(reference["fill_count"], 2)
        self.assertEqual(reference["filled_order_count"], 1)
        self.assertEqual(reference["order_fill_rate"], "0.5")
        self.assertEqual(reference["qty_fill_rate"], "0.25")
        self.assertEqual(reference["submit_to_ack_ms"]["p50"], 2)
        self.assertEqual(reference["submit_to_first_fill_ms"]["p95"], 8)
        paper = report["simulations"]["paper"]
        self.assertEqual(paper["simulation_minus_audit"]["submit_to_first_fill_ms_p95"], -4)
        bt = report["simulations"]["bt"]
        self.assertEqual(bt["order_fill_rate"], "1")
        self.assertEqual(Decimal(bt["filled_qty"]), Decimal("0.020"))
        self.assertEqual(Decimal(bt["simulation_minus_audit"]["filled_qty"]), Decimal("0.010"))
        self.assertEqual(bt["paired_fills"]["n"], 1)
        self.assertEqual(Decimal(bt["paired_fills"]["mean_abs_vwap_error_bps"]), 1)
        self.assertIsNone(bt["submit_to_first_fill_ms"]["p50"])
        self.assertIsNone(bt["qty_fill_rate"])

    def test_summary_only_and_unmatched_ids_do_not_invent_metrics(self):
        self.csv.write_text(self.csv.read_text().replace(",A,1", ",X,1"))
        sims = compare(self.audit, BTC, [
            ("summary", self.bt), ("other_ids", self.bt, self.csv),
        ], pair_ids=True)["simulations"]
        for field in ("order_fill_rate", "filled_qty", "filled_order_count"):
            self.assertIsNone(sims["summary"][field])
        self.assertIn("unavailable", sims["other_ids"]["paired_fills"]["reason"])
        self.assertEqual(sims["other_ids"]["paired_fills"]["n"], 0)

    def test_ledger_times_do_not_require_client_ids_or_csv(self):
        report = json.loads(self.bt.read_bytes())
        def event(order, kind, at, qty=None):
            row = dict(instrument=BTC, strategy="BT-1", order=order,
                       event=kind, time_ns=at * 1_000_000)
            if qty is not None:
                row["fill"] = ["BUY", qty, "50000", "0.01 USDC"]
            return row

        report["ledger"] = [
            event(1, "Submitted", 100), event(1, "Accepted", 102),
            event(1, "Filled", 104, "0.005"), event(1, "Filled", 106, "0.005"),
            event(2, "Submitted", 200), event(2, "Filled", 201, "0.010"),
        ]
        self.bt.write_text(json.dumps(report), encoding="utf-16")
        bt = compare(self.audit, BTC, [("bt", self.bt)], pair_ids=True)["simulations"]["bt"]
        self.assertEqual(bt["filled_order_count"], 2)
        self.assertEqual(bt["filled_qty"], Decimal("0.020"))
        self.assertEqual(bt["submit_to_ack_ms"]["n"], 1)
        self.assertEqual(bt["submit_to_first_fill_ms"]["p95"], 4)
        self.assertEqual(bt["paired_fills"]["n"], 0)
        report["ledger"].pop()
        self.bt.write_text(json.dumps(report))
        with self.assertRaisesRegex(ValueError, "ledger fill count"):
            compare(self.audit, BTC, [("bt", self.bt)])

    def test_conflicting_or_wrong_inputs_fail(self):
        for error, text in [
            ("duplicate trade_id", self.csv.read_text().replace("102,106", "101,106")),
            ("instruments differ", self.csv.read_text().replace("BTC", "ETH")),
            ("fill count", self.csv.read_text().split("103,201")[0]),
        ]:
            self.csv.write_text(text)
            with self.assertRaisesRegex(ValueError, error):
                compare(self.audit, BTC, [("bad", self.bt, self.csv)])
        self.paper.write_text(self.paper.read_text() * 2)
        with self.assertRaisesRegex(ValueError, "ambiguous duplicate"):
            compare(self.audit, BTC, [("bad", self.paper)])


if __name__ == "__main__":
    unittest.main()
