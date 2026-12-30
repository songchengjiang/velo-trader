"""Compare one order audit with Paper audits or bt run reports. See calibrate_matching.md."""

import argparse
import csv
import json
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path


def positive(value):
    result = Decimal(str(value))
    if not result.is_finite() or result <= 0:
        raise ValueError(f"invalid fill value {value!r}")
    return result


def ratio(n, d):
    return Decimal(n) / d if d else None


def quantiles(values):
    """Nearest rank, including the sample count."""
    values = sorted(values)
    n = len(values)
    return {
        "n": n,
        "p50": values[(n * 50 - 1) // 100] if n else None,
        "p95": values[(n * 95 - 1) // 100] if n else None,
    }


@dataclass
class Order:
    side: str
    submitted: int | None = None
    accepted: int | None = None
    first_fill: int | None = None
    filled: Decimal = Decimal(0)
    notional: Decimal = Decimal(0)

    def fill(self, at, qty, price):
        self.first_fill = at if self.first_fill is None else min(self.first_fill, at)
        self.filled += qty
        self.notional += qty * price


@dataclass
class Sample:
    source: str
    order_count: int = 0
    fill_count: int = 0
    orders: dict[str, Order] = field(default_factory=dict)
    maker_fills: int = 0
    qty: Decimal | None = Decimal(0)
    submitted_qty: Decimal | None = None
    missing_ids: bool = False
    warnings: list[str] = field(default_factory=list)
    # Accounting ledgers identify local order numbers, never client order IDs.
    ledger: dict[tuple[str, int], Order] = field(default_factory=dict)

    def metrics(self):
        observed = self.ledger or self.orders
        filled = None if self.missing_ids and not self.ledger else sum(bool(o.filled) for o in observed.values())
        if filled is not None and filled > self.order_count:
            raise ValueError("more filled orders than reported orders")
        metrics = {
            "source": self.source,
            "order_count": self.order_count,
            "fill_count": self.fill_count,
            "filled_order_count": filled,
            "order_fill_rate": ratio(filled, self.order_count) if filled is not None else None,
            "submitted_qty": self.submitted_qty,
            "filled_qty": self.qty,
            "qty_fill_rate": ratio(self.qty, self.submitted_qty) if self.submitted_qty else None,
            "maker_fill_share": ratio(self.maker_fills, self.fill_count),
            "warnings": self.warnings,
        }
        for name, attr in [("submit_to_ack_ms", "accepted"), ("submit_to_first_fill_ms", "first_fill")]:
            delays = []
            for order in observed.values():
                end = getattr(order, attr)
                if order.submitted is not None and end is not None and end >= order.submitted:
                    delays.append(end - order.submitted)
            metrics[name] = quantiles(delays)
        return metrics


def read_audit(path, instrument):
    sample = Sample("audit", submitted_qty=Decimal(0))
    orphan_fills = 0
    with path.open(encoding="utf-8-sig") as stream:
        for line in stream:
            if not line.strip():
                continue
            event = json.loads(line)
            kind = event["event"]
            if event.get("instrument_id") != instrument or kind not in (
                "order_submitted", "order_accepted", "order_filled",
            ):
                continue
            cid, at = event["client_order_id"], int(event["ts_ms"])
            if not cid or at < 0:
                raise ValueError("missing client order id or invalid audit time")
            if kind == "order_submitted":
                if cid in sample.orders:
                    raise ValueError(f"ambiguous duplicate submission {cid}")
                sample.orders[cid] = Order(event["side"].lower(), submitted=at)
                sample.order_count += 1
                if sample.submitted_qty is not None:
                    if Decimal(event["qty"]) == 0:
                        sample.submitted_qty = None
                        sample.warnings.append("Unknown submission quantity. Quantity fill rate unavailable")
                    else:
                        sample.submitted_qty += positive(event["qty"])
                continue
            order = sample.orders.get(cid)
            if order is None:
                orphan_fills += kind == "order_filled"
                continue
            if kind == "order_accepted":
                if order.accepted is None:
                    order.accepted = at
            else:
                qty = positive(event["last_qty"])
                order.fill(at, qty, positive(event["last_px"]))
                sample.fill_count += 1
                sample.qty += qty
                sample.maker_fills += (event.get("liquidity") or "").lower() == "maker"
    if not sample.order_count:
        raise ValueError(f"no submitted orders for {instrument} in {path}")
    if orphan_fills:
        sample.warnings.append(f"Excluded {orphan_fills} fills without an observed submission")
    for name, attr in [("acknowledgements", "accepted"), ("first fills", "first_fill")]:
        missing = sum(
            getattr(o, attr) is None or getattr(o, attr) < o.submitted
            for o in sample.orders.values()
            if attr == "accepted" or o.filled
        )
        if missing:
            sample.warnings.append(f"Excluded {missing} missing or negative delays for {name}")
    return sample


def read_backtest(path, fills_path, instrument):
    # json.loads detects both UTF-8 and Windows PowerShell's UTF-16 redirection.
    payload = json.loads(path.read_bytes())
    if "ok" in payload or "command" in payload:
        if payload.get("ok") is not True:
            raise ValueError(f"unsuccessful backtest {path}: {payload.get('error')}")
        if (payload.get("schema_version") != 1 or payload.get("command") != "strat.bt.run"
                or payload.get("environment") != "backtest" or not isinstance(payload.get("data"), dict)):
            raise ValueError(f"invalid backtest envelope {path}")
        payload = payload["data"]

    # Native analytics exports keep status and instrument identity in provenance.
    if "analytics_version" in payload:
        if payload["analytics_version"] != 1:
            raise ValueError(f"unsupported analytics version in {path}")
        manifest = payload["provenance"]
        status = manifest.get("status")
    else:
        manifest = payload.get("manifest", {})
        status = payload.get("status")
    if status != "completed":
        raise ValueError(f"incomplete backtest {path}")
    bindings = manifest.get("bindings", [])
    if any(b["instrument"] != instrument or
           any(i != instrument for i in (b.get("roles") or {}).values()) for b in bindings):
        raise ValueError("backtest must have a single matching instrument")
    s = payload["summary"]
    sample = Sample("bt", s["order_count"], s["fill_count"], maker_fills=s["maker_fills"])
    if not (0 <= sample.maker_fills <= sample.fill_count and sample.order_count >= 0):
        raise ValueError("invalid backtest counts")
    sample.warnings.append("Original order sizes unavailable in BT. Quantity fill rate unavailable")
    ledger_qty, ledger_fills = Decimal(0), 0
    for event in payload.get("ledger") or []:
        kind = event.get("event")
        if kind not in ("Submitted", "Accepted", "Filled"):
            continue
        if event["instrument"] != instrument:
            raise ValueError("ledger and audit instruments differ")
        key = (event["strategy"], event["order"])
        order = sample.ledger.setdefault(key, Order(""))
        at = int(event["time_ns"]) // 1_000_000
        if kind == "Submitted":
            if order.submitted is not None:
                raise ValueError("ambiguous duplicate ledger submission")
            order.submitted = at
        elif kind == "Accepted":
            order.accepted = at if order.accepted is None else min(order.accepted, at)
        else:
            _, qty, price, *_ = event["fill"]
            order.fill(at, positive(qty), positive(price))
            ledger_fills += 1
            ledger_qty += positive(qty)
    if sample.ledger:
        if ledger_fills != sample.fill_count:
            raise ValueError("ledger fill count does not match bt summary")
        sample.warnings.append("BT delays use simulated event time. Audit delays use local observation time")
    else:
        sample.warnings.append("No order ledger. BT submission delays unavailable")
    if not bindings:
        sample.warnings.append("No manifest. Verify that the summary covers only this instrument")
    if not fills_path:
        sample.missing_ids = True
        if sample.ledger:
            sample.qty = ledger_qty
        else:
            sample.qty = None
            sample.warnings.append("No ledger or --export-trades CSV. Filled quantity and order fill rate unavailable")
        return sample

    seen = set()
    with fills_path.open(encoding="utf-8-sig", newline="") as stream:
        rows = csv.DictReader(stream)
        required = {"instrument", "trade_id", "client_order_id", "ts_event_ms", "side", "qty", "price"}
        if not required.issubset(rows.fieldnames or []):
            raise ValueError("expected bt run --export-trades CSV")
        for row in rows:
            if row["instrument"] != instrument:
                raise ValueError("CSV and audit instruments differ")
            if row["trade_id"] in seen:
                raise ValueError("duplicate trade_id in CSV")
            seen.add(row["trade_id"])
            qty, price = positive(row["qty"]), positive(row["price"])
            sample.qty += qty
            cid = row["client_order_id"]
            if not cid:
                sample.missing_ids = True
                continue
            side = row["side"].lower()
            order = sample.orders.setdefault(cid, Order(side))
            if order.side != side:
                raise ValueError("conflicting order sides")
            order.fill(int(row["ts_event_ms"]), qty, price)
    if sample.ledger and ledger_qty != sample.qty:
        raise ValueError("CSV quantity does not match bt ledger")
    if len(seen) != sample.fill_count:
        raise ValueError("CSV fill count does not match bt summary")
    if sample.missing_ids and not sample.ledger:
        sample.warnings.append("Missing CSV client_order_id. Order fill rate unavailable")
    return sample


def paired_fills(reference, simulated):
    # A BT CSV contains only filled orders. An absent ID is never proof of a miss.
    pairs = []
    if not simulated.missing_ids:
        for cid in reference.orders.keys() & simulated.orders.keys():
            a, b = reference.orders[cid], simulated.orders[cid]
            if a.side == b.side and a.side in ("buy", "sell") and a.filled and b.filled:
                pairs.append((a, b))
    if not pairs:
        return {"n": 0, "reason": "No comparable filled client order IDs. Paired errors unavailable"}
    qty_error = sum(abs(b.filled - a.filled) for a, b in pairs)
    price_error = sum(abs((b.notional / b.filled) / (a.notional / a.filled) - 1) for a, b in pairs)
    return {
        "n": len(pairs),
        "mean_abs_qty_error": qty_error / len(pairs),
        "mean_abs_vwap_error_bps": price_error * 10_000 / len(pairs),
    }


def compare(audit, instrument, simulations, pair_ids=False):
    reference = read_audit(Path(audit), instrument)
    baseline = reference.metrics()
    results = {}
    for args in simulations:
        if len(args) not in (2, 3):
            raise ValueError("expected --sim NAME AUDIT.jsonl or --sim NAME REPORT.json [FILLS.csv]")
        label, path = args[0], Path(args[1])
        if label in results:
            raise ValueError(f"duplicate simulation name {label}")
        if path.suffix.lower() == ".jsonl":
            if len(args) != 2:
                raise ValueError("Paper audit does not take a CSV")
            sample = read_audit(path, instrument)
        else:
            sample = read_backtest(path, Path(args[2]) if len(args) == 3 else None, instrument)
        metrics = sample.metrics()
        delta = {}
        for name in ("order_count", "fill_count", "order_fill_rate", "filled_qty", "qty_fill_rate", "maker_fill_share"):
            actual, predicted = baseline[name], metrics[name]
            delta[name] = predicted - actual if actual is not None and predicted is not None else None
        for name in ("submit_to_ack_ms", "submit_to_first_fill_ms"):
            for percentile in ("p50", "p95"):
                actual, predicted = baseline[name][percentile], metrics[name][percentile]
                delta[f"{name}_{percentile}"] = (
                    predicted - actual if actual is not None and predicted is not None else None
                )
        metrics["simulation_minus_audit"] = delta
        metrics["paired_fills"] = paired_fills(reference, sample) if pair_ids else {
            "reason": "No cross-run pairing requested. Use --pair-by-client-id only for shared IDs"
        }
        results[label] = metrics
    return {"instrument": instrument, "reference": baseline, "simulations": results}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit", required=True)
    parser.add_argument("--instrument", required=True, help="canonical instrument ID")
    parser.add_argument("--sim", nargs="+", action="append", required=True,
                        help="NAME PAPER.jsonl or NAME REPORT.json [FILLS.csv], repeatable")
    parser.add_argument("--pair-by-client-id", action="store_true")
    args = parser.parse_args()
    try:
        report = compare(args.audit, args.instrument, args.sim, args.pair_by_client_id)
    except (KeyError, OSError, ValueError, ArithmeticError) as error:
        parser.error(str(error))
    print(json.dumps(report, indent=2, default=lambda d: format(d, "f")))


if __name__ == "__main__":
    main()
