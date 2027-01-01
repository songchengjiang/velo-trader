// SPDX-License-Identifier: MIT OR Apache-2.0
import { assert, createTestHarness, test } from "@velo/strategy-sdk/testing";
import strategy from "../src/index";

test("observe-btc handles a local session", () => {
  const btc = "BTC-USD-PERP.HYPERLIQUID";
  const h = createTestHarness(strategy, {
    instrument: btc,
    fixtures: {
      instrument: { instrument: btc, symbol: "BTC", price_increment: "0.1", size_increment: "0.001" },
      status: { account_configured: false },
    },
  });
  h.start();
  h.emitQuote({ bid_price: 99, ask_price: 100, ts_ms: 42 });
  assert.ok(h.logs.some(line => line.includes("bid=99")));
  h.emitBar({ open: 99, high: 100, low: 98, close: 99, volume: 1, ts_ms: 60000 });
  assert.ok(h.logs.some(line => line.startsWith(btc + " 1m open=99")));
  h.stop();
});

test("query snapshots and callbacks share milliseconds", () => {
  const instrument = "BTC-USD-PERP.HYPERLIQUID";
  const h = createTestHarness({
    on_quote(ctx, tick) {
      const snapshot = ctx.query.quote();
      assert.equal(snapshot.ts_event_ms, tick.ts_event);
      assert.equal(snapshot.bid_price, "99.5");
      assert.equal(snapshot.ask_size, "2");
      assert.ok(!("ts_init" in snapshot) && !("ts_event" in snapshot));
    },
    on_order_event(ctx, event) {
      assert.equal(event.instrument_id, instrument);
      assert.equal(event.ts_event, 42);
      assert.ok(!("ts_init" in event) && !("trader_id" in event));
    },
    on_position_event(ctx, event) {
      assert.ok(event.type === "PositionClosed" && event.duration_ms === 10);
    },
  }, { instrument });
  h.start();
  h.emitQuote({ bid_price: 99.5, ask_price: 100, ask_size: 2, ts_ms: 42 });
  h.emitOrderEvent({ type: "OrderFilled", ts_event: 42, commission: "0.25", currency: "USDC" });
  h.emitPositionEvent({ type: "PositionClosed", ts_event: 52, ts_opened: 42, ts_closed: 52, duration_ms: 10 });
  h.stop();
});
