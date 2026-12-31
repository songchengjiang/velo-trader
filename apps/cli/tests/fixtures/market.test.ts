import { test, assert, createTestHarness } from "@velo/strategy-sdk/testing";

const btc = "BTC-USD-PERP.HYPERLIQUID", eth = "ETH-USD-PERP.HYPERLIQUID";
const roles = { leader: btc, maker: eth };
const leader = { name: "leader", permission: "observe", inputs: ["quote"] } as const;
const maker = { name: "maker", permission: "trade", inputs: ["quote"] } as const;

for (const reverse of [false, true]) {
  test("per-market quotes, reverse=" + reverse, () => {
    const h = createTestHarness({
      roles: [leader, maker],
      on_timer(ctx) {
        const q = [ctx.query.quote("leader"), ctx.query.quote(eth)];
        assert.deepEqual(q.map(tick => [tick.instrument_id, tick.bid_price, tick.ts_event_ms]),
          [[btc, "50000", 7], [eth, "2000", 8]]);
      },
    }, { roles });
    h.start();
    const ticks = [
      { instrument: "leader", bid_price: 50000, ask_price: 50001, ts_ms: 7 },
      { instrument_id: eth, bid_price: 2000, ask_price: 2001, ts_ms: 8 },
    ];
    for (const tick of reverse ? ticks.reverse() : ticks) h.emitQuote(tick);
    h.emitTimer(10);
    h.stop();
  });

  test("only subscribed bars, reverse=" + reverse, () => {
    const bars = { ...leader, inputs: ["bar:1m", "bar:5m"] } as const;
    const closes: number[] = [];
    const h = createTestHarness({
      roles: reverse ? [maker, bars] : [bars, maker],
      on_bar(_ctx, b) {
        assert.equal(b.instrument_id, btc);
        assert.equal(b.timeframe, b.close === 12 ? "1m" : "5m");
        closes.push(b.close);
      },
    }, { roles });
    h.start();
    h.emitBar({ instrument: "maker", close: 1 });
    h.emitBar({ instrument: "leader", timeframe: "1h", close: 2 });
    h.emitBar({ instrument_id: btc, close: 12 });
    h.emitBar({ instrument: "leader", timeframe: "5m", close: 15 });
    h.stop();
    assert.deepEqual(closes, [12, 15]);
  });
}

test("both book APIs respect market and depth without truncating the cache", () => {
  const h = createTestHarness({
    roles: [leader, maker],
    on_timer(ctx) {
      for (const read of [ctx.book, ctx.query.book]) {
        const book = read("leader", 1)!;
        assert.deepEqual([book.bids, book.asks], [[[100, 1]], [[101, 1]]]);
        assert.equal(read(btc, 2)!.asks.length, 2);
        assert.equal(read("maker", 1)!.bids[0][0], 10);
      }
    },
  }, { roles });
  h.start();
  h.setBook({ instrument_id: btc, bids: [[100, 1], [99, 2]], asks: [[101, 1], [102, 2]] });
  h.setBook({ instrument: "maker", bids: [[10, 1]], asks: [[11, 1]] });
  h.emitTimer(2);
  h.stop();
});

test("funding payments stay separate from per-market rate events", () => {
  const payments = [{ instrument_id: btc, amount: 1 }, { instrument_id: eth, amount: 2 }];
  const seen: string[] = [];
  const h = createTestHarness({
    roles: [leader, maker],
    on_mark_funding(ctx, event) {
      seen.push(event.instrument_id);
      assert.deepEqual(ctx.query.funding({ instrument: "maker" }), [payments[1]]);
      assert.deepEqual(ctx.query.funding({ instrument: btc }), [payments[0]]);
    },
  }, { roles, fixtures: { funding: payments } });
  h.start();
  h.emitMarkFunding({ instrument: "maker", funding_rate: 0.01 });
  h.emitMarkFunding({ instrument_id: btc, funding_rate: 0.02 });
  h.stop();
  assert.deepEqual(seen, [eth, btc]);
});
