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
  h.stop();
});
