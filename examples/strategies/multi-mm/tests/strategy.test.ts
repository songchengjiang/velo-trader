// SPDX-License-Identifier: MIT OR Apache-2.0
import { assert, createTestHarness, test } from "@velo/strategy-sdk/testing";
import strategy from "../src/index";

test("multi-mm handles a local session", () => {
  const btc = "BTC-USD-PERP.HYPERLIQUID";
  const h = createTestHarness(strategy, {
    roles: { leader: btc, maker: "ETH-USD-PERP.HYPERLIQUID" },
    fixtures: {
      instrument: { instrument: btc, symbol: "BTC", price_increment: "0.1", size_increment: "0.001" },
      status: { account_configured: false },
    },
  });
  h.start();
  h.emitQuote({ instrument: "leader", bid_price: 99, ask_price: 100 });
  assert.equal(h.trades.length, 0);
  h.stop();
});
