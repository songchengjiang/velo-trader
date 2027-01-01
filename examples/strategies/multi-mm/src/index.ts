// SPDX-License-Identifier: MIT OR Apache-2.0
import { defineStrategy, type OrderEvent } from "@velo/strategy-sdk";

/**
 * Multi-instrument HFT market-making example (Form B):
 * - Observes `leader` (e.g. BTC) L2/quote imbalance
 * - Quotes two-sided post-only (ALO) orders on `maker` (e.g. ETH)
 * - Uses deterministic `on_timer`, zero-latency `ctx.book()`, `batchModify`, and Fire-and-Forget.
 *
 * In a Paper session opened with velo start --environment paper:
 *   strat start examples/strategies/multi-mm --bind leader=BTC,maker=ETH -p half_spread_bps=5 -p size=0.01
 */
type Params = {
  readonly half_spread_bps: number;
  readonly size: string;
  readonly skew_bps: number;
  readonly ttl_ms: number;
};

let bidOrderId: string | undefined;
let askOrderId: string | undefined;
let bidResting = false;
let askResting = false;
let leaderBias = 0;

export default defineStrategy<Params>({
  roles: [
    { name: "leader", permission: "observe", inputs: ["quote"] },
    { name: "maker", permission: "trade", inputs: ["quote"] },
  ],
  params: {
    half_spread_bps: { type: "number", default: 5, min: 1, max: 500, unit: "bps" },
    size: { type: "decimal", default: "0.01", min: "0.001" },
    skew_bps: { type: "number", default: 2, min: 0, max: 100, unit: "bps" },
    ttl_ms: { type: "integer", default: 3000, min: 500, max: 60000, unit: "ms" },
  },
  timer_ms: 500,

  on_start(ctx) {
    ctx.log(`multi_mm started: leader=${ctx.roles.leader}, maker=${ctx.roles.maker}`);
  },

  on_quote(ctx, tick) {
    if (tick.instrument_id === ctx.roles.leader) {
      const denom = tick.bid_size + tick.ask_size;
      leaderBias = denom > 0 ? (tick.bid_size - tick.ask_size) / denom : 0;
    }
  },

  on_timer(ctx, _nowMs) {
    const book = ctx.book("maker", 5);
    if (!book || book.bids.length === 0 || book.asks.length === 0) return;

    const mid = (book.bids[0][0] + book.asks[0][0]) * 0.5;
    const half = (ctx.params.half_spread_bps / 10_000) * mid;
    const skew = (ctx.params.skew_bps / 10_000) * mid * leaderBias;
    const bidPx = (mid - half + skew).toFixed(2);
    const askPx = (mid + half + skew).toFixed(2);

    if (bidOrderId && askOrderId && bidResting && askResting) {
      ctx.trade.batchModify({
        instrument: "maker",
        modifies: [
          { order_id: bidOrderId, price: bidPx, amount: ctx.params.size },
          { order_id: askOrderId, price: askPx, amount: ctx.params.size },
        ],
        ttl_ms: ctx.params.ttl_ms,
      });
      return;
    }

    if (!bidOrderId) {
      bidOrderId = ctx.trade.limit({
        instrument: "maker",
        side: "BUY",
        amount: ctx.params.size,
        price: bidPx,
        tif: "alo",
        ttl_ms: ctx.params.ttl_ms,
      });
      bidResting = false;
    }
    if (!askOrderId) {
      askOrderId = ctx.trade.limit({
        instrument: "maker",
        side: "SELL",
        amount: ctx.params.size,
        price: askPx,
        tif: "alo",
        ttl_ms: ctx.params.ttl_ms,
      });
      askResting = false;
    }
  },

  on_order_event(_ctx, event: OrderEvent) {
    const isBid = event.client_order_id === bidOrderId;
    const isAsk = event.client_order_id === askOrderId;
    if (!isBid && !isAsk) return;

    if (event.type === "OrderAccepted" || event.type === "OrderUpdated") {
      if (isBid) bidResting = true;
      if (isAsk) askResting = true;
    } else if (
      event.type === "OrderFilled" ||
      event.type === "OrderCanceled" ||
      event.type === "OrderExpired" ||
      event.type === "OrderRejected" ||
      event.type === "OrderDenied"
    ) {
      if (isBid) {
        bidOrderId = undefined;
        bidResting = false;
      }
      if (isAsk) {
        askOrderId = undefined;
        askResting = false;
      }
    }
  },

  on_stop(ctx) {
    ctx.trade.cancelAll({ all_owned: true });
    bidOrderId = undefined;
    askOrderId = undefined;
    bidResting = false;
    askResting = false;
  },
});
