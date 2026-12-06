import { defineStrategy, type QuoteTick } from "@velo/strategy-sdk";

export default defineStrategy({
  on_start(ctx) {
    ctx.log("observe_btc started");
  },

  on_quote(ctx, quote: QuoteTick) {
    ctx.log(`${quote.instrument_id} bid=${quote.bid_price} ask=${quote.ask_price} ts=${quote.ts_event}`);
  },

  on_stop(ctx) {
    ctx.log("observe_btc stopped");
  },
});
