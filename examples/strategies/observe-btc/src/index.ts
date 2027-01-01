// SPDX-License-Identifier: MIT OR Apache-2.0
import { VeloStrategy, type Bar, type QuoteTick, type TradeTick } from "@velo/strategy-sdk";

let quotes = 0;

export default VeloStrategy<{ readonly log_every: number }>({
  params: {
    log_every: { type: "integer", default: 1, min: 1, max: 1000 },
  },
  on_start(ctx) {
    quotes = 0;
    ctx.log("observe_btc started");
  },

  on_quote(ctx, quote: QuoteTick) {
    if (quotes++ % ctx.params.log_every !== 0) return;
    ctx.log(`${quote.instrument_id} bid=${quote.bid_price} ask=${quote.ask_price} ts=${quote.ts_event}`);
  },

  on_trade(ctx, trade: TradeTick) {
    ctx.log(`${trade.instrument_id} price=${trade.price} size=${trade.size} ts=${trade.ts_event}`);
  },

  on_bar(ctx, bar: Bar) {
    ctx.log(`${bar.instrument_id} ${bar.timeframe} open=${bar.open} high=${bar.high} low=${bar.low} close=${bar.close} volume=${bar.volume} ts=${bar.ts_event}`);
  },

  on_stop(ctx) {
    ctx.log("observe_btc stopped");
  },
});
