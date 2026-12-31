import { VeloStrategy, type Bar, type QuoteTick, type TradeTick } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    ctx.log("observe_btc started");
  },

  on_quote(ctx, quote: QuoteTick) {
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
