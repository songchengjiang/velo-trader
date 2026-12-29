import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_quote(ctx, q) {
    const book = ctx.book(undefined, 2);
    if (!book || book.bids[0]?.[0] !== q.bid_price || book.asks[0][0] !== q.ask_price) {
      throw Error("quote and L2 disagree");
    }
    ctx.log(JSON.stringify(["quote", q.ts_event, book.bids, book.asks]));
  },
  on_trade(ctx, t) {
    ctx.log(JSON.stringify(["trade", t.ts_event, t.price, t.size]));
  },
});
