import { Indicators, VeloStrategy } from "@velo/strategy-sdk";

let submitted = false;
let last = 0n;
let barsAfterGap = 0;
let barsSeen = 0;
let quoteWarm = false;

export default VeloStrategy({
  indicators: {
    ema: Indicators.ema({ input: "bar", period: 3 }),
    quoteEma: Indicators.ema({ input: "quote", period: 3, priceType: "MID" }),
  },
  on_quote(ctx, quote) {
    const value = ctx.indicators.quoteEma.read();
    if (value != null && !quoteWarm) {
      quoteWarm = true;
      ctx.log(`unrelated-quote-before:${value.value}`);
    }
    if (barsAfterGap > 0 && Number(quote.bid_price) === 50009) {
      ctx.log(`unrelated-quote-after:${value == null ? "warming" : value.value}`);
    }
  },
  on_bar(ctx, bar) {
    barsSeen++;
    const ts = BigInt(bar.ts_event);
    const value = ctx.indicators.ema.read();
    if (last && ts - last !== 60000000000n) barsAfterGap = 1;
    else if (barsAfterGap) barsAfterGap++;
    last = ts;
    if (barsAfterGap > 0 && barsAfterGap <= 3) {
      ctx.log(`post-drop-ema:${barsAfterGap}:${value == null ? "warming" : "ready"}`);
      const quote = ctx.indicators.quoteEma.read();
      ctx.log(`unrelated-quote-during:${barsAfterGap}:${quote == null ? "warming" : quote.value}`);
    }
    if (!submitted && value != null) {
      submitted = true;
      void ctx.trade.limit({ side: "BUY", amount: "0.01000", price: "49000" });
    }
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") {
      ctx.log(`execution-fill:${Number(event.last_qty)}:oid=${event.venue_order_id}:bars=${barsSeen}`);
    }
  },
});
