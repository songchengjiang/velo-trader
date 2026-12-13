import { Indicators, VeloStrategy } from "@velo/strategy-sdk";

let submitted = false;
let last = 0n;
let barsAfterGap = 0;

export default VeloStrategy({
  indicators: { ema: Indicators.ema({ input: "bar", period: 3 }) },
  on_bar(ctx, bar) {
    const ts = BigInt(bar.ts_event);
    const value = ctx.indicators.ema.read();
    if (last && ts - last !== 60000000000n) barsAfterGap = 1;
    else if (barsAfterGap) barsAfterGap++;
    last = ts;
    if (barsAfterGap > 0 && barsAfterGap <= 3) {
      ctx.log(`post-drop-ema:${barsAfterGap}:${value == null ? "warming" : "ready"}`);
    }
    if (!submitted && value != null) {
      submitted = true;
      void ctx.trade.limit({ side: "BUY", amount: "0.01000", price: "49000" });
    }
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") ctx.log(`execution-fill:${Number(event.last_qty)}`);
  },
});
