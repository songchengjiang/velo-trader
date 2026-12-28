import { defineStrategy } from "@velo/strategy-sdk";
import { momentum } from "./signals/momentum";

let previous: number | undefined;

export default defineStrategy({
  on_quote(ctx, tick) {
    const mid = (tick.bid_price + tick.ask_price) / 2;
    const change = momentum(previous, mid);
    previous = mid;
    if (change !== undefined && Math.abs(change) >= 0.001) {
      ctx.log(`${tick.instrument_id} moved ${(change * 100).toFixed(2)}%`);
    }
  },
});
