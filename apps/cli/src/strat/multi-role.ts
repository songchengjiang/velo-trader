import { defineStrategy } from "@velo/strategy-sdk";
import { momentum } from "./signals/momentum";

let previous: number | undefined;

export default defineStrategy({
  roles: [
    { name: "leader", permission: "observe", inputs: ["quote"] },
    { name: "maker", permission: "trade", inputs: ["quote"] },
  ],
  on_quote(ctx, tick) {
    if (tick.instrument_id !== ctx.roles.leader) return;
    const mid = (tick.bid_price + tick.ask_price) / 2;
    const change = momentum(previous, mid);
    previous = mid;
    if (change !== undefined && Math.abs(change) >= 0.001) {
      ctx.log(`Leader moved ${(change * 100).toFixed(2)}% — check ${ctx.roles.maker}`);
    }
  },
});
