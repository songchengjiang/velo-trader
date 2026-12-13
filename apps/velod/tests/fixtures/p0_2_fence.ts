import { VeloStrategy, registerCommand } from "@velo/strategy-sdk";

registerCommand({
  name: "fence_probe",
  description: "Exercise order admission on the fenced run",
  execute(ctx) {
    try {
      void ctx.trade.limit({ side: "BUY", amount: "0.002", price: "48700" });
      return { accepted: true };
    } catch (error) {
      return { accepted: false, reason: String(error) };
    }
  },
});

export default VeloStrategy({
  on_start(ctx) {
    void ctx.trade.chase({ side: "BUY", amount: "0.02000", target: "49000", duration_ms: 60000 });
  },
  on_order_event(ctx, event) {
    if (event.type === "OrderFilled") ctx.log("late-execution");
  },
  on_position_event(ctx) {
    ctx.log("late-execution");
  },
  on_smart_order_event(ctx, event) {
    if (Number(event.parent.filled_qty) > 0) ctx.log("late-execution");
  },
});
