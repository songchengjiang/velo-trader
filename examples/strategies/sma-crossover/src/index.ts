import {
  defineStrategy,
  Indicators,
  type OrderEvent,
  type OrderSide,
} from "@velo/strategy-sdk";
import CloseChange from "@velo/indicators/close-change";

const FAST_PERIOD = 3;
const SLOW_PERIOD = 5;
const BUY_AMOUNT = "0.001";

let previousSide: -1 | 1 | undefined;
let inflightOrderId: string | undefined;
let heldLots = 0;
let sizeStep = 0.001;
let sizeDecimals = 3;

export default defineStrategy({
  indicators: {
    fast: Indicators.sma({ input: "bar", period: FAST_PERIOD }),
    slow: Indicators.sma({ input: "bar", period: SLOW_PERIOD }),
    closeChange: CloseChange(),
  },

  on_start(ctx) {
    const inst = ctx.query.instrument() as {
      instrument: string;
      symbol: string;
      size_increment: string;
    };
    const positions = ctx.query.positions(inst.instrument) as Array<{
      quantity?: string;
    }>;
    if (Array.isArray(positions) && positions.some((p) => Number(p.quantity ?? 0) > 0)) {
      throw new Error("Start this example with a flat position in the selected instrument.");
    }
    sizeStep = Number(inst.size_increment);
    sizeDecimals = inst.size_increment.split(".")[1]?.length ?? 0;
    ctx.log(`${inst.symbol} SMA ${FAST_PERIOD}/${SLOW_PERIOD}, buy quantity ${BUY_AMOUNT}`);
  },

  on_order_event(ctx, event: OrderEvent) {
    if (event.client_order_id !== inflightOrderId) return;
    if (event.type === "OrderFilled") {
      const lots = Math.round(Number(event.last_qty) / sizeStep);
      heldLots = Math.max(0, heldLots + (event.order_side === "BUY" ? lots : -lots));
      inflightOrderId = undefined;
      ctx.log(
        `${event.order_side} filled=${event.last_qty} @ ${event.last_px} | held=${(heldLots * sizeStep).toFixed(sizeDecimals)}`,
      );
    } else if (
      event.type === "OrderCanceled" ||
      event.type === "OrderExpired" ||
      event.type === "OrderRejected" ||
      event.type === "OrderDenied"
    ) {
      inflightOrderId = undefined;
      const reason = "reason" in event && event.reason ? ` (${event.reason})` : "";
      ctx.log(`Order ${event.client_order_id} ended with ${event.type}${reason}`);
    }
  },

  on_bar(ctx, bar) {
    const fast = (ctx.indicators.fast.read() as { value?: number } | undefined)?.value;
    const slow = (ctx.indicators.slow.read() as { value?: number } | undefined)?.value;
    const change = (ctx.indicators.closeChange.read() as { value?: number } | undefined)?.value;
    const changeText = change === undefined ? "-" : `${change.toFixed(3)}%`;

    if (fast === undefined || slow === undefined) {
      ctx.log(`Warming up SMA: close=${bar.close}, close change=${changeText}`);
      return;
    }
    ctx.log(`SMA fast=${fast.toFixed(2)} slow=${slow.toFixed(2)}, close change=${changeText}`);

    if (fast === slow) return;
    const above: -1 | 1 = fast > slow ? 1 : -1;
    const prior = previousSide;
    previousSide = above;
    if (prior === undefined || prior === above || inflightOrderId !== undefined) return;

    const side: OrderSide | undefined =
      above === 1 && heldLots === 0 ? "BUY" : above === -1 && heldLots > 0 ? "SELL" : undefined;
    if (side === undefined) return;

    const amount = side === "BUY" ? BUY_AMOUNT : (heldLots * sizeStep).toFixed(sizeDecimals);
    inflightOrderId = ctx.trade.market({ side, amount, reduce_only: side === "SELL" });
    ctx.log(`SMA crossover ${side} ${amount} (cloid=${inflightOrderId})`);
  },
});
