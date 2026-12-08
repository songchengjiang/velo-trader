import {
  Indicators,
  type OrderSide,
  type OrderStatus,
  VeloStrategy,
} from "@velo/strategy-sdk";
import CloseChange from "@velo/indicators/close-change";

const FAST_PERIOD = 3;
const SLOW_PERIOD = 5;
const BUY_AMOUNT = "0.001";
const FINAL_ORDER_STATES = new Set<OrderStatus>([
  "FILLED",
  "CANCELED",
  "EXPIRED",
  "REJECTED",
  "DENIED",
]);

let previousSide: -1 | 1 | undefined;
let execution: "ready" | "pending" | "unknown" = "ready";
let heldLots = 0;
let sizeStep = 0;
let sizeDecimals = 0;

export default VeloStrategy({
  indicators: {
    fast: Indicators.sma({ input: "bar", period: FAST_PERIOD }),
    slow: Indicators.sma({ input: "bar", period: SLOW_PERIOD }),
    closeChange: CloseChange(),
  },

  on_start(ctx) {
    const instrument = ctx.query.instrument();
    if (
      ctx.query.status().account_configured &&
      ctx.query.positions(instrument.instrument).some(({ position }) =>
        Number(position.quantity) > 0
      )
    ) {
      throw new Error(
        "Start this example with a flat position in the selected instrument.",
      );
    }
    sizeStep = Number(instrument.size_increment);
    sizeDecimals = instrument.size_increment.split(".")[1]?.length ?? 0;
    ctx.log(
      `${instrument.symbol} SMA ${FAST_PERIOD}/${SLOW_PERIOD}, buy quantity ${BUY_AMOUNT}`,
    );
  },

  on_bar(ctx, bar) {
    const fast = ctx.indicators.fast.read()?.value;
    const slow = ctx.indicators.slow.read()?.value;
    const change = ctx.indicators.closeChange.read()?.value;
    const changeText = change === undefined ? "-" : `${change.toFixed(3)}%`;

    if (fast === undefined || slow === undefined) {
      ctx.log(`Warming up SMA: close=${bar.close}, close change=${changeText}`);
      return;
    }
    ctx.log(
      `SMA fast=${fast.toFixed(2)} slow=${
        slow.toFixed(2)
      }, close change=${changeText}`,
    );

    // An equal pair does not erase the last nonzero side of the crossover.
    if (fast === slow) return;
    const above = fast > slow ? 1 : -1;
    const prior = previousSide;
    previousSide = above;
    if (prior === undefined || prior === above || execution !== "ready") return;

    const side: OrderSide | undefined = above === 1 && heldLots === 0
      ? "BUY"
      : above === -1 && heldLots > 0
      ? "SELL"
      : undefined;
    if (side === undefined) return;

    // Count only fills from this instance. A sell can only reduce the venue position.
    const amount = side === "BUY"
      ? BUY_AMOUNT
      : (heldLots * sizeStep).toFixed(sizeDecimals);
    execution = "pending";
    ctx.log(`SMA crossover ${side} ${amount}`);
    void ctx.trade.market({ side, amount, reduce_only: side === "SELL" })
      .then((result) => {
        let filled = amount;
        if (!result.simulated) {
          const order = result.exchange?.kind === "order"
            ? result.exchange.data
            : undefined;
          if (!order || !FINAL_ORDER_STATES.has(order.order_status)) {
            execution = "unknown";
            ctx.log(
              "Market order outcome needs reconciliation before further signals.",
            );
            return;
          }
          filled = order.filled_qty;
        }
        const filledLots = Math.round(Number(filled) / sizeStep);
        heldLots = Math.max(
          0,
          heldLots + (side === "BUY" ? filledLots : -filledLots),
        );
        execution = "ready";
        const remaining = (heldLots * sizeStep).toFixed(sizeDecimals);
        ctx.log(
          `${side} filled=${filled} strategy_long=${remaining}${
            result.simulated ? " (paper)" : ""
          }`,
        );
      })
      .catch((error: unknown) => {
        const code =
          typeof error === "object" && error !== null && "code" in error
            ? error.code
            : undefined;
        execution = code === "order_outcome_unknown" || code === undefined
          ? "unknown"
          : "ready";
        ctx.log(error instanceof Error ? error.message : String(error));
      });
  },
});
