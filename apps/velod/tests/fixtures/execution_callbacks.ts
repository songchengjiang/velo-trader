import { VeloStrategy, type OrderEvent, type PositionEvent } from "@velo/strategy-sdk";

let runId: string | undefined;
let positionId: string | undefined;
let entryId: string | undefined;
let exitId: string | undefined;
const eventIds = new Set<string>();

function check(condition: boolean, message: string): void {
  if (!condition) throw new Error(message);
}

function record(event: OrderEvent | PositionEvent): void {
  check(Object.isFrozen(event), "Execution event must be frozen");
  check(!eventIds.has(event.event_id), "Duplicate execution event");
  eventIds.add(event.event_id);
  check(event.instrument_id === "BTC-USD-PERP.HYPERLIQUID", "Wrong instrument");
  check(typeof event.ts_event === "string" && typeof event.ts_init === "string", "Unsafe timestamp");
  runId ??= event.strategy_id;
  check(event.strategy_id === runId, "Wrong strategy");
}

export default VeloStrategy({
  on_start(ctx) {
    void ctx.trade.stop({ side: "BUY", amount: "0.004", trigger: "45100", limit_price: "45200" });
  },
  on_trade() {
    throw new Error("Private execution delivered as a public trade");
  },
  on_order_event(ctx, event) {
    record(event);
    switch (event.type) {
      case "OrderAccepted":
        check(BigInt(event.venue_order_id) >= 9007199254740993n, "Unsafe venue ID");
        if (event.venue_order_id === "9007199254740993") entryId = event.client_order_id;
        else exitId = event.client_order_id;
        break;
      case "OrderFilled":
        check(event.order_type === (event.order_side === "BUY" ? "STOP_LIMIT" : "LIMIT"), "Wrong order type");
        check(event.commission === "0.01000000 USDC", "Wrong commission");
        check(event.last_px === "45000.0" && event.currency === "USDC", "Wrong fill price");
        check(event.liquidity_side === "MAKER" && !event.reconciliation, "Wrong fill origin");
        check(event.client_order_id === (event.order_side === "BUY" ? entryId : exitId), "Order ID changed");
        positionId ??= event.position_id ?? undefined;
        check(event.position_id === positionId, "Position ID changed");
        break;
      case "OrderTriggered":
        check(event.venue_order_id === "9007199254740993", "Wrong triggered order");
        check(event.client_order_id === entryId, "Wrong client order ID for trigger");
        break;
      case "OrderCanceled":
        check(event.venue_order_id === "9007199254740993", "Wrong canceled order");
        check(event.client_order_id === entryId, "Wrong client order ID for cancel");
        break;
      case "OrderRejected":
        check(event.reason.includes("fixture venue rejection"), "Wrong rejection");
        break;
      case "OrderDenied":
        throw new Error("Unexpected local denial in the venue execution fixture");
    }
    ctx.log(event.type === "OrderFilled" ? `${event.type} ${event.last_qty}` : event.type);
  },
  on_position_event(ctx, event) {
    record(event);
    switch (event.type) {
      case "PositionOpened":
        check(event.position_id === positionId && event.side === "LONG", "Wrong new position");
        check(event.signed_qty === "0.001", "Wrong opening quantity");
        break;
      case "PositionChanged":
        check(event.position_id === positionId && event.side === "LONG", "Wrong changed position");
        check(event.signed_qty === "0.003" && event.peak_quantity === "0.003", "Wrong net quantity");
        check(typeof event.ts_opened === "string", "Unsafe opening timestamp");
        const close = ctx.trade.limit({ side: "SELL", amount: "0.003", price: "45000", reduce_only: true });
        void ctx.trade.limit({ side: "BUY", amount: "0.001", price: "45000", after: close });
        break;
      case "PositionClosed":
        check(event.position_id === positionId && event.side === "FLAT", "Wrong closed position");
        check(event.quantity === "0.000" && event.closing_order_id === exitId, "Invalid closing fill");
        check(event.ts_closed === event.ts_event && typeof event.duration === "string", "Unsafe close time");
        check(ctx.query.instrument().instrument === event.instrument_id, "Query unavailable in private callback");
        break;
    }
    ctx.log(event.type);
  },
});
