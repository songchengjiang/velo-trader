import { VeloStrategy, type OrderEvent, type PositionEvent } from "@velo/strategy-sdk";

let specific: OrderEvent | PositionEvent | undefined;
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
  specific = event;
}

export default VeloStrategy({
  on_start(ctx) {
    void ctx.trade.stop({ side: "BUY", amount: "0.004", trigger: "45100", limit_price: "45200" });
  },
  on_trade() {
    throw new Error("Private execution delivered as a public trade");
  },
  on_order_accepted(_ctx, event) {
    check(BigInt(event.venue_order_id) >= 9007199254740993n, "Unsafe venue ID");
    if (event.venue_order_id === "9007199254740993") entryId = event.client_order_id;
    else exitId = event.client_order_id;
    record(event);
  },
  on_order_filled(_ctx, event) {
    check(event.order_type === (event.order_side === "BUY" ? "STOP_LIMIT" : "LIMIT"), "Wrong order type");
    check(event.commission === "0.01000000 USDC", "Wrong commission");
    check(event.last_px === "45000.0" && event.currency === "USDC", "Wrong fill price");
    check(event.liquidity_side === "MAKER" && !event.reconciliation, "Wrong fill origin");
    check(event.client_order_id === (event.order_side === "BUY" ? entryId : exitId), "Order ID changed");
    positionId ??= event.position_id ?? undefined;
    check(event.position_id === positionId, "Position ID changed");
    record(event);
  },
  on_order_triggered(_ctx, event) {
    check(event.venue_order_id === "9007199254740993", "Wrong triggered order");
    check(event.client_order_id === entryId, "Wrong client order ID for trigger");
    record(event);
  },
  on_order_canceled(_ctx, event) {
    check(event.venue_order_id === "9007199254740993", "Wrong canceled order");
    check(event.client_order_id === entryId, "Wrong client order ID for cancel");
    record(event);
  },
  on_order_rejected(_ctx, event) {
    check(event.reason.includes("fixture venue rejection"), "Wrong rejection");
    record(event);
  },
  on_order_event(ctx, event) {
    check(specific === event, "Generic order callback ran before the specific callback");
    ctx.log(event.type === "OrderFilled" ? `${event.type} ${event.last_qty}` : event.type);
  },
  on_position_opened(_ctx, event) {
    check(event.position_id === positionId && event.side === "LONG", "Wrong new position");
    check(event.signed_qty === "0.001", "Wrong opening quantity");
    record(event);
  },
  on_position_changed(ctx, event) {
    check(event.position_id === positionId && event.side === "LONG", "Wrong changed position");
    check(event.signed_qty === "0.003" && event.peak_quantity === "0.003", "Wrong net quantity");
    check(typeof event.ts_opened === "string", "Unsafe opening timestamp");
    record(event);
    void ctx.trade.limit({ side: "SELL", amount: "0.003", price: "45000", reduce_only: true });
    void ctx.trade.limit({ side: "BUY", amount: "0.001", price: "45000" });
  },
  on_position_closed(ctx, event) {
    check(event.position_id === positionId && event.side === "FLAT", "Wrong closed position");
    check(event.quantity === "0.000" && event.closing_order_id === exitId, "Invalid closing fill");
    check(event.ts_closed === event.ts_event && typeof event.duration === "string", "Unsafe close time");
    check(ctx.query.instrument().instrument === event.instrument_id, "Query unavailable in private callback");
    record(event);
  },
  on_position_event(ctx, event) {
    check(specific === event, "Generic position callback ran before the specific callback");
    ctx.log(event.type);
  },
});
