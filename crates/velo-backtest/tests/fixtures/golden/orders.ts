// SPDX-License-Identifier: LGPL-3.0-or-later
let n = 0;
let parent, stop, take;
function label(id) {
  if (id === parent) return "parent";
  if (id === parent + "-sl") return "parent-sl";
  if (id === parent + "-tp") return "parent-tp";
  if (id === stop) return "stop";
  if (id === take) return "take";
  return "other";
}

function check(event) {
  if ("trader_id" in event || "ts_init" in event || "duration" in event ||
      !Number.isSafeInteger(event.ts_event)) throw Error("execution contract");
  for (const key of ["commission", "realized_pnl", "unrealized_pnl"]) {
    if (event[key] != null &&
        (typeof event[key] !== "string" || !/^-?\d+(\.\d+)?$/.test(event[key]) ||
         event.currency !== "USDC")) throw Error(key);
  }
}

export default {
  on_quote(ctx, q) {
    n++;
    if (n === 1) {
      const quote = ctx.query.quote();
      const balance = ctx.query.balance();
      if (quote.ts_event_ms !== q.ts_event || typeof quote.bid_price !== "string" ||
          "ts_init" in quote || "ts_event" in quote || "ts_init" in balance ||
          typeof balance.ts_event_ms !== "number" ||
          balance.balances[0].currency !== "USDC" ||
          !/^\d+(\.\d+)?$/.test(balance.balances[0].total)) throw Error("query DTO");
    }
    // ACTIONS
  },
  on_order_event(ctx, e) {
    check(e);
    const { type, ts_event, due_post_only, order_side, last_qty, last_px,
            commission, currency, liquidity_side } = e;
    const rejection = e.type === "OrderDenied" ? e.reason.split(":")[0] : undefined;
    ctx.log(JSON.stringify({ type, id:label(e.client_order_id), ts_event, due_post_only, rejection,
      order_side, last_qty, last_px, commission, currency, liquidity_side }));
  },
  on_position_event(ctx, e) {
    check(e);
    if (e.type !== "PositionOpened" && !Number.isSafeInteger(e.ts_opened)) throw Error("ts_opened");
    if (e.type === "PositionClosed" &&
        (!Number.isSafeInteger(e.ts_closed) || !Number.isSafeInteger(e.duration_ms))) throw Error("close time");
    const { type, ts_event, ts_opened, ts_closed, duration_ms, side, quantity,
            realized_pnl, unrealized_pnl, currency } = e;
    ctx.log(JSON.stringify({ type, ts_event, ts_opened, ts_closed, duration_ms, side,
      quantity, realized_pnl, unrealized_pnl, currency }));
  },
};
