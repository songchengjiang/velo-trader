// SPDX-License-Identifier: LGPL-3.0-or-later
let entered = false, updates = 0, first, last;
export default {
  on_quote(ctx) {
    if (!entered) {
      entered = true;
      ctx.trade.market({ side:"BUY", amount:"0.01" });
    }
  },
  on_mark_funding(ctx, e) {
    updates++;
    last = [e.ts_event, e.mark_price, e.funding_rate];
    first ??= last;
  },
  on_stop(ctx) { ctx.log(JSON.stringify({ updates, first, last })); },
};
