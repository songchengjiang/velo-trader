import assert from "node:assert/strict";

const orderCap = 16;
const marketCap = 32;
const targetNotional = 12;
const orderIdPattern = /^[1-9][0-9]*$/;
const cloidPattern = /^0x[0-9a-f]{32}$/i;
const canceled = (row) => /cancell?ed$/i.test(row?.status ?? "");
const numeric = (value) => Number.parseFloat(String(value ?? ""));

function atPrice(instrument, target) {
  // Integer prices remain legal above five digits. Fractional prices must fit both venue grids.
  const step = Math.max(numeric(instrument.price_increment),
    10 ** Math.min(0, Math.floor(Math.log10(target)) - 4));
  assert(Number.isFinite(step) && step > 0, "Missing venue price increment");
  const price = (Math.floor(target / step) * step).toFixed(Math.max(0, -Math.round(Math.log10(step))));
  assert(numeric(price) > 0 && numeric(price) <= target + step / 100, "Invalid rounded venue price");
  return price;
}

function notional(quantity, price) {
  const amount = numeric(quantity) * numeric(price);
  assert(amount > 10 && amount <= orderCap, `Order notional ${amount} outside the acceptance budget`);
  return amount;
}

// The caller owns account preflight, startup caps, journaling, and exact-ID failure cleanup.
export async function acceptAdvanced({
  session, instrument, quote, sizeFor, expressions, remember, monitor, byId, active, notes, emit,
}) {
  assert.equal(instrument.product, "perpetual", "Advanced acceptance requires a standard USDC perpetual");
  const stages = [];
  const terminalOrders = [];
  notes.advanced = stages;
  notes.orders = terminalOrders;
  const record = (phase, data) => {
    const row = { phase, ...data };
    stages.push(row);
    emit("advanced_step", row);
  };
  const submit = (expression, kind) => {
    expressions.push(expression);
    return session.query(expression, kind);
  };
  const requireOpenOrders = async (expected = []) => {
    const orders = await active();
    const ids = orders.map((order) => {
      assert.equal(order.instrument_id, instrument.instrument, "Open-order query was not instrument-scoped");
      const oid = String(order.venue_order_id ?? "");
      assert(orderIdPattern.test(oid), "Open order lacks a venue ID");
      return oid;
    });
    assert.deepEqual(ids.sort(), [...expected].sort(), "Selected market contains unexpected orders");
  };
  const owned = (id, role = "buy") => {
    const result = remember(id, role);
    assert(result, "Missing acceptance order identifier");
    return result;
  };
  const sizing = (price) => {
    const quantity = sizeFor(targetNotional, numeric(price), orderCap);
    return { quantity, amount: notional(quantity, price) };
  };
  const disclose = (row, label) => {
    assert(row?.order, `${label}: venue order status is unavailable`);
    assert.equal(row.order.coin, instrument.symbol, `${label}: order resolved to a different market`);
    const oid = owned(row.order.oid);
    const cloid = owned(row.order.cloid);
    assert(orderIdPattern.test(oid) && cloidPattern.test(cloid), `${label}: malformed order identifiers`);
    assert.equal(row.order.side, "B", `${label}: unexpected order side`);
    assert.equal(row.order.reduceOnly === true, false, `${label}: expected an opening buy`);
    const original = numeric(row.order.origSz);
    assert(Number.isFinite(original) && original > 0, `${label}: missing original size`);
    assert.equal(numeric(row.order.sz), original, `${label}: acceptance order filled unexpectedly`);
    return { oid, cloid, venueStatus: row.status, price: row.order.limitPx, quantity: row.order.origSz };
  };
  const requireIdentity = (row, id) => {
    if (row?.order) {
      assert.equal(String(cloidPattern.test(id) ? row.order.cloid : row.order.oid), id,
        "Venue lookup returned a different order");
    }
  };
  const checkWorking = async (id, label, { quantity, price, tif, trigger, orderType }) => {
    const row = await monitor(() => byId(id), 8);
    requireIdentity(row, id);
    const report = disclose(row, label);
    assert(["open", "waitingForTrigger"].includes(row.status), `${label}: order did not remain pending`);
    assert.equal(numeric(row.order.origSz), numeric(quantity), `${label}: unexpected quantity`);
    if (price !== undefined) assert.equal(numeric(row.order.limitPx), numeric(price), `${label}: unexpected price`);
    if (tif !== undefined && row.order.tif != null) assert.equal(String(row.order.tif).toLowerCase(), tif);
    if (trigger !== undefined) assert.equal(numeric(row.order.triggerPx), numeric(trigger), `${label}: unexpected trigger`);
    if (orderType !== undefined) assert.equal(row.order.orderType, orderType, `${label}: unexpected order type`);
    return report;
  };
  const confirmCanceled = async (order, label) => {
    const row = await monitor(async () => {
      const found = await byId(order.cloid);
      return canceled(found) || found?.status === "filled" ? found : null;
    }, 10);
    requireIdentity(row, order.cloid);
    const result = disclose(row, label);
    assert(canceled(row), `${label}: venue did not confirm cancellation`);
    assert.equal(result.oid, order.oid, `${label}: cancellation returned a different order`);
    terminalOrders.push({ phase: label, ...result, reduceOnly: false, side: "B" });
    return result.venueStatus;
  };
  const cancelOne = async (order, label) => {
    const receipt = await session.query(`cancel ${order.oid}`, "cancel");
    assert.equal(String(receipt.order_id), order.oid);
    return confirmCanceled(order, label);
  };
  const placeLimit = async (price, tif, alreadyWorking = 0) => {
    const { quantity, amount } = sizing(price);
    assert(alreadyWorking + amount <= marketCap, "Resting limits exceed the gross cap");
    const receipt = await submit(`limit buy ${quantity} at ${price} tif ${tif}`, "order");
    const oid = owned(receipt.venue_order_id);
    assert.equal(receipt.instrument_id, instrument.instrument);
    assert.equal(receipt.post_only === true, tif === "alo");
    const order = await checkWorking(oid, tif, { quantity, price, tif });
    return { ...order, amount };
  };

  await requireOpenOrders();
  const firstQuote = await quote();
  const first = await placeLimit(atPrice(instrument, firstQuote.bid * 0.96), "alo");
  record("alo", first);
  const amendQuote = await quote();
  const nextPrice = atPrice(instrument, Math.min(amendQuote.bid * 0.95, numeric(first.price) * 0.99));
  assert(numeric(nextPrice) !== numeric(first.price), "Amend price collapsed to the original price");
  const amendedAmount = notional(first.quantity, nextPrice);
  assert(first.amount + amendedAmount <= marketCap, "Amendment exceeds the temporary gross cap");
  const amendment = await submit(`amend ${first.oid} at ${nextPrice}`, "amend");
  const replacement = owned(amendment.cloid);
  assert(cloidPattern.test(replacement) && replacement !== first.cloid, "Amendment did not allocate a distinct CLOID");
  assert.equal(String(amendment.order_id), first.oid);
  assert.equal(numeric(amendment.limit_price), numeric(nextPrice));
  const amended = await checkWorking(replacement, "amend", { quantity: first.quantity, price: nextPrice, tif: "alo" });
  const originalStatus = await confirmCanceled(first, "original limit");
  record("amend", { original: { ...first, venueStatus: originalStatus }, replacement: amended });

  const secondQuote = await quote();
  const second = await placeLimit(atPrice(instrument, secondQuote.bid * 0.94), "gtc", amendedAmount);
  record("gtc", second);
  // The venue command acts on a fresh snapshot. Only run it on the exclusive acceptance market.
  const cancelTargets = [amended.oid, second.oid];
  await requireOpenOrders(cancelTargets);
  const batch = await session.query("cancel all", "cancel_batch");
  assert.deepEqual([batch.canceled, batch.rejected, batch.unknown, batch.not_sent], [2, 0, 0, 0]);
  assert.deepEqual(batch.items.map((item) => String(item.order_id)).sort(), [...cancelTargets].sort());
  for (const order of [amended, second]) order.venueStatus = await confirmCanceled(order, "batch cancel");
  record("batch_cancel", { orders: [amended, second] });

  for (const [kind, label] of [["stop", "Stop"], ["take", "Take Profit"]]) {
    for (const hasLimit of [false, true]) {
      await requireOpenOrders();
      const { bid, ask } = await quote();
      const trigger = atPrice(instrument, kind === "stop" ? ask * 1.06 : bid * 0.94);
      const price = hasLimit ? atPrice(instrument, numeric(trigger) * 1.002) : undefined;
      // Nautilus uses 50 bps for trigger-market buys. Add room for venue price rounding.
      const sizingPrice = price ?? numeric(trigger) * 1.006;
      const quantity = sizeFor(targetNotional, numeric(sizingPrice), orderCap);
      notional(quantity, sizingPrice);
      const phase = `${kind}_${hasLimit ? "limit" : "market"}`;
      const expression = `${kind} buy ${quantity} at ${trigger}${price === undefined ? "" : ` limit ${price}`}`;
      let id;
      try {
        const receipt = await submit(expression, "order");
        id = owned(receipt.venue_order_id);
        assert.equal(receipt.instrument_id, instrument.instrument);
      } catch (error) {
        if (error.code !== "order_outcome_unknown") throw error;
        const matches = new Set(error.message.match(/\b0x[0-9a-f]{32}\b/gi));
        assert.equal(matches.size, 1, `${phase}: ambiguous CLOID for an unconfirmed trigger`);
        id = owned([...matches][0]);
      }
      const order = await checkWorking(id, phase, { quantity, price, trigger, orderType: `${label} ${hasLimit ? "Limit" : "Market"}` });
      order.venueStatus = await cancelOne(order, phase);
      record(phase, { ...order, trigger });
    }
  }

  await requireOpenOrders();
  const scaleQuote = await quote();
  const from = atPrice(instrument, scaleQuote.bid * 0.95);
  const to = atPrice(instrument, scaleQuote.bid * 0.97);
  assert(numeric(from) < numeric(to), "Scale range collapsed to a single price");
  const { quantity: perLeg, amount: firstAmount } = sizing(from);
  assert(firstAmount + notional(perLeg, to) <= marketCap, "Scale exceeds the gross market cap");
  const sizeDecimals = String(instrument.size_increment).split(".")[1]?.length ?? 0;
  const total = (2 * numeric(perLeg)).toFixed(sizeDecimals);
  const scale = await submit(`scale buy ${total} into 2 from ${from} to ${to}`, "scale");
  for (const leg of scale.orders) {
    remember(leg.cloid, "buy");
    remember(leg.outcome?.data?.venue_order_id, "buy");
  }
  assert.equal(scale.instrument, instrument.instrument);
  assert.equal(scale.orders.length, 2);
  const scaleOrders = [];
  for (const [index, leg] of scale.orders.entries()) {
    assert.equal(leg.outcome.status, "accepted", "Scale leg lacked an accepted receipt");
    const price = [from, to][index];
    assert.equal(numeric(leg.price), numeric(price));
    assert.equal(numeric(leg.quantity), numeric(perLeg));
    scaleOrders.push(await checkWorking(owned(leg.cloid), "scale", { quantity: perLeg, price, tif: "gtc" }));
  }
  assert.notEqual(scaleOrders[0].oid, scaleOrders[1].oid, "Scale legs resolved to the same order");
  for (const leg of scaleOrders) leg.venueStatus = await cancelOne(leg, "scale");
  record("scale", { orders: scaleOrders });

  await requireOpenOrders();
  const protectedQuote = await quote();
  const price = atPrice(instrument, protectedQuote.bid * 0.96);
  const sl = atPrice(instrument, numeric(price) * 0.95);
  const tp = atPrice(instrument, protectedQuote.ask * 1.06);
  const { quantity } = sizing(price);
  const protectedEntry = await submit(`limit buy ${quantity} at ${price} tif gtc sl ${sl} tp ${tp}`, "protected_entry");
  remember(protectedEntry.entry?.venue_order_id, "buy");
  for (const leg of protectedEntry.legs) {
    remember(leg.cloid, "protection");
    remember(leg.order?.venue_order_id, "protection");
  }
  assert(!protectedEntry.entry_error, "Protected entry lacked a confirmed parent");
  const entry = await checkWorking(owned(protectedEntry.entry_cloid), "protected entry", { quantity, price, tif: "gtc" });
  assert.equal(protectedEntry.legs.length, 2);
  assert.deepEqual(protectedEntry.legs.map(({ kind }) => kind).sort(), ["stop_loss", "take_profit"]);
  const legs = protectedEntry.legs.map((leg) => {
    assert(cloidPattern.test(leg.cloid) && !leg.error, "A linked protection leg was unconfirmed");
    assert.equal(leg.state, "waiting_for_fill", "A passive entry's protection leg unexpectedly armed");
    assert.equal(numeric(leg.trigger_price), numeric(leg.kind === "stop_loss" ? sl : tp));
    return { kind: leg.kind, cloid: leg.cloid, state: leg.state, trigger: leg.trigger_price };
  });
  entry.venueStatus = await cancelOne(entry, "protected entry");
  for (const leg of legs) {
    const row = await byId(leg.cloid);
    requireIdentity(row, leg.cloid);
    if (row) {
      assert.equal(row.order.coin, instrument.symbol);
      leg.oid = owned(row.order.oid, "protection");
      assert(canceled(row), "A linked protection leg persisted after its entry was canceled");
      terminalOrders.push({ phase: leg.kind, oid: leg.oid, cloid: leg.cloid,
        venueStatus: row.status, quantity: row.order.origSz, reduceOnly: true, side: "A" });
    }
    leg.afterCancel = row?.status ?? "not_found";
  }
  await requireOpenOrders();
  record("linked_protection", { entry, legs });
}
