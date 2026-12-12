import assert from "node:assert/strict";

const number = (value) => Number.parseFloat(String(value));
const terminal = /^(terminated|finished|error|cancell?ed)$/i;
const canceled = /cancell?ed$/i;

export async function verifyPositionOrderEvidence({
  id, side, phase, status, journalCloid = null, byId, monitor, remember, notes,
}) {
  let lastStatus = null;
  const found = await monitor(async () => {
    for (const lookup of journalCloid ? [journalCloid, id] : [id]) {
      const row = await byId(lookup);
      if (!row?.order?.oid) continue;
      if (/^0x/i.test(lookup)) {
        assert.equal(String(row.order.cloid ?? lookup).toLowerCase(), lookup.toLowerCase());
      } else {
        assert.equal(String(row.order.oid), lookup);
      }
      lastStatus = row.status;
      if (status.test(lastStatus)) return row;
    }
    return null;
  }, 16);
  assert(found, `Missing venue evidence for ${phase}, last observed status ${lastStatus}`);
  const oid = remember(found.order.oid, side);
  const cloid = remember(found.order.cloid ?? journalCloid, side);
  assert(cloid || phase === "trailing_canceled", "Missing protective or ordinary order CLOID");
  assert.equal(found.order.side, side === "buy" ? "B" : "A");
  assert.equal(found.order.reduceOnly === true, side === "sell");
  notes.orders.push({ phase, oid, cloid, venueStatus: found.status, quantity: found.order.origSz,
    reduceOnly: side === "sell", side: found.order.side });
  return { oid, cloid, found };
}

export async function acceptPosition({
  session, quote, sizeFor, expressions, remember, monitor, byId, notes, emit,
  snapshot, flat, caseStarted, decimals, step, recordedIntents, setTwapId, deferTwapRecovery, deferCleanup,
}) {
  assert(flat(await snapshot()), "BTC must be flat before the position case");
  notes.orders = [];
  const settings = () => session.query("query leverage", "margin_settings");
  const same = (a, b) => a.leverage === b.leverage && a.mode === b.mode;
  const original = await settings();
  assert(Number.isInteger(original.leverage) && original.leverage > 0);
  assert(["isolated", "cross"].includes(original.mode));
  let expected = original;
  deferCleanup(async () => {
    const current = await settings();
    if (!same(current, original)) {
      assert(same(current, expected), "BTC settings changed outside this scenario");
      await session.query(`leverage ${original.leverage} ${original.mode}`, "margin_settings_change");
      assert(await monitor(async () => same(await settings(), original), 8), "Original margin settings were not restored");
    }
    notes.restoredSettings = original;
  });

  const changeSettings = async (expression, requested) => {
    assert(flat(await snapshot()), "BTC must be flat before updating its settings");
    assert(same(await settings(), expected), "BTC settings changed outside this scenario");
    expected = requested;
    const change = await session.query(expression, "margin_settings_change");
    assert.deepEqual(change.requested, expected);
    assert(await monitor(async () => same(await settings(), expected), 8), "BTC settings did not update");
  };
  await changeSettings("margin isolated", { leverage: original.leverage, mode: "isolated" });
  await changeSettings("leverage 2", { leverage: 2, mode: "isolated" });
  emit("position_margin_settings", { original, temporary: expected });

  const findOrder = (id, side, phase, status, journalCloid = null) =>
    verifyPositionOrderEvidence({ id, side, phase, status, journalCloid, byId, monitor, remember, notes });
  const place = async (command, side, phase) => {
    expressions.push(command);
    const row = await session.query(command, "order");
    const oid = remember(row.venue_order_id, side);
    assert(oid && row.client_order_id && row.reduce_only === (side === "sell"));
    const journal = await recordedIntents([row.client_order_id]);
    assert(journal.length <= 1, "Order acknowledgement matched duplicate v3 intent entries");
    const cloid = journal[0]?.cloid ? remember(journal[0].cloid, side) : null;
    await findOrder(oid, side, phase, /^filled$/i, cloid);
    return oid;
  };
  const { ask } = await quote();
  sizeFor(13, ask * 1.003, 16);
  const entry = await place("buy 13$ slippage 30bps", "buy", "market_entry");
  const fills = () => session.marketQuery("fills", "fills", { from: caseStarted });
  const ownedPosition = async () => {
    const rows = await session.marketQuery("positions", "position_details");
    assert(rows.length <= 1, "Unexpected BTC position shape");
    if (!rows.length) return null;
    const [position] = rows;
    assert.equal(position.position.position_side.toLowerCase(), "long");
    assert.equal(position.mode, "isolated");
    const quantity = number(position.position.quantity);
    const recent = await fills();
    assert(recent.length < 50 && recent.every((fill) =>
      String(fill.venue_order_id) === entry && /^buy$/i.test(fill.order_side) && number(fill.last_qty) > 0),
    "Recent BTC fills do not belong entirely to the test entry");
    const bought = recent.reduce((total, fill) => total + number(fill.last_qty), 0);
    return quantity > 0 && Math.abs(quantity - bought) < step / 10
      && quantity * ask * 1.003 <= 16 ? { quantity, used: number(position.margin_used) } : null;
  };
  const position = await monitor(ownedPosition, 10);
  assert(position, "The filled position could not be attributed to the test entry");
  const quantity = position.quantity.toFixed(decimals);
  emit("position_market_entry", { oid: entry, quantity });

  assert(Number.isFinite(position.used), "Missing isolated margin");
  assert((await snapshot()).active.length === 0, "Unexpected BTC order before adjusting margin");
  const added = await session.query("margin add 1$", "margin_adjustment");
  assert.equal(number(added.change), 1);
  assert(await monitor(async () => (await ownedPosition())?.used > position.used + 0.9, 8),
    "The additional isolated margin was not observed");
  // Leave room above initial margin for mark-price movement during the test.
  const removed = await session.query("margin remove 0.5$", "margin_adjustment");
  assert.equal(number(removed.change), -0.5);
  assert(await monitor(async () => Math.abs((await ownedPosition())?.used - position.used - 0.5) < 0.15, 8),
    "The isolated margin reduction was not observed");
  emit("position_margin_adjustment", { added: 1, removed: 0.5 });

  const protect = async (command) => {
    assert(await ownedPosition(), "Cannot attribute the position before placing protection");
    expressions.push(command);
    const rows = await session.query(command, "protection");
    const legs = rows.map((row) => ({ ...row, oid: remember(row.order?.venue_order_id, "sell"),
      cloid: remember(row.cloid, "sell") }));
    assert.deepEqual(legs.map((row) => row.kind).sort(), ["stop_loss", "take_profit"]);
    for (const leg of legs) {
      assert(!leg.error && leg.cloid && leg.oid,
        `Protection ${leg.kind} failed: ${leg.error?.code ?? ""} ${leg.error?.message ?? ""}`);
      assert(leg.order.reduce_only, "Protection is not reduce-only");
      assert(await monitor(async () => /^open$/i.test((await byId(leg.cloid))?.status ?? ""), 8),
        `Protection ${leg.kind} is not open`);
    }
    return legs;
  };
  const clearProtection = async (legs, phase) => {
    for (const leg of legs) {
      if (!canceled.test((await byId(leg.cloid))?.status ?? "")) {
        await session.query(`cancel ${leg.oid}`, "cancel");
      }
      await findOrder(leg.cloid, "sell", phase, canceled);
    }
    assert.equal((await snapshot()).active.length, 0, "A protection order still rests");
  };
  const full = await protect("protect sl 10% tp 10%");
  const updated = await protect("protect sl 12% tp 12%");
  for (const leg of full) {
    await findOrder(leg.cloid, "sell", "replaced_protection", canceled);
  }
  emit("position_protect_replaced", { old: full.map((leg) => leg.oid), updated: updated.map((leg) => leg.oid) });
  const sized = await protect("protect 90% sl 10% tp 10%");
  const open = (await snapshot()).active.map((row) => String(row.venue_order_id)).sort();
  assert.deepEqual(open, [...updated, ...sized].map((leg) => leg.oid).sort());
  assert(sized.every((leg) => number(leg.order.quantity) < position.quantity),
    "A sized protection order covers the entire position");
  emit("position_protect_sized", { orderIds: sized.map((leg) => leg.oid) });
  await clearProtection([...sized, ...updated], "protection_canceled");

  assert(await ownedPosition(), "Cannot attribute the position before trailing stop");
  const { ask: latestAsk } = await quote();
  const activation = Math.ceil(latestAsk * 1.04);
  try {
    const trail = await session.query(`trailing sell ${quantity} by 1% activate ${activation} reduce`,
      "trailing_stop_placed");
    const id = remember(trail.order_id, "sell");
    assert(id && trail.reduce_only);
    await session.query(`cancel ${id}`, "cancel");
    await findOrder(id, "sell", "trailing_canceled", canceled);
    notes.trailing = { orderId: id, canceled: true };
  } catch (error) {
    notes.trailing = { status: "failed", code: error.code ?? null };
    throw error;
  }
  emit("position_trailing", notes.trailing);

  assert(await ownedPosition(), "Cannot attribute the position before TWAP");
  const twapBaseline = await session.query("query twap", "twap_history");
  const attempt = { quantity, earliest: Date.now() - 1000, baseline: new Set(twapBaseline.map((row) => String(row.twap_id))),
    side: "sell", reduceOnly: true, minutes: 5 };
  deferTwapRecovery(attempt);
  try {
    const twap = await session.query(`twap sell ${quantity} over 5 reduce`, "twap_placed");
    const id = String(twap.twap_id);
    setTwapId(id);
    assert(twap.reduce_only && /^\d+$/.test(id));
    await session.query(`cancel twap ${id}`, "twap_cancel");
    const final = await monitor(async () => (await session.query("query twap", "twap_history"))
      .find((row) => String(row.twap_id) === id && terminal.test(row.status)), 14);
    assert(final, "TWAP cancellation was not observed");
    notes.twap = { twapId: id, venueStatus: final.status, quantity, executed: final.executed_size };
    if (number(final.executed_size) > 0) return; // The runner reconciles exact slice fills before closing any remainder.
  } catch (error) {
    if (error.code !== "twap_order_rejected") throw error;
    deferTwapRecovery(null);
    assert(/min(?:imum)?|size.*small|notional/i.test(error.message), error.message);
    notes.twapMinimum = { code: error.code, message: error.message };
  }
  emit("position_twap", notes.twap ?? notes.twapMinimum);

  assert(await ownedPosition(), "Cannot attribute the position before closing");
  const close = await place("close 100%", "sell", "percentage_close");
  assert(await monitor(async () => flat(await snapshot()), 10), "BTC did not return to flat");
  const recent = await fills();
  assert(recent.length < 50 && recent.every((fill) => [entry, close].includes(String(fill.venue_order_id))));
  const sold = recent.filter((fill) => String(fill.venue_order_id) === close)
    .reduce((total, fill) => total + number(fill.last_qty), 0);
  assert(Math.abs(sold - position.quantity) < step / 10, "Close fills do not match the attributed position");
  notes.roundTrip = recent.map((fill) => ({
    orderId: String(fill.venue_order_id), quantity: fill.last_qty, price: fill.last_px,
    commission: fill.commission,
  }));
  emit("position_round_trip", { entry, close, fills: notes.roundTrip });
}
