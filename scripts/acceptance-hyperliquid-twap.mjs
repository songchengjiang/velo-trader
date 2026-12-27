// Explicit --case twap only. Use the normal CLI for every mutation, including cleanup.
import assert from "node:assert/strict";
import { limited } from "./acceptance-hyperliquid-budget.mjs";
import { readMarket } from "./acceptance-hyperliquid-smoke.mjs";

const terminal = (row) => /^(terminated|finished|error|stopped|cancell?ed)$/i.test(row.status.status);
const rounded = (n) => Number(n.toFixed(9));
const positiveId = (v) => {
  assert(/^[1-9]\d*$/.test(String(v)), "Invalid venue ID");
  return String(v);
};

export function twapClosePrice(bid, priceStep) {
  // Perpetuals have at most six decimals. Discount in integer units so a
  // floating-point rounding error cannot move an exact bid down another tick.
  const scale = 1_000_000;
  const units = Math.round(bid * scale);
  const tick = Math.round(priceStep * scale);
  assert(Number.isSafeInteger(units * 996) && units > 0 && units / scale === bid &&
    Number.isSafeInteger(tick) && tick > 0 && tick / scale === priceStep && units % tick === 0,
    "Invalid bid grid");
  const discounted = Math.floor(units * 996 / 1000);
  // Five significant figures for fractional prices. Integers are unrestricted.
  const sigTick = 10 ** Math.min(6, Math.max(0, String(discounted).length - 5));
  // Use the least common multiple so non-decimal ticks also stay on both grids.
  let a = tick, b = sigTick;
  while (b) [a, b] = [b, a % b];
  const step = tick / a * sigTick;
  const price = Math.floor(discounted / step) * step / scale;
  assert(price > 0, "Invalid close price");
  return price;
}

function latest(rows, plans) {
  assert(Array.isArray(rows), "Malformed TWAP history");
  const map = new Map();
  for (const row of rows) {
    const id = positiveId(row.twapId);
    const prev = map.get(id);
    const ack = plans.get(id);
    if (ack) {
      const st = row.state;
      assert(Number.isSafeInteger(+row.time) && +row.time > 0 && st.coin === "BTC"
        && st.side === (ack.side === "buy" ? "B" : "A") && st.reduceOnly === ack.reduce_only
        && st.randomize === ack.randomize && +st.sz === +ack.size && +st.minutes === ack.minutes
        && /^\d+(?:\.\d+)?$/.test(String(st.executedSz))
        && +st.executedSz <= +ack.size, "TWAP identity changed");
      assert(terminal(row) || row.status.status === "activated", "Unknown TWAP state");
      if (prev && terminal(prev) !== terminal(row)) {
        const [open, closed] = terminal(row) ? [prev, row] : [row, prev];
        assert(+closed.time >= +open.time && +closed.state.executedSz >= +open.state.executedSz,
          "TWAP progress regressed");
      } else if (prev && terminal(row)) {
        assert(prev.status.status === row.status.status
          && +prev.state.executedSz === +st.executedSz, "Conflicting TWAP terminals");
      }
    }
    if (!prev || +row.time > +prev.time || (+row.time === +prev.time && terminal(row))) map.set(id, row);
  }
  return map;
}

export async function runTwapTestnet({ session, venue, guard, emit, dmsTimeout = "0" }) {
  assert.equal(session.network.name, "testnet");
  const budget = session.budget;
  const q = async (cmd, kind) => {
    // The adapter accounts for the actual wire requests, including pages.
    // Before a CLI history query allow room for both endpoints and row costs.
    const read = cmd.startsWith("query twap ");
    for (let attempt = 0; ; ++attempt) {
      if (read) await budget?.admitRead(100);
      try {
        return await session.query(cmd, kind, false);
      } catch (error) {
        if (!limited(error) || !budget) throw error;
        budget.throttle(error, attempt);
        if (!read || pending.size || attempt >= 2) throw error;
      }
    }
  };
  // Capture the cursor before the read, so an event racing its response
  // cannot be lost. An event only permits another read and proves nothing.
  const now = budget?.now ?? Date.now;
  const waitForReplica = (label, read) => waitFor(label, read, 45_000, true);
  async function waitFor(label, read, timeoutMs = 45_000, replica = false) {
    const deadline = now() + timeoutMs;
    let backoff = 250;
    for (;;) {
      const cursor = session.records?.length;
      try {
        const result = await read();
        if (result) return result;
      } catch (error) {
        if (error.code !== "recovery_in_progress") throw error;
      }
      const remaining = deadline - now();
      const missing = "Missing venue confirmation for " + label;
      assert(remaining > 0 && session.wait, missing);
      // The daemon can emit its last event before /info has caught up.
      // Recheck only external reads. Never retry the originating command.
      await session.wait(cursor, row => row.event === "account_activity",
        replica ? Math.min(backoff, remaining) : remaining, label, replica);
      assert(now() < deadline, missing);
      backoff = Math.min(2_000, backoff * 2);
    }
  }
  const history = async () => latest(await venue.get("twapHistory"), plans);
  const current = async (id) => (await q("query twap " + id + " -s BTC", "twap_history"))
    .find((row) => String(row.twap_id) === id);
  const plans = new Map();
  const cancelAttempts = new Map();
  let placement = "none";
  const pending = new Set();
  const closes = new Set();
  const canceled = new Set();
  const startTime = Date.now() - 3000;
  let closing = false;
  const ready = () => waitFor("ready account", async () => {
    const r = await q("query status", "recovery_status");
    return r.state === "ready" && !r.last_error && r.execution_connected && r.account_configured
      // Halt closes the opening gate. A current snapshot is still mandatory.
      && (!r.execution_health || r.execution_health.account_snapshot_current === true)
      && !r.pending_count && !r.native_unconfirmed_count && !r.orphan_open_order_count && !r.unverified_fault_orders;
  });
  const snapshot = async () => {
    const [positions, orders, front, twaps] = await Promise.all([
      venue.get("clearinghouseState"), venue.get("openOrders"), venue.get("frontendOpenOrders"), history(),
    ]);
    assert(Array.isArray(positions.assetPositions) && Array.isArray(orders) && Array.isArray(front));
    assert(!orders.length && !front.length, "Unexpected open orders");
    const held = positions.assetPositions.map(x => x.position).filter(p => Number(p.szi) !== 0);
    assert(held.length <= 1 && held.every(p => p.coin === "BTC" && Number(p.szi) > 0), "Foreign position");
    const active = [...twaps].filter(([, row]) => !terminal(row)).map(([id]) => id);
    assert(active.every(id => plans.has(id)), "Unrelated active TWAP");
    for (const id of plans.keys()) {
      const row = twaps.get(id);
      if (!row) {
        assert(pending.has(id), "Previously confirmed TWAP disappeared");
        continue;
      }
      if (terminal(row)) pending.delete(id);
      else assert(pending.has(id), "Terminal TWAP became active");
    }
    return { size: Number(held[0]?.szi ?? 0), active, twaps };
  };
  const slices = async () => {
    const rows = await venue.get("userTwapSliceFills");
    assert(Array.isArray(rows) && (rows.length < 2000 || rows.some(r => +r.fill.time < startTime)),
      "Truncated TWAP execution window");
    return rows.filter(r => r.fill.time >= startTime);
  };
  // A stale local position, unknown execution or unrelated account activity must never be closed.
  const verifiedNet = () => waitForReplica("venue fills and cached position to agree", async () => {
    // Admit both history windows and the order/position reads as a group.
    await budget?.admitRead(180);
    const state = await snapshot();
    if (state.active.length || pending.size) return false;
    const fills = new Map();
    const add = (f) => {
      const key = [f.coin, positiveId(f.oid), positiveId(f.tid), f.time, f.startPosition].join("/");
      assert(+f.sz > 0 && +f.px > 0 && Number.isSafeInteger(f.time), "Invalid execution");
      const old = fills.get(key);
      if (old) assert(old.side === f.side && +old.sz === +f.sz && +old.px === +f.px, "Execution changed");
      fills.set(key, f);
    };
    const totals = new Map();
    for (const r of await slices()) {
      const id = String(r.twapId);
      assert(plans.has(id) && r.fill.side === state.twaps.get(id)?.state.side, "Unattributed TWAP execution");
      const count = fills.size;
      add(r.fill);
      assert(fills.size > count, "Duplicate native execution");
      totals.set(id, rounded((totals.get(id) ?? 0) + Number(r.fill.sz)));
    }
    for (const [id, ack] of plans) {
      const total = totals.get(id) ?? 0;
      const row = state.twaps.get(id);
      if (!row || !terminal(row) || !(total >= +row.state.executedSz && total <= +ack.size)) return false;
      if (row.status.status === "finished" && total !== +ack.size) return false;
    }
    const ordinary = await venue.get("userFillsByTime", { startTime, aggregateByTime: false });
    assert(ordinary.length < 500);
    for (const f of ordinary) {
      const count = fills.size;
      add(f);
      assert(count === fills.size || closes.has(String(f.oid)), "Unattributed ordinary execution");
    }
    let net = 0;
    for (const f of [...fills.values()].sort((a, b) => a.time - b.time ||
      (a.side === "B" ? 1 : -1) * (Number(a.startPosition) - Number(b.startPosition)))) {
      if (f.coin !== "BTC" || net !== +f.startPosition || !["A", "B"].includes(f.side)) return false;
      net = rounded(net + (f.side === "B" ? 1 : -1) * Number(f.sz));
    }
    const local = (await q("query positions", "position_details")).map(x => x.position).filter(p => +p.quantity !== 0);
    const matches = !net ? !local.length : local.length === 1 && local[0].instrument_id === session.instrument
      && /^long$/i.test(local[0].position_side) && +local[0].quantity === net;
    return matches && net === state.size && { net, fills: fills.size, twaps: state.twaps };
  });

  async function cancel(id, legacy = false) {
    assert(plans.has(id) && !canceled.has(id));
    const previous = cancelAttempts.get(id);
    assert(!previous || previous === "retry-authorized", "Unconfirmed cancel, refusing to retry");
    // Unknown from the instant of dispatch, including malformed receipts.
    cancelAttempts.set(id, "unknown");
    let ack;
    try {
      ack = await q((legacy ? "cancel twap " : "twap cancel ") + id + " -s BTC", "twap_cancel");
      assert.equal(String(ack.twap_id), id);
    } catch (error) {
      if (error.code === "twap_cancel_rejected") {
        cancelAttempts.set(id, limited(error) && !previous ? "throttled" : "rejected");
        emit("twap_cancel_rejected", { twapId: id, limited: limited(error) });
      } else if (error.code === "twap_terminal") {
        cancelAttempts.set(id, "reported-terminal");
      } else {
        emit("twap_cancel_unconfirmed", { twapId: id });
      }
      throw error;
    }
    cancelAttempts.set(id, "ack");
    canceled.add(id);
    emit("twap_cancel_ack", { twapId: id });
  }

  async function settle(cleanup = false) {
    if (budget) budget.cleanup = cleanup;
    if (!session.child || session.exit) await session.start();
    if (cleanup) {
      // A known placement takes priority over public reads. Never repeat
      // an ACK, an unknown mutation, or an unverified terminal outcome.
      for (const id of pending) {
        if (cancelAttempts.has(id)) continue;
        try { await cancel(id); } catch { /* Resolve only from fresh venue evidence below. */ }
      }
      // Only a non-ACK can require a decision here. ACKs still have to
      // reach terminal in verifiedNet, before any close is permitted.
      const needsDecision = [...pending].some(id => cancelAttempts.get(id) !== "ack");
      const active = needsDecision ? (await snapshot()).active : [];
      for (const id of active) {
        const outcome = cancelAttempts.get(id);
        if (outcome === "throttled") {
          // The exchange explicitly rejected this request. The new read
          // matched the ACK and still shows this exact plan active.
          cancelAttempts.set(id, "retry-authorized");
          try { await cancel(id); } catch { /* Only terminal evidence can clear the hold. */ }
        } else if (outcome !== "ack") {
          throw new Error("Active TWAP without confirmed cancellation");
        }
      }
      assert(placement !== "unknown", "Unconfirmed placement, refusing to trade");
    }
    await ready();
    const verified = await verifiedNet();
    const { net } = verified;
    if (net > 0) {
      assert(!closing, "Unconfirmed close, refusing to retry");
      // Reserve the full second verification before pricing the IOC.
      await budget?.admitRead(180);
      const { bid, priceStep, ageMs } = await readMarket(session);
      const price = twapClosePrice(bid, priceStep);
      const command = `limit sell ${net} ${price} -s BTC --tif ioc --reduce-only`;
      const pricedAt = Date.now();
      assert.equal((await verifiedNet()).net, net);
      await ready();
      assert(ageMs + Date.now() - pricedAt <= 15_000, "Close verification outlived its quote");
      const request = q(command, "order");
      closing = true;
      const receipt = await request.catch((error) => {
        // Only a definite refusal permits finally to recheck exposure and quote.
        // A lost acknowledgement may already represent a filled order.
        if (error?.code === "invalid_input" || error?.code === "order_rejected") closing = false;
        throw error;
      });
      const oid = positiveId(receipt.venue_order_id);
      closes.add(oid);
      const row = await waitForReplica("reduce-only close", async () => {
        const r = await venue.order(oid);
        return r?.status === "filled" && r;
      });
      assert(row.order.reduceOnly === true && row.order.side === "A" && +row.order.origSz === net);
      emit("twap_close", { status: "passed", orders: [{ oid, phase: "twap_close", venueStatus: row.status,
        quantity: net, side: "A", reduceOnly: true, cloid: row.order.cloid }] });
    }
    const final = net > 0 ? await verifiedNet() : verified;
    assert.equal(final.net, 0);
    closing = false;
    assert.equal((await q("query orders", "orders")).length, 0);
    await waitFor("released reservations", async () => {
      const risk = await q("query risk", "risk_status");
      return !Number(risk.total_open_notional) && !risk.open_orders_count;
    });
    emit("twap_flat", { net: final.net, fills: final.fills, activeTwaps: 0, openOrders: 0, placement });
    if (budget) budget.cleanup = false;
  }

  async function place(mode, reduceQty) {
    // Admit the restart and its verification while flat, before dispatch.
    // Never defer a known cancellation to make room for ordinary reads.
    // Partial also runs wrong-market checks and boots a second daemon.
    // Its extra allowance covers metadata, two full account reads and
    // native/ordinary history. Only actual debits consume the allowance.
    await budget?.admit(mode === "partial" ? 780 : 300);
    await ready();
    const reduce = reduceQty != null;
    const before = await verifiedNet();
    assert.equal(before.net, reduceQty ?? 0);
    const baseline = before.twaps;
    const { bid, ask } = await readMarket(session);
    assert(ask / bid < 1.005, "Wide BTC spread");
    const expression = reduce ? "twap sell " + reduceQty + " --minutes 5 --reduce-only"
      : mode === "immediate" ? "twap buy 108$ over 5 randomize" : "twap buy 108$ --minutes 5";
    guard();
    placement = "unknown";
    let ack;
    try {
      ack = await q(expression + " -s BTC", "twap_placed");
    } catch (error) {
      if (error.code === "twap_order_rejected") {
        placement = "rejected";
        emit("twap_order_rejected", { mode, limited: limited(error) });
      }
      throw error;
    }
    const id = positiveId(ack.twap_id);
    assert(!baseline.has(id) && !plans.has(id), "Missing a new plan ID");
    placement = "ack";
    plans.set(id, ack);
    pending.add(id);
    emit("twap_placed", { mode, ...ack });
    const size = +ack.size;
    assert(ack.instrument === session.instrument && ack.minutes === 5 && ack.reduce_only === reduce
      && ack.randomize === (mode === "immediate") && ack.side === (reduce ? "sell" : "buy"));
    assert(reduce ? size === reduceQty : size * ask <= 115 && size * ask >= 100);
    if (mode === "immediate") {
      await cancel(id, true);
    } else if (mode === "partial") {
      await assert.rejects(q("twap cancel " + id + " -s ETH", "twap_cancel"), { code: "instrument_mismatch" });
      assert.equal((await q("query twap " + id + " -s ETH", "twap_history")).length, 0);
      await session.stop();
      await session.start();
      await ready();
      const risk = await q("query risk", "risk_status");
      assert(risk.open_orders_count === 1 && +risk.total_open_notional >= 100, "TWAP reservation lost at restart");
      emit("twap_restart", { twapId: id, reserved: risk.total_open_notional, wrongInstrumentRejected: true });
      const partial = await waitFor("first slice", async () => {
        guard();
        const row = await current(id);
        return row && +row.executed_size > 0 && row;
      }, 110_000);
      assert(+partial.executed_size < size);
      emit("twap_partial", { twapId: id, executed: partial.executed_size });
      assert((await q("halt", "risk_status")).paused);
      await cancel(id);
    }
    let last = -1;
    const done = await waitFor("TWAP terminal state", async () => {
      guard();
      const row = await current(id);
      if (!row) return false;
      assert(row.coin === "BTC" && row.side === ack.side && +row.size === size && row.reduce_only === reduce);
      if (last !== +row.executed_size) {
        last = +row.executed_size;
        emit("twap_progress", { twapId: id, executed: last, status: row.status });
      }
      if (!/^(finished|terminated|error|stopped|cancell?ed)$/i.test(row.status)) return false;
      return row;
    }, canceled.has(id) ? 45_000 : 420_000);
    const seen = await waitForReplica("matching public terminal", async () => {
      const row = (await history()).get(id);
      if (!row || !terminal(row)) return false;
      assert.equal(row.status.status, done.status);
      return row;
    });
    pending.delete(id);
    const st = seen.state;
    assert(st.coin === "BTC" && st.side === (reduce ? "A" : "B") && st.reduceOnly === reduce
      && +st.sz === size && +st.minutes === 5 && st.randomize === ack.randomize);
    // A canceled plan can have a final slice that was already being matched.
    // Confirm the same execution total twice and reconcile the account in settle().
    const previous = +done.executed_size;
    const { rows, executed, notional } = await waitForReplica("matching TWAP slices", async () => {
      const rows = (await slices()).filter(r => String(r.twapId) === id).map(r => r.fill);
      const executed = rounded(rows.reduce((n, f) => n + +f.sz, 0));
      const latest = canceled.has(id) ? await current(id) : done;
      // A larger total can only be accepted with a new, independent
      // matching read. A smaller total may not erase known executions.
      if (executed > previous && latest?.status === done.status && executed === +latest.executed_size) {
        const confirmed = await current(id);
        if (confirmed?.status !== done.status || executed !== +confirmed.executed_size) return false;
      }
      return executed >= previous && executed >= +st.executedSz && executed <= size && latest?.status === done.status
        && executed === +latest.executed_size && { rows, executed, notional: latest.executed_notional };
    });
    assert(rows.every(f => f.coin === st.coin && f.side === st.side));
    if (canceled.has(id)) {
      assert(/^(terminated|cancell?ed)$/i.test(done.status) && executed < size);
      if (mode === "partial") assert(executed > 0);
    } else {
      assert(done.status === "finished" && executed === size && new Set(rows.map(f => f.oid)).size > 1);
    }
    emit("twap", { mode, status: "passed", twapId: id, venueStatus: done.status, side: st.side,
      reduceOnly: reduce, quantity: size, executed, historyExecuted: st.executedSz, notional,
      slices: rows.map(({ oid, tid, sz, px, time }) => ({ oid, tid, sz, px, time })) });
    return executed;
  }

  const initial = await snapshot();
  assert(initial.size === 0 && !initial.active.length, "TWAP acceptance requires a flat testnet account");
  await budget?.admit(400);
  await session.start(["--live", "--dms-timeout-secs", dmsTimeout, "--max-order-notional", "125",
    "--max-market-exposure", "125", "--max-account-exposure", "125"]);
  await ready();
  const limits = await q("query risk", "risk_status");
  assert(!limits.paused && [+limits.max_order_notional, +limits.max_market_exposure, +limits.max_account_exposure]
    .every(n => n === 125));
  const balance = await q("query balance", "account");
  assert(parseFloat(balance.balances.find(b => b.currency === "USDC")?.free) >= 125);
  const baseline = await q("query twap -s BTC", "twap_history");
  emit("twap_preflight", { recentPlans: baseline.length, maxNotional: 125, flat: true });
  let failure;
  try {
    await place("immediate");
    await settle();
    await place("partial");
    await settle();
    await ready();
    assert(!(await q("resume", "risk_status")).paused);
    const opened = await place("full");
    await ready();
    assert.equal((await verifiedNet()).net, opened);
    assert((await q("halt", "risk_status")).paused);
    await place("reduce", opened);
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    if (placement !== "none") {
      try {
        assert(!closing, "Unconfirmed close, refusing to retry");
        await settle(Boolean(failure));
      } catch (error) {
        emit("twap_cleanup_unverified", {
          pendingTwaps: [...pending], closeUnconfirmed: closing, placement,
          cause: error.code ?? "verification_failed",
          warning: "Active TWAPs or residual BTC exposure may remain. Verify the account manually.",
        });
        // Keep the original run error (including its CLI code) when both fail.
        if (!failure) throw error;
      }
    }
  }
}
