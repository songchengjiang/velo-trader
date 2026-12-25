// Explicit --case twap only. Use the normal CLI for every mutation, including cleanup.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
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

function latest(rows) {
  const map = new Map();
  for (const row of rows) {
    const id = positiveId(row.twapId);
    const prev = map.get(id);
    if (!prev || +row.time > +prev.time || (+row.time === +prev.time && terminal(row))) map.set(id, row);
  }
  return map;
}

async function waitFor(label, read, attempts = 20, delay = 800) {
  for (let n = 0; n < attempts; n++) {
    try {
      const result = await read();
      if (result) return result;
    } catch (error) {
      if (error.code !== "recovery_in_progress" && !/HTTP 429|fetch failed|timed out/i.test(error.message)) throw error;
      await sleep(5000);
    }
    await sleep(delay);
  }
  throw new Error("Timed out waiting for " + label);
}

export async function runTwapTestnet({ session, venue, guard, emit, dmsTimeout = "0" }) {
  assert.equal(session.network.name, "testnet");
  const q = (cmd, kind) => session.query(cmd, kind, false);
  const history = async () => latest(await venue.get("twapHistory"));
  const current = async (id) => (await q("query twap " + id + " -s BTC", "twap_history"))
    .find((row) => String(row.twap_id) === id);
  const plans = new Set();
  const pending = new Set();
  const closes = new Set();
  const canceled = new Set();
  const startTime = Date.now() - 3000;
  let closing = false;
  const ready = () => waitFor("ready account", async () => {
    const r = await q("query status", "recovery_status");
    return r.state === "ready" && !r.last_error && r.execution_connected && r.account_configured
      && !r.pending_count && !r.native_unconfirmed_count && !r.orphan_open_order_count;
  }, 45);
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
    // An absent history row does not confirm a cancel, even after its ACK.
    for (const id of pending) if (twaps.has(id) && terminal(twaps.get(id))) pending.delete(id);
    return { size: Number(held[0]?.szi ?? 0), active };
  };
  const slices = async () => (await venue.get("userTwapSliceFills"))
    .filter(r => r.fill.time >= startTime);
  // A stale local position, unknown execution or unrelated account activity must never be closed.
  const verifiedNet = () => waitFor("venue fills and cached position to agree", async () => {
    const state = await snapshot();
    if (state.active.length || pending.size) return false;
    const fills = new Map();
    const add = (f) => fills.set([f.coin, f.oid, f.tid, f.startPosition, f.sz, f.px].join("/"), f);
    for (const r of await slices()) {
      assert(plans.has(String(r.twapId)), "Unattributed TWAP execution");
      add(r.fill);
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
    return matches && net === state.size && { net, fills: fills.size };
  }, 10, 1500);

  async function cancel(id, legacy = false) {
    assert(plans.has(id) && !canceled.has(id));
    const ack = await q((legacy ? "cancel twap " : "twap cancel ") + id + " -s BTC", "twap_cancel");
    assert.equal(String(ack.twap_id), id);
    canceled.add(id);
    emit("twap_cancel_ack", { twapId: id });
  }

  async function settle(cleanup = false) {
    if (!session.child || session.exit) await session.start();
    if (cleanup) {
      // The public info endpoint may be the reason the run stopped. Use
      // only our placement ACKs for cancellation before any public read.
      for (const id of pending) {
        if (canceled.has(id)) continue;
        try {
          await cancel(id);
        } catch {
          emit("twap_cancel_unconfirmed", { twapId: id });
        }
      }
    }
    const state = await snapshot();
    for (const id of state.active) if (!canceled.has(id)) await cancel(id);
    await ready();
    const { net } = await verifiedNet();
    if (net > 0) {
      assert(!closing, "Unconfirmed close, refusing to retry");
      const { bid, priceStep } = await readMarket(session);
      const price = twapClosePrice(bid, priceStep);
      const command = `limit sell ${net} ${price} -s BTC --tif ioc --reduce-only`;
      assert.equal((await verifiedNet()).net, net);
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
      const row = await waitFor("reduce-only close", async () => {
        const r = await venue.order(oid);
        return r?.status === "filled" && r;
      });
      assert(row.order.reduceOnly && row.order.side === "A" && +row.order.origSz === net);
      emit("twap_close", { status: "passed", orders: [{ oid, phase: "twap_close", venueStatus: row.status,
        quantity: net, side: "A", reduceOnly: true, cloid: row.order.cloid }] });
    }
    const final = await verifiedNet();
    assert.equal(final.net, 0);
    closing = false;
    assert.equal((await q("query orders", "orders")).length, 0);
    await waitFor("released reservations", async () => {
      const risk = await q("query risk", "risk_status");
      return !Number(risk.total_open_notional) && !risk.open_orders_count;
    });
    emit("twap_flat", { ...final, activeTwaps: 0, openOrders: 0 });
  }

  async function place(mode, reduceQty) {
    await ready();
    const { bid, ask } = await readMarket(session);
    assert(ask / bid < 1.005, "Wide BTC spread");
    const reduce = reduceQty != null;
    const before = await verifiedNet();
    assert.equal(before.net, reduceQty ?? 0);
    const baseline = await history();
    const expression = reduce ? "twap sell " + reduceQty + " --minutes 5 --reduce-only"
      : mode === "immediate" ? "twap buy 108$ over 5 randomize" : "twap buy 108$ --minutes 5";
    guard();
    const ack = await q(expression + " -s BTC", "twap_placed");
    const id = positiveId(ack.twap_id);
    assert(!baseline.has(id) && !plans.has(id), "Missing a new plan ID");
    plans.add(id);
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
      }, 22, 4800);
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
    }, canceled.has(id) ? 20 : 48, canceled.has(id) ? 900 : 8500);
    const seen = (await history()).get(id);
    assert(seen && terminal(seen) && seen.status.status === done.status);
    pending.delete(id);
    const st = seen.state;
    assert(st.coin === "BTC" && st.side === (reduce ? "A" : "B") && st.reduceOnly === reduce
      && +st.sz === size && +st.minutes === 5 && st.randomize === ack.randomize);
    // A canceled plan can have a final slice that was already being matched.
    // Confirm the same execution total twice and reconcile the account in settle().
    let previous = +done.executed_size;
    const { rows, executed, notional } = await waitFor("matching TWAP slices", async () => {
      if (canceled.has(id)) await sleep(1500);
      const rows = (await slices()).filter(r => String(r.twapId) === id).map(r => r.fill);
      const executed = rounded(rows.reduce((n, f) => n + +f.sz, 0));
      const latest = canceled.has(id) ? await current(id) : done;
      const stable = executed === previous;
      previous = executed;
      return stable && executed >= +st.executedSz && executed <= size && latest?.status === done.status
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
  await session.start(["--live", "--dms-timeout-secs", dmsTimeout, "--max-order-notional", "125",
    "--max-market-exposure", "125", "--max-account-exposure", "125"]);
  await ready();
  const limits = await q("query risk", "risk_status");
  assert(!limits.paused && [+limits.max_order_notional, +limits.max_market_exposure, +limits.max_account_exposure]
    .every(n => n === 125));
  const balance = await q("query balance", "account");
  assert(parseFloat(balance.balances.find(b => b.currency === "USDC")?.free) >= 125);
  assert.equal((await verifiedNet()).net, 0);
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
    assert.equal((await verifiedNet()).net, opened);
    assert((await q("halt", "risk_status")).paused);
    await place("reduce", opened);
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    if (plans.size) {
      try {
        assert(!closing, "Unconfirmed close, refusing to retry");
        await settle(true);
      } catch (error) {
        emit("twap_cleanup_unverified", {
          pendingTwaps: [...pending], closeUnconfirmed: closing,
          warning: "Active TWAPs or residual BTC exposure may remain. Verify the account manually.",
        });
        // Keep the original run error (including its CLI code) when both fail.
        if (!failure) throw error;
      }
    }
  }
}
