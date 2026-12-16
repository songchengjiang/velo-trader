// Online smoke tests for the current velod protocol. All order IDs are scoped to this run.
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

const btc = "BTC-USD-PERP.HYPERLIQUID";
const limits = { max_order_notional: 20, max_market_exposure: 22, max_account_exposure: 24 };
const defaultLiveArgs = ["--live", ...Object.entries(limits)
  .flatMap(([name, value]) => ["--" + name.replaceAll("_", "-"), String(value)])];

function decimal(value) {
  assert(/^-?\d+(\.\d+)?$/.test(String(value)) && Number.isFinite(Number(value)), "Invalid numeric field");
  return Number(value);
}

function orderId(value) {
  assert(/^[1-9]\d*$/.test(String(value)) && (typeof value !== "number" || Number.isSafeInteger(value)),
    "Missing or invalid venue order ID. Check the testnet account before retrying");
  return String(value);
}

export async function readMarket(session) {
  const instrument = await session.query("query instrument", "instrument");
  assert(instrument.instrument === btc && instrument.product === "perpetual", "Expected BTC perpetual");
  const { result, exitCode } = await session.command("query quote");
  const tick = result.quote;
  assert(exitCode === 0 && tick?.instrument_id === btc, "Expected a BTC quote");
  const bid = decimal(tick.bid_price);
  const ask = decimal(tick.ask_price);
  const ageMs = Date.now() - Number(tick.ts_event) / 1e6;
  assert(bid > 0 && ask >= bid && ageMs >= -3000 && ageMs <= 15000, "Stale or invalid BTC quote");
  const sizeStep = decimal(instrument.size_increment);
  const priceStep = decimal(instrument.price_increment);
  assert(sizeStep > 0 && priceStep > 0, "Invalid tick or lot size");
  return { bid, ask, sizeStep, priceStep, ageMs: Math.round(ageMs) };
}

// Integer BTC prices also respect the venue's significant-figure rule.
function makeOrder(market, factor, target = 12) {
  const { bid, ask, priceStep, sizeStep } = market;
  const tick = Math.max(1, priceStep);
  const price = (factor >= 1 ? Math.ceil(ask * factor / tick) : Math.floor(bid * factor / tick)) * tick;
  const digits = Math.max(0, -Math.floor(Math.log10(sizeStep)));
  const quantity = (Math.ceil(target / price / sizeStep) * sizeStep).toFixed(digits);
  const notional = price * Number(quantity);
  assert(price > 0 && notional >= target - 1e-6 && notional < target + 3, "Order exceeds test budget");
  return { price, quantity };
}

async function venueState(venue) {
  const [orders, account, history] = await Promise.all([
    venue.get("openOrders"), venue.get("clearinghouseState"), venue.get("twapHistory"),
  ]);
  assert(Array.isArray(orders) && Array.isArray(account.assetPositions) && Array.isArray(history),
    "Unexpected venue account snapshot");
  const twaps = new Map();
  for (const row of history) {
    const id = orderId(row.twapId);
    if (!twaps.has(id) || decimal(row.time) >= decimal(twaps.get(id).time)) twaps.set(id, row);
  }
  assert([...twaps.values()].every((row) => /^(terminated|finished|error|cancelled|canceled)$/i.test(row.status?.status)),
    "Active or unknown TWAP on test account");
  const positions = account.assetPositions.map(({ position }) => position)
    .filter((p) => decimal(p.szi) !== 0);
  assert(positions.every((p) => p.coin === "BTC") && positions.length <= 1, "Unexpected account exposure");
  return { orders, held: positions.length ? decimal(positions[0].szi) : 0 };
}

function flat({ orders, held }) {
  return orders.length === 0 && held === 0;
}

export async function runTestnet({ session, venue, scenario, emit, guard, dmsTimeout = "0", retries = 20, delay = 600 }) {
  assert.equal(session.network.name, "testnet", "Testnet execution only");
  assert(["preflight", "lifecycle", "risk", "roundtrip", "all"].includes(scenario), "Unknown scenario");
  // Pass zero explicitly so older daemons cannot silently enable account-wide cancellation.
  const liveArgs = [...defaultLiveArgs, "--dms-timeout-secs", dmsTimeout];
  const dmsEnabled = dmsTimeout !== "0";
  const query = (cmd, kind) => session.query(cmd, kind, false);
  const known = new Set();
  const buys = new Map();
  let closeAttempted = false;
  let started = false;
  let step;
  let startMs;
  let uncertainty = false;

  // Poll reads only. A timed-out trading command must never be sent a second time.
  async function until(label, check) {
    for (let i = 0; i < retries; i++) {
      const value = await check();
      if (value) return value;
      if (i + 1 < retries) await sleep(delay);
    }
    throw new Error("Timed out waiting for " + label);
  }

  async function risk(paused, command = "query risk") {
    const result = await query(command, "risk_status");
    assert.equal(result.paused, paused, "Unexpected operator halt state");
    for (const [name, expected] of Object.entries(limits)) {
      assert.equal(decimal(result[name]), expected, "Unexpected " + name);
    }
    return result;
  }

  async function start(paused = false) {
    guard();
    await session.start(liveArgs);
    started = true;
    let lastError;
    await until(dmsEnabled ? "account reconciliation, private connection and DMS" : "account reconciliation and private connection", async () => {
      const state = await query("query status", "recovery_status");
      lastError = state.last_error;
      return !lastError && state.state === "ready" && state.account_configured && state.execution_connected
        && state.pending_count === 0 && state.native_unconfirmed_count === 0
        && state.orphan_open_order_count === 0;
    }).catch((error) => {
      if (!lastError) throw error;
      const detail = lastError.includes("DMS") && session.dmsError ? " — " + session.dmsError : "";
      throw new Error("Recovery not ready: " + lastError + detail);
    });
    await risk(paused);
  }

  async function empty() {
    const remote = await venueState(venue);
    const orders = await query("query orders", "orders");
    const positions = await query("query positions", "position_details");
    return flat(remote) && orders.length === 0
      && positions.every((p) => decimal(p.position.quantity) === 0);
  }

  async function submit(cmd, kind, role, spec, denial) {
    guard();
    const prev = uncertainty;
    uncertainty = true;
    let receipt;
    try {
      receipt = await session.query(cmd, kind);
    } catch (err) {
      if (denial && err.code === denial && err.exitCode > 0) {
        uncertainty = prev;
        emit("rejection", { code: denial });
        return;
      }
      throw err;
    }
    const id = orderId(kind === "amend" ? receipt.order_id : receipt.venue_order_id);
    known.add(id);
    if (spec) buys.set(id, spec);
    uncertainty = prev;
    emit("ack", { role, oid: id });
    assert(!denial, "Venue accepted an order expected to be rejected by " + denial);
    return id;
  }

  async function resting(id, spec, original) {
    const row = await until("venue acceptance", () => venue.order(id));
    assert.equal(row.status, "open", "Passive order did not rest");
    const o = row.order;
    assert(orderId(o.oid) === id && o.side === "B" && !o.reduceOnly
      && decimal(o.limitPx) === spec.price && decimal(o.origSz) === Number(spec.quantity)
      && decimal(o.sz) === Number(spec.quantity), "Order attributes changed or passive order filled");
    assert(/^0x[a-f0-9]{32}$/i.test(o.cloid), "Missing venue CLOID");
    await until("venue CLOID for order " + id, async () => {
      const result = await venue.order(o.cloid);
      if (!result) return false;
      const resolved = orderId(result.order.oid);
      if (resolved === id) {
        assert(result.status === "open", `CLOID returned ${result.status} for resting order ${id}`);
        return true;
      }
      // A cancel-replace can reuse the CLOID. Only the exact original may also match.
      assert(resolved === original?.id && original.cloid.toLowerCase() === o.cloid.toLowerCase(),
        `CLOID resolved to OID ${resolved}, expected OID ${id}`);
      if (result.status === "open") return false;
      assert(/^cancell?ed$/i.test(result.status) && decimal(result.order.origSz) === Number(spec.quantity)
        && decimal(result.order.sz) === Number(spec.quantity),
        `Expected original order ${resolved} to be canceled without fills, got ${result.status} with ${result.order.sz} remaining`);
      return true;
    });
    const state = await venueState(venue);
    assert(state.held === 0 && state.orders.length === 1 && orderId(state.orders[0].oid) === id,
      "Unexpected open orders or position");
    await until("single matching local open order", async () => {
      const orders = await query("query orders", "orders");
      return orders.length === 1 && orders[0].instrument_id === btc
        && orderId(orders[0].venue_order_id) === id && decimal(orders[0].price) === spec.price
        && decimal(orders[0].quantity) === Number(spec.quantity);
    });
    return o.cloid;
  }

  async function cancel(id) {
    const receipt = await session.query("cancel " + id, "cancel");
    assert.equal(orderId(receipt.order_id), id, "Wrong cancel acknowledgment");
    return until("venue cancellation", async () => {
      const row = await venue.order(id);
      return /^cancell?ed$/i.test(row?.status) && row;
    });
  }

  async function passive(withRisk) {
    guard();
    assert(await empty(), "Expected empty account before passive order");
    const market = await readMarket(session);
    const limit = ({ quantity, price }) => "limit buy " + quantity + " " + price + " --post-only";
    if (withRisk) {
      const over = makeOrder(market, 0.96, 21);
      await submit(limit(over), "order", "over_limit", over, "risk_order_limit");
      assert(await empty(), "Rejected order changed account state");
    }
    const first = makeOrder(market, 0.96);
    const initialId = await submit(limit(first), "order", "post_only", first);
    const original = { id: initialId, cloid: await resting(initialId, first) };
    const amended = { ...first, price: makeOrder(market, 0.965).price };
    const id = await submit("amend " + initialId + " --price " + amended.price, "amend", "amend", amended);
    assert(id !== initialId, "Amend did not return a replacement order ID");
    const checkAmended = () => resting(id, amended, original);
    const cloid = await checkAmended();
    if (withRisk) {
      const next = makeOrder(market, 0.95);
      await submit(limit(next), "order", "over_exposure", next, "risk_market_limit");
      await checkAmended();
      await risk(true, "halt");
    }
    guard();
    await session.stop();
    started = false;
    await start(withRisk);
    assert.equal(await checkAmended(), cloid, "CLOID changed across restart");
    if (withRisk) {
      const next = makeOrder(await readMarket(session), 0.95);
      await submit(limit(next), "order", "while_halted", next, "trading_halted");
      await checkAmended();
    }
    const final = await cancel(id);
    assert.equal(decimal(final.order.sz), Number(amended.quantity), "Passive order partially filled");
    if (withRisk) await risk(false, "resume");
    await until("flat account after cancel", empty);
    emit("lifecycle", { status: "passed", initialId, oid: id, cloid, ...amended,
      venueStatus: final.status, restarted: true, riskChecked: withRisk });
  }

  async function ownedPosition() {
    const remote = await venueState(venue);
    assert(remote.orders.length === 0 && remote.held >= 0, "Open orders or short position before close");
    const rows = await session.query("query positions", "position_details");
    const positions = rows.map((r) => r.position).filter((p) => decimal(p.quantity) !== 0);
    if (!remote.held || !positions.length) return null;
    assert(positions.length === 1 && positions[0].instrument_id === btc
      && /^long$/i.test(positions[0].position_side), "Unexpected position before close");
    const fills = await session.query("query fills", "fills");
    const recent = fills.filter((r) => decimal(r.ts_event) / 1e6 >= startMs);
    assert(recent.length < 50, "Too many fills for an isolated run");
    let quantity = 0;
    for (const fill of recent) {
      const id = orderId(fill.venue_order_id);
      assert(buys.has(id) && fill.instrument_id === btc && /^buy$/i.test(fill.order_side)
        && decimal(fill.last_qty) > 0, "Unattributed fill. Refusing to close");
      quantity += decimal(fill.last_qty);
    }
    if (Math.abs(remote.held - decimal(positions[0].quantity)) >= step / 10
      || Math.abs(remote.held - quantity) >= step / 10) return null;
    const filledIds = new Set(recent.map((r) => orderId(r.venue_order_id)));
    const venueFills = await Promise.all([...filledIds].map(async (id) => {
      const row = await venue.order(id);
      assert(row && row.status !== "open" && row.order.side === "B"
        && decimal(row.order.origSz) <= Number(buys.get(id).quantity), "Unconfirmed entry before close");
      return decimal(row.order.origSz) - decimal(row.order.sz);
    }));
    if (Math.abs(remote.held - venueFills.reduce((a, b) => a + b, 0)) >= step / 10) return null;
    return remote.held.toFixed(Math.max(0, -Math.floor(Math.log10(step))));
  }

  async function reduce() {
    const quantity = await until("attributed position and entry fills", ownedPosition);
    await risk(true, "halt");
    assert.equal(await ownedPosition(), quantity, "Exposure changed while halting");
    // This is the only cleanup trade. Never repeat it after a dropped acknowledgment.
    closeAttempted = true;
    uncertainty = true;
    const receipt = await session.query("close " + quantity, "order");
    const id = orderId(receipt.venue_order_id);
    emit("ack", { role: "halted_close", oid: id });
    const row = await until("reduce-only close", async () => {
      const current = await venue.order(id);
      return current?.status === "filled" && current;
    });
    assert(row.order.side === "A" && row.order.reduceOnly === true
      && decimal(row.order.origSz) === Number(quantity), "Wrong close side, quantity or reduce-only flag");
    await until("matching closing fills", async () => {
      const fills = await session.query("query fills", "fills");
      const closed = fills.filter((r) => orderId(r.venue_order_id) === id && /^sell$/i.test(r.order_side))
        .reduce((sum, r) => sum + decimal(r.last_qty), 0);
      return Math.abs(closed - Number(quantity)) < step / 10;
    });
    await until("flat after reduction", empty);
    uncertainty = false;
    await risk(false, "resume");
    return { phase: "halted_close", oid: id, cloid: row.order.cloid, quantity, side: "A",
      reduceOnly: true, venueStatus: row.status };
  }

  async function roundtrip() {
    guard();
    assert(await empty(), "Expected empty account before round trip");
    const spec = makeOrder(await readMarket(session), 1.002);
    const id = await submit("limit buy " + spec.quantity + " " + spec.price + " --tif ioc",
      "order", "ioc", spec);
    const entry = await until("IOC terminal status", async () => {
      const row = await venue.order(id);
      return row && row.status !== "open" && row;
    });
    assert(entry.status === "filled" && entry.order.side === "B" && !entry.order.reduceOnly
      && decimal(entry.order.origSz) === Number(spec.quantity), "IOC not fully filled");
    const exit = await reduce();
    emit("roundtrip", { status: "passed", orders: [
      { phase: "entry", oid: id, cloid: entry.order.cloid, ...spec,
        side: "B", reduceOnly: false, venueStatus: entry.status }, exit,
    ] });
  }

  async function cleanup() {
    // Never adopt orders based on matching size, price or timestamps.
    let state = await venueState(venue);
    if (!started || session.exit) {
      if (!state.orders.length || state.orders.some((o) => !known.has(orderId(o.oid)))) return false;
      // One attempt to reattach for cancellation only. Never replay submissions.
      await session.start(liveArgs);
      started = true;
    }
    for (const order of state.orders) {
      const id = orderId(order.oid);
      if (known.has(id) && order.coin === "BTC") await cancel(id);
    }
    state = await venueState(venue);
    if (state.held > 0 && !closeAttempted && !uncertainty && buys.size) await reduce();
    return await empty() && !uncertainty;
  }

  // Only use a dedicated flat account, regardless of the DMS setting.
  assert(flat(await venueState(venue)), "Use a dedicated flat testnet account with no open orders");
  emit("dms_config", { mode: dmsEnabled ? "required" : "off", enabled: dmsEnabled, timeoutSeconds: Number(dmsTimeout) });
  await start();
  if (scenario === "preflight") {
    assert(await empty(), "Local or venue exposure present at startup");
    emit("preflight", { recovery: "ready", flat: true, dmsEnabled, ordersSubmitted: 0 });
    return;
  }
  const market = await readMarket(session);
  step = market.sizeStep;
  const account = await query("query balance", "account");
  const free = account.balances.find((b) => b.currency === "USDC")?.free;
  assert(Number.parseFloat(free) >= 30, "At least 30 free test USDC required");
  assert(await empty(), "Local or venue exposure present at startup");
  startMs = Date.now() - 3000;
  emit("preflight", { flat: true, ...market, limits });
  try {
    if (scenario !== "roundtrip") await passive(scenario === "all" || scenario === "risk");
    if (scenario === "roundtrip" || scenario === "all") await roundtrip();
    guard();
    assert(await empty(), "Final reconciliation did not confirm flat account");
    emit("final", { flat: true, openOrders: 0, position: "0" });
  } catch (error) {
    let confirmed = false;
    try {
      confirmed = await cleanup();
    } catch (failure) {
      emit("cleanup_error", { message: "Cleanup could not be verified", code: failure.code });
    }
    emit("cleanup", { confirmed, knownOrderIds: [...known], manualReview: !confirmed });
    if (!confirmed) throw new Error(error.message + ". Inspect testnet orders and positions before retrying");
    throw error;
  }
}
