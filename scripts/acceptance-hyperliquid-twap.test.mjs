import assert from "node:assert/strict";
import test from "node:test";
import { TwapBudget, retryAfter } from "./acceptance-hyperliquid-budget.mjs";
import { networks, Session } from "./acceptance-hyperliquid-testnet.mjs";
import { runTwapTestnet } from "./acceptance-hyperliquid-twap.mjs";

const instrument = "BTC-USD-PERP.HYPERLIQUID";
const fault = (code, message = code) => Object.assign(new Error(message), { code });
const limited = (code, route) => fault(code, "Rate limited on " + route +
  " (weight=" + (route === "info" ? 20 : 1) + ") retry_after_ms=None");

function virtualBudget() {
  let time = 0;
  const waits = [];
  const budget = new TwapBudget({ now: () => time, delay: async ms => {
    waits.push(ms);
    time += ms;
  } });
  return { budget, waits };
}

test("WS and REST costs survive daemon replacement, reserve cleanup and expire by debit time", async () => {
  const { budget, waits } = virtualBudget();
  for (const cost of [400, 470]) {
    const session = new Session(".", ".", {}, networks.testnet);
    session.budget = budget;
    session.captureStdout("daemon hyperliquid_rest_debit weight=" + cost);
  }
  await budget.read("userTwapSliceFills", async () => Array(200));
  await budget.admit(300, true);
  assert.deepEqual(waits, []);
  await budget.admit(1);
  assert.deepEqual(waits, [60_000]);
});

test("Retry-After seconds, dates, missing header and bounded 429 debt", async () => {
  assert.equal(retryAfter("12"), 12000);
  assert.equal(retryAfter("Thu, 01 Jan 1970 00:00:04 GMT", 500), 3500);
  assert.equal(retryAfter("bad"), undefined);
  const { budget, waits } = virtualBudget();
  let sent = 0;
  const result = await budget.read("twapHistory", async () => {
    if (++sent === 1) throw Object.assign(new Error("HTTP 429"), { retryAfterMs: 3200 });
    if (sent === 2) throw limited("venue_transport_error", "info");
    return [];
  });
  assert.deepEqual(result, []);
  assert.deepEqual(waits, [3200, 2000]);
  let failures = 0;
  await assert.rejects(budget.read("openOrders", () => {
    failures++;
    throw new Error("HTTP 429");
  }), /429/);
  assert.equal(failures, 4);
});

// Execute the real four-phase runner without a socket or a wall-clock delay.
// The exchange remains independent of the receipt the caller observes.
function scenario(problem, race = false) {
  const { budget, waits } = virtualBudget();
  const calls = [], events = [], rows = [], slices = [], ordinary = [];
  let paused = false, net = 0, time = Date.now(), attempt = 0, closes = 0;
  const next = () => ++time;
  const current = () => rows.at(-1);
  const fill = (side, size) => {
    const f = { coin: "BTC", side, sz: size, startPosition: String(net), px: "50000",
      time: next(), oid: next(), tid: next() };
    net = Number((net + (side === "B" ? 1 : -1) * +size).toFixed(8));
    return f;
  };
  const venue = {
    async get(type) {
      calls.push(type);
      switch (type) {
        case "clearinghouseState": return { assetPositions: net ? [{ position: { coin: "BTC", szi: net } }] : [] };
        case "frontendOpenOrders": case "openOrders": return [];
        case "userFillsByTime": return ordinary;
        case "userTwapSliceFills": return slices;
        case "twapHistory":
          if (attempt && problem === "foreign") current().state.coin = "ETH";
          if (attempt && problem === "invalid-total") current().state.executedSz = null;
          if (attempt && problem === "missing") return rows.slice(0, -1);
          if (attempt && problem === "unrecognized") current().status.status = "unknown";
          if (attempt && problem === "contradiction") return [...rows,
            { ...current(), status: { status: "finished" } },
            { ...current(), status: { status: "terminated" } }];
          return rows;
        default: assert.fail(type);
      }
    },
    async order() {
      return { status: "filled", order: { side: "A", reduceOnly: true, origSz: ordinary.at(-1).sz } };
    },
  };
  const session = Object.assign(new Session(".", ".", {}, networks.testnet, instrument), {
    budget, child: true,
    async start() {}, async stop() {},
    async command() {
      return { exitCode: 0, result: { quote: { instrument_id: instrument, bid_price: "50000",
        ask_price: "50001", ts_event: String(Date.now() * 1e6) } } };
    },
    async query(cmd) {
      calls.push(cmd);
      if (cmd === "query instrument") return { instrument, product: "perpetual",
        price_increment: "0.1", size_increment: "0.00001" };
      if (race && cmd === "query status") {
        race = false;
        this.captureStdout("Account snapshot committed");
        return { state: "ready", execution_connected: true, account_configured: true,
          execution_health: { account_snapshot_current: false } };
      }
      if (cmd === "query status") return { state: "ready", execution_connected: true, account_configured: true,
        execution_health: { opening_ready: !paused, account_snapshot_current: true } };
      if (cmd === "query balance") return { balances: [{ currency: "USDC", free: "200" }] };
      if (cmd === "query risk") {
        const live = current()?.status.status === "activated";
        return { paused, max_order_notional: 125, max_market_exposure: 125, max_account_exposure: 125,
          open_orders_count: Number(live), total_open_notional: live ? 110 : 0 };
      }
      if (cmd === "query orders") return [];
      if (cmd === "query positions") return net ? [{ position: { instrument_id: instrument,
        quantity: net, position_side: "long" } }] : [];
      if (cmd === "halt" || cmd === "resume") {
        paused = cmd === "halt";
        return { paused };
      }
      if (/^twap (buy|sell)/.test(cmd)) {
        const id = rows.length + 1;
        if (id === 3 && problem === "reject-exposure") net = 0.0011;
        if (id === 3 && problem?.startsWith("reject")) throw limited("twap_order_rejected", "exchange");
        if (id === 3 && problem === "unknown") throw fault("twap_order_outcome_unknown");
        const reduce = id === 4;
        assert.equal(paused, reduce);
        const complete = reduce || (id === 3 && !problem);
        const state = { coin: "BTC", side: reduce ? "A" : "B", sz: "0.0022", minutes: 5,
          randomize: id === 1, reduceOnly: reduce, executedSz: complete ? "0.0022" : id === 1 ? "0" : "0.0011" };
        rows.push({ state, twapId: id, time: next(), status: { status: complete ? "finished" : "activated" } });
        for (let i = 0; i < Number(state.executedSz) / 0.0011; i++) {
          slices.push({ twapId: id, fill: fill(state.side, "0.0011") });
        }
        return { twap_id: id, side: reduce ? "sell" : "buy", size: state.sz,
          minutes: 5, randomize: state.randomize, reduce_only: reduce, instrument };
      }
      if (cmd.startsWith("query twap ")) {
        if (!rows.length || cmd.endsWith(" ETH")) return [];
        const { twapId, state, status } = current();
        if (twapId === 3 && problem && problem !== "lost-cancel") throw limited("venue_transport_error", "info");
        return [{ twap_id: twapId, coin: state.coin, size: state.sz, status: status.status,
          executed_size: state.executedSz, side: state.side === "A" ? "sell" : "buy", reduce_only: state.reduceOnly }];
      }
      if (/^(twap cancel|cancel twap)/.test(cmd)) {
        if (cmd.endsWith(" ETH")) throw fault("instrument_mismatch");
        const row = current();
        if (row.twapId === 2 && problem === "lost-cancel") throw fault("twap_cancel_outcome_unknown");
        if (row.twapId === 3 && ++attempt === 1 && problem !== "info-only") {
          if (problem === "terminal") row.status.status = "terminated";
          throw limited("twap_cancel_rejected", "exchange");
        }
        row.status.status = "terminated";
        return { twap_id: row.twapId };
      }
      if (cmd.startsWith("limit sell ")) {
        assert.match(cmd, /--tif ioc --reduce-only$/);
        if (!closes) assert(paused, "Halted IOC must not require opening permission");
        assert.equal(current().status.status, "terminated");
        assert.equal(Number(cmd.split(" ")[2]), net);
        closes++;
        const f = fill("A", String(net));
        ordinary.push(f);
        return { venue_order_id: f.oid };
      }
      assert.fail(cmd);
    },
  });
  if (!race) session.wait = undefined;
  const run = () => runTwapTestnet({ session, venue, guard() {},
    emit: (stage, fields) => events.push({ stage, ...fields }) });
  return { run, session, venue, events, calls, waits, state: () => ({ net, attempt, closes }) };
}

test("reduce-only close confirms orderStatus after OrderFilled precedes cursor with no further account_activity", async () => {
  const s = scenario("info-only");
  const { session, venue } = s;
  session.wait = Session.prototype.wait;
  const query = session.query;
  const order = venue.order;
  let checks = 0, sent = 0;
  session.query = async function(cmd) {
    const result = await query.call(this, cmd);
    if (cmd.startsWith("limit sell ") && this.budget.cleanup) {
      assert.deepEqual(s.waits, [1000]); // Prior injected 429 debt.
      sent++;
      this.captureStdout("OrderFilled(venue_order_id=" + result.venue_order_id + ")");
    }
    return result;
  };
  venue.order = async id => {
    if (sent && ++checks === 1) return null;
    return order(id);
  };
  await assert.rejects(s.run(), { code: "venue_transport_error" });
  assert.equal(sent, 1);
  assert.equal(checks, 2);
  assert.deepEqual(s.waits.slice(1), [250]);
  assert.equal(session.waiters.size, 0);
  assert.deepEqual(s.events.slice(-2).map(e => e.stage), ["twap_close", "twap_flat"]);
  assert.equal(s.state().net, 0);
});

test("replica waits wake immediately on activity and stop at the deadline without replay", async () => {
  const s = scenario();
  s.session.wait = Session.prototype.wait;
  let checks = 0;
  s.venue.order = async () => {
    if (!checks++) s.session.captureStdout("OrderFilled(early)");
    return null;
  };
  await assert.rejects(s.run(), /Missing venue confirmation for reduce-only close/);
  assert.deepEqual(s.waits.slice(0, 3), [500, 1000, 2000]);
  assert.equal(s.waits.reduce((sum, ms) => sum + ms, 0), 45_000);
  assert(s.waits.every(ms => ms <= 2_000));
  assert.equal(s.state().closes, 1);
  assert.equal(s.session.waiters.size, 0);
  assert.equal(s.events.at(-1).closeUnconfirmed, true);
  assert(!s.events.some(e => e.stage === "twap_close"));
});

test("lagging public terminal and slice reads recover without another activity event", async () => {
  const s = scenario();
  s.session.wait = Session.prototype.wait;
  const get = s.venue.get;
  let staleTerminal = true, staleSlice = true;
  s.venue.get = async type => {
    const rows = await get(type);
    if (type === "twapHistory" && rows.at(-1)?.twapId === 2 &&
        rows.at(-1).status.status === "terminated" && staleTerminal) {
      staleTerminal = false;
      return [rows[0]];
    }
    if (type === "userTwapSliceFills" && !staleTerminal && staleSlice) {
      staleSlice = false;
      return [];
    }
    return rows;
  };
  await s.run();
  assert.deepEqual(s.waits, [250, 250]);
  assert.equal(s.session.waiters.size, 0);
  assert.equal(s.state().closes, 1);
  assert.equal(s.events.at(-1).stage, "twap_flat");
});

test("account activity cancels a pending replica timer without leaking a waiter", async () => {
  const session = new Session(".", ".", {}, networks.testnet);
  let timer;
  session.budget = new TwapBudget({
    delay: (ms, _, { signal }) => new Promise((resolve, reject) => {
      timer = signal;
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    }),
  });
  const waiting = session.wait(0, r => r.event === "account_activity", 250, "orderStatus", true);
  assert.equal(session.waiters.size, 1);
  session.captureStdout("OrderFilled(confirmed)");
  await waiting;
  assert(timer.aborted);
  assert.equal(session.waiters.size, 0);
});

test("TwapBudget bills spotClearinghouseState at weight 2 and normal settle respects normal reserve", async () => {
  const s = scenario();
  const { budget } = s.session;
  await budget.read("spotClearinghouseState", async () => ({}));
  assert.deepEqual(budget.rows, [[0, 2]]);
  const query = s.session.query;
  let checkReserve = false;
  s.session.query = async function(cmd) {
    assert.equal(budget.cleanup, false);
    if (cmd === "twap cancel 2 -s BTC") {
      budget.debit(728);
      checkReserve = true;
    }
    if (checkReserve && cmd === "query positions") {
      // 730 + 160 would pass. 730 + 180 must wait at the normal limit.
      assert.deepEqual(s.waits, [60_000]);
      checkReserve = false;
    }
    return query.call(this, cmd);
  };
  await s.run();
  assert.equal(checkReserve, false);
  assert.deepEqual(s.waits, [60_000]);
  budget.cleanup = true;
  budget.debit(920);
  await budget.admitRead(180);
  budget.debit(55);
  await budget.admitRead(180);
  assert.deepEqual(s.waits, [60_000, 60_000]);
  budget.debit(1100);
  await budget.read("orderStatus", async () => null);
  assert.deepEqual(s.waits, [60_000, 60_000, 60_000]);
});

test("a wakeup during an outdated read triggers a fresh check before any action", async () => {
  const s = scenario(undefined, true);
  await s.run();
  const first = s.calls.indexOf("query status");
  assert.equal(s.calls[first + 1], "query status");
  assert.equal(s.events.at(-1).stage, "twap_flat");
});

test("all four TWAP phases including a halted partial IOC and halted reduction", async () => {
  const s = scenario();
  await s.run();
  assert.deepEqual(s.events.filter(e => e.stage === "twap").map(e => e.mode),
    ["immediate", "partial", "full", "reduce"]);
  assert.equal(s.events.at(-1).stage, "twap_flat");
});

test("a cleanup ACK goes directly to independent net checks before and after the IOC", async () => {
  const s = scenario("info-only");
  await assert.rejects(s.run(), { code: "venue_transport_error" });
  const calls = s.calls.slice(s.calls.indexOf("twap cancel 3 -s BTC") + 1);
  const close = calls.findIndex(command => command.startsWith("limit sell "));
  assert(close > 0);
  for (const endpoint of ["twapHistory", "clearinghouseState", "openOrders", "frontendOpenOrders",
    "userTwapSliceFills", "userFillsByTime"]) {
    assert.equal(calls.slice(0, close).filter(x => x === endpoint).length, 2, endpoint);
    assert.equal(calls.slice(close).filter(x => x === endpoint).length, 1, endpoint);
  }
  assert.deepEqual(s.state(), { net: 0, attempt: 1, closes: 2 });
  assert.equal(s.events.at(-1).stage, "twap_flat");
});

test("info and cancel 429 require matching active history before a new cancel, keep original failure", async () => {
  const s = scenario("both");
  await assert.rejects(s.run(), { code: "venue_transport_error" });
  assert.deepEqual(s.state(), { net: 0, attempt: 2, closes: 2 });
  const cancel = "twap cancel 3 -s BTC";
  const from = s.calls.indexOf(cancel);
  assert.equal(s.calls[from - 1], "query twap 3 -s BTC");
  assert(s.calls.slice(from, s.calls.lastIndexOf(cancel)).includes("twapHistory"));
  assert.equal(s.events.at(-1).stage, "twap_flat");
  assert(!s.events.some(e => e.stage === "twap_cancel_unconfirmed"));
});

for (const kind of ["terminal", "missing", "foreign", "unrecognized", "contradiction", "invalid-total"]) {
  test("cancel 429, never retry on " + kind + " history", async () => {
    const s = scenario(kind);
    await assert.rejects(s.run(), { code: "venue_transport_error" });
    assert.equal(s.state().attempt, 1);
    assert.equal(s.events.at(-1).stage, kind === "terminal" ? "twap_flat" : "twap_cleanup_unverified");
  });
}

test("a definite opening 429 cannot clear unexplained residual exposure", async () => {
  const s = scenario("reject-exposure");
  await assert.rejects(s.run(), { code: "twap_order_rejected" });
  assert.equal(s.events.at(-1).stage, "twap_cleanup_unverified");
  assert.deepEqual(s.state(), { net: 0.0011, attempt: 0, closes: 1 });
});

for (const kind of ["reject", "unknown", "lost-cancel"]) {
  test("no replay of " + kind + ", flat evidence only for an explicit refusal", async () => {
    const s = scenario(kind);
    await assert.rejects(s.run(), { code: { reject: "twap_order_rejected", unknown: "twap_order_outcome_unknown",
      "lost-cancel": "twap_cancel_outcome_unknown" }[kind] });
    assert.equal(s.calls.filter(c => /^twap buy/.test(c)).length, kind === "lost-cancel" ? 2 : 3);
    assert.equal(s.calls.filter(c => c === "twap cancel 2 -s BTC").length, 1);
    assert.equal(s.events.at(-1).stage, kind === "reject" ? "twap_flat" : "twap_cleanup_unverified");
    if (kind === "reject") assert.equal(s.events.at(-1).placement, "rejected");
  });
}
