import assert from "node:assert/strict";
import test from "node:test";
import { readMarket, runTestnet } from "./acceptance-hyperliquid-smoke.mjs";
import { runTwapTestnet, twapClosePrice } from "./acceptance-hyperliquid-twap.mjs";
import { networks, requireOnlineBuild, runMode, Session } from "./acceptance-hyperliquid-testnet.mjs";

const instrument = "BTC-USD-PERP.HYPERLIQUID";

function fixture(options = {}) {
  const events = [], commands = [], starts = [], orders = new Map(), fills = [];
  const risk = { paused: false, max_order_notional: "20", max_market_exposure: "22", max_account_exposure: "24" };
  let held = 0;
  const open = () => [...orders.values()].filter((o) => o.status === "open").map((o) => o.order);
  const reject = (code) => { throw Object.assign(new Error(code), { code, exitCode: 1 }); };
  function create(quantity, limitPx, fill = false, closing = false) {
    const oid = String(9007199254740993n + BigInt(orders.size));
    const cloid = "0x" + oid.padStart(32, "0");
    const order = { oid, cloid, coin: "BTC", side: closing ? "A" : "B", origSz: quantity,
      limitPx, sz: fill ? "0" : quantity, reduceOnly: closing };
    orders.set(oid, { status: fill ? "filled" : "open", order });
    if (fill) {
      const executed = options.partial && !closing ? "0.00005" : quantity;
      if (executed !== quantity) {
        orders.get(oid).status = "canceled";
        order.sz = (Number(quantity) - Number(executed)).toFixed(5);
      }
      held += (closing ? -1 : 1) * Number(executed);
      fills.push({ venue_order_id: oid, instrument_id: instrument, order_side: closing ? "SELL" : "BUY",
        last_qty: executed, ts_event: String(BigInt(Date.now()) * 1000000n) });
    }
    return oid;
  }
  const venue = {
    async get(type) {
      if (type === "twapHistory") return options.twap ? [{ twapId: 1, time: 123, status: { status: "activated" } }] : [];
      if (type === "openOrders") return open();
      if (type === "clearinghouseState") return { assetPositions: held
        ? [{ position: { coin: "BTC", szi: String(held) } }] : [] };
      assert.fail(type);
    },
    async order(id) {
      if (orders.has(id)) return orders.get(id);
      const matches = [...orders.values()].filter((r) => r.order.cloid === id);
      if (matches.length === 2 && options.cloidLookup) return options.cloidLookup(...matches);
      return matches[0];
    },
  };
  const session = {
    network: networks.testnet,
    async start(args) {
      starts.push(args);
      assert(args.includes("--live") && !args.includes("--connect"));
      assert.deepEqual(args.slice(-2), ["--dms-timeout-secs", options.dmsTimeout ?? "0"]);
      if (options.restartFailure && starts.length === 2) throw new Error("restart failed");
    },
    async stop() {},
    async command(cmd) {
      assert.equal(cmd, "query quote");
      return { exitCode: 0, result: { quote: { instrument_id: instrument, bid_price: "80000",
        ask_price: "80001", ts_event: String(BigInt(Date.now() - (options.stale ? 30000 : 0)) * 1000000n) } } };
    },
    async query(cmd, kind) {
      commands.push(cmd);
      if (cmd === "query status") return { state: "ready", account_configured: true, execution_connected: true,
        pending_count: 0, native_unconfirmed_count: 0, orphan_open_order_count: 0,
        last_error: options.dmsBlocked ? "DMS unconfirmed" : null };
      if (cmd === "query instrument") return { product: "perpetual", instrument, size_increment: "0.00001", price_increment: "1" };
      if (cmd === "query balance") return { balances: [{ currency: "USDC", free: "100" }] };
      if (cmd === "query risk") return risk;
      if (cmd === "query positions") return held ? [{ position: { position_side: "LONG", instrument_id: instrument,
        quantity: String(held) } }] : [];
      if (cmd === "query fills") return options.otherFill ? [...fills, { ...fills[0], venue_order_id: "77" }] : fills;
      if (cmd === "query orders") return options.missingOrder && starts.length > 1 ? [] : open().map((o) => ({ instrument_id: instrument,
        venue_order_id: o.oid, price: o.limitPx, quantity: o.origSz }));
      if (cmd === "halt" || cmd === "resume") {
        risk.paused = cmd === "halt";
        return risk;
      }
      const words = cmd.split(" ");
      if (cmd.startsWith("limit buy ")) {
        assert.equal(kind, "order");
        const [, , quantity, price, tif] = words;
        if (risk.paused) reject("trading_halted");
        if (quantity * price > 20) reject("risk_order_limit");
        if (open().length) reject("risk_market_limit");
        assert(["--post-only", "--tif"].includes(tif));
        const oid = create(quantity, price, tif === "--tif");
        if (options.drop) throw new Error("ack lost");
        return { venue_order_id: oid };
      }
      if (cmd.startsWith("amend ")) {
        const [, id, flag, price] = words;
        assert.equal(flag, "--price");
        const old = orders.get(id);
        old.status = "canceled";
        const oid = create(old.order.origSz, price);
        if (!options.newCloid) orders.get(oid).order.cloid = old.order.cloid;
        if (options.foreign) create("0.001", "70000");
        return { order_id: oid };
      }
      if (cmd.startsWith("cancel ")) {
        const id = words[1];
        assert.equal(orders.get(id).status, "open");
        orders.get(id).status = "canceled";
        return { order_id: id };
      }
      if (cmd.startsWith("close ")) {
        assert(risk.paused);
        assert.equal(Number(words[1]), held);
        const oid = create(words[1], "79999", true, true);
        if (options.dropClose) throw new Error("close outcome unknown");
        return { venue_order_id: oid };
      }
      assert.fail("Unexpected command " + cmd);
    },
  };
  if (options.existing) create("0.010", "70000");
  return { session, events, starts, commands, open, run: (scenario = "all") => runTestnet({
    scenario, session, venue, dmsTimeout: options.dmsTimeout, retries: 2, delay: 0,
    emit: (stage, detail) => events.push({ stage, ...detail }), guard() {},
  }) };
}

test("online acceptance rejects local-only, unknown and outdated daemon builds", () => {
  assert.throws(() => requireOnlineBuild({ hyperliquid_loopback_only: true }), /compiled with VELO_CI_LOOPBACK_ONLY/);
  for (const info of [null, {}, { hyperliquid_loopback_only: "false" }]) {
    assert.throws(() => requireOnlineBuild(info), /cargo build/);
  }
  assert.doesNotThrow(() => requireOnlineBuild({ hyperliquid_loopback_only: false }));
});

test("startup diagnostics include the metadata cause only for a failed bootstrap", async () => {
  const s = new Session(".", ".", {}, networks.testnet);
  s.exit = "exit 1";
  s.metadataWarning = "Failed to load Hyperliquid perp metadata: dns error";
  s.stderr = "bootstrap failed: no usable metadata";
  const wait = () => s.wait(0, () => false, 1000, "testnet startup");
  await assert.rejects(wait(), /dns error.*no usable metadata/);
  s.stderr = "WebSocket failed";
  await assert.rejects(wait(), (error) =>
    error.message.includes("WebSocket failed") && !error.message.includes("dns error"));
});

test("mainnet cannot activate execution, public quote path needs no wallet", async () => {
  assert.equal(runMode({ environment: "mainnet" }), "read-only");
  assert.throws(() => runMode({ environment: "mainnet", execute: true, case: "all" }), /never sends/);
  assert.throws(() => runMode({ environment: "mainnet", execute: true, case: "twap" }), /never sends/);
  assert.throws(() => runMode({ environment: "testnet", case: "twap" }), /requires --execute/);
  assert.equal(runMode({ environment: "testnet", execute: true, case: "twap" }), "twap");
  assert.throws(() => runMode({ environment: "testnet", execute: true, "read-only": true }), /either/);
  const main = new Session(".", ".", {}, networks.mainnet);
  await assert.rejects(main.start(["--live"]), /Testnet execution only/);
  const f = fixture();
  assert.equal((await readMarket(f.session)).ask, 80001);
  assert.deepEqual(f.commands, ["query instrument"]);
});

test("TWAP refuses existing plans, positions and ordinary orders before starting a daemon", async () => {
  for (const [override, error] of [
    [{ twapHistory: [{ twapId: 1, time: 1, status: { status: "activated" } }] }, /Unrelated active TWAP/],
    [{ clearinghouseState: { assetPositions: [{ position: { coin: "BTC", szi: "0.01" } }] } }, /flat testnet account/],
    [{ frontendOpenOrders: [{ oid: 1 }] }, /Unexpected open orders/],
  ]) {
    let starts = 0;
    const venue = {
      get: async (type) => override[type] ?? (type === "clearinghouseState" ? { assetPositions: [] } : []),
    };
    const session = { network: networks.testnet, start: async () => { starts++; } };
    await assert.rejects(runTwapTestnet({ session, venue }), error);
    assert.equal(starts, 0);
  }
});

test("TWAP IOC floors to the market tick and the five-significant-figure grid", () => {
  for (const [bid, step, expected] of [
    [47196, 0.1, 47007],
    [123456, 0.1, 122962],
    [10040, 0.1, 9999.8],
    [9876.5, 0.01, 9836.9],
    [9876.5, 0.25, 9836.5],
    [0.12345, 0.00001, 0.12295],
    [47195, 5, 47005],
    [47000, 0.1, 46812],
  ]) assert.equal(twapClosePrice(bid, step), expected);
  assert.throws(() => twapClosePrice(47196.01, 0.1), /Invalid bid grid/);
  assert.throws(() => twapClosePrice(0.1, 0.1), /Invalid close price/);
});

async function twapCleanup({ rejection, invalidQuote = false, rateLimit } = {}) {
  let placed = false;
  let closeQuotes = 0;
  let closed = false;
  const events = [], closes = [];
  const cleanup = [], warnings = [];
  const first429 = new Error("Public testnet info query returned HTTP 429");
  const fill = { coin: "BTC", time: Date.now(), oid: 8, tid: 9, px: "47196", side: "B",
    startPosition: "0", sz: "0.001" };
  const plan = { twap_id: 7, coin: "BTC", side: "buy", size: "0.0023", minutes: 5,
    reduce_only: false, randomize: true, status: "terminated", executed_size: fill.sz };
  const close = { ...fill, time: fill.time + 1, oid: 10, tid: 11, side: "A", startPosition: fill.sz, px: "47000" };
  const venue = {
    async order(oid) {
      assert.equal(oid, String(close.oid));
      return { status: "filled", order: { reduceOnly: true, side: "A", origSz: fill.sz } };
    },
    async get(type) {
      if (placed && rateLimit) {
        cleanup.push(type);
        if (cleanup.length === 1) throw first429;
        if (rateLimit !== "once") throw new Error("HTTP 429 during cleanup");
      }
      switch (type) {
        case "openOrders": case "frontendOpenOrders": return [];
        case "clearinghouseState": return { assetPositions: placed && !closed
          ? [{ position: { coin: "BTC", szi: fill.sz } }] : [] };
        case "twapHistory": return placed ? [{ twapId: 7, time: fill.time, status: { status: plan.status },
          state: { coin: "BTC", side: "B", sz: plan.size, minutes: 5, randomize: true,
            reduceOnly: false, executedSz: fill.sz } }] : [];
        case "userTwapSliceFills": return placed ? [{ twapId: 7, fill }] : [];
        case "userFillsByTime": return closed ? [fill, close] : placed ? [fill] : [];
        default: assert.fail(type);
      }
    },
  };
  const session = {
    instrument, network: networks.testnet, child: true, async start() {},
    async command() {
      if (placed) closeQuotes++;
      const bid = closeQuotes > 1 ? "47000" : closeQuotes && invalidQuote ? "47196.01" : "47196";
      return { exitCode: 0, result: { quote: { instrument_id: instrument, bid_price: bid,
        ask_price: "47197", ts_event: String(BigInt(Date.now()) * 1000000n) } } };
    },
    async query(cmd) {
      if (cmd === "query status") return { state: "ready", execution_connected: true, account_configured: true };
      if (cmd === "query risk") return { max_order_notional: 125, max_market_exposure: 125, max_account_exposure: 125 };
      if (cmd === "query balance") return { balances: [{ currency: "USDC", free: "200" }] };
      if (cmd === "query instrument") return { instrument, product: "perpetual",
        price_increment: "0.1", size_increment: "0.00001" };
      if (cmd === "query orders") return [];
      if (cmd === "query positions") return placed && !closed ? [{ position: { instrument_id: instrument,
        quantity: fill.sz, position_side: "long" } }] : [];
      if (cmd.startsWith("query twap ")) return placed ? [plan] : [];
      if (cmd.startsWith("twap buy ")) {
        placed = true;
        return { ...plan, instrument };
      }
      if (cmd.startsWith("cancel twap ")) {
        assert(!rateLimit, "Fault must fire before the first cancellation");
        return { twap_id: 7 };
      }
      if (cmd === "twap cancel 7 -s BTC") {
        cleanup.push(cmd);
        if (rateLimit === "both") throw new Error("Cancel unavailable");
        return { twap_id: 7 };
      }
      if (cmd.startsWith("limit sell ")) {
        closes.push(cmd);
        if (rejection && closes.length === 1) throw Object.assign(new Error(rejection), { code: rejection });
        if (closeQuotes === 1 && !rateLimit) throw new Error("IOC receipt lost");
        closed = true;
        return { venue_order_id: close.oid };
      }
      assert.fail(cmd);
    },
  };
  if (rateLimit) {
    await assert.rejects(runTwapTestnet({ session, venue, guard() {}, emit(name, data) {
      events.push(name);
      if (name === "twap_placed") {
        // Fail between placement and dispatch, like the controlled QA injection.
        cleanup.push(name);
        throw first429;
      }
      if (name === "twap_cleanup_unverified") warnings.push(data);
    } }), error => error === first429);
    assert.deepEqual(cleanup.slice(0, 3), ["twap_placed", "twap cancel 7 -s BTC", "clearinghouseState"]);
    assert.equal(events.includes("twap_cancel_ack"), rateLimit !== "both");
    assert.equal(events.includes("twap_cancel_unconfirmed"), rateLimit === "both");
    if (rateLimit === "once") {
      assert.deepEqual(warnings, []);
      assert(events.includes("twap_flat"));
      return closes;
    }
    assert.deepEqual(warnings.map(w => w.pendingTwaps), [["7"]]);
    assert.match(warnings[0].warning, /residual BTC exposure/);
    assert(!events.includes("twap_flat"));
    return closes;
  }
  const expected = invalidQuote ? /Invalid bid grid/ : rejection ? { code: rejection } : /IOC receipt lost/;
  await assert.rejects(runTwapTestnet({ session, venue, guard() {}, emit: name => events.push(name) }), expected);
  const canCleanUp = invalidQuote || rejection === "order_rejected" || rejection === "invalid_input";
  assert.equal(events.includes("twap_flat"), canCleanUp);
  return closes;
}

test("TWAP cleanup attempts cancellation before rate-limited public reads and reports residual risk", async () => {
  for (const rateLimit of ["info", "both"]) {
    assert.deepEqual(await twapCleanup({ rateLimit }), []);
  }
});

test("TWAP cleanup verifies the residual and sends one reduce-only IOC when info recovers", async () => {
  assert.deepEqual(await twapCleanup({ rateLimit: "once" }), ["limit sell 0.001 47007 -s BTC --tif ioc --reduce-only"]);
});

test("TWAP cleanup never retries a lost IOC receipt or an unknown outcome", async () => {
  for (const rejection of [undefined, "order_outcome_unknown"]) {
    assert.deepEqual(await twapCleanup({ rejection }), ["limit sell 0.001 47007 -s BTC --tif ioc --reduce-only"]);
  }
});

test("TWAP cleanup refreshes the quote after failed preflight or a definite rejection", async () => {
  const fresh = "limit sell 0.001 46812 -s BTC --tif ioc --reduce-only";
  assert.deepEqual(await twapCleanup({ invalidQuote: true }), [fresh]);
  for (const rejection of ["invalid_input", "order_rejected"]) {
    assert.deepEqual(await twapCleanup({ rejection }), [
      "limit sell 0.001 47007 -s BTC --tif ioc --reduce-only", fresh,
    ]);
  }
});

test("all checks replacement ID, restart, risk denial, IOC and halted reduction", async () => {
  const f = fixture();
  await f.run();
  assert.equal(f.starts.length, 2);
  const life = f.events.find((row) => row.stage === "lifecycle");
  assert.notEqual(life.initialId, life.oid);
  assert.equal(life.oid, "9007199254740994");
  assert(f.commands.includes("cancel " + life.oid));
  assert.deepEqual(f.events.filter((r) => r.stage === "rejection").map((r) => r.code),
    ["risk_order_limit", "risk_market_limit", "trading_halted"]);
  assert.equal(f.events.at(-1).flat, true);
  assert.equal(f.commands.filter((c) => c.startsWith("close ")).length, 1);
});

test("a shared CLOID may resolve to the canceled original across restart, only the replacement is canceled", async () => {
  const f = fixture();
  await f.run("lifecycle");
  const life = f.events.find((row) => row.stage === "lifecycle");
  assert.equal(life.cloid, "0x" + life.initialId.padStart(32, "0"));
  assert.deepEqual(f.commands.filter((cmd) => cmd.startsWith("cancel ")), ["cancel " + life.oid]);
  assert(!f.commands.some((c) => c.includes("ioc") || c.startsWith("close ")));
  assert.equal(f.open().length, 0);
});

test("a CLOID resolving directly to the replacement remains valid", async () => {
  for (const config of [{ cloidLookup: (_, current) => current }, { newCloid: true }]) {
    await fixture(config).run("lifecycle");
  }
});

test("a delayed original cancellation retries the lookup without repeating the amend", async () => {
  let lookups = 0;
  const f = fixture({ cloidLookup: (old) => ++lookups === 1 ? { ...old, status: "open" } : old });
  await f.run("lifecycle");
  assert.equal(lookups, 3); // Two before restart and one after.
  assert.equal(f.commands.filter((cmd) => cmd.startsWith("amend ")).length, 1);
});

test("inconsistent CLOID results fail without adopting other orders", async () => {
  for (const [cloidLookup, expected] of [
    [(old) => ({ ...old, order: { ...old.order, oid: "77" } }), /CLOID.*77.*9007199254740994/],
    [(old) => ({ ...old, status: "open" }), /Timed out.*CLOID/],
    [(old) => ({ ...old, status: "filled" }), /original order/],
    [(old) => ({ ...old, order: { ...old.order, sz: "0.00001" } }), /original order/],
    [(_, current) => ({ ...current, status: "filled" }), /CLOID returned filled/],
  ]) {
    const f = fixture({ cloidLookup });
    await assert.rejects(f.run("lifecycle"), expected);
    assert.deepEqual(f.commands.filter((cmd) => cmd.startsWith("cancel ")), ["cancel 9007199254740994"]);
    assert.equal(f.events.at(-1).confirmed, true);
  }
});

test("preflight rejects active orders and TWAPs before starting execution", async () => {
  for (const config of [{ existing: true }, { twap: true }]) {
    const f = fixture(config);
    await assert.rejects(f.run(), /flat testnet|TWAP/);
    assert.equal(f.starts.length, 0);
  }
});

test("no openings with stale quotes or unconfirmed DMS", async () => {
  for (const config of [{ stale: true }, { dmsBlocked: true, dmsTimeout: "30" }]) {
    const f = fixture(config);
    await assert.rejects(f.run(), /Stale|DMS/);
    assert(!f.commands.some((cmd) => cmd.startsWith("limit")));
  }
});

test("preflight confirms recovery, orders and account positions without trading", async () => {
  const f = fixture();
  await f.run("preflight");
  assert.deepEqual(f.commands, ["query status", "query risk", "query orders", "query positions"]);
  assert.equal(f.events.at(-1).flat, true);
  assert.equal(f.events.at(-1).ordersSubmitted, 0);
  assert.equal(f.events[0].mode, "off");
  assert.equal(f.events.at(-1).dmsEnabled, false);
});

test("preflight fails before trading if the account snapshot is incomplete", async () => {
  const f = fixture();
  const query = f.session.query;
  f.session.query = async (cmd, ...args) => {
    if (cmd === "query positions") throw new Error("Incomplete position snapshot");
    return query(cmd, ...args);
  };
  await assert.rejects(f.run("preflight"), /Incomplete position snapshot/);
  assert.deepEqual(f.commands, ["query status", "query risk", "query orders"]);
  assert(!f.events.some((row) => row.stage === "preflight"));
});

test("DMS rejection is redacted and never triggers an unprotected restart", async () => {
  const f = fixture({ dmsBlocked: true, dmsTimeout: "30" });
  const s = new Session(".", ".", {}, networks.testnet);
  const address = "0x" + "a".repeat(40);
  s.captureDmsError("DMS not confirmed, opening orders blocked until renewal: Cannot set scheduled cancel time until enough volume traded. " + address);
  f.session.dmsError = s.dmsError;
  await assert.rejects(f.run("preflight"), /DMS unconfirmed.*enough volume traded.*\[redacted\]/);
  assert.equal(f.starts.length, 1);
  assert(f.commands.every((cmd) => cmd === "query status"));
  s.captureDmsError("Scheduled cancellation refresh failed; the last deadline may expire: scheduled cancellation request timed out");
  assert.equal(s.dmsError, "scheduled cancellation request timed out");
});

test("only explicit testnet execution can pass the daemon DMS override across restart", async () => {
  const options = { environment: "testnet", execute: true, "dms-timeout-secs": "0" };
  assert.throws(() => runMode({ ...options, environment: "mainnet" }), /testnet/);
  assert.throws(() => runMode({ ...options, execute: false }), /testnet/);
  for (const value of ["", "00", "-1", "14", "15.5"]) {
    assert.throws(() => runMode({ ...options, "dms-timeout-secs": value }), /dms-timeout/);
  }
  assert.equal(runMode({ ...options, case: "preflight" }), "preflight");
  for (const dmsTimeout of ["0", "15", "30"]) {
    const f = fixture({ dmsTimeout });
    await f.run("lifecycle");
    assert.equal(f.starts.length, 2);
    assert.equal(f.events[0].mode, dmsTimeout === "0" ? "off" : "required");
    assert.equal(f.events[0].timeoutSeconds, Number(dmsTimeout));
  }
});

test("lost acknowledgment cannot trigger another submission or guessed cancellation", async () => {
  const f = fixture({ drop: true });
  await assert.rejects(f.run("lifecycle"), /ack lost/);
  assert.equal(f.commands.filter((cmd) => cmd.startsWith("limit")).length, 1);
  assert(!f.commands.some((cmd) => cmd.startsWith("cancel")));
  assert(f.events.at(-1).manualReview);
});

test("cleanup cancels only confirmed owned orders when another client trades", async () => {
  const f = fixture({ foreign: true });
  await assert.rejects(f.run("lifecycle"), /Unexpected open orders/);
  assert.equal(f.open().length, 1);
  assert.equal(f.open()[0].origSz, "0.001");
  assert(f.events.at(-1).manualReview);
});

test("a missing close receipt is never retried", async () => {
  const f = fixture({ dropClose: true });
  await assert.rejects(f.run("roundtrip"), /close outcome unknown/);
  assert(f.events.at(-1).manualReview);
  assert.equal(f.commands.filter((c) => c.startsWith("close ")).length, 1);
});

test("unattributed fills prevent automatic close", async () => {
  const f = fixture({ otherFill: true });
  await assert.rejects(f.run("roundtrip"), /Unattributed fill/);
  assert(!f.commands.some((c) => c.startsWith("close ")));
  assert(f.events.at(-1).manualReview);
});

test("restart failure retries only to cancel a known order", async () => {
  const f = fixture({ restartFailure: true });
  await assert.rejects(f.run("lifecycle"), /restart failed/);
  assert.equal(f.starts.length, 3);
  assert.equal(f.open().length, 0);
  assert.equal(f.commands.filter((cmd) => cmd.startsWith("limit")).length, 1);
  assert.equal(f.events.at(-1).confirmed, true);
});

test("partial IOC fails the scenario but reduces only the verified fill", async () => {
  const f = fixture({ partial: true });
  await assert.rejects(f.run("roundtrip"), /IOC not fully filled/);
  assert.deepEqual(f.commands.filter((cmd) => cmd.startsWith("close ")), ["close 0.00005"]);
  assert.equal(f.events.at(-1).confirmed, true);
});

test("venue-only resting order does not count as successful restart recovery", async () => {
  const f = fixture({ missingOrder: true });
  await assert.rejects(f.run("lifecycle"), /matching local open order/);
  assert.equal(f.open().length, 0);
  assert.equal(f.events.at(-1).confirmed, true);
});
