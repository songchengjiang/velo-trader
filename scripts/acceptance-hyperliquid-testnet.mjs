import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createReadStream, existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { hrtime } from "node:process";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify, parseArgs } from "node:util";

const repo = resolve(dirname(fileURLToPath(import.meta.url)), "..");
const exec = promisify(execFile);
const credentials = ["HYPERLIQUID_TESTNET_PK", "HYPERLIQUID_ACCOUNT_ADDRESS"];
const market = "BTC-USD-PERP.HYPERLIQUID";
const closedStatuses = /filled$|cancell?ed$|rejected$/i;
const twapTerminal = /^(terminated|finished|error|cancell?ed)$/i;
const siblingCanceled = (status) => /^siblingfilledcancell?ed$/i.test(status ?? "");
const cases = ["lifecycle", "twap", "protection"];
const identifier = (value) => {
  const text = String(value ?? "");
  return /^(?:[1-9][0-9]*|0x[0-9a-f]{32})$/i.test(text) ? text : null;
};
const numeric = (value) => Number.parseFloat(String(value ?? ""));
const filledQuantity = (row) => {
  if (!row?.order) return 0;
  const total = numeric(row.order.origSz);
  if (row.status === "filled") return total;
  const remaining = numeric(row.order.sz);
  return Number.isFinite(total - remaining) ? Math.max(0, total - remaining) : 0;
};

function latestTwaps(rows) {
  const latest = new Map();
  for (const row of rows) {
    const id = identifier(row.twap_id) ?? Symbol();
    const previous = latest.get(id);
    if (!previous || Number(row.ts_ms) > Number(previous.ts_ms)
      || (row.ts_ms === previous.ts_ms && twapTerminal.test(row.status))) {
      latest.set(id, row);
    }
  }
  return Array.from(latest.values());
}

const { values: args } = parseArgs({
  options: {
    execute: { type: "boolean", default: false },
    help: { type: "boolean", default: false },
    "bin-dir": { type: "string", default: join(repo, "target", "debug") },
    "protection-wait-seconds": { type: "string", default: "180" },
    case: { type: "string", default: "all" },
    "verify-evidence": { type: "string" },
  },
});
function redact(text) {
  return String(text).replace(/(?:0x)?(?:[a-f0-9]{64,}|[a-f0-9]{40})(?![a-f0-9])/gi, "[redacted]")
    .replace(/[\x00-\x1f]/g, " ").slice(0, 700);
}

function readEnvironment(keys) {
  const source = join(repo, ".env");
  const lines = existsSync(source)
    ? readFileSync(source, "utf8").replace(/^\uFEFF/, "").split(/\r?\n/).reverse()
    : [];
  const env = {};
  for (const key of keys) {
    const line = lines.find((row) => row.includes("=") && row.split("=", 1)[0].trim() === key);
    const value = (process.env[key] ?? line?.slice(line.indexOf("=") + 1) ?? "").trim();
    if (!value) throw new Error(`Configure ${key} for the authorized test account`);
    env[key] = value;
  }
  return env;
}

function nativeJson(text) {
  // Venue IDs are u64. JSON.parse exposes literal text before JS number rounding.
  return JSON.parse(text, (_key, value, context) =>
    typeof value === "number" && !Number.isSafeInteger(value) && /^\d+$/.test(context?.source)
      ? context.source
      : value,
  );
}

async function sha256(path) {
  const digest = createHash("sha256");
  for await (const chunk of createReadStream(path)) digest.update(chunk);
  return digest.digest("hex");
}

function processExit(code, signal) {
  if (signal) return `signal ${signal}`;
  if (process.platform !== "win32" || !Number.isInteger(code) || code < 0x80000000) return `exit ${code}`;
  const hex = `0x${code.toString(16).toUpperCase()}`;
  switch (code) {
    case 0xC0000135: return `exit ${hex} (required DLL missing)`;
    case 0xC0000139: return `exit ${hex} (DLL entry point missing; rebuild and use matching binaries)`;
    default: return `exit ${hex}`;
  }
}

class Session {
  constructor(bin, cwd, env) {
    this.bin = bin;
    this.cwd = cwd;
    this.env = env;
    this.cliEnv = { ...env };
    for (const key of credentials) delete this.cliEnv[key];
    this.records = [];
    this.stdoutLines = 0;
    this.waiters = new Set();
  }

  binary(name) {
    return join(this.bin, process.platform === "win32" ? `${name}.exe` : name);
  }

  async start() {
    this.records = [];
    this.stdoutLines = 0;
    this.stderr = "";
    this.exit = null;
    this.child = spawn(this.binary("velod"), [
      "--environment", "testnet", "--execute", "--shutdown-on-stdin-eof",
    ], { cwd: this.cwd, env: this.env, windowsHide: true });
    this.child.stdin.on("error", () => {});
    this.child.stderr.setEncoding("utf8").on("data", (part) => {
      this.stderr = (this.stderr + part).slice(-2500);
    });
    this.finished = once(this.child, "close").then(
      ([code, signal]) => { this.exit = processExit(code, signal); },
      (error) => { this.exit = error.message; },
    ).finally(() => this.notify());
    const lines = createInterface({ input: this.child.stdout });
    lines.on("line", (line) => {
      this.stdoutLines += 1;
      try { this.records.push(nativeJson(line)); } catch { return; }
      this.notify();
    });
    await this.wait(0, (row) => row.event === "testnet_execution_ready", 75_000, "testnet startup");
  }

  notify() {
    for (const notify of this.waiters) notify();
  }

  wait(start, predicate, timeoutMs, label) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const events = this.records.slice(-3).map((row) => redact(row.event)).join(", ") || "none";
        const diagnostic = this.stderr ? `; stderr: ${redact(this.stderr)}` : "";
        settle(new Error(`${label} timed out (${this.stdoutLines} stdout lines; recent events: ${events}${diagnostic})`));
      }, timeoutMs);
      const check = () => {
        const reply = this.records.slice(start).find(predicate);
        if (reply) settle(null, reply);
        else if (this.exit) settle(new Error(`${label}: ${this.exit} ${redact(this.stderr)}`));
      };
      const settle = (error, result) => {
        clearTimeout(timer);
        this.waiters.delete(check);
        if (error) reject(error);
        else resolve(result);
      };
      this.waiters.add(check);
      check();
    });
  }

  async command(expression, selected = true) {
    const start = this.records.length;
    let output;
    let exitCode = 0;
    try {
      const instrument = selected ? ["--instrument", "BTC"] : [];
      output = await exec(this.binary("velo"), [
        "--environment", "testnet", ...instrument, expression,
      ], { cwd: this.cwd, env: this.cliEnv, windowsHide: true, timeout: 38_000 });
    } catch (error) {
      output = error;
      exitCode = typeof error.code === "number" ? error.code : -1;
    }
    const reply = await this.wait(start, (row) => ["command_result", "command_error"].includes(row.event),
      4_000, expression);
    if (reply.event === "command_error") {
      const error = new Error(`${expression}: ${reply.error.code}: ${redact(reply.error.message)}`);
      error.code = reply.error.code;
      throw error;
    }
    assert.equal(reply.simulated, false, "CLI reply must come from testnet execution");
    return { result: reply.result, exitCode, stdout: output.stdout };
  }

  async query(expression, kind) {
    const { result, exitCode } = await this.command(expression);
    assert.equal(exitCode, 0, `${expression}: CLI reported failure`);
    assert.equal(result.exchange?.kind, kind, `${expression}: unexpected response`);
    return result.exchange.data;
  }

  async stop() {
    if (!this.child || this.exit) return;
    this.child.stdin.end();
    const timer = setTimeout(() => { if (!this.exit) this.child.kill(); }, 4_000);
    try { await this.finished; } finally { clearTimeout(timer); }
  }
}

async function main() {
  const timeout = Number(args["protection-wait-seconds"]);
  assert(Number.isInteger(timeout) && timeout >= 1 && timeout <= 900, "Invalid protection wait");
  assert(args.case === "all" || cases.includes(args.case), "Unknown case");
  const allowed = args.case === "all" ? cases : [args.case];
  const env = { ...process.env, ...readEnvironment(credentials),
    VELO_IPC_NAMESPACE: `hl-acceptance-${randomUUID()}` };
  const { stdout: rustLib } = await exec("rustc", ["--print", "target-libdir"]);
  const sep = process.platform === "win32" ? ";" : ":";
  const libVar = process.platform === "win32" ? "Path"
    : process.platform === "darwin" ? "DYLD_LIBRARY_PATH" : "LD_LIBRARY_PATH";
  const inheritedKey = Object.keys(env).find((key) => key.toLowerCase() === libVar.toLowerCase()) ?? libVar;
  env[inheritedKey] = [rustLib.trim(), resolve(args["bin-dir"]), env[inheritedKey]].filter(Boolean).join(sep);

  const target = join(repo, "target");
  mkdirSync(target, { recursive: true });
  const cwd = mkdtempSync(join(target, "hl-acceptance-"));
  const evidencePath = join(cwd, "acceptance.json");
  const session = new Session(resolve(args["bin-dir"]), cwd, env);
  const library = process.platform === "win32" ? "engine_dylib.dll"
    : process.platform === "darwin" ? "libengine_dylib.dylib" : "libengine_dylib.so";
  const [{ stdout: version }, { stdout: status }, cliHash, serviceHash, engineHash] = await Promise.all([
    exec("git", ["rev-parse", "HEAD"], { cwd: repo }),
    exec("git", ["status", "--porcelain"], { cwd: repo }),
    sha256(session.binary("velo")),
    sha256(session.binary("velod")),
    sha256(join(session.bin, library)),
  ]);
  const evidence = { environment: "testnet", venue: "Hyperliquid", instrument: market,
    revision: version.trim(), worktreeDirty: status.trim() !== "",
    binarySha256: { velo: cliHash, velod: serviceHash, engine: engineHash },
    startedAt: new Date().toISOString(), results: [] };
  const save = () => writeFileSync(evidencePath, JSON.stringify(evidence, null, 2) + "\n");
  const emit = (stage, fields) => {
    const row = { stage, at: new Date().toISOString(), ...fields };
    evidence.results.push(row);
    save();
    console.log(JSON.stringify(row));
  };
  save();
  console.log(JSON.stringify({ evidence: evidencePath }));
  let interrupted = false;
  for (const signal of ["SIGINT", "SIGTERM"]) process.once(signal, () => { interrupted = true; });

  const guard = () => assert(!interrupted, "Interrupted");
  async function snapshot() {
    const positions = await session.query("query positions", "position_details");
    const active = await session.query("query orders", "orders");
    const twap = await session.query("query twap", "twap_history");
    return {
      positions: positions.map((row) => row.position ?? row).filter((row) => numeric(row.quantity) !== 0),
      active,
      twap,
    };
  }
  const flat = (s) => s.positions.length === 0 && s.active.length === 0
    && latestTwaps(s.twap).every((row) => twapTerminal.test(row.status));

  try {
    await session.start();
    const baseline = await snapshot();
    assert(flat(baseline), "Preflight requires flat BTC, no BTC orders and only terminal BTC TWAPs");
    const instrument = await session.query("query instrument", "instrument");
    assert.equal(instrument.instrument, market);
    const sizeStep = String(instrument.size_increment);
    const decimals = sizeStep.split(".")[1]?.length ?? 0;
    const step = numeric(sizeStep);
    assert(Number.isFinite(step) && step > 0, "BTC size increment unavailable");
    const account = await session.query("query balance", "account");
    const balance = account.balances?.find((row) => row.currency === "USDC");
    assert(numeric(balance?.free) >= (allowed.includes("twap") ? 125 : 30),
      "Preflight free testnet USDC is below the case ceiling");
    const status = await session.command("query status", false).catch((error) => ({ error: error.code }));
    const pending = await session.command("query pending", false).catch((error) => ({ error: error.code }));
    const statusData = status.result?.exchange?.data;
    const pendingData = pending.result?.exchange?.data;
    emit("preflight", { flat: true, sizeStep,
      status: statusData ? {
        state: statusData.state ?? statusData.recovery_state,
        connected: statusData.execution_connected,
        pendingCount: statusData.pending_count,
        nativeUnconfirmedCount: statusData.native_unconfirmed_count,
      } : status.error ?? null,
      pending: Array.isArray(pendingData) ? pendingData.length
        : pendingData?.orders?.length ?? pending.error ?? null });

    function sizeFor(notional, price, cap) {
      const quantity = (Math.ceil(notional / price / step) * step).toFixed(decimals);
      assert(numeric(quantity) * price <= cap, "Minimum quantity exceeds test ceiling");
      return quantity;
    }

    async function quote() {
      const { result, exitCode } = await session.command("query quote");
      assert.equal(exitCode, 0);
      const tick = result.quote;
      const bid = numeric(tick?.bid_price);
      const ask = numeric(tick?.ask_price);
      const age = Date.now() - Number(tick?.ts_event) / 1e6;
      assert(bid > 0 && ask >= bid && age >= -3000 && age <= 15_000, "Stale or invalid BTC quote");
      return { bid, ask };
    }

    for (const name of allowed) {
      guard();
      const before = await snapshot();
      assert(flat(before), `Account is no longer flat before ${name}`);
      const own = new Map();
      let twapId;
      let buySize = 0;
      const caseStarted = Date.now() - 2_000;
      const notes = {};
      const expressions = [];
      let twapAttempt;
      const monitor = async (resolveState, seconds, waitMs = 500) => {
        const deadline = hrtime.bigint() + BigInt(seconds) * 1_000_000_000n;
        do {
          guard();
          const result = await resolveState();
          if (result) return result;
          await sleep(waitMs);
        } while (hrtime.bigint() < deadline);
        return null;
      };
      const byId = (id) => session.query(`query order ${id}`, "order_status");
      const twaps = () => session.query("query twap", "twap_history");
      const active = () => session.query("query orders", "orders");
      const remember = (value, role = "unknown") => {
        const id = identifier(value);
        if (id) own.set(id, role);
        return id;
      };
      let error;
      let passed = false;
      try {
        const { bid, ask } = await quote();
        if (name === "lifecycle") {
          const price = Math.floor(bid * 0.96);
          const quantity = sizeFor(12, price, 30);
          const expression = `limit buy ${quantity} at ${price} tif alo`;
          expressions.push(expression);
          const receipt = await session.query(expression, "order");
          const oid = remember(receipt.venue_order_id, "buy");
          assert(oid, "Missing lifecycle order ID");
          const first = await monitor(async () => {
            const row = await byId(oid);
            return row?.order?.cloid ? row : null;
          }, 8);
          assert.equal(first?.status, "open", "Order did not rest on the venue");
          const cloid = remember(first.order.cloid, "buy");
          assert(cloid, "Missing lifecycle CLOID");
          buySize = Math.max(buySize, filledQuantity(first));
          await session.stop();
          await session.start();
          const recovered = await byId(cloid);
          assert.equal(identifier(recovered?.order?.oid), oid, "Restart changed venue ID");
          const open = await active();
          assert.deepEqual(open.map((row) => identifier(row.venue_order_id)), [oid],
            "Expected the same single open order after restart");
          await session.query(`cancel ${oid}`, "cancel");
          const final = await monitor(async () => {
            const row = await byId(cloid);
            return /cancell?ed$/i.test(row?.status ?? "") ? row : null;
          }, 10);
          assert(final, "Lifecycle cancel terminal status was not confirmed");
          buySize = Math.max(buySize, filledQuantity(final));
          Object.assign(notes, { oid, cloid, price, quantity, restarted: true, venueStatus: final.status });
          passed = true;
        } else if (name === "twap") {
          const quantity = sizeFor(105, ask, 125);
          twapAttempt = { quantity, earliest: Date.now() - 1000,
            baseline: new Set(before.twap.map((row) => identifier(row.twap_id))) };
          const reply = await session.query(`twap buy ${quantity} over 5`, "twap_placed");
          twapId = identifier(reply.twap_id);
          assert(twapId, "Missing TWAP ID");
          Object.assign(notes, { twapId, quantity, accepted: true });
          emit("twap_accepted", notes);
          const cancel = await session.query(`cancel twap ${twapId}`, "twap_cancel");
          assert.equal(identifier(cancel.twap_id), twapId);
          const final = await monitor(async () =>
            (await twaps()).find((row) => identifier(row.twap_id) === twapId && twapTerminal.test(row.status)), 14);
          assert(final, "TWAP ID did not appear with terminal history");
          buySize = numeric(final.executed_size);
          Object.assign(notes, { venueStatus: final.status, executed: final.executed_size });
          assert(/terminat|cancel/i.test(final.status), "TWAP terminal state did not indicate cancellation");
          passed = true;
        } else {
          // Use a marketable GTC entry to exercise the actual native linked group.
          const mark = await testnetMark();
          const { ask } = await quote();
          const price = Math.ceil(ask * 1.0002);
          const quantity = sizeFor(12, price, 30);
          const sl = Math.floor(Math.min(mark, price) * 0.9997);
          const tp = Math.ceil(Math.max(mark, price) * 1.0003);
          assert(sl > 0 && sl < price && tp > price, "Invalid protection levels");
          const expression = `limit buy ${quantity} at ${price} sl ${sl} tp ${tp}`;
          expressions.push(expression);
          const response = await session.command(expression);
          assert.equal(response.result.exchange?.kind, "protected_entry");
          const receipt = response.result.exchange.data;
          const entryId = remember(receipt.entry_cloid, "buy");
          remember(receipt.entry?.venue_order_id, "buy");
          buySize = numeric(receipt.entry?.filled_qty) || 0;
          const legs = receipt.legs.map((leg) => {
            remember(leg.order?.venue_order_id, leg.kind);
            return { kind: leg.kind, cloid: remember(leg.cloid, leg.kind),
              state: leg.state, trigger: leg.trigger_price };
          });
          Object.assign(notes, { entryId, entryOid: identifier(receipt.entry?.venue_order_id),
            price, quantity, mark, sl, tp, legs });
          emit("protection_placed", notes);
          assert(entryId && legs.length === 2 && legs.every((leg) => leg.cloid),
            "Native bracket receipt lacks linked orders");
          const filled = await monitor(async () => {
            const entry = await byId(entryId);
            buySize = Math.max(buySize, filledQuantity(entry));
            return entry?.status === "filled" ? entry : null;
          }, 20);
          assert(filled, "Native bracket parent did not fully fill during entry window");
          notes.entryStatus = filled.status;
          const terminal = await monitor(async () => {
            const states = [];
            for (const leg of legs) {
              const row = await byId(leg.cloid);
              remember(row?.order?.oid, leg.kind);
              states.push({ ...leg, oid: identifier(row?.order?.oid), status: row?.status ?? "unconfirmed" });
            }
            notes.lastStates = states;
            const sibling = states.find((row) => siblingCanceled(row.status));
            const triggered = states.find((row) => row.kind !== sibling?.kind);
            if (!sibling || !triggered) return null;
            if (triggered.status === "filled") return { triggered, sibling };
            if (triggered.status !== "triggered" || !triggered.oid) return null;
            const fills = await session.query(`query fills from ${caseStarted}`, "fills");
            const matching = fills.filter((fill) => identifier(fill.venue_order_id) === triggered.oid
              && String(fill.order_side).toLowerCase() === "sell");
            const executed = matching.reduce((quantity, fill) => quantity + numeric(fill.last_qty), 0);
            return Math.abs(executed - numeric(quantity)) < step / 10
              ? { triggered, sibling, fillIds: matching.map((fill) => fill.trade_id) }
              : null;
          }, timeout, 2_000);
          if (terminal) {
            Object.assign(notes, terminal);
            passed = true;
          } else {
            notes.reason = "Natural market movement did not produce a confirmed fill and sibling cancellation in the window";
          }
        }
      } catch (failure) {
        error = failure;
      }

      try {
        // A dropped CLI reply may still have a venue CLOID in this run's journal.
        if (expressions.length && existsSync(join(cwd, ".velo-testnet.sqlite3"))) {
          const { DatabaseSync } = await import("node:sqlite");
          const database = new DatabaseSync(join(cwd, ".velo-testnet.sqlite3"), { readOnly: true });
          try {
            for (const expression of expressions) {
              for (const row of database.prepare("SELECT cloid FROM order_intents WHERE intent = ?").all(expression)) {
                if (!own.has(row.cloid)) remember(row.cloid);
              }
            }
          } finally { database.close(); }
        }
        if (twapAttempt) {
          if (!twapId) {
            const candidates = (await twaps()).filter((row) => {
              const id = identifier(row.twap_id);
              return id && !twapAttempt.baseline.has(id) && /buy/i.test(row.side)
                && !row.reduce_only && numeric(row.size) === numeric(twapAttempt.quantity)
                && Number(row.ts_ms) >= twapAttempt.earliest && row.minutes === 5;
            });
            assert(candidates.length <= 1, "Cannot uniquely attribute a TWAP to this run");
            twapId = identifier(candidates[0]?.twap_id);
          }
          if (twapId) {
            let final = (await twaps()).find((row) => identifier(row.twap_id) === twapId
              && twapTerminal.test(row.status));
            if (!final) {
              await session.command(`cancel twap ${twapId}`).catch(() => {});
              for (let attempt = 0; attempt < 5 && !final; attempt++) {
                await sleep(700);
                final = (await twaps()).find((row) => identifier(row.twap_id) === twapId
                  && twapTerminal.test(row.status));
              }
            }
            assert(final, `Unconfirmed TWAP termination for ${twapId}`);
            buySize = Math.max(buySize, numeric(final.executed_size));
          }
        }
        const ownedVenueIds = new Set();
        for (const [id, role] of own) {
          let row = await byId(id);
          if (row && !closedStatuses.test(row.status)) {
            await session.command(`cancel ${id}`).catch(() => {});
            row = await byId(id);
          }
          if (row && (role === "buy" || row.order?.side === "B")) {
            buySize = Math.max(buySize, filledQuantity(row));
          }
          const venueId = identifier(row?.order?.oid);
          if (venueId) ownedVenueIds.add(venueId);
        }
        let settled = await snapshot();
        assert.equal(settled.active.length, 0, "An open BTC order remains after exact-ID cancellation");
        assert(latestTwaps(settled.twap).every((row) => twapTerminal.test(row.status)),
          "An unclear or active BTC TWAP remains");
        if (settled.positions.length > 0 && twapId) {
          const slices = await testnetInfo(JSON.stringify({
            type: "userTwapSliceFills", user: env.HYPERLIQUID_ACCOUNT_ADDRESS,
          }));
          for (const { twapId: parentId, fill } of slices) {
            const id = identifier(fill?.oid);
            if (identifier(parentId) === twapId && fill?.coin === "BTC" && id) ownedVenueIds.add(id);
          }
        }
        for (let attempt = 0; settled.positions.length > 0 && attempt < 3; attempt++) {
          assert.equal(settled.positions.length, 1, "Unattributed position shape");
          const [position] = settled.positions;
          const quantity = numeric(position.quantity);
          assert(/long/i.test(position.position_side) && quantity <= buySize + step / 10 && quantity > 0,
            "Residual position exceeds the verified quantity from this run");
          const fills = await session.query(`query fills from ${caseStarted}`, "fills");
          assert(fills.length < 50 && fills.every((fill) => ownedVenueIds.has(identifier(fill.venue_order_id))),
            "Residual position includes unverified or incomplete fill history; no cleanup trade was sent");
          const ownedNet = fills.reduce((total, fill) => {
            const direction = String(fill.order_side).toLowerCase();
            assert(["buy", "sell"].includes(direction) && numeric(fill.last_qty) > 0, "Invalid fill in cleanup evidence");
            return total + (direction === "buy" ? 1 : -1) * numeric(fill.last_qty);
          }, 0);
          assert(Math.abs(ownedNet - quantity) < step / 10,
            "Residual position does not match the fills from this run; no cleanup trade was sent");
          const cleanupOrder = await session.query(`sell ${quantity.toFixed(decimals)} slippage 50bps reduce`, "order");
          const cleanupId = remember(cleanupOrder.venue_order_id, "cleanup");
          if (cleanupId) ownedVenueIds.add(cleanupId);
          await sleep(500);
          settled = await snapshot();
        }
        assert(flat(settled), "Final BTC state is not flat");
        notes.cleanup = { flat: true, openOrders: 0, activeTwaps: 0, orderIds: [...own.keys()], twapId };
      } catch (failure) {
        notes.cleanup = { flat: false, error: redact(failure.message), orderIds: [...own.keys()], twapId };
        error = error ? new Error(`${error.message}; cleanup: ${failure.message}`) : failure;
      }
      const status = error ? "failed" : passed ? "passed" : "incomplete";
      emit(name, { status, ...notes, ...(error ? { error: redact(error.message) } : {}) });
      if (error) throw error;
      if (!passed) process.exitCode = 2;
    }
  } catch (error) {
    emit("run_error", { error: redact(error.message) });
    throw error;
  } finally {
    await session.stop();
    evidence.finishedAt = new Date().toISOString();
    save();
  }
}

async function testnetInfo(body) {
  const response = await fetch("https://api.hyperliquid-testnet.xyz/info", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body,
    signal: AbortSignal.timeout(7_000),
  });
  assert(response.ok, `Public testnet info query returned HTTP ${response.status}`);
  return nativeJson(await response.text());
}

async function testnetMark() {
  const [meta, contexts] = await testnetInfo(JSON.stringify({ type: "metaAndAssetCtxs" }));
  const index = meta.universe.findIndex((asset) => asset.name === "BTC");
  const mark = numeric(contexts[index]?.markPx);
  assert(mark > 0 && Number.isFinite(mark), "Testnet BTC mark price is unavailable");
  return mark;
}

async function verifyEvidence() {
  assert(!args.execute, "Choose either live acceptance or read-only verification");
  const evidence = nativeJson(readFileSync(resolve(args["verify-evidence"]), "utf8"));
  assert(evidence.environment === "testnet" && evidence.instrument === market,
    "Expected BTC testnet acceptance evidence");
  const accountKey = credentials[1];
  const user = readEnvironment([accountKey])[accountKey];
  const get = (type, params = {}) => testnetInfo(JSON.stringify({ type, user, ...params }));
  async function orderStatus(id) {
    assert(identifier(id), "Evidence contains an invalid venue ID");
    const payload = JSON.stringify({ type: "orderStatus", user, oid: id });
    const response = await testnetInfo(payload.replace(/"oid":"([1-9][0-9]*)"\}$/, '"oid":$1}'));
    return response.status === "order" && response.order.order.coin === "BTC" ? response.order : null;
  }

  const checks = [];
  const appendOrd = async (role, id, status, quantity) => {
    const row = await orderStatus(id);
    const observed = row?.status ?? "unknown";
    checks.push({ role, id, expected: status, observed, quantity: row?.order.origSz ?? null,
      matches: observed === status && (quantity == null || numeric(row?.order.origSz) === numeric(quantity)) });
  };
  for (const item of evidence.results) {
    if (item.stage === "lifecycle" && item.oid && ["passed", "canceled"].includes(item.status)) {
      await appendOrd("limit", item.oid, item.venueStatus ?? "canceled", item.quantity);
    }
    if (item.stage === "twap" && item.twapId && (item.status === "passed" || twapTerminal.test(item.status))) {
      const seen = (await directTwaps()).find((row) => identifier(row.twap_id) === item.twapId);
      const observed = seen?.status ?? "unknown";
      checks.push({ role: "twap", id: item.twapId, expected: item.venueStatus ?? "terminated",
        observed, quantity: seen?.size ?? null,
        matches: /terminat|cancel/i.test(observed) && numeric(seen?.size) === numeric(item.quantity) });
    }
    if (item.stage === "protection" && item.status === "passed") {
      if (item.entryOid) await appendOrd("parent", item.entryOid, "filled", item.quantity);
      for (const leg of [item.triggered, item.sibling]) {
        assert(leg, "Missing linked protective order evidence");
        await appendOrd(leg.kind, leg.oid ?? leg.cloid, leg.status, item.quantity);
      }
    }
  }
  assert(checks.length > 0, "Evidence has no successful scenarios to verify");
  async function directTwaps() {
    const history = await get("twapHistory");
    return latestTwaps(history.filter((row) => row.state.coin === "BTC").map((row) => ({
      twap_id: row.twapId, status: row.status.status, size: row.state.sz, ts_ms: row.time,
    })));
  }
  const info = await get("clearinghouseState");
  const balance = info.assetPositions.find((row) => row.position.coin === "BTC")?.position.szi ?? "0";
  const open = (await get("openOrders")).filter((row) => row.coin === "BTC").length;
  const activeTwaps = (await directTwaps()).filter((row) => !twapTerminal.test(row.status)).length;
  const flat = numeric(balance) === 0 && open === 0 && activeTwaps === 0;
  console.log(JSON.stringify({ source: "Hyperliquid public testnet info", checks,
    final: { position: balance, openOrders: open, activeTwaps, flat } }, null, 2));
  if (checks.some((check) => !check.matches) || !flat) process.exitCode = 1;
}

if (args.help || (!args.execute && !args["verify-evidence"])) {
  console.log(
    "node scripts/acceptance-hyperliquid-testnet.mjs --execute [--bin-dir <path>] " +
    "[--case all|lifecycle|twap|protection] [--protection-wait-seconds <1..900>]\n" +
    "node scripts/acceptance-hyperliquid-testnet.mjs --verify-evidence <acceptance.json>",
  );
  process.exitCode = args.help ? 0 : 1;
} else {
  await (args["verify-evidence"] ? verifyEvidence() : main()).catch((error) => {
    console.error(redact(error.message));
    process.exitCode = 1;
  });
}
