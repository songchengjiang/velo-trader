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
export const networks = {
  testnet: {
    name: "testnet", envFile: ".env",
    credentials: ["HYPERLIQUID_TESTNET_PK", "HYPERLIQUID_ACCOUNT_ADDRESS"],
    infoUrl: "https://api.hyperliquid-testnet.xyz/info",
    httpOverrideEnv: "VELO_TESTNET_HTTP_URL",
    evidencePrefix: "hl-acceptance-",
  },
  mainnet: {
    name: "mainnet", envFile: ".env.mainnet",
    credentials: ["HYPERLIQUID_PK", "HYPERLIQUID_MAINNET_ACCOUNT_ADDRESS"],
    infoUrl: "https://api.hyperliquid.xyz/info",
    evidencePrefix: "hl-mainnet-acceptance-",
  },
};
const credentialKeys = Object.values(networks).flatMap((network) => network.credentials);
const market = "BTC-USD-PERP.HYPERLIQUID";
const closedStatuses = /filled$|cancell?ed$|rejected$/i;
const twapTerminal = /^(terminated|finished|error|cancell?ed)$/i;
const siblingCanceled = (status) => /^siblingfilledcancell?ed$/i.test(status ?? "");
const cases = ["lifecycle", "twap", "protection"];
const riskLimits = { maxOrderNotional: 20, maxMarketExposure: 25 };
const marketOrderCeiling = 15;
const mainnetOrderCeiling = 16;
const mainnetRiskLimits = { maxOrderNotional: 14, maxMarketExposure: 21 };
const identifier = (value) => {
  const text = String(value ?? "");
  return /^(?:[1-9][0-9]*|0x[0-9a-f]{32})$/i.test(text) ? text : null;
};
const numeric = (value) => Number.parseFloat(String(value ?? ""));
const filledQuantity = (row) => {
  if (!row?.order) return 0;
  const total = numeric(row.order.origSz);
  const remaining = numeric(row.order.sz);
  if (Number.isFinite(total) && Number.isFinite(remaining)) return Math.max(0, total - remaining);
  return row.status === "filled" && Number.isFinite(total) ? total : 0;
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

const isMainModule = Boolean(
  process.argv[1] && resolve(fileURLToPath(import.meta.url)) === resolve(process.argv[1]),
);
const { values: args } = isMainModule
  ? parseArgs({
    options: {
      execute: { type: "boolean", default: false },
      help: { type: "boolean", default: false },
      environment: { type: "string", default: "testnet" },
      "bin-dir": { type: "string", default: join(repo, "target", "debug") },
      "protection-wait-seconds": { type: "string", default: "180" },
      case: { type: "string", default: "all" },
      instrument: { type: "string" },
      "verify-evidence": { type: "string" },
    },
  })
  : { values: {} };
function redact(text) {
  return String(text).replace(/(?:0x)?(?:[a-f0-9]{64,}|[a-f0-9]{40})(?![a-f0-9])/gi, "[redacted]")
    .replace(/[\x00-\x1f]/g, " ").slice(0, 700);
}

function selectedNetwork() {
  assert(Object.hasOwn(networks, args.environment), "Expected --environment testnet or mainnet");
  return networks[args.environment];
}

function readEnvironment(network, keys = network.credentials) {
  const source = join(repo, network.envFile);
  const lines = existsSync(source)
    ? readFileSync(source, "utf8").replace(/^\uFEFF/, "").split(/\r?\n/).reverse()
    : [];
  const env = {};
  for (const key of keys) {
    const line = lines.find((row) => row.includes("=") && row.split("=", 1)[0].trim() === key);
    const value = (process.env[key] ?? line?.slice(line.indexOf("=") + 1) ?? "").trim();
    if (!value) throw new Error(`Configure ${key} for the authorized ${network.name} account`);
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

export class Session {
  constructor(bin, cwd, env, network, instrument = market) {
    this.bin = bin;
    this.cwd = cwd;
    this.env = env;
    this.network = network;
    this.instrument = instrument;
    this.cliEnv = { ...env };
    for (const key of credentialKeys) delete this.cliEnv[key];
    this.startupArgs = [];
    this.records = [];
    this.stdoutLines = 0;
    this.waiters = new Set();
  }

  binary(name) {
    return join(this.bin, process.platform === "win32" ? `${name}.exe` : name);
  }

  async start(extraArgs) {
    if (extraArgs !== undefined) this.startupArgs = [...extraArgs];
    this.records = [];
    this.stdoutLines = 0;
    this.stderr = "";
    this.child = spawn(this.binary("velod"), [
      "--environment", this.network.name, "--shutdown-on-stdin-eof",
      ...this.startupArgs,
    ], { cwd: this.cwd, env: this.env, windowsHide: true });
    this.exit = null;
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
    try {
      await this.wait(0, (row) => row.event === "process_ready",
        75_000, `${this.network.name} read-only startup`);
      const connectStart = this.records.length;
      const { result, exitCode } = await this.command("connect", false, 45_000);
      assert.equal(exitCode, 0, `${this.network.name} connect: CLI reported failure`);
      assert.equal(result.exchange?.kind, "account_connection", `${this.network.name} connect: unexpected response`);
      assert.equal(result.exchange?.data?.connected, true, `${this.network.name} connect: execution did not activate`);
      await this.wait(connectStart, (row) => row.event === `${this.network.name}_execution_ready`,
        75_000, `${this.network.name} execution activation`);
    } catch (error) {
      await this.stop();
      throw error;
    }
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

  async command(expression, selected = true, timeoutMs = 38_000) {
    assert(this.child && !this.exit, "Managed velod session is not running");
    const start = this.records.length;
    let output;
    let exitCode = 0;
    try {
      const instrument = selected ? ["--instrument", this.instrument] : [];
      output = await exec(this.binary("velo"), [
        "--environment", this.network.name, ...instrument, expression,
      ], { cwd: this.cwd, env: this.cliEnv, windowsHide: true, timeout: timeoutMs });
    } catch (error) {
      output = error;
      exitCode = typeof error.code === "number" ? error.code : -1;
    }
    const reply = await this.wait(start, (row) => ["command_result", "command_error"].includes(row.event),
      4_000, expression);
    if (reply.event === "command_error") {
      const error = new Error(`${expression}: ${reply.error.code}: ${redact(reply.error.message)}`);
      error.code = reply.error.code;
      error.exitCode = exitCode;
      throw error;
    }
    assert.equal(reply.simulated, false, `CLI reply must come from ${this.network.name} execution`);
    return { result: reply.result, exitCode, stdout: output.stdout };
  }

  async query(expression, kind, selected = true) {
    const { result, exitCode } = await this.command(expression, selected);
    assert.equal(exitCode, 0, `${expression}: CLI reported failure`);
    assert.equal(result.exchange?.kind, kind, `${expression}: unexpected response`);
    return result.exchange.data;
  }

  marketQuery(target, kind, { id, from, to } = {}) {
    const command = ["query", target];
    if (id !== undefined) command.push(id);
    command.push("for", this.instrument);
    if (from !== undefined) command.push("from", from);
    if (to !== undefined) command.push("to", to);
    return this.query(command.join(" "), kind, false);
  }

  async stop() {
    if (!this.child || this.exit) return;
    this.child.stdin.end();
    const timer = setTimeout(() => { if (!this.exit) this.child.kill(); }, 4_000);
    try { await this.finished; } finally { clearTimeout(timer); }
  }
}

async function main() {
  const network = selectedNetwork();
  const mainnet = network.name === "mainnet";
  const limits = mainnet ? mainnetRiskLimits : riskLimits;
  const timeout = Number(args["protection-wait-seconds"]);
  assert(Number.isInteger(timeout) && timeout >= 1 && timeout <= 900, "Invalid protection wait");
  assert(["all", ...cases, "risk", "market", "advanced", "position"].includes(args.case), "Unknown case");
  if (mainnet) {
    assert(["lifecycle", "risk", "market", "protection", "advanced", "position"].includes(args.case),
      "Mainnet requires an explicit --case lifecycle, risk, market, protection, advanced, or position");
  } else {
    assert(!["advanced", "position"].includes(args.case),
      "The advanced and position profiles require --environment mainnet");
  }
  if (args.case === "market") {
    assert(args.instrument?.trim(), "--case market requires --instrument <symbol>");
  } else {
    assert(args.instrument === undefined, "--instrument applies to --case market");
  }
  const allowed = args.case === "all" ? cases : [args.case];
  const target = join(repo, "target");
  mkdirSync(target, { recursive: true });
  const cwd = mkdtempSync(join(target, network.evidencePrefix));
  const dataDir = join(cwd, "data");
  mkdirSync(dataDir, { recursive: true });
  const namespace = `hl-${network.name}-acceptance-${randomUUID()}`;
  const namespaceHash = createHash("sha256").update(namespace).digest("hex").slice(0, 16);
  const binDir = resolve(args["bin-dir"]);
  const binName = (name) => join(binDir, process.platform === "win32" ? `${name}.exe` : name);
  const env = {
    ...process.env,
    VELO_DATA_DIR: dataDir,
    VELO_IPC_NAMESPACE: namespace,
    VELO_ALIASES_FILE: join(dataDir, "aliases.json"),
    VELO_RUNNER: binName("velo-runner"),
  };
  for (const key of credentialKeys) delete env[key];
  Object.assign(env, readEnvironment(network));
  const sep = process.platform === "win32" ? ";" : ":";
  const pathKey = Object.keys(env).find((key) => key.toLowerCase() === "path") ?? "PATH";
  env[pathKey] = [binDir, env[pathKey]].filter(Boolean).join(sep);

  const evidencePath = join(cwd, "acceptance.json");
  const session = new Session(binDir, cwd, env, network, args.instrument?.trim());
  const [{ stdout: version }, { stdout: status }, cliHash, serviceHash, runnerHash] = await Promise.all([
    exec("git", ["rev-parse", "HEAD"], { cwd: repo }),
    exec("git", ["status", "--porcelain"], { cwd: repo }),
    sha256(session.binary("velo")),
    sha256(session.binary("velod")),
    sha256(session.binary("velo-runner")),
  ]);
  const evidence = { environment: network.name, venue: "Hyperliquid", scenario: args.case,
    instrument: args.case === "market" ? null : market,
    revision: version.trim(), worktreeDirty: status.trim() !== "",
    binarySha256: { velo: cliHash, velod: serviceHash, veloRunner: runnerHash },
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
    const positions = await session.marketQuery("positions", "position_details");
    const active = await session.marketQuery("orders", "orders");
    const twap = await session.query("query twap", "twap_history");
    return {
      positions: positions.map((row) => row.position ?? row).filter((row) => numeric(row.quantity) !== 0),
      active,
      twap,
    };
  }
  const flat = (s) => s.positions.length === 0 && s.active.length === 0
    && latestTwaps(s.twap).every((row) => twapTerminal.test(row.status));
  // SQLite v3 intent DB lives under `<VELO_DATA_DIR>/state/velo-<env>.<ns_hash>.sqlite3`.
  const journalPath = join(dataDir, "state", `velo-${network.name}.${namespaceHash}.sqlite3`);
  async function recordedIntents(clientOrderIds = null) {
    if (!existsSync(journalPath)) return [];
    const { DatabaseSync } = await import("node:sqlite");
    const database = new DatabaseSync(journalPath, { readOnly: true });
    try {
      if (Array.isArray(clientOrderIds)) {
        if (!clientOrderIds.length) return [];
        const stmt = database.prepare(
          "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only "
          + "FROM order_intents WHERE client_order_id = ?",
        );
        return clientOrderIds.flatMap((cid) => (cid ? stmt.all(cid) : []));
      }
      return database.prepare(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only "
        + "FROM order_intents",
      ).all();
    } finally { database.close(); }
  }

  try {
    const mainnetExposureCeiling = ["advanced", "position"].includes(args.case) ? 32 : mainnetOrderCeiling;
    const startupArgs = args.case === "market"
      ? ["--max-order-notional", String(mainnet ? mainnetOrderCeiling : marketOrderCeiling)]
      : allowed.includes("risk") ? [
        "--max-order-notional", String(limits.maxOrderNotional),
        "--max-market-exposure", String(limits.maxMarketExposure),
      ] : mainnet ? [
        "--max-order-notional", String(mainnetOrderCeiling),
        "--max-market-exposure", String(mainnetExposureCeiling),
      ] : [];
    await session.start(startupArgs);
    if (mainnet) {
      const risk = await session.query("query risk", "risk_status", false);
      const pending = await session.query("query pending", "pending_orders", false);
      assert.equal(risk.paused, false, "The isolated mainnet execution is paused");
      assert.equal(pending.total, 0, "The isolated mainnet ledger contains unresolved submissions");
    }
    if (args.case === "market") {
      const instrument = await session.query("query instrument", "instrument");
      assert(["spot", "perpetual"].includes(instrument.product)
        && instrument.instrument.endsWith(".HYPERLIQUID"), "Select a standard perpetual or spot market");
      session.instrument = instrument.instrument;
      Object.assign(evidence, { instrument: instrument.instrument, venueSymbol: instrument.symbol,
        product: instrument.product });
      await acceptMarket(session, instrument, recordedIntents, env[network.credentials[1]], env, emit, guard);
      return;
    }
    const baseline = await snapshot();
    assert(flat(baseline), "Preflight requires flat BTC, no BTC orders and only terminal BTC TWAPs");
    const instrument = await session.query("query instrument", "instrument");
    assert.equal(instrument.instrument, market);
    const sizeStep = String(instrument.size_increment);
    const decimals = sizeStep.split(".")[1]?.length ?? 0;
    const step = numeric(sizeStep);
    assert(Number.isFinite(step) && step > 0, "BTC size increment unavailable");
    const account = await session.marketQuery("balance", "account");
    const balance = account.balances?.find((row) => row.currency === "USDC");
    const requiredFree = mainnet ? mainnetExposureCeiling
      : allowed.includes("twap") ? 125 : 30;
    assert(numeric(balance?.free) >= requiredFree,
      `Preflight free ${network.name} USDC is below the case ceiling`);
    const status = await session.command("query status", false).catch((error) => ({ error: error.code }));
    const pending = await session.command("query pending", false).catch((error) => ({ error: error.code }));
    const statusData = status.result?.exchange?.data;
    const pendingData = pending.result?.exchange?.data;
    emit("preflight", { flat: true, sizeStep,
      dbPath: journalPath,
      status: statusData ? {
        state: statusData.state ?? statusData.recovery_state,
        connected: statusData.execution_connected,
        pendingCount: statusData.pending_count,
        nativeUnconfirmedCount: statusData.native_unconfirmed_count,
        db: statusData.db ?? null,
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
      let afterCleanup;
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
      const accountAddress = env[network.credentials[1]];
      const byId = (id) => queryVenueOrderStatus({
        network, user: accountAddress, expectedCoin: "BTC", id, env,
      });
      const twaps = () => session.query("query twap", "twap_history");
      const active = () => session.marketQuery("orders", "orders");
      const remember = (value, role = "unknown") => {
        const id = identifier(value);
        if (id) own.set(id, role);
        return id;
      };
      let error;
      let passed = false;
      try {
        const { bid, ask } = await quote();
        if (name === "risk") {
          assert(existsSync(journalPath), "Risk acceptance requires the isolated order journal");
          notes.rejections = [];
          const riskState = async (paused, expression = "query risk") => {
            const state = await session.query(expression, "risk_status", false);
            assert.equal(state.paused, paused, `${expression}: unexpected pause state`);
            assert.equal(numeric(state.max_order_notional), limits.maxOrderNotional);
            assert.equal(numeric(state.max_market_exposure), limits.maxMarketExposure);
            return state;
          };
          const venueIds = (rows) => rows.map((row) => {
            const id = identifier(row.venue_order_id);
            assert(id, "Venue query returned an invalid BTC order ID");
            return id;
          }).sort();
          const historyIds = async () => venueIds(await session.marketQuery("history", "order_history"));
          const rejectOrder = async (order, code) => {
            const intentsBefore = (await recordedIntents()).length;
            const openBefore = venueIds(await active());
            const historyBefore = new Set(await historyIds());
            expressions.push(order.expression);
            await assert.rejects(() => session.command(order.expression), (failure) => {
              assert.equal(failure.code, code);
              assert(failure.exitCode > 0, "CLI must exit with an error for a denied order");
              return true;
            });
            assert.equal((await recordedIntents()).length, intentsBefore,
              `${code}: denied order created a submission intent`);
            assert.deepEqual(venueIds(await active()), openBefore, `${code}: open orders changed`);
            const extraIds = (await historyIds()).filter((id) => !historyBefore.has(id) && !own.has(id));
            assert.deepEqual(extraIds, [], `${code}: unexpected venue order IDs in history`);
            notes.rejections.push({ expression: order.expression, code, newIntents: 0, newVenueOrders: 0 });
          };
          const riskOrder = (offset, notional = mainnet ? 11 : 13, ceiling = mainnet ? 13 : 15) => {
            const price = Math.floor(bid * 0.96) - offset;
            assert(price > 0, "Invalid BTC risk scenario price");
            const quantity = sizeFor(notional, price, ceiling);
            return { quantity, price, expression: `limit buy ${quantity} at ${price} tif alo` };
          };
          const place = async (order, phase, { terminal = false, reduceOnly = false } = {}) => {
            expressions.push(order.expression);
            const receipt = await session.query(order.expression, "order");
            const role = reduceOnly ? "cleanup" : "buy";
            const oid = remember(receipt.venue_order_id, role);
            assert(oid, "Missing accepted risk scenario order ID");
            let journalCloid;
            if (terminal) {
              const matches = receipt.client_order_id
                ? await recordedIntents([receipt.client_order_id])
                : [];
              assert(matches.length <= 1, `${phase}: journal contains duplicate client order IDs`);
              journalCloid = remember(matches[0]?.cloid, role);
              emit("risk_order_acknowledged", { phase, oid, cloid: journalCloid,
                filledQuantity: receipt.filled_qty });
            }
            let lastObservation = null;
            let lastQueryError = null;
            const lookup = (id) => byId(id).catch((error) => {
              lastQueryError = redact(error.message);
              return null;
            });
            const row = await monitor(async () => {
              for (const id of journalCloid ? [journalCloid, oid] : [oid]) {
                const found = await lookup(id);
                if (!found) continue;
                const foundOid = identifier(found.order?.oid);
                const foundCloid = identifier(found.order?.cloid);
                lastObservation = { lookup: id, oid: foundOid, cloid: foundCloid, status: found.status };
                assert.equal(foundOid, oid, `${phase}: venue lookup returned a different OID`);
                if (foundCloid && journalCloid) {
                  assert.equal(foundCloid, journalCloid, `${phase}: venue CLOID does not match the acknowledged intent`);
                }
                if ((foundCloid || journalCloid) && (!terminal || closedStatuses.test(found.status))) return found;
              }
              return null;
            }, terminal ? 16 : 8);
            assert(row, `${phase}: venue order status unavailable for ${oid}; last observation `
              + `${JSON.stringify(lastObservation)}; last query error ${lastQueryError ?? "none"}`);
            const cloid = remember(identifier(row.order.cloid) ?? journalCloid, role);
            assert(cloid, "Missing accepted risk scenario CLOID");
            if (!terminal) assert.equal(row.status, "open", "Risk scenario order did not rest");
            assert.equal(row.order.reduceOnly === true, reduceOnly, `${phase}: unexpected reduce-only flag`);
            assert.equal(row.order.side, reduceOnly ? "A" : "B", `${phase}: unexpected venue order side`);
            const record = { phase, oid, cloid, price: order.price, quantity: order.quantity,
              venueStatus: row.status, reduceOnly, side: row.order.side };
            emit("risk_order_placed", record);
            return record;
          };
          const cancel = async (order) => {
            const receipt = await session.query(`cancel ${order.oid}`, "cancel");
            assert.equal(identifier(receipt.order_id), order.oid);
            const final = await monitor(async () => {
              const row = await byId(order.cloid);
              return /cancell?ed$/i.test(row?.status ?? "") ? row : null;
            }, 10);
            assert.equal(identifier(final?.order?.oid), order.oid,
              "Risk scenario order cancellation was not confirmed");
            buySize = Math.max(buySize, filledQuantity(final));
            order.venueStatus = final.status;
            assert.equal(filledQuantity(final), 0, "Risk scenario passive order unexpectedly filled");
          };
          notes.configured = await riskState(false);
          await rejectOrder(mainnet ? riskOrder(0, 14.25, mainnetOrderCeiling) : riskOrder(0, 21, 28),
            "risk_order_limit");
          notes.orders = [await place(riskOrder(1), "before_halt")];
          const first = notes.orders[0];
          await rejectOrder(riskOrder(2), "risk_market_limit");

          await riskState(true, "halt");
          await session.stop();
          await session.start();
          notes.afterRestart = await riskState(true);
          await rejectOrder(riskOrder(3), "risk_paused");
          assert.deepEqual(venueIds(await active()), [first.oid], "Order was not queryable while halted");
          await cancel(first);

          notes.afterResume = await riskState(false, "resume");
          const second = await place(riskOrder(4), "after_resume");
          notes.orders.push(second);
          await cancel(second);

          assert(flat(await snapshot()), "BTC must be flat before the reduce-only scenario");
          const { ask: entryAsk } = await quote();
          const entryPrice = Math.ceil(entryAsk * 1.002);
          const entryQuantity = sizeFor(mainnet ? 11 : 13, entryPrice,
            mainnet ? limits.maxOrderNotional : 16);
          const entry = await place({
            price: entryPrice, quantity: entryQuantity,
            expression: `limit buy ${entryQuantity} at ${entryPrice} tif ioc`,
          }, "reduce_entry", { terminal: true });
          notes.orders.push(entry);

          const positionAndFills = async () => {
            const current = await snapshot();
            assert.equal(current.active.length, 0, "Unexpected BTC order before halted close");
            assert(latestTwaps(current.twap).every((row) => twapTerminal.test(row.status)),
              "Unexpected active BTC TWAP before halted close");
            assert(current.positions.length <= 1, "Unexpected BTC position before halted close");
            const fills = await session.marketQuery("fills", "fills", { from: caseStarted });
            assert(fills.length < 50 && fills.every((fill) =>
              identifier(fill.venue_order_id) === entry.oid
              && String(fill.order_side).toLowerCase() === "buy" && numeric(fill.last_qty) > 0),
            "Recent BTC fills were incomplete or did not belong to the scenario entry");
            if (!fills.length || !current.positions.length) return null;
            const [position] = current.positions;
            assert(/^long$/i.test(position.position_side), "The attributed BTC position must be long");
            const bought = fills.reduce((sum, fill) => sum + numeric(fill.last_qty), 0);
            const held = numeric(position.quantity);
            assert(held > 0 && held <= numeric(entryQuantity) + step / 10,
              "BTC position exceeds the scenario entry size");
            if (Math.abs(held - bought) >= step / 10) return null;
            return { quantity: held.toFixed(decimals),
              fillIds: fills.map((fill) => String(fill.trade_id)).sort() };
          };
          const attributable = await monitor(positionAndFills, 10);
          assert(attributable, "No attributable BTC fill and position were confirmed for the IOC entry");
          buySize = numeric(attributable.quantity);
          notes.beforeHaltedClose = attributable;
          notes.haltedForClose = await riskState(true, "halt");
          assert.deepEqual(await positionAndFills(), attributable,
            "BTC position or entry fills changed after halt");
          const reduction = await place({
            quantity: attributable.quantity, expression: `close ${attributable.quantity}`,
          }, "halted_close", { terminal: true, reduceOnly: true });
          notes.orders.push(reduction);
          const closeFillIds = await monitor(async () => {
            if (!flat(await snapshot())) return null;
            const fills = await session.marketQuery("fills", "fills", { from: caseStarted });
            assert(fills.length < 50 && fills.every((fill) =>
              [entry.oid, reduction.oid].includes(identifier(fill.venue_order_id))),
            "Recent BTC fills after close were incomplete or had unexpected order IDs");
            const sells = fills.filter((fill) => identifier(fill.venue_order_id) === reduction.oid);
            assert(sells.every((fill) =>
              String(fill.order_side).toLowerCase() === "sell" && numeric(fill.last_qty) > 0),
            "Unexpected side or size in the halted close fills");
            const reduced = sells.reduce((sum, fill) => sum + numeric(fill.last_qty), 0);
            return Math.abs(reduced - numeric(attributable.quantity)) < step / 10
              ? sells.map((fill) => String(fill.trade_id)).sort() : null;
          }, 10);
          assert(closeFillIds, "Halted close did not confirm the attributed reduction and flat BTC");
          await riskState(true);
          notes.afterHaltedClose = { position: "0", openOrders: 0, activeTwaps: 0, closeFillIds };
          passed = true;
        } else if (name === "lifecycle") {
          const price = Math.floor(bid * 0.96);
          const quantity = sizeFor(mainnet ? 11 : 12, price, mainnet ? mainnetOrderCeiling : 30);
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
        } else if (name === "advanced") {
          const { acceptAdvanced } = await import("./acceptance-hyperliquid-advanced.mjs");
          await acceptAdvanced({ session, instrument, quote, sizeFor, expressions, remember, monitor,
            byId, active, notes, emit });
          passed = true;
        } else if (name === "position") {
          const { acceptPosition } = await import("./acceptance-hyperliquid-position.mjs");
          await acceptPosition({ session, instrument, quote, sizeFor, expressions, remember, monitor,
            byId, active, notes, emit, snapshot, flat, caseStarted, decimals, step, recordedIntents,
            setTwapId: (id) => { twapId = identifier(id); },
            deferTwapRecovery: (attempt) => { twapAttempt = attempt; },
            deferCleanup: (action) => { afterCleanup = action; } });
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
          const mark = await btcMark(network, env);
          const { ask } = await quote();
          const price = Math.ceil(ask * 1.0002);
          const quantity = sizeFor(mainnet ? 11 : 12, price, mainnet ? mainnetOrderCeiling : 30);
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
            const fills = await session.marketQuery("fills", "fills", { from: caseStarted });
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

      const prepareCancellation = async () => {
        if (!twapId && twapAttempt) {
          const side = String(twapAttempt.side ?? "buy").toLowerCase();
          const candidates = (await twaps()).filter((row) => {
            const id = identifier(row.twap_id);
            return id && !twapAttempt.baseline.has(id) && String(row.side).toLowerCase() === side
              && row.reduce_only === (twapAttempt.reduceOnly ?? false)
              && numeric(row.size) === numeric(twapAttempt.quantity)
              && Number(row.ts_ms) >= twapAttempt.earliest && row.minutes === (twapAttempt.minutes ?? 5);
          });
          assert(candidates.length <= 1, "Cannot uniquely attribute a TWAP to this run");
          twapId = identifier(candidates[0]?.twap_id);
          if (mainnet) assert(twapId, "Cannot verify a terminal mainnet TWAP without its venue ID");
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
          if (twapAttempt && !twapAttempt.reduceOnly) buySize = Math.max(buySize, numeric(final.executed_size));
        }
        const dormantProtection = new Set();
        const linked = notes.advanced?.find((stage) => stage.phase === "linked_protection");
        if (mainnet && linked) {
          const entry = await byId(linked.entry.cloid);
          if (identifier(entry?.order?.oid) === linked.entry.oid
            && /cancell?ed$/i.test(entry.status) && numeric(entry.order.origSz) > 0
            && numeric(entry.order.sz) === numeric(entry.order.origSz)) {
            for (const leg of linked.legs) {
              if (leg.state === "waiting_for_fill" && leg.afterCancel === "not_found") {
                dormantProtection.add(leg.cloid);
              }
            }
          }
        }
        return dormantProtection;
      };

      try {
        const { ownedVenueIds, ownedBuys, unconfirmed, neverActivated, errors: cleanupErrors } =
          await recoverCaseOwnedOrders({
            mainnet,
            caseName: name,
            recordedIntents,
            own,
            twapId,
            twapAttempt,
            prepareCancellation,
            byId,
            session,
            network,
            user: accountAddress,
            coin: "BTC",
            env,
          });
        buySize = Math.max(buySize, Array.from(ownedBuys.values()).reduce((total, fill) => total + fill, 0));
        const cleanupSnapshot = async () => {
          if (!session.child || session.exit) await session.start();
          return snapshot();
        };
        let settled = await cleanupSnapshot();
        assert.equal(settled.active.length, 0, "An open BTC order remains after exact-ID cancellation");
        assert(latestTwaps(settled.twap).every((row) => twapTerminal.test(row.status)),
          "An unclear or active BTC TWAP remains");
        if (mainnet) {
          assert.equal(unconfirmed.length, 0, `Unconfirmed terminal state for ${unconfirmed.join(", ")}`);
          assert.equal(
            cleanupErrors.length,
            0,
            `Venue orderStatus lookup failed during cleanup: ${cleanupErrors.map((e) => `${e.id}: ${e.error}`).join("; ")}`,
          );
        }
        if (settled.positions.length > 0 && twapId) {
          const slices = await venueInfo(network, JSON.stringify({
            type: "userTwapSliceFills", user: accountAddress,
          }), env);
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
          const fills = await session.marketQuery("fills", "fills", { from: caseStarted });
          assert(fills.length < 50 && fills.every((fill) => ownedVenueIds.has(identifier(fill.venue_order_id))),
            "Residual position includes unverified or incomplete fill history; no cleanup trade was sent");
          const ownedNet = fills.reduce((total, fill) => {
            const direction = String(fill.order_side).toLowerCase();
            assert(["buy", "sell"].includes(direction) && numeric(fill.last_qty) > 0, "Invalid fill in cleanup evidence");
            return total + (direction === "buy" ? 1 : -1) * numeric(fill.last_qty);
          }, 0);
          assert(Math.abs(ownedNet - quantity) < step / 10,
            "Residual position does not match the fills from this run; no cleanup trade was sent");
          const expression = `sell ${quantity.toFixed(decimals)} slippage 50bps reduce`;
          const prior = mainnet ? new Set((await recordedIntents()).map((intent) => intent.cloid)) : null;
          let cleanupOrder;
          try {
            cleanupOrder = await session.query(expression, "order");
          } catch (error) {
            if (!mainnet || error.code !== "order_outcome_unknown") throw error;
          }
          const cleanupId = remember(cleanupOrder?.venue_order_id, "cleanup");
          if (cleanupId) ownedVenueIds.add(cleanupId);
          if (mainnet) {
            const { oid } = await confirmMainnetCleanupOrder({
              cleanupId,
              priorCloids: prior,
              recordedIntents,
              remember,
              byId,
            });
            ownedVenueIds.add(oid);
          }
          await sleep(500);
          settled = await cleanupSnapshot();
        }
        assert(flat(settled), "Final BTC state is not flat");
        assert.equal(unconfirmed.length, 0, `Unconfirmed terminal state for ${unconfirmed.join(", ")}`);
        if (afterCleanup) await afterCleanup();
        notes.cleanup = { flat: true, openOrders: 0, activeTwaps: 0, orderIds: [...own.keys()], twapId,
          ...(neverActivated.length ? { neverActivated } : {}) };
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

async function spotBaseCurrency(network, instrument, venueSymbol, envObj = process.env) {
  const { universe, tokens } = await venueInfo(network, JSON.stringify({ type: "spotMeta" }), envObj);
  const pairs = universe.filter((pair) => `@${pair.index}` === venueSymbol || pair.name === venueSymbol);
  assert.equal(pairs.length, 1, "Cannot resolve the selected spot pair in venue metadata");
  const [base, quote] = pairs[0].tokens.map((index) => tokens.find((token) => token.index === index)?.name);
  const sanitized = base?.replace(/[?*]/g, "x");
  assert(base && base !== "USDC" && quote === "USDC"
    && instrument === `${sanitized}-USDC-SPOT.HYPERLIQUID`, "Select a spot pair quoted in USDC");
  return base;
}

function balanceOf(rows, currency, key = "currency") {
  const matching = rows.filter((row) => row[key] === currency);
  assert(matching.length <= 1, `Ambiguous ${currency} balance`);
  const total = numeric(matching[0]?.total ?? 0);
  assert(Number.isFinite(total) && total >= 0, `Invalid ${currency} balance`);
  return total;
}

function passiveMarketOrder(instrument, bid, targetNotional, ceiling) {
  const target = bid * 0.96;
  const priceStep = Math.max(numeric(instrument.price_increment),
    10 ** Math.min(0, Math.floor(Math.log10(target)) - 4));
  const sizeStep = numeric(instrument.size_increment);
  assert(Number.isFinite(priceStep) && priceStep > 0 && Number.isFinite(sizeStep) && sizeStep > 0,
    "Selected market is missing valid price or size increments");
  const price = (Math.floor(target / priceStep) * priceStep)
    .toFixed(Math.max(0, -Math.round(Math.log10(priceStep))));
  assert(numeric(price) > 0 && numeric(price) < bid, "Cannot set a passive price on the selected market");
  const quantity = (Math.ceil(targetNotional / numeric(price) / sizeStep) * sizeStep)
    .toFixed(Math.max(0, -Math.round(Math.log10(sizeStep))));
  const notional = numeric(quantity) * numeric(price);
  assert(notional >= targetNotional - 0.01 && notional <= ceiling,
    "Minimum quantity exceeds the market test ceiling");
  return { price, quantity, notional, expression: `limit buy ${quantity} at ${price} tif alo` };
}

async function acceptMarket(session, instrument, recordedIntents, accountAddress, env, emit, guard) {
  const { network } = session;
  const mainnet = network.name === "mainnet";
  const ceiling = mainnet ? mainnetOrderCeiling : marketOrderCeiling;
  const base = instrument.product === "spot"
    ? await spotBaseCurrency(network, instrument.instrument, instrument.symbol, env) : null;
  const snapshot = async () => {
    const orders = await session.marketQuery("orders", "orders");
    const twaps = await session.query("query twap", "twap_history");
    const { balances } = await session.marketQuery("balance", "account");
    const cash = balances.find((row) => row.currency === "USDC");
    const exposure = base ? { baseCurrency: base, baseTotal: balanceOf(balances, base),
      quoteTotal: balanceOf(balances, "USDC") } : {
      positions: (await session.marketQuery("positions", "position_details"))
        .map((row) => row.position ?? row).filter((row) => numeric(row.quantity) !== 0)
        .map((row) => ({ side: row.position_side, quantity: row.quantity })),
    };
    return { openOrders: orders.map((row) => identifier(row.venue_order_id)),
      activeTwaps: latestTwaps(twaps).filter((row) => !twapTerminal.test(row.status)).length,
      quoteFree: numeric(cash?.free ?? 0), exposure };
  };
  const byId = (id) => queryVenueOrderStatus({
    network, user: accountAddress, expectedCoin: instrument.symbol, id, env,
  });
  const waitFor = async (id, predicate) => {
    const deadline = Date.now() + 8_000;
    do {
      const row = await byId(id);
      if (row && predicate(row)) return row;
      await sleep(500);
    } while (Date.now() < deadline);
    return null;
  };
  const before = await snapshot();
  assert(before.openOrders.length === 0 && before.activeTwaps === 0
    && (before.exposure.positions?.length ?? 0) === 0,
    "Preflight requires a clean selected market");
  assert(before.quoteFree >= ceiling, `Insufficient free ${network.name} USDC in the selected account mode`);
  const { result, exitCode } = await session.command("query quote");
  const tick = result.quote;
  const bid = numeric(tick?.bid_price);
  const ask = numeric(tick?.ask_price);
  const age = Date.now() - Number(tick?.ts_event) / 1e6;
  assert(exitCode === 0 && tick?.instrument_id === instrument.instrument
    && bid > 0 && ask >= bid && age >= -3000 && age <= 15_000, "Stale, invalid, or mismatched market quote");
  const { expression, ...pricing } = passiveMarketOrder(instrument, bid, mainnet ? 11 : 12, ceiling);
  emit("market_preflight", { before, ...pricing, bid, ask });
  const notes = { ...pricing, before };
  let failure;
  guard();
  try {
    const receipt = await session.query(expression, "order");
    assert.equal(receipt.instrument_id, instrument.instrument);
    notes.oid = identifier(receipt.venue_order_id);
    assert(/^\d+$/.test(notes.oid), "Missing venue order ID");
    const resting = await waitFor(notes.oid, (row) => Boolean(row.order.cloid));
    notes.cloid = identifier(resting?.order.cloid);
    assert(notes.cloid?.startsWith("0x"), "Missing venue CLOID");
    assert.equal(resting.status, "open", "The passive order did not rest");
    assert.equal(numeric(resting.order.origSz), numeric(pricing.quantity));
    assert.equal(numeric(resting.order.limitPx), numeric(pricing.price));
    assert.equal(identifier((await byId(notes.cloid))?.order.oid), notes.oid,
      "CLOID lookup returned a different order");
    emit("market_order_placed", { oid: notes.oid, cloid: notes.cloid, ...pricing });
  } catch (error) { failure = error; }

  try {
    await recoverAndCancelMarketOrder({
      notes,
      recordedIntents,
      session,
      byId,
      waitFor,
      snapshot,
      before,
      network,
      user: accountAddress,
      coin: instrument.symbol,
      env,
    });
  } catch (error) {
    failure = failure ? new Error(`${failure.message}; cleanup: ${error.message}`) : error;
  }
  if (failure && !notes.after && !session.exit) {
    try { notes.after = await snapshot(); }
    catch (error) { notes.snapshotError = redact(error.message); }
  }
  emit("market", { status: failure ? "failed" : "passed", ...notes,
    ...(failure ? { error: redact(failure.message) } : {}) });
  if (failure) throw failure;
}

export function resolveVenueInfoUrl(network, envObj = process.env) {
  // Match `velod` (`apps/velod/src/main.rs`): ONLY `testnet` permits a loopback HTTP override.
  // Mainnet ALWAYS resolves strictly to Hyperliquid's canonical production mainnet endpoint.
  if (network?.name !== "testnet" || !network?.httpOverrideEnv) {
    return network.infoUrl;
  }
  const override = String(envObj?.[network.httpOverrideEnv] ?? "").trim();
  if (!override) return network.infoUrl;
  let parsed;
  try {
    parsed = new URL(override);
  } catch {
    assert.fail(`Invalid ${network.httpOverrideEnv}: ${redact(override)}`);
  }
  assert.equal(
    parsed.protocol,
    "http:",
    `${network.httpOverrideEnv} must use http: loopback URL (got ${parsed.protocol})`,
  );
  const host = parsed.hostname.toLowerCase();
  assert(
    host === "127.0.0.1" || host === "localhost" || host === "::1" || host === "[::1]",
    `${network.httpOverrideEnv} must target a loopback host (got ${host})`,
  );
  const trimmed = override.replace(/\/+$/, "");
  return trimmed.endsWith("/info") ? trimmed : `${trimmed}/info`;
}

export async function venueInfo(network, body, envObj = process.env) {
  const response = await fetch(resolveVenueInfoUrl(network, envObj), {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body,
    signal: AbortSignal.timeout(7_000),
  });
  assert(response.ok, `Public ${network.name} info query returned HTTP ${response.status}`);
  return nativeJson(await response.text());
}

export async function queryVenueOrderStatus({
  network, user, expectedCoin, id, fetchInfo = venueInfo, env = process.env,
}) {
  const lookup = identifier(id);
  assert(lookup, `Invalid Hyperliquid order identifier: ${redact(id)}`);
  const payload = JSON.stringify({ type: "orderStatus", user, oid: lookup })
    .replace(/"oid":"([1-9][0-9]*)"\}$/, '"oid":$1}');
  const response = await fetchInfo(network, payload, env);
  if (response?.status !== "order") return null;
  const row = response.order;
  assert(row?.order, "Venue orderStatus payload missing nested order");
  if (expectedCoin) {
    assert.equal(row.order.coin, expectedCoin, "Order lookup returned a different market");
  }
  if (/^0x/i.test(lookup)) {
    assert.equal(
      identifier(row.order.cloid)?.toLowerCase(),
      lookup.toLowerCase(),
      "Venue orderStatus CLOID mismatch",
    );
  } else {
    assert.equal(identifier(row.order.oid), lookup, "Venue orderStatus OID mismatch");
  }
  return row;
}

export async function fetchVenueOpenOrders({ network, user, coin = null, fetchInfo = venueInfo, env = process.env }) {
  const rows = await fetchInfo(network, JSON.stringify({ type: "openOrders", user }), env);
  assert(Array.isArray(rows), "Unexpected venue openOrders payload");
  return coin ? rows.filter((row) => row?.coin === coin) : rows;
}

export function resolveCancelTargets(id, venueRow, clientOrderId = null) {
  const targets = [];
  const pushValid = (candidate) => {
    const text = typeof candidate === "string" || typeof candidate === "number"
      ? String(candidate).trim()
      : "";
    if (!text || /^0x/i.test(text) || targets.includes(text)) return;
    targets.push(text);
  };
  const venueOid = identifier(venueRow?.order?.oid);
  if (venueOid && !/^0x/i.test(venueOid)) pushValid(venueOid);
  if (clientOrderId) pushValid(clientOrderId);
  if (id && !/^0x/i.test(String(id))) pushValid(id);
  return targets;
}

async function resolveCancelCandidatesWithOpenOrders({
  id, venueRow, clientOrderId, network, user, coin, fetchInfo = venueInfo, env = process.env,
}) {
  let candidates = resolveCancelTargets(id, venueRow, clientOrderId);
  if (!candidates.length && /^0x[0-9a-f]{32}$/i.test(String(id ?? ""))) {
    const open = await fetchVenueOpenOrders({ network, user, coin, fetchInfo, env }).catch(() => []);
    const matched = open.find((order) => String(order?.cloid ?? "").toLowerCase() === String(id).toLowerCase());
    const openOid = identifier(matched?.oid);
    if (openOid && !/^0x/i.test(openOid)) {
      candidates = [openOid];
    }
  }
  return candidates;
}

export async function recoverCaseOwnedOrders({
  mainnet,
  caseName,
  recordedIntents,
  own,
  twapId,
  twapAttempt,
  prepareCancellation,
  byId,
  session,
  network,
  user,
  coin,
  env,
}) {
  // A dropped CLI reply may still leave an order intent in this run's isolated SQLite v3 journal.
  const cloidToClientId = new Map();
  const terminalRequired = new Set();
  for (const intent of await recordedIntents()) {
    const id = identifier(intent.cloid);
    if (!id) continue;
    if (intent.client_order_id) {
      cloidToClientId.set(id.toLowerCase(), String(intent.client_order_id));
    }
    if (!own.has(id)) own.set(id, "unknown");
    if (mainnet || caseName === "risk") terminalRequired.add(id);
  }
  if ((own.size || twapId || twapAttempt) && (!session.child || session.exit)) {
    await session.start();
  }
  const dormantProtection = await prepareCancellation?.();
  return recoverAndCancelOwnedOrders({
    own, cloidToClientId, terminalRequired, dormantProtection, byId, session, network, user, coin, env,
  });
}

export async function recoverAndCancelOwnedOrders({
  own,
  cloidToClientId = new Map(),
  terminalRequired = new Set(),
  dormantProtection = new Set(),
  byId,
  session,
  network,
  user,
  coin,
  fetchInfo = venueInfo,
  env = process.env,
  retryDelayMs = 700,
}) {
  const ownedVenueIds = new Set();
  const ownedBuys = new Map();
  const unconfirmed = [];
  const neverActivated = [];
  const errors = [];

  for (const [id, role] of own) {
    let row = null;
    let lookupError = null;
    try {
      row = await byId(id);
    } catch (error) {
      lookupError = error;
      row = null;
    }

    if (!lookupError && !row && dormantProtection.has(id)) {
      neverActivated.push(id);
      continue;
    }

    const mustConfirm = terminalRequired.has(id);
    const clientOrderId = cloidToClientId.get(String(id).toLowerCase()) ?? null;
    const alreadyClosed = !lookupError && Boolean(row && closedStatuses.test(row.status));
    let confirmError = null;
    let cancelAttempted = false;

    if (!alreadyClosed) {
      const targets = await resolveCancelCandidatesWithOpenOrders({
        id, venueRow: row, clientOrderId, network, user, coin, fetchInfo, env,
      }).catch(() => resolveCancelTargets(id, row, clientOrderId));

      // Attempt safe non-CLOID cancellation whenever a trusted target exists (including when
      // `byId` returned `null`/`unknownOid` in ordinary testnet mode OR threw HTTP 429/timeout).
      for (const target of targets) {
        assert(!/^0x/i.test(target), `Refusing to send raw CLOID to cancel: ${target}`);
        cancelAttempted = true;
        try {
          await session.command(`cancel ${target}`);
          break;
        } catch {
          // Try next non-CLOID candidate if cache/venue rejected this identifier.
        }
      }

      if (mustConfirm || cancelAttempted || lookupError) {
        try {
          row = await byId(id);
          confirmError = null;
        } catch (error) {
          confirmError = error;
          row = null;
        }
        for (let attempt = 0; !closedStatuses.test(row?.status ?? "") && attempt < 5; attempt++) {
          await sleep(retryDelayMs);
          try {
            row = await byId(id);
            confirmError = null;
          } catch (error) {
            confirmError = error;
            row = null;
          }
        }
      }
    }

    const isTerminal = Boolean(row && closedStatuses.test(row.status));
    if (!isTerminal && (mustConfirm || lookupError || confirmError || cancelAttempted)) {
      unconfirmed.push(id);
    }
    const finalErr = confirmError ?? (!isTerminal ? lookupError : null);
    if (finalErr) {
      errors.push({ id, error: redact(finalErr.message ?? String(finalErr)) });
    }

    const venueId = identifier(row?.order?.oid);
    if (venueId) {
      ownedVenueIds.add(venueId);
      if (role === "buy" || row.order?.side === "B") {
        ownedBuys.set(venueId, Math.max(ownedBuys.get(venueId) ?? 0, filledQuantity(row)));
      }
    }
  }
  return { ownedVenueIds, ownedBuys, unconfirmed, neverActivated, errors };
}

export async function recoverAndCancelMarketOrder({
  notes,
  recordedIntents,
  session,
  byId,
  waitFor,
  snapshot,
  before,
  network,
  user,
  coin,
  fetchInfo = venueInfo,
  env = process.env,
}) {
  const intents = await recordedIntents();
  assert(intents.length <= 1, "Cannot uniquely attribute the acceptance order");
  const intent = intents[0];
  notes.cloid ??= identifier(intent?.cloid);
  const clientOrderId = intent?.client_order_id ? String(intent.client_order_id) : null;
  const id = notes.oid ?? notes.cloid;
  if (!id) return;
  if (!session.child || session.exit) await session.start();
  const seen = await byId(id).catch(() => null);
  let cancelError;
  if (!seen || !closedStatuses.test(seen.status)) {
    const targets = await resolveCancelCandidatesWithOpenOrders({
      id, venueRow: seen, clientOrderId, network, user, coin, fetchInfo, env,
    }).catch(() => resolveCancelTargets(id, seen, clientOrderId));
    assert(targets.length > 0, `Cannot resolve non-CLOID cancel target for ${id}`);
    let accepted = false;
    for (const target of targets) {
      assert(!/^0x/i.test(target), `Refusing to send raw CLOID to cancel: ${target}`);
      try {
        const receipt = await session.query(`cancel ${target}`, "cancel");
        const seenOid = identifier(seen?.order?.oid);
        assert(
          String(receipt.order_id) === target
            || (seenOid && identifier(receipt.order_id) === seenOid),
          `Unexpected cancel receipt order_id ${receipt.order_id} for ${target}`,
        );
        accepted = true;
        cancelError = undefined;
        break;
      } catch (error) {
        cancelError = error;
      }
    }
    if (!accepted && !cancelError) {
      cancelError = new Error(`Failed to cancel ${id}`);
    }
  }
  const final = await waitFor(notes.cloid ?? notes.oid ?? id, (row) => closedStatuses.test(row.status));
  assert(final, `Terminal order state could not be confirmed for ${id}`);
  notes.oid ??= identifier(final.order.oid);
  notes.venueStatus = final.status;
  notes.filledQuantity = filledQuantity(final);
  notes.after = await snapshot();
  assert.deepEqual(notes.after.openOrders, [], "An open order remains in the selected market");
  assert.equal(notes.after.activeTwaps, 0, "An active TWAP appeared in the selected market");
  assert.equal(notes.filledQuantity, 0, "The passive order unexpectedly filled");
  assert.deepEqual(notes.after.exposure, before.exposure, "Selected-market exposure changed");
  assert(/cancell?ed$/i.test(final.status), "The acceptance order was not canceled");
  if (cancelError) throw cancelError;
}

export async function confirmMainnetCleanupOrder({
  cleanupId, priorCloids, recordedIntents, remember, byId,
}) {
  const pending = (await recordedIntents()).filter((intent) => !priorCloids.has(intent.cloid));
  assert(pending.length <= 1, "Mainnet cleanup matched duplicate v3 intent entries");
  let cloid = pending[0]?.cloid ? remember(pending[0].cloid, "cleanup") : null;
  const lookupId = cloid ?? cleanupId;
  assert(lookupId, "Cannot attribute the mainnet cleanup submission");
  let row = await byId(lookupId);
  for (let retry = 0; retry < 5 && !closedStatuses.test(row?.status ?? ""); retry++) {
    await sleep(700);
    row = await byId(lookupId);
  }
  cloid ??= remember(row?.order?.cloid, "cleanup");
  assert(cloid?.startsWith("0x"), "Mainnet cleanup submission has no valid CLOID");
  assert(closedStatuses.test(row?.status ?? "") && row.order.side === "A"
    && row.order.reduceOnly === true
    && identifier(row.order.cloid)?.toLowerCase() === cloid.toLowerCase(),
  `Cannot confirm terminal reduce-only cleanup for ${cloid}`);
  const oid = identifier(row.order.oid);
  assert(oid && (!cleanupId || cleanupId === oid), "Mainnet cleanup OID did not match its CLOID");
  return { oid, cloid, row };
}

async function btcMark(network, envObj = process.env) {
  const [meta, contexts] = await venueInfo(network, JSON.stringify({ type: "metaAndAssetCtxs" }), envObj);
  const index = meta.universe.findIndex((asset) => asset.name === "BTC");
  const mark = numeric(contexts[index]?.markPx);
  assert(mark > 0 && Number.isFinite(mark), `${network.name} BTC mark price is unavailable`);
  return mark;
}

async function verifyEvidence() {
  assert(!args.execute, "Choose either live acceptance or read-only verification");
  const network = selectedNetwork();
  const evidence = nativeJson(readFileSync(resolve(args["verify-evidence"]), "utf8"));
  const scoped = evidence.scenario === "market";
  const coin = scoped ? evidence.venueSymbol : "BTC";
  assert(evidence.environment === network.name && (scoped
    ? typeof coin === "string" && coin.length > 0 && ["spot", "perpetual"].includes(evidence.product)
      && evidence.instrument?.endsWith(".HYPERLIQUID")
    : evidence.instrument === market), `Expected Hyperliquid ${network.name} acceptance evidence`);
  const accountKey = network.credentials[1];
  const user = readEnvironment(network, [accountKey])[accountKey];
  const get = (type, params = {}) => venueInfo(network, JSON.stringify({ type, user, ...params }));
  const orderStatus = (id) => queryVenueOrderStatus({ network, user, expectedCoin: coin, id });

  const checks = [];
  const appendOrd = async (role, id, status, quantity) => {
    const row = await orderStatus(id);
    const observed = row?.status ?? "unknown";
    checks.push({ role, id, expected: status, observed, quantity: row?.order.origSz ?? null,
      matches: observed === status && (quantity == null || numeric(row?.order.origSz) === numeric(quantity)) });
  };
  for (const item of evidence.results) {
    if (scoped && item.stage === "market" && item.status === "passed") {
      assert(/^\d+$/.test(item.oid) && identifier(item.cloid)?.startsWith("0x"),
        "Market evidence is missing order IDs");
      for (const [role, id] of [["market_oid", item.oid], ["market_cloid", item.cloid]]) {
        const row = await orderStatus(id);
        const observed = row?.status ?? "unknown";
        checks.push({ role, id, expected: item.venueStatus, observed, quantity: row?.order.origSz ?? null,
          matches: observed === item.venueStatus && /cancell?ed$/i.test(observed)
            && identifier(row?.order.oid) === item.oid && identifier(row?.order.cloid) === item.cloid
            && numeric(row?.order.origSz) === numeric(item.quantity)
            && numeric(row?.order.limitPx) === numeric(item.price) && filledQuantity(row) === 0 });
      }
    }
    if (item.stage === "lifecycle" && item.oid && ["passed", "canceled"].includes(item.status)) {
      await appendOrd("limit", item.oid, item.venueStatus ?? "canceled", item.quantity);
    }
    if (["risk", "advanced", "position"].includes(item.stage) && item.status === "passed") {
      for (const order of item.orders ?? []) {
        const row = await orderStatus(order.oid);
        const observed = row?.status ?? "unknown";
        checks.push({ role: order.phase, id: order.oid, expected: order.venueStatus,
          observed, quantity: row?.order.origSz ?? null, reduceOnly: row?.order.reduceOnly ?? null,
          matches: observed === order.venueStatus && closedStatuses.test(observed)
            && identifier(row?.order.oid) === order.oid
            && (identifier(row?.order.cloid) === (order.cloid ?? null)
              || (order.phase === "trailing_canceled" && order.cloid == null))
            && numeric(row?.order.origSz) === numeric(order.quantity)
            && (order.side == null || row?.order.side === order.side)
            && (order.reduceOnly == null || (row?.order.reduceOnly === true) === order.reduceOnly) });
      }
    }
    if (item.stage === "twap" && item.twapId && (item.status === "passed" || twapTerminal.test(item.status))) {
      const seen = (await directTwaps()).find((row) => identifier(row.twap_id) === item.twapId);
      const observed = seen?.status ?? "unknown";
      checks.push({ role: "twap", id: item.twapId, expected: item.venueStatus ?? "terminated",
        observed, quantity: seen?.size ?? null,
        matches: /terminat|cancel/i.test(observed) && numeric(seen?.size) === numeric(item.quantity) });
    }
    if (item.stage === "position" && item.status === "passed" && item.twap?.twapId) {
      const { twapId, venueStatus, quantity } = item.twap;
      assert(identifier(twapId), "Position evidence has an invalid TWAP ID");
      const seen = (await directTwaps()).find((row) => identifier(row.twap_id) === twapId);
      const observed = seen?.status ?? "unknown";
      checks.push({ role: "reduce_twap", id: twapId, expected: venueStatus, observed,
        quantity: seen?.size ?? null, matches: observed === venueStatus && twapTerminal.test(observed)
          && seen?.reduceOnly === true && numeric(seen?.size) === numeric(quantity) });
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
    return latestTwaps(history.filter((row) => row.state.coin === coin).map((row) => ({
      twap_id: row.twapId, status: row.status.status, size: row.state.sz, ts_ms: row.time,
      reduceOnly: row.state.reduceOnly,
    })));
  }
  const open = (await get("openOrders")).filter((row) => row.coin === coin).length;
  const activeTwaps = (await directTwaps()).filter((row) => !twapTerminal.test(row.status)).length;
  if (scoped && evidence.product === "spot") {
    const base = await spotBaseCurrency(network, evidence.instrument, coin);
    const { balances } = await get("spotClearinghouseState");
    const exposure = { baseCurrency: base, baseTotal: balanceOf(balances, base, "coin"),
      quoteTotal: balanceOf(balances, "USDC", "coin") };
    const before = evidence.results.find((row) => row.stage === "market" && row.status === "passed")?.before.exposure;
    const unchanged = before?.baseCurrency === base && before.baseTotal === exposure.baseTotal
      && before.quoteTotal === exposure.quoteTotal && open === 0 && activeTwaps === 0;
    console.log(JSON.stringify({ source: `Hyperliquid public ${network.name} info`, checks,
      final: { exposure, openOrders: open, activeTwaps, unchanged } }, null, 2));
    if (checks.some((check) => !check.matches) || !unchanged) process.exitCode = 1;
    return;
  }
  const info = await get("clearinghouseState");
  const balance = info.assetPositions.find((row) => row.position.coin === coin)?.position.szi ?? "0";
  const flat = numeric(balance) === 0 && open === 0 && activeTwaps === 0;
  console.log(JSON.stringify({ source: `Hyperliquid public ${network.name} info`, checks,
    final: { position: balance, openOrders: open, activeTwaps, flat } }, null, 2));
  if (checks.some((check) => !check.matches) || !flat) process.exitCode = 1;
}

if (isMainModule) {
  if (args.help || (!args.execute && !args["verify-evidence"])) {
    console.log(
      "Phase 1 Hyperliquid Online Regression Runner (UX-1 `connect` hot-swap + isolated SQLite v3 state)\n" +
      "Note: `velod` starts read-only by default (no `--execute` flag on `velo`/`velod`); this runner\n" +
      "activates live execution via DSL `connect` and stores its v3 SQLite DB under `<VELO_DATA_DIR>/state/`.\n\n" +
      "Usage:\n" +
      "  node scripts/acceptance-hyperliquid-testnet.mjs --execute [--bin-dir <path>] " +
      "[--case all|lifecycle|twap|protection|risk] [--protection-wait-seconds <1..900>]\n" +
      "  node scripts/acceptance-hyperliquid-testnet.mjs --execute --case market --instrument <symbol> [--bin-dir <path>]\n" +
      "  node scripts/acceptance-hyperliquid-testnet.mjs --environment mainnet --execute " +
      "--case lifecycle|risk|market|protection|advanced|position [--instrument <symbol>] [--bin-dir <path>]\n" +
      "  node scripts/acceptance-hyperliquid-testnet.mjs --verify-evidence <acceptance.json> [--environment testnet|mainnet]\n\n" +
      "The default environment is testnet. The risk scenario runs separately from all.\n" +
      "Phase 1 Testnet Regression Checklist (requires Owner credentials & authorized test window):\n" +
      "  1. `--case all` (lifecycle restart/reconcile + native twap + linked protection)\n" +
      "  2. `--case risk` (notional/exposure caps + halt/resume persistence + reduce-only close)\n" +
      "  3. `--case market --instrument ETH` / `--instrument HYPE/USDC` (multi-market routing)\n" +
      "  4. `--verify-evidence <acceptance.json>` (independent public Hyperliquid info verification)",
    );
    process.exitCode = args.help ? 0 : 1;
  } else {
    await (args["verify-evidence"] ? verifyEvidence() : main()).catch((error) => {
      console.error(redact(error.message));
      process.exitCode = 1;
    });
  }
}
