import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createReadStream, existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { promisify, parseArgs, parseEnv, stripVTControlCharacters } from "node:util";
import { readMarket, runTestnet } from "./acceptance-hyperliquid-smoke.mjs";
import { retryAfter, TwapBudget } from "./acceptance-hyperliquid-budget.mjs";
import { runTwapTestnet } from "./acceptance-hyperliquid-twap.mjs";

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
const twapTerminal = /^(terminated|finished|error|stopped|cancell?ed)$/i;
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
      "bin-dir": { type: "string", default: join(process.env.CARGO_TARGET_DIR || join(repo, "target"), "debug") },
      "env-file": { type: "string" },
      "dms-timeout-secs": { type: "string" },
      "read-only": { type: "boolean", default: false },
      case: { type: "string" },
      "verify-evidence": { type: "string" },
    },
  })
  : { values: {} };
function redact(text) {
  return stripVTControlCharacters(String(text)).replace(/(?:0x)?(?:[a-f0-9]{64,}|[a-f0-9]{40})(?![a-f0-9])/gi, "[redacted]")
    .replace(/[\x00-\x1f]/g, " ").slice(0, 700);
}

function selectedNetwork() {
  assert(Object.hasOwn(networks, args.environment), "Expected --environment testnet or mainnet");
  return networks[args.environment];
}

function readEnvironment(network, keys = network.credentials) {
  const source = args["env-file"] ? resolve(args["env-file"]) : join(repo, network.envFile);
  if (args["env-file"]) assert(existsSync(source), "Specified environment file does not exist");
  const file = existsSync(source) ? parseEnv(readFileSync(source, "utf8").replace(/^\uFEFF/, "")) : {};
  // An explicit file selects a single profile, never mix its address with an inherited key.
  const config = args["env-file"] ? file : { ...file, ...process.env };
  if (network.name === "testnet") {
    assert(!config.HYPERLIQUID_TESTNET_VAULT, "Use a dedicated testnet account without a vault");
  }
  const env = {};
  for (const key of keys) {
    const value = config[key]?.trim();
    if (!value) throw new Error("Missing " + key + " for " + network.name);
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

export function verifyStreamEvidence(evidence) {
  // TWAP certification requires positive evidence for both checks. Other
  // scenarios can still verify older files that predate the stream counters.
  const required = evidence.scenario === "twap";
  if (required || Object.hasOwn(evidence, "wsDecodeErrors")) {
    assert.equal(evidence.wsDecodeErrors, 0, "Daemon output contained Error parsing WebSocket message");
  }
  if (required || Object.hasOwn(evidence, "nettingOpenErrors")) {
    assert.equal(evidence.nettingOpenErrors, 0, "Daemon output contained Cannot open NETTING position");
  }
}

// Cancellation alone makes no flatness claim. Legacy force replies lack proof.
export function verifyNukeResult(report) {
  if (!report.force_close_all) return;
  if (report.position_verification === "verified_with_residuals") {
    throw new Error("交易所仍有持仓");
  }
  assert.equal(report.position_verification, "verified_flat", "残仓尚未核实，交易所可能仍有持仓");
  assert.deepEqual(report.residual_positions, [], "强平回执与残仓明细矛盾");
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
    this.wsDecodeErrors = 0;
    this.nettingOpenErrors = 0;
  }

  binary(name) {
    return join(this.bin, process.platform === "win32" ? `${name}.exe` : name);
  }

  async start(extraArgs) {
    if (extraArgs !== undefined) this.startupArgs = [...extraArgs];
    const live = this.startupArgs.includes("--live");
    if (live) assert.equal(this.network.name, "testnet", "Testnet execution only");
    this.records = [];
    this.stdoutLines = 0;
    this.stderr = "";
    this.metadataWarning = "";
    this.dmsError = "";
    this.child = spawn(this.binary("velod"), [
      "--environment", this.network.name, "--shutdown-on-stdin-eof",
      ...this.startupArgs,
    ], { cwd: this.cwd, env: this.env, windowsHide: true });
    this.exit = null;
    this.child.stdin.on("error", () => {});
    this.child.stderr.setEncoding("utf8").on("data", (part) => {
      this.stderr = (this.stderr + part).slice(-2500);
    });
    createInterface({ input: this.child.stderr }).on("line", (line) => this.captureDiagnostic(line));
    this.finished = once(this.child, "close").then(
      ([code, signal]) => { this.exit = processExit(code, signal); },
      (error) => { this.exit = error.message; },
    ).finally(() => this.notify());
    createInterface({ input: this.child.stdout }).on("line", (line) => this.captureStdout(line));
    try {
      const ready = await this.wait(0, (row) => row.event === "process_ready",
        75_000, this.network.name + " startup");
      assert.equal(ready.environment, this.network.name, "Wrong daemon environment");
      if (live) {
        await this.wait(0, (row) => row.event === "testnet_execution_ready",
          10_000, "Testnet execution activation");
      }
    } catch (error) {
      await this.stop();
      throw error;
    }
  }

  captureStdout(line) {
    this.stdoutLines += 1;
    try { this.records.push(nativeJson(line)); } catch {
      this.captureDiagnostic(line);
      // Nautilus writes the per-request cause to stdout before the aggregate bootstrap error.
      const warning = line.match(/Failed to load (?:Hyperliquid (?:perp|spot) metadata|allPerpMetas).*$/);
      if (warning) this.metadataWarning = redact(warning[0]);
      return;
    }
    this.notify();
  }

  captureDiagnostic(line) {
    // Count complete lines across daemon restarts, independent of the bounded diagnostic tail.
    const diagnostic = stripVTControlCharacters(line);
    if (diagnostic.includes("Error parsing WebSocket message")) this.wsDecodeErrors++;
    if (diagnostic.includes("Cannot open NETTING position")) this.nettingOpenErrors++;
    if (this.budget) {
      const debit = diagnostic.match(/hyperliquid_rest_debit weight=(\d+)/);
      if (debit) this.budget.debit(Number(debit[1]));
      if (/Private TWAP history update received|OrderFilled\(|Account snapshot committed/.test(diagnostic)) {
        this.records.push({ event: "account_activity" });
        this.notify();
      }
    }
    this.captureDmsError(line);
  }

  assertCleanStream() {
    verifyStreamEvidence(this);
  }

  captureDmsError(line) {
    const cause = stripVTControlCharacters(line).match(
      /(?:DMS not confirmed, opening orders blocked until renewal|Scheduled cancellation refresh failed; the last deadline may expire): (.+)/,
    )?.[1];
    if (cause) this.dmsError = redact(cause);
  }

  notify() {
    for (const notify of this.waiters) notify();
  }

  wait(start, predicate, timeoutMs, label, recheck = false) {
    return new Promise((resolve, reject) => {
      const timer = new AbortController();
      const check = () => {
        const reply = this.records.slice(start).find(predicate);
        if (reply) settle(null, reply);
        else if (this.exit) {
          const cause = this.stderr.includes("no usable metadata") ? this.metadataWarning : "";
          settle(new Error(`${label}: ${this.exit} ${cause} ${redact(this.stderr)}`));
        }
      };
      const settle = (error, result) => {
        this.waiters.delete(check);
        timer.abort();
        if (error) reject(error);
        else resolve(result);
      };
      this.waiters.add(check);
      check();
      if (timer.signal.aborted) return;
      // Use one cancellable timer. An activity event removes the timer,
      // and a replica recheck removes the waiter before the next read.
      const delay = (recheck && this.budget?.delay) || sleep;
      delay(timeoutMs, undefined, { signal: timer.signal }).then(() => {
        if (recheck) return settle();
        const events = this.records.slice(-3).map((row) => redact(row.event)).join(", ") || "none";
        const diagnostic = this.stderr ? `; stderr: ${redact(this.stderr)}` : "";
        settle(new Error(`${label} timed out (${this.stdoutLines} stdout lines; recent events: ${events}${diagnostic})`));
      }, error => {
        if (!timer.signal.aborted) settle(error);
      });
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
        "--no-autostart", "--environment", this.network.name, ...instrument, expression,
      ], { cwd: this.cwd, env: this.cliEnv, windowsHide: true, timeout: timeoutMs });
    } catch (error) {
      output = error;
      exitCode = typeof error.code === "number" ? error.code : -1;
    }
    const reply = await this.wait(start, (row) => ["command_result", "command_error"].includes(row.event),
      4_000, expression).catch((error) => {
      if (exitCode && output.stderr) {
        throw new Error(`${expression}: CLI ${redact(output.stderr)} (${error.message})`, { cause: error });
      }
      throw error;
    });
    if (reply.event === "command_error") {
      const error = new Error(`${expression}: ${reply.error.code}: ${redact(reply.error.message)}`);
      error.code = reply.error.code;
      error.exitCode = exitCode;
      throw error;
    }
    assert.equal(reply.simulated, false, `CLI reply must come from ${this.network.name} execution`);
    if (reply.result?.exchange?.kind === "nuke") verifyNukeResult(reply.result.exchange.data);
    return { result: reply.result, exitCode, stdout: output.stdout };
  }

  async query(expression, kind, selected = true) {
    const { result, exitCode } = await this.command(expression, selected);
    assert.equal(exitCode, 0, `${expression}: CLI reported failure`);
    assert.equal(result.exchange?.kind, kind, `${expression}: unexpected response`);
    return result.exchange.data;
  }

  async stop() {
    if (!this.child || this.exit) return;
    this.child.stdin.end();
    const timer = setTimeout(() => { if (!this.exit) this.child.kill(); }, 20_000);
    try { await this.finished; } finally { clearTimeout(timer); }
    assert.equal(this.exit, "exit 0", "Daemon did not shut down cleanly: " + this.exit);
  }
}

export function runMode(options) {
  assert(Object.hasOwn(networks, options.environment), "Expected --environment testnet or mainnet");
  assert(!(options.execute && options["read-only"]), "Choose either --read-only or --execute");
  const dms = options["dms-timeout-secs"];
  if (dms !== undefined) {
    assert(options.execute && options.environment === "testnet", "DMS options require --execute on testnet");
    assert(dms === "0" || (/^[1-9]\d*$/.test(dms) && Number.isSafeInteger(Number(dms)) && Number(dms) >= 15),
      "Expected --dms-timeout-secs 0 or an integer >= 15");
  }
  if (options.execute) {
    assert.equal(options.environment, "testnet", "This runner never sends mainnet orders");
    const scenario = options.case ?? "lifecycle";
    assert(["preflight", "all", "lifecycle", "risk", "roundtrip", "twap"].includes(scenario),
      "Expected --case preflight, lifecycle, risk, roundtrip, twap or all");
    return scenario;
  }
  assert(!options.case, "--case requires --execute on testnet");
  return "read-only";
}

const onlineBuildHint =
  "In a local shell without VELO_CI_LOOPBACK_ONLY, run cargo build --locked -p velo-cli -p velod " +
  "and use the resulting binaries (--bin-dir if needed).";

export function requireOnlineBuild(info) {
  if (info?.hyperliquid_loopback_only === true) {
    throw new Error("velod was compiled with VELO_CI_LOOPBACK_ONLY. This binary cannot reach Hyperliquid. " +
      onlineBuildHint);
  }
  if (info?.hyperliquid_loopback_only !== false) {
    throw new Error("Cannot confirm the velod transport policy. " + onlineBuildHint);
  }
}

async function daemonBuildInfo(session) {
  try {
    const { stdout } = await exec(session.binary("velod"), ["--build-info"],
      { cwd: session.cwd, env: session.cliEnv, windowsHide: true, timeout: 10_000 });
    return nativeJson(stdout);
  } catch (error) {
    throw new Error("Failed to read velod --build-info (" + (error.code ?? "invalid output") +
      "). " + onlineBuildHint, { cause: error });
  }
}

async function checkManagedCli(session) {
  try {
    await exec(session.binary("velo"), ["--no-autostart", "--version"],
      { cwd: session.cwd, env: session.cliEnv, windowsHide: true, timeout: 10_000 });
  } catch (error) {
    throw new Error("velo must support --no-autostart for managed acceptance. " + onlineBuildHint,
      { cause: error });
  }
}

function childEnvironment(dataDir, binDir) {
  // Do not propagate wallet settings, endpoint overrides or another daemon's namespace.
  const env = Object.fromEntries(Object.entries(process.env)
    .filter(([key]) => !/^(HYPERLIQUID_|VELO_)/i.test(key)));
  return {
    ...env,
    VELO_DATA_DIR: dataDir,
    VELO_IPC_NAMESPACE: "hl-check-" + randomUUID(),
    VELO_ALIASES_FILE: join(dataDir, "aliases.json"),
  };
}

async function main() {
  const network = selectedNetwork();
  const scenario = runMode(args);
  const binDir = resolve(args["bin-dir"]);
  const target = join(repo, "target");
  mkdirSync(target, { recursive: true });
  const cwd = mkdtempSync(join(target, network.evidencePrefix));
  const dataDir = join(cwd, "data");
  mkdirSync(dataDir);
  const env = childEnvironment(dataDir, binDir);
  const session = new Session(binDir, cwd, env, network);
  const evidencePath = join(cwd, "acceptance.json");
  const evidence = { format: 2, environment: network.name, venue: "Hyperliquid", scenario,
    instrument: market, startedAt: new Date().toISOString(), status: "running", results: [] };
  const save = () => writeFileSync(evidencePath, JSON.stringify(evidence, null, 2) + "\n");
  const emit = (stage, fields = {}) => {
    const row = { stage, at: new Date().toISOString(), ...fields };
    evidence.results.push(row);
    save();
    console.log(JSON.stringify(row));
  };
  console.log(JSON.stringify({ evidence: evidencePath }));
  save();
  let interrupted = false;
  const interrupt = () => { interrupted = true; };
  for (const signal of ["SIGINT", "SIGTERM"]) process.on(signal, interrupt);
  const guard = () => assert(!interrupted, "Interrupted; checking outstanding orders");
  try {
    const git = (cmd) => exec("git", cmd, { cwd: repo, env: session.cliEnv, windowsHide: true })
      .then(({ stdout }) => stdout.trim()).catch(() => null);
    const [revision, changes, cli, daemon] = await Promise.all([
      git(["rev-parse", "HEAD"]), git(["status", "--porcelain", "--untracked-files=no"]),
      sha256(session.binary("velo")), sha256(session.binary("velod")),
    ]);
    Object.assign(evidence, { revision, worktreeDirty: changes === null ? null : Boolean(changes),
      binarySha256: { velo: cli, velod: daemon } });
    // Probe the actual artifact before loading wallet configuration or making any venue call.
    evidence.daemonBuild = await daemonBuildInfo(session);
    requireOnlineBuild(evidence.daemonBuild);
    await checkManagedCli(session);
    emit("build", { version: evidence.daemonBuild.version, loopbackOnly: false });
    if (args.execute) {
      Object.assign(env, readEnvironment(network));
      const user = env.HYPERLIQUID_ACCOUNT_ADDRESS;
      assert(/^0x[a-fA-F0-9]{40}$/.test(user), "Invalid testnet account address");
      if (scenario === "twap") {
        session.budget = new TwapBudget({ path: join(target, "hl-testnet-weight.json") });
        env.VELO_HL_WEIGHT_TRACE = "1";
      }
      const fetchInfo = session.budget ? meteredInfo(session.budget) : venueInfo;
      const venue = {
        get: (type, params = {}) => fetchInfo(network, JSON.stringify({ type, user, ...params }), env),
        order: (id) => queryVenueOrderStatus({ network, user, expectedCoin: "BTC", id, env, fetchInfo }),
      };
      const run = scenario === "twap" ? runTwapTestnet : runTestnet;
      await run({ session, venue, scenario, emit, guard, dmsTimeout: args["dms-timeout-secs"] });
    } else {
      await session.start();
      emit("public_quote", await readMarket(session));
    }
    guard();
    await session.stop();
    session.assertCleanStream();
    evidence.status = "passed";
  } catch (error) {
    evidence.status = "failed";
    emit("run_error", { error: redact(error.message) });
    throw error;
  } finally {
    try { await session.stop(); } finally {
      for (const signal of ["SIGINT", "SIGTERM"]) process.off(signal, interrupt);
      evidence.wsDecodeErrors = session.wsDecodeErrors;
      evidence.nettingOpenErrors = session.nettingOpenErrors;
      evidence.finishedAt = new Date().toISOString();
      save();
      console.log(JSON.stringify({ status: evidence.status, evidence: evidencePath }));
    }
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

function meteredInfo(budget) {
  return (network, body, env) => budget.read(JSON.parse(body).type, () => venueInfo(network, body, env));
}

export async function venueInfo(network, body, envObj = process.env) {
  const response = await fetch(resolveVenueInfoUrl(network, envObj), {
    method: "POST",
    redirect: "error",
    headers: { "Content-Type": "application/json" },
    body,
    signal: AbortSignal.timeout(7_000),
  });
  if (response.status === 429) {
    const error = new Error("Public " + network.name + " info query returned HTTP 429");
    error.retryAfterMs = retryAfter(response.headers?.get("retry-after"));
    throw error;
  }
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
  // Compatibility for historical intent snapshots. The current runner does not use an intent store.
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

async function verifyEvidence() {
  assert(!args.execute, "Choose either live acceptance or read-only verification");
  const network = selectedNetwork();
  const evidence = nativeJson(readFileSync(resolve(args["verify-evidence"]), "utf8"));
  verifyStreamEvidence(evidence);
  if (evidence.format === 2) {
    assert(evidence.status === "passed" && network.name === "testnet"
      && !["read-only", "preflight"].includes(evidence.scenario), "Expected a completed testnet trading run");
  }
  const scoped = evidence.scenario === "market";
  const coin = scoped ? evidence.venueSymbol : "BTC";
  assert(evidence.environment === network.name && (scoped
    ? typeof coin === "string" && coin.length > 0 && ["spot", "perpetual"].includes(evidence.product)
      && evidence.instrument?.endsWith(".HYPERLIQUID")
    : evidence.instrument === market), `Expected Hyperliquid ${network.name} acceptance evidence`);
  const accountKey = network.credentials[1];
  const user = readEnvironment(network, [accountKey])[accountKey];
  const fetchInfo = network.name === "testnet" && evidence.scenario === "twap"
    ? meteredInfo(new TwapBudget({ path: join(repo, "target", "hl-testnet-weight.json") })) : venueInfo;
  const get = (type, params = {}) => fetchInfo(network, JSON.stringify({ type, user, ...params }));
  const orderStatus = (id) => queryVenueOrderStatus({ network, user, expectedCoin: coin, id, fetchInfo });

  const checks = [];
  let sliceFills, terminalHistory;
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
    if (["risk", "advanced", "position", "roundtrip", "twap_close"].includes(item.stage) && item.status === "passed") {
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
      const seen = (terminalHistory ??= await directTwaps()).find((row) => identifier(row.twap_id) === item.twapId);
      const observed = seen?.status ?? "unknown";
      let executed = numeric(seen?.executed);
      if (item.slices) {
        sliceFills ??= await get("userTwapSliceFills");
        const fills = sliceFills.filter(r => identifier(r.twapId) === item.twapId).map(r => r.fill);
        const identities = rows => rows.map(f => [f.oid, f.tid, f.sz, f.px, f.time].join("/")).sort();
        assert.deepEqual(identities(fills), identities(item.slices), "TWAP slice fills do not match evidence");
        assert(fills.every(f => f.coin === coin && f.side === item.side));
        const sliceTotal = Number(fills.reduce((sum, f) => sum + numeric(f.sz), 0).toFixed(9));
        assert.equal(sliceTotal, numeric(item.executed));
        assert(sliceTotal <= numeric(seen?.size));
        if (item.historyExecuted != null) assert.equal(executed, numeric(item.historyExecuted));
        executed = Math.max(executed, sliceTotal);
      }
      checks.push({ role: "twap", id: item.twapId, expected: item.venueStatus ?? "terminated",
        observed, quantity: seen?.size ?? null, executed, historyExecuted: seen?.executed, fills: item.slices?.length,
        matches: observed === (item.venueStatus ?? "terminated") && twapTerminal.test(observed)
          && numeric(seen?.size) === numeric(item.quantity)
          && (item.executed == null || (executed === numeric(item.executed)
            && seen.side === item.side && seen.reduceOnly === item.reduceOnly)) });
    }
    if (item.stage === "position" && item.status === "passed" && item.twap?.twapId) {
      const { twapId, venueStatus, quantity } = item.twap;
      assert(identifier(twapId), "Position evidence has an invalid TWAP ID");
      const seen = (terminalHistory ??= await directTwaps()).find((row) => identifier(row.twap_id) === twapId);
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
      executed: row.state.executedSz, side: row.state.side, reduceOnly: row.state.reduceOnly,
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
  if (args.help) {
    console.log([
      "Hyperliquid BTC perpetual acceptance. Default: public quotes only, no wallet.",
      "  node scripts/acceptance-hyperliquid-testnet.mjs --read-only [--environment testnet|mainnet]",
      "  node scripts/acceptance-hyperliquid-testnet.mjs --execute [--case preflight|lifecycle|risk|roundtrip|twap|all]",
      "  node scripts/acceptance-hyperliquid-testnet.mjs --verify-evidence <acceptance.json>",
      "Options: --bin-dir <directory> --env-file <file>",
      "--execute uses a dedicated, flat testnet account. The default lifecycle places a post-only order.",
    "preflight checks recovery, open orders and positions without submitting orders. If enabled, DMS applies to the whole account.",
      "Testnet DMS is off by default (0). Set --dms-timeout-secs >=15 to require venue confirmation.",
      "roundtrip and all also request a BTC IOC fill and a reduce-only close. No mainnet execution.",
      "twap is separate from all. It executes native 5-minute BTC plans on testnet with a 125 USDC admission limit.",
    ].join("\n"));
  } else {
    try {
      if (process.env.VELO_CI_LOOPBACK_ONLY !== undefined) {
        throw new Error("This shell has VELO_CI_LOOPBACK_ONLY set. Use a separate local shell for online acceptance.");
      }
      await (args["verify-evidence"] ? verifyEvidence() : main());
    } catch (error) {
      console.error(redact(error.message));
      process.exitCode = 1;
    }
  }
}
