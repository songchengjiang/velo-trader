import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { verifyPositionOrderEvidence } from "./acceptance-hyperliquid-position.mjs";
import {
  Session,
  confirmMainnetCleanupOrder,
  networks,
  queryVenueOrderStatus,
  recoverAndCancelMarketOrder,
  recoverAndCancelOwnedOrders,
  recoverCaseOwnedOrders,
  resolveCancelTargets,
  resolveVenueInfoUrl,
  verifyStreamEvidence,
  verifyNukeResult,
} from "./acceptance-hyperliquid-testnet.mjs";

const TEST_USER = "0x0000000000000000000000000000000000000001";

async function withMockHyperliquidInfoServer(handler, fn) {
  const requests = [];
  const server = createServer(async (req, res) => {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    const raw = Buffer.concat(chunks).toString("utf8");
    const parsed = JSON.parse(raw, (_k, v, ctx) =>
      typeof v === "number" && !Number.isSafeInteger(v) && /^\d+$/.test(ctx?.source)
        ? ctx.source
        : v,
    );
    requests.push({ url: req.url, raw, body: parsed });
    const reply = await handler(parsed, raw);
    const status = typeof reply === "object" && reply !== null && Number.isInteger(reply.__httpStatus)
      ? reply.__httpStatus
      : 200;
    const bodyValue = typeof reply === "object" && reply !== null && "__body" in reply
      ? reply.__body
      : reply;
    const jsonText = typeof bodyValue === "string" ? bodyValue : JSON.stringify(bodyValue);
    res.writeHead(status, { "Content-Type": "application/json" });
    res.end(jsonText);
  });
  await new Promise((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  const { port } = server.address();
  const baseUrl = `http://127.0.0.1:${port}`;
  try {
    return await fn({ baseUrl, requests });
  } finally {
    await new Promise((resolveClose) => server.close(resolveClose));
  }
}

function createV3IntentDb(rows = []) {
  const dir = mkdtempSync(join(tmpdir(), "velo-hl-script-reg-"));
  const dbPath = join(dir, "velo-testnet.test.sqlite3");
  const db = new DatabaseSync(dbPath);
  db.exec(`
    CREATE TABLE order_intents (
      account_id TEXT NOT NULL,
      client_order_id TEXT NOT NULL,
      cloid TEXT NOT NULL,
      instrument_id TEXT NOT NULL,
      side TEXT NOT NULL,
      qty TEXT NOT NULL,
      price TEXT,
      order_type TEXT NOT NULL,
      reduce_only INTEGER NOT NULL,
      client_id TEXT,
      order_json TEXT NOT NULL,
      PRIMARY KEY (account_id, client_order_id)
    );
  `);
  const insert = db.prepare(`
    INSERT INTO order_intents (
      account_id, client_order_id, cloid, instrument_id, side, qty, price,
      order_type, reduce_only, client_id, order_json
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  `);
  for (const r of rows) {
    insert.run(
      "HYPERLIQUID-001",
      r.client_order_id,
      r.cloid,
      r.instrument_id ?? "BTC-USD-PERP.HYPERLIQUID",
      r.side ?? "BUY",
      r.qty ?? "0.01",
      r.price ?? "50000.0",
      r.order_type ?? "LIMIT",
      r.reduce_only ? 1 : 0,
      "HYPERLIQUID",
      "{}",
    );
  }
  db.close();
  const recordedIntents = async (clientOrderIds = null) => {
    const ro = new DatabaseSync(dbPath, { readOnly: true });
    try {
      if (Array.isArray(clientOrderIds)) {
        if (!clientOrderIds.length) return [];
        const stmt = ro.prepare(
          "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only "
          + "FROM order_intents WHERE client_order_id = ?",
        );
        return clientOrderIds.flatMap((cid) => (cid ? stmt.all(cid) : []));
      }
      return ro.prepare(
        "SELECT client_order_id, cloid, instrument_id, side, qty, price, order_type, reduce_only "
        + "FROM order_intents",
      ).all();
    } finally {
      ro.close();
    }
  };
  return { dir, dbPath, recordedIntents, cleanup: () => rmSync(dir, { recursive: true, force: true }) };
}

test("Case A: empty order_intents recovers nested venue CLOID and terminal filled status via queryVenueOrderStatus", async () => {
  const entryOid = "9007199254740993"; // > Number.MAX_SAFE_INTEGER
  const entryCloid = "0x11223344556677889900AaBbCcDdEeFf";
  const closeOid = "9007199254740995";
  const closeCloid = "0xffeeddccbbaa00998877665544332211";
  const mismatchedCloid = "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";

  const ordersByKey = new Map([
    [entryOid, `{"status":"order","order":{"status":"filled","statusTimestamp":1700000001000,"order":{"coin":"BTC","side":"B","limitPx":"50001.0","sz":"0.0","oid":${entryOid},"origSz":"0.0010","cloid":"${entryCloid.toLowerCase()}","reduceOnly":false}}}`],
    [entryCloid.toLowerCase(), `{"status":"order","order":{"status":"filled","statusTimestamp":1700000001000,"order":{"coin":"BTC","side":"B","limitPx":"50001.0","sz":"0.0","oid":${entryOid},"origSz":"0.0010","cloid":"${entryCloid.toLowerCase()}","reduceOnly":false}}}`],
    [closeOid, `{"status":"order","order":{"status":"filled","statusTimestamp":1700000002000,"order":{"coin":"BTC","side":"A","limitPx":"49999.0","sz":"0.0","oid":${closeOid},"origSz":"0.0010","cloid":"${closeCloid}","reduceOnly":true}}}`],
    // Fault injections: wrong coin, wrong OID, wrong CLOID
    ["99999", `{"status":"order","order":{"status":"filled","statusTimestamp":1700000003000,"order":{"coin":"ETH","side":"B","limitPx":"3000.0","sz":"0.0","oid":99999,"origSz":"0.01","cloid":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","reduceOnly":false}}}`],
    ["88888", `{"status":"order","order":{"status":"filled","statusTimestamp":1700000003000,"order":{"coin":"BTC","side":"B","limitPx":"50000.0","sz":"0.0","oid":77777,"origSz":"0.01","cloid":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","reduceOnly":false}}}`],
    [mismatchedCloid, `{"status":"order","order":{"status":"filled","statusTimestamp":1700000003000,"order":{"coin":"BTC","side":"B","limitPx":"50000.0","sz":"0.0","oid":66666,"origSz":"0.01","cloid":"0xcccccccccccccccccccccccccccccccc","reduceOnly":false}}}`],
  ]);

  const db = createV3IntentDb([]); // 0 surviving rows (VeloManualDesk removed terminal intent on fill)
  try {
    await withMockHyperliquidInfoServer((req) => {
      if (req.type === "orderStatus") {
        const key = String(req.oid).toLowerCase();
        return ordersByKey.get(key) ?? { status: "unknownOid" };
      }
      return [];
    }, async ({ baseUrl, requests }) => {
      // Mainnet MUST ignore VELO_MAINNET_HTTP_URL (matching `velod`), while testnet honors VELO_TESTNET_HTTP_URL.
      assert.equal(
        resolveVenueInfoUrl(networks.mainnet, { VELO_MAINNET_HTTP_URL: baseUrl }),
        "https://api.hyperliquid.xyz/info",
        "mainnet must always resolve strictly to canonical production mainnet endpoint",
      );
      assert.equal(
        resolveVenueInfoUrl(networks.testnet, { VELO_TESTNET_HTTP_URL: baseUrl }),
        `${baseUrl}/info`,
        "testnet must honor VELO_TESTNET_HTTP_URL loopback override",
      );
      // Non-loopback or non-http VELO_TESTNET_HTTP_URL must fail closed (matching `velod`).
      assert.throws(
        () => resolveVenueInfoUrl(networks.testnet, { VELO_TESTNET_HTTP_URL: "https://example.com" }),
        /http: loopback/i,
      );
      assert.throws(
        () => resolveVenueInfoUrl(networks.testnet, { VELO_TESTNET_HTTP_URL: "http://example.com:8080" }),
        /loopback host/i,
      );

      // Inject mock HTTP transport explicitly via test-only `fetchInfo` parameter for mainnet tests.
      const fetchLoopbackInfo = async (_network, body) => {
        const res = await fetch(`${baseUrl}/info`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body,
        });
        assert(res.ok, `Mock info query returned HTTP ${res.status}`);
        return JSON.parse(await res.text(), (_k, v, ctx) =>
          typeof v === "number" && !Number.isSafeInteger(v) && /^\d+$/.test(ctx?.source)
            ? ctx.source
            : v,
        );
      };
      const byId = (id) => queryVenueOrderStatus({
        network: networks.mainnet,
        user: TEST_USER,
        expectedCoin: "BTC",
        id,
        fetchInfo: fetchLoopbackInfo,
      });

      const remembered = new Map();
      const remember = (id, role = "unknown") => {
        if (id) remembered.set(String(id), role);
        return id ? String(id) : null;
      };
      const notes = { orders: [] };
      const journalRows = await db.recordedIntents(["VELO-MKT-FILLED-1"]);
      assert.equal(journalRows.length, 0);

      // 1. Position script path (`verifyPositionOrderEvidence`) with 0 surviving v3 rows + case-insensitive CLOID check.
      const posRes = await verifyPositionOrderEvidence({
        id: entryOid,
        side: "buy",
        phase: "market_entry",
        status: /^filled$/i,
        journalCloid: null,
        byId,
        monitor: async (fn) => fn(),
        remember,
        notes,
      });
      assert.equal(posRes.oid, entryOid);
      assert.equal(posRes.cloid, entryCloid.toLowerCase());
      assert.equal(notes.orders.length, 1);
      assert.equal(notes.orders[0].venueStatus, "filled");

      // Case-insensitive mixed-case CLOID lookup also succeeds cleanly.
      const cloidLookup = await verifyPositionOrderEvidence({
        id: entryOid,
        side: "buy",
        phase: "market_entry_cloid_case",
        status: /^filled$/i,
        journalCloid: entryCloid,
        byId,
        monitor: async (fn) => fn(),
        remember,
        notes,
      });
      assert.equal(cloidLookup.oid, entryOid);

      // Verify raw HTTP request serialized numeric u64 unquoted to `/info`.
      assert.equal(requests[0].url, "/info");
      assert(requests[0].raw.includes(`"oid":${entryOid}`), `expected unquoted u64 oid in ${requests[0].raw}`);

      // 2. Mainnet cleanup IOC sell path (`confirmMainnetCleanupOrder`) with 0 surviving v3 rows.
      const cleanupRes = await confirmMainnetCleanupOrder({
        cleanupId: closeOid,
        priorCloids: new Set(),
        recordedIntents: db.recordedIntents,
        remember,
        byId,
      });
      assert.equal(cleanupRes.oid, closeOid);
      assert.equal(cleanupRes.cloid, closeCloid);
      assert.equal(cleanupRes.row.status, "filled");
      assert.equal(cleanupRes.row.order.reduceOnly, true);

      // 3. Fail-closed validations: wrong coin, mismatched OID, mismatched CLOID.
      await assert.rejects(() => byId("99999"), /different market/i);
      await assert.rejects(() => byId("88888"), /OID mismatch/i);
      await assert.rejects(() => byId(mismatchedCloid), /CLOID mismatch/i);
    });
  } finally {
    db.cleanup();
  }
});

test("Case B: dropped-receipt recovery (main + acceptMarket) never sends raw 0x CLOID and confirms terminal cancel", async () => {
  const cloidA = "0x0102030405060708090a0b0c0d0e0f10";
  const oidA = "9007199254740999";
  const cidA = "VELO-LMT-DROPPED-A";

  const cloidB = "0x2122232425262728292a2b2c2d2e2f30";
  const oidB = "777002";
  const cidB = "VELO-LMT-DROPPED-B";

  const cloidMarket = "0x4142434445464748494a4b4c4d4e4f50";
  const oidMarket = "888001";
  const cidMarket = "VELO-LMT-DROPPED-ETH";

  // Unit-check `resolveCancelTargets` ordering and raw-CLOID exclusion.
  assert.deepEqual(
    resolveCancelTargets(cloidA, { order: { oid: oidA } }, cidA),
    [oidA, cidA],
  );
  assert.deepEqual(resolveCancelTargets(cloidB, null, cidB), [cidB]);
  assert.deepEqual(resolveCancelTargets(cloidB, null, null), []);

  const statusByKey = new Map([
    [cloidA, { status: "open", oid: oidA, cloid: cloidA, coin: "BTC", side: "B", origSz: "0.01", sz: "0.01" }],
    [oidA, { status: "open", oid: oidA, cloid: cloidA, coin: "BTC", side: "B", origSz: "0.01", sz: "0.01" }],
    [cloidMarket, { status: "open", oid: oidMarket, cloid: cloidMarket, coin: "ETH", side: "B", origSz: "0.02", sz: "0.02" }],
    [oidMarket, { status: "open", oid: oidMarket, cloid: cloidMarket, coin: "ETH", side: "B", origSz: "0.02", sz: "0.02" }],
  ]);

  const dbMain = createV3IntentDb([
    { client_order_id: cidA, cloid: cloidA },
    { client_order_id: cidB, cloid: cloidB },
  ]);
  const dbMarket = createV3IntentDb([
    { client_order_id: cidMarket, cloid: cloidMarket, instrument_id: "ETH-USD-PERP.HYPERLIQUID" },
  ]);

  try {
    await withMockHyperliquidInfoServer((req) => {
      if (req.type === "orderStatus") {
        const entry = statusByKey.get(String(req.oid).toLowerCase());
        if (!entry) return { status: "unknownOid" };
        return `{"status":"order","order":{"status":"${entry.status}","statusTimestamp":1700000010000,"order":{"coin":"${entry.coin}","side":"${entry.side}","limitPx":"48000.0","sz":"${entry.sz}","oid":${entry.oid},"origSz":"${entry.origSz}","cloid":"${entry.cloid}","reduceOnly":false}}}`;
      }
      if (req.type === "openOrders") {
        return [];
      }
      return [];
    }, async ({ baseUrl }) => {
      const env = { VELO_TESTNET_HTTP_URL: baseUrl };
      const byIdBtc = (id) => queryVenueOrderStatus({
        network: networks.testnet, user: TEST_USER, expectedCoin: "BTC", id, env,
      });
      const byIdEth = (id) => queryVenueOrderStatus({
        network: networks.testnet, user: TEST_USER, expectedCoin: "ETH", id, env,
      });

      const cancelCommands = [];
      const executeCancel = (expr) => {
        cancelCommands.push(expr);
        const target = expr.replace(/^cancel\s+/, "").trim();
        if (/^0x/i.test(target)) {
          const err = new Error(`cancel ${target}: order_not_found: raw CLOID rejected`);
          err.code = "order_not_found";
          throw err;
        }
        if (target === oidA || target === cidA) {
          const canceled = { status: "canceled", oid: oidA, cloid: cloidA, coin: "BTC", side: "B", origSz: "0.01", sz: "0.01" };
          statusByKey.set(cloidA, canceled);
          statusByKey.set(oidA, canceled);
        } else if (target === cidB || target === oidB) {
          const canceled = { status: "canceled", oid: oidB, cloid: cloidB, coin: "BTC", side: "B", origSz: "0.01", sz: "0.01" };
          statusByKey.set(cloidB, canceled);
          statusByKey.set(oidB, canceled);
        } else if (target === oidMarket || target === cidMarket) {
          const canceled = { status: "canceled", oid: oidMarket, cloid: cloidMarket, coin: "ETH", side: "B", origSz: "0.02", sz: "0.02" };
          statusByKey.set(cloidMarket, canceled);
          statusByKey.set(oidMarket, canceled);
        }
        return { order_id: target };
      };
      const session = {
        child: {},
        exit: null,
        async start() {
          this.child = {};
        },
        async command(expr) {
          const data = executeCancel(expr);
          return { exitCode: 0, result: { exchange: { kind: "cancel", data } } };
        },
        async query(expr, kind) {
          assert(this.child);
          assert.equal(kind, "cancel");
          return executeCancel(expr);
        },
      };

      // 1. `main`-style dropped-receipt recovery (`recoverAndCancelOwnedOrders`):
      //    only CLOIDs + preserved `client_order_id` from SQLite v3 `order_intents`.
      const own = new Map();
      const cloidToClientId = new Map();
      const terminalRequired = new Set();
      for (const intent of await dbMain.recordedIntents()) {
        cloidToClientId.set(intent.cloid.toLowerCase(), intent.client_order_id);
        own.set(intent.cloid, "buy");
        terminalRequired.add(intent.cloid);
      }
      const mainRes = await recoverAndCancelOwnedOrders({
        own,
        cloidToClientId,
        terminalRequired,
        dormantProtection: new Set(),
        byId: byIdBtc,
        session,
        network: networks.testnet,
        user: TEST_USER,
        coin: "BTC",
        env,
      });
      assert.deepEqual(mainRes.unconfirmed, []);
      assert(mainRes.ownedVenueIds.has(oidA));
      assert(mainRes.ownedVenueIds.has(oidB));
      assert.equal((await byIdBtc(cloidA))?.status, "canceled");
      assert.equal((await byIdBtc(cloidB))?.status, "canceled");

      // 2. `acceptMarket`-style dropped-receipt recovery (`recoverAndCancelMarketOrder`):
      //    notes has NO oid (dropped receipt); recovery reads v3 `order_intents` (`client_order_id` + `cloid`).
      session.child = null;
      const before = { openOrders: [], activeTwaps: 0, exposure: { positions: [] } };
      const notes = { before };
      await recoverAndCancelMarketOrder({
        notes,
        recordedIntents: dbMarket.recordedIntents,
        session,
        byId: byIdEth,
        waitFor: async (id, pred) => {
          const row = await byIdEth(id);
          return row && pred(row) ? row : null;
        },
        snapshot: async () => ({ openOrders: [], activeTwaps: 0, exposure: { positions: [] } }),
        before,
        network: networks.testnet,
        user: TEST_USER,
        coin: "ETH",
        env,
      });
      assert.equal(notes.oid, oidMarket);
      assert.equal(notes.cloid, cloidMarket);
      assert.equal(notes.venueStatus, "canceled");

      // Assert raw 0x CLOID was NEVER sent to `cancel`, and exact valid targets were used!
      assert.deepEqual(cancelCommands, [
        `cancel ${oidA}`,
        `cancel ${cidB}`,
        `cancel ${oidMarket}`,
      ]);
      for (const cmd of cancelCommands) {
        assert(!/^cancel\s+0x/i.test(cmd), `raw CLOID leaked to cancel: ${cmd}`);
      }
    });
  } finally {
    dbMain.cleanup();
    dbMarket.cleanup();
  }
});

test("Case C: ordinary testnet cleanup (empty terminalRequired) still cancels persisted client_order_id on unknownOid", async () => {
  const cloid = "0x5152535455565758595a5b5c5d5e5f60";
  const oid = "666101";
  const cid = "VELO-LMT-TESTNET-UNKNOWN-OID";

  const statusByKey = new Map(); // Initially unknownOid (null) on venue orderStatus
  const db = createV3IntentDb([{ client_order_id: cid, cloid }]);
  try {
    await withMockHyperliquidInfoServer((req) => {
      if (req.type === "orderStatus") {
        const entry = statusByKey.get(String(req.oid).toLowerCase());
        if (!entry) return { status: "unknownOid" };
        return `{"status":"order","order":{"status":"${entry.status}","statusTimestamp":1700000020000,"order":{"coin":"BTC","side":"B","limitPx":"48000.0","sz":"0.01","oid":${entry.oid},"origSz":"0.01","cloid":"${entry.cloid}","reduceOnly":false}}}`;
      }
      if (req.type === "openOrders") return [];
      return [];
    }, async ({ baseUrl }) => {
      const env = { VELO_TESTNET_HTTP_URL: baseUrl };
      const byId = (id) => queryVenueOrderStatus({
        network: networks.testnet, user: TEST_USER, expectedCoin: "BTC", id, env,
      });
      const cancelCommands = [];
      const session = {
        async command(expr) {
          cancelCommands.push(expr);
          const target = expr.replace(/^cancel\s+/, "").trim();
          assert(!/^0x/i.test(target), `must never send raw CLOID: ${expr}`);
          if (target === cid) {
            const canceled = { status: "canceled", oid, cloid };
            statusByKey.set(cloid, canceled);
            statusByKey.set(oid, canceled);
          }
          return { exitCode: 0, result: { exchange: { kind: "cancel", data: { order_id: target } } } };
        },
      };

      const own = new Map();
      const cloidToClientId = new Map();
      for (const intent of await db.recordedIntents()) {
        cloidToClientId.set(intent.cloid.toLowerCase(), intent.client_order_id);
        own.set(intent.cloid, "buy");
      }

      // Ordinary testnet lifecycle/protection: `terminalRequired` is EMPTY!
      const res = await recoverAndCancelOwnedOrders({
        own,
        cloidToClientId,
        terminalRequired: new Set(),
        dormantProtection: new Set(),
        byId,
        session,
        network: networks.testnet,
        user: TEST_USER,
        coin: "BTC",
        env,
        retryDelayMs: 10,
      });

      assert.deepEqual(cancelCommands, [`cancel ${cid}`]);
      assert.deepEqual(res.unconfirmed, []);
      assert.deepEqual(res.errors, []);
      assert(res.ownedVenueIds.has(oid));
      assert.equal((await byId(cloid))?.status, "canceled");
    });
  } finally {
    db.cleanup();
  }
});

test("Case D: HTTP 429 on order 1 still cancels order 1 via persisted client_order_id and continues to cancel order 2", async () => {
  const cloid1 = "0x6162636465666768696a6b6c6d6e6f70";
  const cid1 = "VELO-LMT-RATE-LIMITED-1";
  const cloid2 = "0x7172737475767778797a7b7c7d7e7f80";
  const oid2 = "666202";
  const cid2 = "VELO-LMT-HEALTHY-2";

  const statusByKey = new Map([
    [cloid2, { status: "open", oid: oid2, cloid: cloid2 }],
    [oid2, { status: "open", oid: oid2, cloid: cloid2 }],
  ]);
  const db = createV3IntentDb([
    { client_order_id: cid1, cloid: cloid1 },
    { client_order_id: cid2, cloid: cloid2 },
  ]);

  try {
    await withMockHyperliquidInfoServer((req) => {
      if (req.type === "orderStatus") {
        const key = String(req.oid).toLowerCase();
        if (key === cloid1) {
          return { __httpStatus: 429, __body: { error: "rate limited" } };
        }
        const entry = statusByKey.get(key);
        if (!entry) return { status: "unknownOid" };
        return `{"status":"order","order":{"status":"${entry.status}","statusTimestamp":1700000030000,"order":{"coin":"BTC","side":"B","limitPx":"48000.0","sz":"0.01","oid":${entry.oid},"origSz":"0.01","cloid":"${entry.cloid}","reduceOnly":false}}}`;
      }
      if (req.type === "openOrders") {
        return { __httpStatus: 429, __body: { error: "rate limited" } };
      }
      return [];
    }, async ({ baseUrl }) => {
      const env = { VELO_TESTNET_HTTP_URL: baseUrl };
      const byId = (id) => queryVenueOrderStatus({
        network: networks.testnet, user: TEST_USER, expectedCoin: "BTC", id, env,
      });
      const cancelCommands = [];
      const session = {
        async command(expr) {
          cancelCommands.push(expr);
          const target = expr.replace(/^cancel\s+/, "").trim();
          assert(!/^0x/i.test(target), `must never send raw CLOID: ${expr}`);
          if (target === oid2 || target === cid2) {
            const canceled = { status: "canceled", oid: oid2, cloid: cloid2 };
            statusByKey.set(cloid2, canceled);
            statusByKey.set(oid2, canceled);
          }
          return { exitCode: 0, result: { exchange: { kind: "cancel", data: { order_id: target } } } };
        },
      };

      const own = new Map();
      const cloidToClientId = new Map();
      for (const intent of await db.recordedIntents()) {
        cloidToClientId.set(intent.cloid.toLowerCase(), intent.client_order_id);
        own.set(intent.cloid, "buy");
      }

      const res = await recoverAndCancelOwnedOrders({
        own,
        cloidToClientId,
        terminalRequired: new Set([cloid1, cloid2]),
        dormantProtection: new Set(),
        byId,
        session,
        network: networks.testnet,
        user: TEST_USER,
        coin: "BTC",
        env,
        retryDelayMs: 10,
      });

      // Order 1 STILL got canceled via persisted `cid1`, AND loop continued to cancel Order 2 via `oid2`!
      assert.deepEqual(cancelCommands, [`cancel ${cid1}`, `cancel ${oid2}`]);
      assert.deepEqual(res.unconfirmed, [cloid1]);
      assert.equal(res.errors.length, 1);
      assert.equal(res.errors[0].id, cloid1);
      assert(res.errors[0].error.includes("HTTP 429"), res.errors[0].error);
      assert(res.ownedVenueIds.has(oid2));
      assert.equal((await byId(cloid2))?.status, "canceled");
    });
  } finally {
    db.cleanup();
  }
});

test("Case E: ordinary testnet cleanup restarts an exited session before canceling a lost-receipt order", async () => {
  const cloid = "0x8182838485868788898a8b8c8d8e8f90";
  const clientOrderId = "VELO-LMT-TESTNET-LOST-RECEIPT";
  const oid = 666303;
  const order = { oid, cloid, coin: "BTC", side: "B", origSz: "0.01", sz: "0.01" };
  let status = "open";
  const calls = [];
  const db = createV3IntentDb([{ client_order_id: clientOrderId, cloid }]);
  try {
    const realSession = new Session(db.dir, db.dir, {}, networks.testnet);
    realSession.binary = () => assert.fail("The CLI binary must not be resolved after the daemon exits");
    const guardError = { code: "ERR_ASSERTION", message: "Managed velod session is not running" };
    realSession.child = {};
    realSession.exit = "exit 1";
    await assert.rejects(realSession.command(`cancel ${oid}`), guardError);
    realSession.child = null;
    realSession.exit = null;
    await assert.rejects(realSession.command(`cancel ${oid}`), guardError);

    await withMockHyperliquidInfoServer((req) => {
      if (req.type === "openOrders") return status === "open" ? [order] : [];
      if (req.type === "orderStatus" && req.oid === cloid) {
        calls.push(`orderStatus ${status}`);
        return { status: "order", order: { status, order } };
      }
      return { status: "unknownOid" };
    }, async ({ baseUrl, requests }) => {
      const env = { VELO_TESTNET_HTTP_URL: baseUrl };
      const session = {
        child: {},
        exit: "exit 1",
        async start() {
          calls.push("start");
          this.exit = null;
          this.child = {};
        },
        async command(expression) {
          calls.push(expression);
          assert(this.child && !this.exit, "Cancellation requires a restarted managed daemon");
          assert.equal(expression, `cancel ${oid}`);
          status = "canceled";
          return { exitCode: 0, result: { exchange: { kind: "cancel", data: { order_id: String(oid) } } } };
        },
      };
      const options = {
        mainnet: false,
        caseName: "lifecycle",
        recordedIntents: db.recordedIntents,
        own: new Map(),
        byId: (id) => queryVenueOrderStatus({
          network: networks.testnet, user: TEST_USER, expectedCoin: "BTC", id, env,
        }),
        session,
        network: networks.testnet,
        user: TEST_USER,
        coin: "BTC",
        env,
      };

      const restartError = new Error("Managed daemon failed to restart");
      await assert.rejects(recoverCaseOwnedOrders({
        ...options,
        own: new Map(),
        session: { ...session, async start() { throw restartError; } },
      }), restartError);
      assert.deepEqual(calls, []);
      assert.deepEqual(requests, []);

      const result = await recoverCaseOwnedOrders(options);
      assert.deepEqual(calls, ["start", "orderStatus open", `cancel ${oid}`, "orderStatus canceled"]);
      assert.deepEqual(requests.map(({ url }) => url), ["/info", "/info"]);
      assert(result.ownedVenueIds.has(String(oid)));
      assert.deepEqual(result.unconfirmed, []);
      assert.deepEqual(result.errors, []);
    });
  } finally {
    db.cleanup();
  }
});

test("stream errors survive diagnostic tail rotation and daemon restarts", () => {
  const session = new Session(".", ".", {}, networks.testnet);
  session.captureDiagnostic("Ignoring unknown user event keys=[future]");
  session.assertCleanStream();
  session.captureDiagnostic("\x1b[31mError parsing WebSocket message\x1b[0m: channel=user");
  session.captureDiagnostic("x".repeat(5000));
  session.stderr = "";
  assert.throws(() => session.assertCleanStream(), /Error parsing WebSocket message/);
});

test("non-JSON stdout warnings and stderr errors share the stream counter", () => {
  const session = new Session(".", ".", {}, networks.testnet);
  const message = "Error parsing WebSocket message: fill_instrument";
  session.captureStdout(JSON.stringify({ event: "diagnostic", message }));
  session.captureStdout("Ignoring unknown user event keys=[future]");
  assert.equal(session.records.length, 1);
  session.assertCleanStream();
  session.captureStdout("\x1b[33m[WARN] " + message + "\x1b[0m");
  assert.equal(session.wsDecodeErrors, 1);
  assert.throws(() => session.assertCleanStream(), /Error parsing WebSocket message/);
  session.captureDiagnostic(message);
  assert.equal(session.wsDecodeErrors, 2);
});

test("evidence permits an absent legacy counter or numeric zero only", () => {
  verifyStreamEvidence({});
  verifyStreamEvidence({ wsDecodeErrors: 0 });
  for (const wsDecodeErrors of [1, -1, "0", null, false]) {
    assert.throws(() => verifyStreamEvidence({ wsDecodeErrors }), /Error parsing WebSocket message/);
  }
});

test("reduce-only NETTING rejections fail live and saved evidence checks", () => {
  const session = new Session(".", ".", {}, networks.testnet);
  const message = "Cannot open NETTING position";
  session.captureDiagnostic("\x1b[31m" + message + "\x1b[0m from reduce-only fill");
  session.captureStdout("[ERROR] " + message);
  assert.equal(session.nettingOpenErrors, 2);
  session.stderr = "";
  assert.throws(() => session.assertCleanStream(), /Cannot open NETTING position/);
  verifyStreamEvidence({ scenario: "twap", wsDecodeErrors: 0, nettingOpenErrors: 0 });
  assert.throws(() => verifyStreamEvidence({ scenario: "twap", wsDecodeErrors: 0 }), /Cannot open NETTING position/);
  assert.throws(() => verifyStreamEvidence({ scenario: "twap", nettingOpenErrors: 0 }), /Error parsing WebSocket message/);
  for (const nettingOpenErrors of [1, -1, "0", null, false]) {
    assert.throws(() => verifyStreamEvidence({ wsDecodeErrors: 0, nettingOpenErrors }), /Cannot open NETTING position/);
  }
});

test("force requires positive flat verification even with an empty residual list", () => {
  const report = { force_close_all: true, residual_positions: [] };
  for (const position_verification of [undefined, "not_applicable", "unverified"]) {
    assert.throws(() => verifyNukeResult({ ...report, position_verification }), /残仓尚未核实/);
  }
  assert.throws(() => verifyNukeResult({ ...report, position_verification: "verified_with_residuals" }), /仍有持仓/);
  verifyNukeResult({ ...report, position_verification: "verified_flat" });
  verifyNukeResult({ ...report, force_close_all: false, position_verification: "not_applicable" });
});
