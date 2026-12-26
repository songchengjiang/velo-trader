// Only the explicit testnet TWAP runner and its read-only verifier share this
// local journal. No account identifier, payload or trading state is persisted.
import assert from "node:assert/strict";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { setTimeout as waitForQuota } from "node:timers/promises";

const windowMs = 60_000;
const capacity = 1200;
const reserve = 300;
const cleanupReadReserve = 100;
const heavy = new Set(["twapHistory", "userTwapSliceFills", "userFillsByTime"]);

export function retryAfter(value, now = Date.now()) {
  if (!value) return undefined;
  if (/^\d+$/.test(value)) return Number(value) * 1000;
  if (!/^[A-Za-z]{3},/.test(value)) return undefined;
  const date = Date.parse(value);
  return Number.isFinite(date) ? Math.max(0, date - now) : undefined;
}

export function limited(error) {
  return /HTTP 429\b|Rate limited on (?:info|exchange)\b/i.test(error?.message);
}

export class TwapBudget {
  constructor({ path, now = Date.now, delay = waitForQuota } = {}) {
    this.path = path;
    this.now = now;
    this.delay = delay;
    const prior = path && existsSync(path) ? JSON.parse(readFileSync(path, "utf8")) : {};
    this.rows = prior.rows ?? [];
    this.retryAt = prior.retryAt ?? 0;
    this.cleanup = false;
  }

  debit(weight) {
    const now = this.now();
    this.rows = this.rows.filter(([at]) => at + windowMs > now);
    if (weight) this.rows.push([now, weight]);
    if (this.path) writeFileSync(this.path, JSON.stringify({ rows: this.rows, retryAt: this.retryAt }));
  }

  // Wait only for charged requests to leave the rolling window or for a
  // server quota deadline. A quota grant never counts as venue evidence.
  async admit(weight, urgent = this.cleanup, charge = false, headroom = 0) {
    const limit = capacity - (urgent ? headroom : reserve);
    assert(weight <= limit, "Request exceeds testnet quota");
    const deadline = this.now() + 2 * windowMs;
    for (;;) {
      const now = this.now();
      let until = this.retryAt;
      let total = weight;
      for (let i = this.rows.length - 1; i >= 0; --i) {
        const [at, cost] = this.rows[i];
        if (at + windowMs <= now) break;
        total += cost;
        if (total > limit) {
          until = Math.max(until, at + windowMs);
          break;
        }
      }
      if (until <= now) {
        if (charge) this.debit(weight);
        return;
      }
      assert(until <= deadline, "Testnet quota deadline exceeded");
      await this.delay(until - now);
    }
  }

  throttle(error, attempt = 0) {
    const hint = error.retryAfterMs ?? Number(error.message.match(/retry_after_ms=Some\((\d+)\)/)?.[1]);
    // Without a header, budget a fresh info request at the venue refill rate.
    // Repeated 429s increase this debt. No mutation is retried here.
    const cost = Math.max(20, Number(error.message.match(/weight=(\d+)/)?.[1]) || 0);
    const refill = Math.ceil(cost * windowMs / capacity) * (2 ** attempt);
    this.retryAt = Math.max(this.retryAt, this.now() + (hint > 0 ? hint : refill));
    this.debit(0);
  }

  // Leave room for emergency writes even when cleanup borrows quota.
  admitRead(weight, charge = false) {
    return this.admit(weight, this.cleanup, charge, cleanupReadReserve);
  }

  async read(type, send) {
    const weight = ["clearinghouseState", "spotClearinghouseState", "orderStatus"].includes(type) ? 2 : 20;
    for (let attempt = 0; ; ++attempt) {
      await this.admitRead(weight, true);
      try {
        const rows = await send();
        if (heavy.has(type) && Array.isArray(rows)) this.debit(Math.floor(rows.length / 20));
        return rows;
      } catch (error) {
        if (!limited(error)) throw error;
        this.throttle(error, attempt);
        if (attempt >= 3) throw error;
      }
    }
  }
}
