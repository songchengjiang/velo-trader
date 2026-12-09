import { VeloStrategy, type StrategyContext, type TradeResult } from "@velo/strategy-sdk";

const pendingLimit = Number("__PERF_PENDING_LIMIT__");
const cycles = Number("__PERF_CYCLES__");
const workload = String("__PERF_WORKLOAD__");
const limitOnly = workload !== "open_close";
const totalActions = cycles * 2;
const openMs: number[] = [];
const closeMs: number[] = [];
let submitted = 0;
let pending = 0;
let maxPending = 0;
let errors = 0;
let quotes = 0;
let quotesWhilePending = 0;
let startedAt = 0;
let finished = false;
let previous: Promise<TradeResult> | undefined;

function percentiles(samples: readonly number[]): number[] {
  if (samples.length === 0) return [];
  const sorted = [...samples].sort((left, right) => left - right);
  const length = sorted.length;
  return [
    sorted[Math.ceil(length * 0.5) - 1],
    sorted[Math.ceil(length * 0.95) - 1],
    sorted[Math.ceil(length * 0.99) - 1],
    sorted[length - 1],
  ];
}

function complete(ctx: StrategyContext, receivedAt: number): void {
  pending -= 1;
  if (pending !== 0 || (errors === 0 && submitted !== totalActions)) return;

  finished = true;
  const ok = openMs.length + closeMs.length;
  const latencies = limitOnly
    ? { limitMs: percentiles(openMs) }
    : { openMs: percentiles(openMs), closeMs: percentiles(closeMs) };
  const summary = {
    done: ok + errors,
    ok,
    errors,
    ...latencies,
    quotes,
    quotesWhilePending,
    elapsedMs: receivedAt - startedAt,
    maxPending,
  };
  ctx.log(`perf ${JSON.stringify(summary)}`);
}

function submit(ctx: StrategyContext): void {
  const opening = limitOnly || submitted % 2 === 0;
  const operation = limitOnly ? "limit" : opening ? "open" : "close";
  const sentAt = Date.now();
  if (submitted === 0) startedAt = sentAt;
  submitted += 1;
  pending += 1;
  maxPending = Math.max(pending, maxPending);

  const after = workload === "independent_limits" ? undefined : previous;
  const receipt = limitOnly
    ? ctx.trade.limit({ side: "BUY", amount: "0.001", price: "45000", tif: "gtc", after })
    : opening
    ? ctx.trade.market({ side: "BUY", amount: "0.001", after })
    : ctx.trade.close({ after });
  previous = receipt;
  void receipt.then(({ simulated, exchange }) => {
    const receivedAt = Date.now();
    const side = opening ? "BUY" : "SELL";
    const expected = limitOnly ? "ACCEPTED" : "FILLED";
    if (
      simulated || exchange?.kind !== "order" ||
      exchange.data.order_status !== expected ||
      exchange.data.order_side !== side
    ) {
      throw new Error(`Expected a ${expected} ${side} receipt`);
    }

    const samples = opening ? openMs : closeMs;
    samples.push(receivedAt - sentAt);
    complete(ctx, receivedAt);
  }).catch((error: unknown) => {
    const receivedAt = Date.now();
    errors += 1;
    if (errors === 1) {
      const detail = error instanceof Error ? error.message : String(error);
      ctx.log(`perf_error ${operation} ${detail.slice(0, 140)}`);
    }
    complete(ctx, receivedAt);
  });
}

export default VeloStrategy({
  on_start(ctx) {
    if (
      !Number.isSafeInteger(pendingLimit) || pendingLimit < 1 ||
      !Number.isSafeInteger(cycles) || cycles < 1 ||
      !Number.isSafeInteger(totalActions)
    ) {
      throw new Error("Expected positive integer cycles and pending limit");
    }
    ctx.log("perf_ready");
  },

  on_quote(ctx) {
    if (finished) return;
    quotes += 1;
    if (pending > 0) quotesWhilePending += 1;
    if (errors > 0 || submitted === totalActions || pending >= pendingLimit) {
      return;
    }

    const perQuote = Math.min(totalActions - submitted, limitOnly ? pendingLimit - pending : 1);
    for (let count = 0; count < perQuote; count++) {
      submit(ctx);
    }
  },
});
