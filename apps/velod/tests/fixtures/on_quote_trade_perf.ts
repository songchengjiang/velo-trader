import { VeloStrategy, type StrategyContext } from "@velo/strategy-sdk";

const pendingLimit = Number("__PERF_PENDING_LIMIT__");
const cycles = Number("__PERF_CYCLES__");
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
  const summary = {
    done: ok + errors,
    ok,
    errors,
    openMs: percentiles(openMs),
    closeMs: percentiles(closeMs),
    quotes,
    quotesWhilePending,
    elapsedMs: receivedAt - startedAt,
    maxPending,
  };
  ctx.log(`perf ${JSON.stringify(summary)}`);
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

    // velod dispatches a run's trades in submission order.
    const opening = submitted % 2 === 0;
    const sentAt = Date.now();
    if (submitted === 0) startedAt = sentAt;
    submitted += 1;
    pending += 1;
    maxPending = Math.max(pending, maxPending);

    const receipt = opening
      ? ctx.trade.market({ side: "BUY", amount: "0.001" })
      : ctx.trade.close();
    void receipt.then(({ simulated, exchange }) => {
      const receivedAt = Date.now();
      const side = opening ? "BUY" : "SELL";
      if (
        simulated || exchange?.kind !== "order" ||
        exchange.data.order_status !== "FILLED" ||
        exchange.data.order_side !== side
      ) {
        throw new Error(`Expected a FILLED ${side} receipt`);
      }

      const samples = opening ? openMs : closeMs;
      samples.push(receivedAt - sentAt);
      complete(ctx, receivedAt);
    }).catch((error: unknown) => {
      const receivedAt = Date.now();
      errors += 1;
      if (errors === 1) {
        const operation = opening ? "open" : "close";
        const detail = error instanceof Error ? error.message : String(error);
        ctx.log(`perf_error ${operation} ${detail.slice(0, 140)}`);
      }
      complete(ctx, receivedAt);
    });
  },
});
