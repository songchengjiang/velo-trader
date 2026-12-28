import { VeloIndicator, type QuoteTick } from "@velo/strategy-sdk";

/** Standardize each spread against the running sample, including this quote. */
export default VeloIndicator({
  input: "quote",
  create() {
    let count = 0, mean = 0, m2 = 0;
    return {
      update(tick: QuoteTick) {
        const spread = tick.ask_price - tick.bid_price;
        const delta = spread - mean;
        mean += delta / ++count;
        m2 += delta * (spread - mean);
        if (count < 2 || m2 <= 0) return undefined;
        return { value: (spread - mean) / Math.sqrt(m2 / (count - 1)) };
      },
    };
  },
});
