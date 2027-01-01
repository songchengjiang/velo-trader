// SPDX-License-Identifier: MIT OR Apache-2.0
import { VeloIndicator, type Bar } from "@velo/strategy-sdk";

/** Percentage change from the previous valid closing price. */
export default VeloIndicator({
  input: "bar",
  create() {
    let previousClose: number | undefined;

    return {
      update(bar: Bar) {
        const close = Number(bar.close);
        if (!Number.isFinite(close) || close <= 0) return undefined;

        const priorClose = previousClose;
        previousClose = close;
        if (priorClose === undefined) return undefined;

        return { value: ((close - priorClose) / priorClose) * 100 };
      },
    };
  },
});
