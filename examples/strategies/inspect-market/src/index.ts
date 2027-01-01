// SPDX-License-Identifier: MIT OR Apache-2.0
import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const instrument = ctx.query.instrument();
    ctx.log(
      `${instrument.instrument} tick=${instrument.price_increment} size step=${instrument.size_increment}`,
    );

    const status = ctx.query.status();
    if (status.account_configured && status.execution_connected) {
      const positions = ctx.query.positions(instrument.instrument);
      ctx.log(`${instrument.symbol} has ${positions.length} position records`);
    }
  },
});
