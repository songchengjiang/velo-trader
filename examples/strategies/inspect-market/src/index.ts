import { VeloStrategy } from "@velo/strategy-sdk";

export default VeloStrategy({
  on_start(ctx) {
    const instrument = ctx.query.instrument() as {
      instrument: string;
      symbol: string;
      price_increment: string;
      size_increment: string;
    };
    ctx.log(
      `${instrument.instrument} tick=${instrument.price_increment} size step=${instrument.size_increment}`,
    );

    const status = ctx.query.status() as {
      account_configured: boolean;
      execution_connected: boolean;
    };
    if (status.account_configured && status.execution_connected) {
      const positions = ctx.query.positions(instrument.instrument) as readonly unknown[];
      ctx.log(`${instrument.symbol} has ${positions.length} position records`);
    }
  },
});
