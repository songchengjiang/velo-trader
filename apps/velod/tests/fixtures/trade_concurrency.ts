import { VeloStrategy, type StrategyTradeError, type TradeResult } from "@velo/strategy-sdk";

function checkAccepted(receipt: TradeResult, orderId: string): void {
  if (
    receipt.simulated || receipt.exchange?.kind !== "order" ||
    receipt.exchange.data.order_status !== "ACCEPTED" ||
    receipt.exchange.data.venue_order_id !== orderId
  ) {
    throw new Error(`Expected accepted venue order ${orderId}`);
  }
}

function checkRejected(error: StrategyTradeError, code: string): void {
  if (error.code !== code) throw new Error(`Expected ${code}, received ${error.code}`);
}

export default VeloStrategy({
  on_start(ctx) {
    const order = { side: "BUY", amount: "0.004", tif: "gtc" } as const;
    const first = ctx.trade.limit({ ...order, price: "45000" });
    const dependent = ctx.trade.limit({ ...order, price: "44980", after: first });
    const independent = ctx.trade.limit({ ...order, price: "44990" });
    const rejected = ctx.trade.limit({ ...order, price: "44970" });
    const blocked = ctx.trade.limit({ ...order, price: "44960", after: rejected });

    const results = [
      first.then((receipt) => {
        checkAccepted(receipt, "70");
        ctx.log("first:accepted");
      }),
      independent.then((receipt) => {
        checkAccepted(receipt, "71");
        ctx.log("independent:accepted");
      }),
      dependent.then((receipt) => {
        checkAccepted(receipt, "72");
        ctx.log("dependent:accepted");
      }),
      rejected.then(
        () => { throw new Error("The rejection fixture was accepted"); },
        (error: StrategyTradeError) => {
          checkRejected(error, "order_rejected");
          ctx.log("rejected:order_rejected");
        },
      ),
      blocked.then(
        () => { throw new Error("The order dependent on a rejection was accepted"); },
        (error: StrategyTradeError) => {
          checkRejected(error, "strategy_trade_dependency_failed");
          ctx.log("blocked:strategy_trade_dependency_failed");
        },
      ),
    ];
    void Promise.all(results).then(
      () => ctx.log("all requests settled"),
      (error: unknown) => ctx.log(`fixture error: ${error}`),
    );
  },
});
