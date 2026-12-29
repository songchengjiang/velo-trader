import { test, assert, createTestHarness } from "@velo/strategy-sdk/testing";
import { Indicators } from "@velo/strategy-sdk";

test("all native indicator outputs", () => {
  const configs = [
    [{"kind": "ama", "periodEfficiencyRatio": 3, "periodFast": 2, "periodSlow": 5, "input": "bar"}, "value"],
    [{"kind": "dema", "period": 3, "input": "bar"}, "value"],
    [{"kind": "ema", "period": 3, "input": "bar"}, "value"],
    [{"kind": "hma", "period": 3, "input": "bar"}, "value"],
    [{"kind": "lr", "period": 3, "input": "bar"}, "slope"],
    [{"kind": "rma", "period": 3, "input": "bar"}, "value"],
    [{"kind": "sma", "period": 3, "input": "bar"}, "value"],
    [{"kind": "vidya", "period": 3, "cmoPeriod": 2, "input": "bar"}, "cmo_pct"],
    [{"kind": "vwap", "input": "bar"}, "value"],
    [{"kind": "wma", "period": 3, "weights": [1, 2, 3], "input": "bar"}, "value"],
    [{"kind": "zscore", "period": 3, "input": "bar"}, "std"],
    [{"kind": "imbalance", "input": "book_deltas"}, "value"],
    [{"kind": "amat", "fastPeriod": 2, "slowPeriod": 4, "signalPeriod": 2, "input": "bar"}, "short_run"],
    [{"kind": "aroon", "period": 3, "input": "bar"}, "aroon_down"],
    [{"kind": "bb", "period": 3, "k": 2, "input": "bar"}, "upper"],
    [{"kind": "bias", "period": 3, "input": "bar"}, "value"],
    [{"kind": "cci", "period": 3, "scalar": 0.015, "input": "bar"}, "value"],
    [{"kind": "cmo", "period": 3, "input": "bar"}, "value"],
    [{"kind": "dm", "period": 3, "input": "bar"}, "pos"],
    [{"kind": "ichimoku", "tenkanPeriod": 2, "kijunPeriod": 3, "senkouPeriod": 5, "displacement": 2, "input": "bar"}, "tenkan_sen"],
    [{"kind": "kvo", "fastPeriod": 2, "slowPeriod": 4, "input": "bar"}, "value"],
    [{"kind": "macd", "fastPeriod": 2, "slowPeriod": 4, "signalPeriod": 2, "input": "bar"}, "histogram"],
    [{"kind": "obv", "input": "bar"}, "value"],
    [{"kind": "pressure", "period": 3, "input": "bar"}, "value_cumulative"],
    [{"kind": "psl", "period": 3, "input": "bar"}, "value"],
    [{"kind": "roc", "period": 3, "mode": "RATIO", "input": "bar"}, "value"],
    [{"kind": "rsi", "period": 3, "input": "bar"}, "value"],
    [{"kind": "stochastics", "periodK": 3, "periodD": 2, "dMethod": "MOVING_AVERAGE", "input": "bar"}, "value_k"],
    [{"kind": "swings", "period": 3, "input": "bar"}, "direction"],
    [{"kind": "vhf", "period": 3, "input": "bar"}, "value"],
    [{"kind": "efficiency_ratio", "period": 3, "input": "bar"}, "value"],
    [{"kind": "spread_analyzer", "input": "quote", "capacity": 3}, "average"],
    [{"kind": "atr", "period": 3, "input": "bar"}, "value"],
    [{"kind": "dc", "period": 3, "input": "bar"}, "middle"],
    [{"kind": "fuzzy", "period": 3, "threshold1": 0.5, "threshold2": 1, "threshold3": 2, "threshold4": 3, "input": "bar"}, "vector"],
    [{"kind": "kc", "period": 3, "kMultiplier": 2, "input": "bar"}, "upper"],
    [{"kind": "kp", "period": 3, "kMultiplier": 2, "input": "bar"}, "value"],
    [{"kind": "rvi", "period": 3, "input": "bar"}, "value"],
    [{"kind": "vpin", "input": "trade", "bucketVolume": 2, "window": 2}, "value"],
    [{"kind": "vr", "period": 3, "input": "bar"}, "value"],
  ] as const;
  const indicators = Object.fromEntries(configs.map(([{kind, ...opts}]) =>
    [kind, Indicators[kind](opts as never)]));
  assert.equal(Object.keys(indicators).length, 40);
  const h = createTestHarness({
    indicators,
    on_stop(ctx) {
      for (const [{kind}, key] of configs) {
        const result = ctx.indicators[kind].read() as Record<string, unknown>;
        assert.ok(result?.initialized && Object.hasOwn(result, key), kind);
      }
      assert.approxEqual((ctx.indicators.sma.read() as any).value, 307/3);
    }
  }, {instrument:"BTC-USD-PERP.HYPERLIQUID"});
  h.start();
  const instrument_id="BTC-USD-PERP.HYPERLIQUID";
  const deltas = ["BUY","SELL"].map((side,i)=>({
    type:"OrderBookDelta", instrument_id, action:"ADD",
    order:{side,price:99+i*2,size:1+i,order_id:i+1},flags:32, sequence:1, ts_event:1, ts_init:1,
  }));
  h.emitBookDeltas({instrument_id,deltas,flags:32,sequence:1,ts_ms:1});
  for(let i=1;i<=64;i++){
    const mid=100+[0,3,4,2,1][i%5];
    const ts_ms=i*60_000;
    h.emitQuote({bid_price:mid-1,ask_price:mid+1,ts_ms});
    h.emitTrade({price:mid,size:2,aggressor_side:i%2 ? "SELLER":"BUYER",trade_id:String(i),ts_ms});
    h.emitBar({open:mid-1,high:mid+2,low:mid-2,close:mid,volume:50+i%4,ts_ms});
  }
  h.stop();
});
