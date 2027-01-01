// SPDX-License-Identifier: LGPL-3.0-or-later
import { Indicators } from "@velo/strategy-sdk";

const indicators = {
  ama: Indicators.ama({periodEfficiencyRatio: 3, periodFast: 2, periodSlow: 5}),
  dema: Indicators.dema({period: 3}),
  ema: Indicators.ema({period: 3}),
  hma: Indicators.hma({period: 3}),
  lr: Indicators.lr({period: 3}),
  rma: Indicators.rma({period: 3}),
  sma: Indicators.sma({period: 3}),
  vidya: Indicators.vidya({period: 3, cmoPeriod: 2}),
  vwap: Indicators.vwap(),
  wma: Indicators.wma({period: 3, weights: [1, 2, 3]}),
  zscore: Indicators.zscore({period: 3}),
  imbalance: Indicators.imbalance({input: "book_deltas"}),
  aroon: Indicators.aroon({period: 3}),
  bb: Indicators.bb({period: 3, k: 2}),
  bias: Indicators.bias({period: 3}),
  cci: Indicators.cci({period: 3, scalar: 0.015}),
  cmo: Indicators.cmo({period: 3}),
  dm: Indicators.dm({period: 3}),
  ichimoku: Indicators.ichimoku({tenkanPeriod: 2, kijunPeriod: 3, senkouPeriod: 5, displacement: 2}),
  kvo: Indicators.kvo({fastPeriod: 2, slowPeriod: 4}),
  macd: Indicators.macd({fastPeriod: 2, slowPeriod: 4, signalPeriod: 2}),
  obv: Indicators.obv(),
  psl: Indicators.psl({period: 3}),
  roc: Indicators.roc({period: 3, mode: "RATIO"}),
  rsi: Indicators.rsi({period: 3}),
  stochastics: Indicators.stochastics({periodK: 3, periodD: 2, dMethod: "MOVING_AVERAGE"}),
  vhf: Indicators.vhf({period: 3}),
  efficiency_ratio: Indicators.efficiency_ratio({period: 3}),
  spread_analyzer: Indicators.spread_analyzer({input: "quote", capacity: 3}),
  atr: Indicators.atr({period: 3}),
  dc: Indicators.dc({period: 3}),
  kc: Indicators.kc({period: 3, kMultiplier: 2}),
  rvi: Indicators.rvi({period: 3}),
  vpin: Indicators.vpin({input: "trade", bucketVolume: 2, window: 2}),
  vr: Indicators.vr({period: 3}),
};
for (const kind of ["amat", "pressure", "swings", "fuzzy", "kp"]) {
  if (kind in Indicators) throw Error("Unexpected indicator " + kind);
}
const names = Object.keys(indicators);
if (names.length !== 35 || Object.keys(Indicators).some(k => !names.includes(k))) {
  throw Error("Unexpected SDK indicator catalogue");
}

function capture(ctx, input) {
  const frame = {};
  for (const name of names) {
    if (input && indicators[name].input !== input) continue;
    const value = ctx.indicators[name].read();
    if (value === null) throw Error("Warmup must return undefined");
    frame[name] = value === undefined ? null : value;
  }
  // Each log line is limited to 512 bytes.
  const text = JSON.stringify(frame);
  for (let i = 0; i < text.length; i += 480) ctx.log(text.slice(i, i + 480));
}

export default {
  indicators,
  on_start(ctx) { capture(ctx); },
  on_bar(ctx, bar) {
    if (bar.instrument_id !== "BTC-USD-PERP.HYPERLIQUID" || bar.timeframe !== "1m" ||
        bar.bar_type !== bar.instrument_id + "-1-MINUTE-LAST-EXTERNAL") throw Error("bar routing");
    capture(ctx, "bar");
  },
  on_quote(ctx) { capture(ctx, "quote"); },
  on_trade(ctx) { capture(ctx, "trade"); },
  on_book_deltas(ctx) { capture(ctx, "book_deltas"); },
};
