export interface QuoteTick {
  readonly instrument_id: string;
  readonly bid_price: string;
  readonly ask_price: string;
  readonly bid_size: string;
  readonly ask_size: string;
  readonly ts_event: string;
  readonly ts_init: string;
}

export interface StrategyContext {
  log(message: string): void;
}

export interface Strategy {
  on_start?(ctx: StrategyContext): void;
  on_quote?(ctx: StrategyContext, quote: QuoteTick): void;
  on_stop?(ctx: StrategyContext): void;
}

export function defineStrategy(strategy: Strategy): Strategy {
  return strategy;
}
