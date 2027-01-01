// SPDX-License-Identifier: MIT OR Apache-2.0
/** Decimal text or finite JS number accepted by strategy trade methods. */
export type DecimalInput = number | string;

/** Decimal text returned by account/query reports. */
export type DecimalString = string;

/** A Unix timestamp in milliseconds (exact IEEE-754 integer). */
export type UnixMillis = number;

export type OrderSide = "BUY" | "SELL";
export type OrderType =
  | "MARKET"
  | "LIMIT"
  | "STOP_MARKET"
  | "STOP_LIMIT"
  | "MARKET_TO_LIMIT"
  | "MARKET_IF_TOUCHED"
  | "LIMIT_IF_TOUCHED"
  | "TRAILING_STOP_MARKET"
  | "TRAILING_STOP_LIMIT";
export type TimeInForce = "GTC" | "IOC" | "FOK" | "GTD" | "DAY";
export type StrategyTimeInForce = "gtc" | "ioc" | "alo";
export type OrderStatus =
  | "INITIALIZED"
  | "DENIED"
  | "SUBMITTED"
  | "ACCEPTED"
  | "REJECTED"
  | "CANCELED"
  | "EXPIRED"
  | "TRIGGERED"
  | "PENDING_UPDATE"
  | "PENDING_CANCEL"
  | "PARTIALLY_FILLED"
  | "FILLED";
export type PositionSide = "FLAT" | "LONG" | "SHORT";
export type MarginMode = "cross" | "isolated";
export type AggressorSide = "NO_AGGRESSOR" | "BUY" | "SELL";
export type BookAction = "ADD" | "UPDATE" | "DELETE" | "CLEAR";

interface ExecutionEvent {
  readonly strategy_id: string;
  readonly instrument_id: string;
  readonly event_id: string;
  readonly ts_event: UnixMillis;
}

interface OrderEventFields extends ExecutionEvent {
  readonly client_order_id: string;
  readonly reconciliation: boolean;
  readonly causation_id?: string;
}

export interface OrderAccepted extends OrderEventFields {
  readonly type: "OrderAccepted";
  readonly venue_order_id: string;
  readonly account_id: string;
}

export interface OrderCanceled extends OrderEventFields {
  readonly type: "OrderCanceled";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
  readonly reason?: string;
}

export interface OrderDenied extends ExecutionEvent {
  readonly type: "OrderDenied";
  readonly client_order_id: string;
  readonly reason: string;
  readonly causation_id?: string;
}

export interface OrderRejected extends OrderEventFields {
  readonly type: "OrderRejected";
  readonly account_id: string;
  readonly reason: string;
  readonly due_post_only: boolean;
}

export interface OrderTriggered extends OrderEventFields {
  readonly type: "OrderTriggered";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
}

export interface OrderFilled extends OrderEventFields {
  readonly type: "OrderFilled";
  readonly venue_order_id: string;
  readonly account_id: string;
  readonly trade_id: string;
  readonly order_side: OrderSide;
  readonly order_type: OrderType;
  readonly last_qty: DecimalString;
  readonly last_px: DecimalString;
  readonly currency: string;
  readonly liquidity_side: "UNKNOWN" | "MAKER" | "TAKER";
  readonly position_id: string | null;
  readonly commission: DecimalString | null;
  readonly info: Readonly<Record<string, string>> | null;
}

export interface OrderExpired extends OrderEventFields {
  readonly type: "OrderExpired";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
}

export interface OrderUpdated extends OrderEventFields {
  readonly type: "OrderUpdated";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
  readonly quantity: DecimalString;
  readonly price: DecimalString | null;
  readonly trigger_price: DecimalString | null;
}

export interface OrderModifyRejected extends OrderEventFields {
  readonly type: "OrderModifyRejected";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
  readonly reason: string;
}

export interface OrderModifyDenied extends ExecutionEvent {
  readonly type: "OrderModifyDenied";
  readonly client_order_id: string;
  readonly reason: string;
  readonly causation_id?: string;
}

export interface OrderCancelRejected extends OrderEventFields {
  readonly type: "OrderCancelRejected";
  readonly venue_order_id: string | null;
  readonly account_id: string | null;
  readonly reason: string;
}

export interface OrderCancelDenied extends ExecutionEvent {
  readonly type: "OrderCancelDenied";
  readonly client_order_id: string;
  readonly reason: string;
  readonly causation_id?: string;
}

export type OrderEvent =
  | OrderAccepted
  | OrderCanceled
  | OrderCancelDenied
  | OrderCancelRejected
  | OrderDenied
  | OrderExpired
  | OrderFilled
  | OrderModifyDenied
  | OrderModifyRejected
  | OrderRejected
  | OrderTriggered
  | OrderUpdated;

interface PositionEventFields extends ExecutionEvent {
  readonly position_id: string;
  readonly account_id: string;
  readonly opening_order_id: string;
  readonly entry: OrderSide;
  readonly side: PositionSide;
  readonly signed_qty: DecimalString;
  readonly quantity: DecimalString;
  readonly last_qty: DecimalString;
  readonly last_px: DecimalString;
  readonly currency: string;
  readonly avg_px_open: DecimalString;
  readonly realized_pnl: DecimalString | null;
}

interface PositionAfterOpen extends PositionEventFields {
  readonly peak_quantity: DecimalString;
  readonly avg_px_close: DecimalString | null;
  readonly realized_return: number;
  readonly unrealized_pnl: DecimalString;
  readonly ts_opened: UnixMillis;
}

export interface PositionOpened extends PositionEventFields {
  readonly type: "PositionOpened";
}

export interface PositionChanged extends PositionAfterOpen {
  readonly type: "PositionChanged";
}

export interface PositionClosed extends PositionAfterOpen {
  readonly type: "PositionClosed";
  readonly closing_order_id: string | null;
  readonly duration_ms: number;
  readonly ts_closed: UnixMillis | null;
}

export type PositionEvent = PositionOpened | PositionChanged | PositionClosed;

/** Numeric hot-path quote tick (timestamps in milliseconds). */
export interface QuoteTick {
  readonly type?: "QuoteTick";
  readonly instrument_id: string;
  readonly bid_price: number;
  readonly ask_price: number;
  readonly bid_size: number;
  readonly ask_size: number;
  readonly ts_event: UnixMillis;
  readonly ts_init: UnixMillis;
}

/** Numeric hot-path trade tick (timestamps in milliseconds). */
export interface TradeTick {
  readonly type?: "TradeTick";
  readonly instrument_id: string;
  readonly price: number;
  readonly size: number;
  readonly aggressor_side: AggressorSide;
  readonly trade_id: string;
  readonly ts_event: UnixMillis;
  readonly ts_init: UnixMillis;
}

export interface BookOrder {
  readonly side: OrderSide | "NO_ORDER_SIDE";
  readonly price: number;
  readonly size: number;
  readonly order_id: number;
}

/** @experimental Prefer ctx.book(instrument?, depth?) for a local snapshot. */
export interface OrderBookDelta {
  readonly type: "OrderBookDelta";
  readonly instrument_id: string;
  readonly action: BookAction;
  readonly order: BookOrder;
  readonly flags: number;
  readonly sequence: number;
  readonly ts_event: UnixMillis;
  readonly ts_init: UnixMillis;
}

/** @experimental Prefer ctx.book(instrument?, depth?) for a local snapshot. */
export interface OrderBookDeltas {
  readonly instrument_id: string;
  readonly deltas: readonly OrderBookDelta[];
  readonly flags: number;
  readonly sequence: number;
  readonly ts_event: UnixMillis;
  readonly ts_init: UnixMillis;
}

/** Top-N L2 book snapshot returned by zero-latency `ctx.book(instrument?, depth?)`. */
export interface BookSnapshot {
  readonly instrument_id: string;
  readonly bids: readonly (readonly [number, number])[];
  readonly asks: readonly (readonly [number, number])[];
  readonly ts_ms: UnixMillis;
}

/** Mark price & funding rate update delivered to `on_mark_funding`. */
export interface MarkFundingEvent {
  readonly instrument_id: string;
  readonly mark_price: number;
  readonly index_price: number;
  readonly funding_rate: number;
  readonly next_funding_ts_ms: UnixMillis;
  readonly ts_event: UnixMillis;
}

export type BarType = string;

/** Numeric closed OHLCV bar (timestamps in milliseconds). */
export interface Bar {
  readonly type: "Bar";
  readonly instrument_id: string;
  readonly timeframe: string;
  /** Opaque routing key for subscriptions and multi-timeframe indicators. */
  readonly bar_type: BarType;
  readonly open: number;
  readonly high: number;
  readonly low: number;
  readonly close: number;
  readonly volume: number;
  readonly ts_event: UnixMillis;
  readonly ts_init: UnixMillis;
}

export interface MarketTradeOptions {
  readonly instrument?: string;
  readonly side: OrderSide;
  readonly amount: DecimalInput;
  readonly slippage_bps?: number;
  readonly sl?: DecimalInput;
  readonly tp?: DecimalInput;
  readonly reduce_only?: boolean;
  readonly ttl_ms?: number;
}

export interface LimitTradeOptions {
  readonly instrument?: string;
  readonly side: OrderSide;
  readonly amount: DecimalInput;
  readonly price: DecimalInput;
  readonly tif?: StrategyTimeInForce;
  readonly sl?: DecimalInput;
  readonly tp?: DecimalInput;
  readonly reduce_only?: boolean;
  readonly ttl_ms?: number;
}

export interface StopTradeOptions {
  readonly instrument?: string;
  readonly side: OrderSide;
  readonly amount?: DecimalInput;
  readonly trigger: DecimalInput;
  readonly limit_price?: DecimalInput;
  readonly reduce_only?: boolean;
  readonly ttl_ms?: number;
}

export interface TakeTradeOptions {
  readonly instrument?: string;
  readonly side: OrderSide;
  readonly amount: DecimalInput;
  readonly trigger: DecimalInput;
  readonly limit_price?: DecimalInput;
  readonly reduce_only?: boolean;
  readonly ttl_ms?: number;
}

export type BatchOrderLeg =
  | {
      readonly kind: "market";
      readonly side: OrderSide;
      readonly amount: DecimalInput;
      readonly slippage_bps?: number;
      readonly reduce_only?: boolean;
    }
  | {
      readonly kind: "limit";
      readonly side: OrderSide;
      readonly amount: DecimalInput;
      readonly price: DecimalInput;
      readonly tif?: StrategyTimeInForce;
      readonly reduce_only?: boolean;
    }
  | {
      readonly kind: "stop";
      readonly side: OrderSide;
      readonly amount: DecimalInput;
      readonly trigger: DecimalInput;
      readonly limit_price?: DecimalInput;
      readonly reduce_only?: boolean;
    }
  | {
      readonly kind: "take";
      readonly side: OrderSide;
      readonly amount: DecimalInput;
      readonly trigger: DecimalInput;
      readonly limit_price?: DecimalInput;
      readonly reduce_only?: boolean;
    };

export interface BatchTradeOptions {
  readonly instrument?: string;
  readonly orders: readonly BatchOrderLeg[];
  readonly ttl_ms?: number;
}

export interface AmendTradeOptions {
  readonly instrument?: string;
  readonly order_id: string;
  readonly price?: DecimalInput;
  readonly amount?: DecimalInput;
  readonly ttl_ms?: number;
}

export interface BatchModifyLeg {
  readonly order_id: string;
  readonly price?: DecimalInput;
  readonly amount?: DecimalInput;
}

export interface BatchModifyOptions {
  readonly instrument?: string;
  readonly modifies: readonly BatchModifyLeg[];
  readonly ttl_ms?: number;
}

export interface CancelTradeOptions {
  readonly instrument?: string;
  readonly order_id: string;
}

export interface BatchCancelOptions {
  readonly instrument?: string;
  readonly order_ids: readonly string[];
}

export type CancelAllOptions =
  | { readonly instrument?: string; readonly all_owned?: never }
  | { readonly all_owned: true; readonly instrument?: never };

export interface CloseTradeOptions {
  readonly instrument?: string;
  readonly amount?: DecimalInput;
  readonly ttl_ms?: number;
}

/**
 * Fire-and-Forget trading surface.
 *
 * Every method synchronously allocates and returns a deterministic `client_order_id`
 * (`S<run>-<seq>`). Multi-leg orders derive deterministic child IDs from the returned base ID:
 * - `batch`: `${cloid}-0`, `${cloid}-1`, ...
 * - `market`/`limit` with `sl`/`tp`: entry uses `${cloid}`, children use `${cloid}-sl` and `${cloid}-tp`.
 * Venue acceptance, fills, updates, expirations, cancels, and rejections arrive via `on_order_event`.
 */
export interface StrategyTradeApi {
  market(options: MarketTradeOptions): string;
  limit(options: LimitTradeOptions): string;
  stop(options: StopTradeOptions): string;
  take(options: TakeTradeOptions): string;
  batch(options: BatchTradeOptions): string;
  amend(options: AmendTradeOptions): string;
  batchModify(options: BatchModifyOptions): string;
  cancel(options: CancelTradeOptions): string;
  batchCancel(options: BatchCancelOptions): string;
  cancelAll(options?: CancelAllOptions): string;
  close(options?: CloseTradeOptions): string;
}

export interface QuoteSnapshot {
  readonly instrument_id: string;
  readonly bid_price: DecimalString;
  readonly ask_price: DecimalString;
  readonly bid_size: DecimalString;
  readonly ask_size: DecimalString;
  readonly ts_event_ms: UnixMillis;
}

export interface AccountSummary {
  readonly account_id: string;
  readonly account_type: "cash" | "margin";
  readonly base_currency: string | null;
  readonly balances: readonly AccountBalanceEntry[];
  readonly margins: readonly MarginBalanceEntry[];
  readonly ts_event_ms: UnixMillis;
}

export interface AccountBalanceEntry {
  readonly currency: string;
  readonly total: DecimalString;
  readonly locked: DecimalString;
  readonly free: DecimalString;
}

export interface MarginBalanceEntry {
  readonly currency: string;
  readonly initial: DecimalString;
  readonly maintenance: DecimalString;
  readonly instrument_id?: string;
}

export interface OrderReport {
  readonly account_id: string;
  readonly instrument_id: string;
  readonly client_order_id?: string;
  readonly venue_order_id: string;
  readonly side: Lowercase<OrderSide>;
  readonly order_type: Lowercase<OrderType>;
  readonly time_in_force: Lowercase<TimeInForce>;
  readonly status: Lowercase<OrderStatus>;
  readonly quantity: DecimalString;
  readonly filled_qty: DecimalString;
  readonly price?: DecimalString;
  readonly trigger_price?: DecimalString;
  readonly avg_px?: DecimalString;
  readonly post_only: boolean;
  readonly reduce_only: boolean;
  readonly cancel_reason?: string;
  readonly ts_accepted_ms: UnixMillis;
  readonly ts_last_ms: UnixMillis;
}

export interface FillRecord {
  readonly account_id: string;
  readonly instrument_id: string;
  readonly client_order_id?: string;
  readonly venue_order_id: string;
  readonly trade_id: string;
  readonly side: Lowercase<OrderSide>;
  readonly last_qty: DecimalString;
  readonly last_px: DecimalString;
  readonly commission: DecimalString;
  readonly commission_currency: string;
  readonly liquidity_side: "maker" | "taker" | "unknown";
  readonly ts_event_ms: UnixMillis;
}

export interface PositionReport {
  readonly account_id: string;
  readonly instrument_id: string;
  readonly side: Lowercase<PositionSide>;
  readonly quantity: DecimalString;
  readonly signed_qty: DecimalString;
  readonly avg_px_open?: DecimalString;
  readonly ts_last_ms: UnixMillis;
}

export interface InstrumentInfo {
  readonly symbol: string;
  readonly instrument: string;
  readonly product: "perpetual" | "hip3" | "spot" | "outcome";
  readonly price_increment: DecimalString;
  readonly size_increment: DecimalString;
}

export interface InstrumentPage {
  readonly instruments: readonly InstrumentInfo[];
  readonly page: number;
  readonly page_size: number;
  readonly total: number;
}

export interface FundingPayment {
  readonly ts_ms: UnixMillis;
  readonly instrument_id?: string;
  readonly currency: string;
  readonly amount: DecimalString;
  readonly position_size: DecimalString;
  readonly funding_rate: DecimalString;
}

export interface MarginSettings {
  readonly leverage: number;
  readonly mode: MarginMode;
}

export interface RecoveryStatus {
  readonly state: "disabled" | "initializing" | "ready" | "waiting_for_reconciliation";
  readonly pending_count: number;
  readonly native_unconfirmed_count: number;
  readonly orphan_open_order_count: number;
  readonly unverified_fault_orders: number;
  readonly account_configured: boolean;
  readonly funding_unsettled?: boolean;
  readonly execution_connected: boolean;
  readonly execution_health?: Readonly<Record<string, unknown>>;
  readonly last_error?: string;
  readonly nuke_task?: NukeStatusSummary;
}

export interface NukeStatusSummary {
  readonly position_verification: "not_applicable" | "unverified" | "verified_flat" | "verified_with_residuals";
  readonly task_id: string;
  readonly state:
    | "latched"
    | "freezing_participants"
    | "canceling"
    | "reconciling_fills"
    | "reducing"
    | "verifying"
    | "completed_latched"
    | "halted_for_manual_review";
  readonly force_close_all: boolean;
  readonly latched: boolean;
  readonly updated_at_ms: UnixMillis;
  readonly residual_position_count: number;
  readonly failure_reasons?: readonly string[];
}

export interface RiskStatus {
  readonly halt_reason?: string;
  readonly recovering: boolean;
  readonly min_liquidation_buffer_bps?: number;
  readonly paused: boolean;
  readonly max_order_notional: DecimalString | null;
  readonly max_market_exposure: DecimalString | null;
  readonly max_account_exposure?: DecimalString;
  readonly max_adverse_price_bps?: number;
  readonly max_spread_bps?: number;
  readonly max_daily_loss?: DecimalString;
  readonly max_drawdown_pct?: DecimalString;
  readonly max_open_orders?: number;
  readonly max_order_submit_rate?: string;
  readonly max_cancel_rate?: string;
  readonly open_orders_count: number;
  readonly total_open_notional: DecimalString;
  readonly current_equity?: DecimalString;
  readonly peak_equity?: DecimalString;
  readonly day_start_equity?: DecimalString;
  readonly audit_dropped: number | string;
  readonly per_strategy?: Readonly<Record<string, StrategyRiskStatus>>;
}

export interface StrategyRiskStatus {
  readonly halt_reason?: string;
  readonly max_daily_loss?: DecimalString;
  readonly max_consecutive_rejections?: number;
  readonly daily_pnl: DecimalString;
  readonly consecutive_rejections: number;
  readonly paused: boolean;
  readonly max_order_notional?: DecimalString;
  readonly max_market_exposure?: DecimalString;
  readonly max_open_orders?: number;
  readonly open_notional: DecimalString;
}

export interface StrategyQueryApi {
  /** Reads the latest quote visible in this callback. Missing or stale live quotes throw. */
  quote(instrument?: string): QuoteSnapshot;
  /** In live and paper, reads the same local depth as ctx.book and throws if unavailable. */
  book(instrument?: string, depth?: number): BookSnapshot;
  /** Reads immutable metadata for a bound market, role or unambiguous symbol alias. */
  instrument(instrument?: string): InstrumentInfo;
  instruments(page?: number): InstrumentPage;
  balance(instrument?: string): AccountSummary;
  positions(instrument?: string): readonly PositionReport[];
  orders(instrument?: string): readonly OrderReport[];
  order(id: string, instrument?: string): OrderReport | null;
  /** Account fills observed in this node's cache within the inclusive interval.
   * A restart can truncate this history. No exchange history request is made.
   * Live/Paper reject scans above 16,384 orders and events, results above
   * 512 fills, and scans exceeding 10 ms or the remaining query budget. */
  fills(options?: { instrument?: string; from_ms?: number; to_ms?: number } | string): readonly FillRecord[];
  /** Throws unsupported_query when no local funding payment history is available.
   * on_mark_funding reports rate updates only. */
  funding(options?: { instrument?: string; from_ms?: number; to_ms?: number }): readonly FundingPayment[];
  /** Throws unsupported_query when no local leverage settings are available. */
  leverage(instrument?: string): MarginSettings;
  status(): RecoveryStatus;
  risk(): RiskStatus;
}

export interface IndicatorHandle<T = unknown> {
  read(): T | undefined;
}

export interface StrategyParamSpec {
  readonly type: "number" | "integer" | "decimal" | "boolean" | "string";
  readonly default: number | boolean | string;
  readonly min?: number | string;
  readonly max?: number | string;
  readonly unit?: string;
  readonly enum?: readonly (number | boolean | string)[];
  readonly description?: string;
}

export type LogLevel = "debug" | "info" | "warn" | "error";
export type LogFieldValue = string | number | boolean | null;
export type LogFields = Readonly<Record<string, LogFieldValue>>;
export interface StrategyLogger {
  (message: string, fields?: LogFields): void;
  readonly debug: (message: string, fields?: LogFields) => void;
  readonly info: (message: string, fields?: LogFields) => void;
  readonly warn: (message: string, fields?: LogFields) => void;
  readonly error: (message: string, fields?: LogFields) => void;
}

export interface StrategyContext<
  P extends Record<string, unknown> = Record<string, unknown>,
  I extends Record<string, IndicatorHandle<unknown>> = Record<string, IndicatorHandle<unknown>>,
> {
  /** Immutable role-to-canonical-instrument mapping (empty for role-free strategies). */
  readonly roles: Readonly<Record<string, string>>;
  readonly log: StrategyLogger;
  readonly book: (instrument?: string, depth?: number) => BookSnapshot | null;
  readonly query: StrategyQueryApi;
  readonly trade: StrategyTradeApi;
  readonly indicators: I;
  readonly params: Readonly<P>;
  readonly paramVersion: number;
}

/** A role owns a unique instrument. Bars are declared by fixed close interval (e.g. `"bar:1m"`). */
export interface StrategyRole {
  readonly name: string;
  readonly permission: "observe" | "trade";
  readonly inputs: readonly ("quote" | "trade" | "book_deltas" | `bar:${string}`)[];
  /** Role name, `role/input`, or `indicator:alias`. */
  readonly depends_on?: readonly string[];
}

export interface StrategyModule<
  P extends Record<string, unknown> = Record<string, unknown>,
  I extends Record<string, IndicatorHandle<unknown>> = Record<string, IndicatorHandle<unknown>>,
> {
  readonly roles?: readonly StrategyRole[];
  readonly params?: Record<string, StrategyParamSpec>;
  readonly indicators?: Record<string, unknown>;
  readonly timer_ms?: number;
  /** Live/Paper only. Allow adjacent quotes for one market to merge with an audit record. Defaults to false. */
  readonly conflate_quotes?: boolean;
  on_start?(ctx: StrategyContext<P, I>): void;
  on_param_change?(ctx: StrategyContext<P, I>, next: Readonly<P>, version: number): void;
  on_quote?(ctx: StrategyContext<P, I>, tick: QuoteTick): void;
  on_trade?(ctx: StrategyContext<P, I>, tick: TradeTick): void;
  /** @experimental Prefer ctx.book(instrument?, depth?) for a local snapshot. */
  on_book_deltas?(ctx: StrategyContext<P, I>, deltas: OrderBookDeltas): void;
  on_bar?(ctx: StrategyContext<P, I>, bar: Bar): void;
  on_timer?(ctx: StrategyContext<P, I>, now_ms: UnixMillis): void;
  on_mark_funding?(ctx: StrategyContext<P, I>, ev: MarkFundingEvent): void;
  on_order_event?(ctx: StrategyContext<P, I>, event: OrderEvent): void;
  on_position_event?(ctx: StrategyContext<P, I>, event: PositionEvent): void;
  on_stop?(ctx: StrategyContext<P, I>): void;
}

export function defineStrategy<
  P extends Record<string, unknown> = Record<string, unknown>,
  I extends Record<string, IndicatorHandle<unknown>> = Record<string, IndicatorHandle<unknown>>,
>(strategy: StrategyModule<P, I>): StrategyModule<P, I> {
  return strategy;
}

/** Backwards-compatible alias for {@link defineStrategy}. */
export const VeloStrategy = defineStrategy;

export type IndicatorInput = "bar" | "quote" | "trade" | "book_deltas";

export interface IndicatorDeclaration<Output = unknown> {
  readonly kind: string;
  readonly input?: IndicatorInput;
  /** Bound role name (required for multi-role Form B strategies). */
  readonly instrument?: string;
  readonly timeframe?: string;
  readonly [key: string]: unknown;
  readonly _output?: Output;
}

function nativeIndicator(kind: string, defaultInput: IndicatorInput) {
  return (options?: Record<string, unknown>): IndicatorDeclaration => ({
    ...options,
    kind,
    input: (options?.input as IndicatorInput | undefined) ?? defaultInput,
  });
}

export const Indicators = Object.freeze({
  ama: nativeIndicator("ama", "bar"),
  dema: nativeIndicator("dema", "bar"),
  ema: nativeIndicator("ema", "bar"),
  hma: nativeIndicator("hma", "bar"),
  lr: nativeIndicator("lr", "bar"),
  rma: nativeIndicator("rma", "bar"),
  sma: nativeIndicator("sma", "bar"),
  vidya: nativeIndicator("vidya", "bar"),
  vwap: nativeIndicator("vwap", "bar"),
  wma: nativeIndicator("wma", "bar"),
  zscore: nativeIndicator("zscore", "bar"),
  imbalance: nativeIndicator("imbalance", "book_deltas"),
  aroon: nativeIndicator("aroon", "bar"),
  bb: nativeIndicator("bb", "bar"),
  bias: nativeIndicator("bias", "bar"),
  cci: nativeIndicator("cci", "bar"),
  cmo: nativeIndicator("cmo", "bar"),
  dm: nativeIndicator("dm", "bar"),
  ichimoku: nativeIndicator("ichimoku", "bar"),
  kvo: nativeIndicator("kvo", "bar"),
  macd: nativeIndicator("macd", "bar"),
  obv: nativeIndicator("obv", "bar"),
  psl: nativeIndicator("psl", "bar"),
  roc: nativeIndicator("roc", "bar"),
  rsi: nativeIndicator("rsi", "bar"),
  stochastics: nativeIndicator("stochastics", "bar"),
  vhf: nativeIndicator("vhf", "bar"),
  efficiency_ratio: nativeIndicator("efficiency_ratio", "bar"),
  spread_analyzer: nativeIndicator("spread_analyzer", "quote"),
  atr: nativeIndicator("atr", "bar"),
  dc: nativeIndicator("dc", "bar"),
  kc: nativeIndicator("kc", "bar"),
  rvi: nativeIndicator("rvi", "bar"),
  vpin: nativeIndicator("vpin", "bar"),
  vr: nativeIndicator("vr", "bar"),
});

export function VeloIndicator(
  definition:
    | { readonly inputs: Record<string, { readonly type: IndicatorInput; readonly timeframe?: string; readonly instrument?: string }>; create(): object }
    | { readonly input: IndicatorInput; readonly instrument?: string; readonly timeframe?: string; create(): object },
): (options?: {
  readonly instrument?: string;
  readonly timeframe?: string;
  readonly timeframes?: Readonly<Record<string, string | undefined>>;
}) => IndicatorDeclaration {
  if ("inputs" in definition) {
    return (options) => {
      const inputs: Record<string, { readonly type: IndicatorInput; readonly timeframe?: string; readonly instrument?: string }> = { ...definition.inputs };
      for (const [alias, timeframe] of Object.entries(options?.timeframes ?? {})) {
        if (timeframe === undefined) continue;
        const input = inputs[alias];
        if (input?.type !== "bar") throw new TypeError(`Candle period requires a bar input for '${alias}'`);
        inputs[alias] = { ...input, timeframe };
      }
      return { kind: "custom", inputs, create: () => definition.create() };
    };
  }
  return (options) => {
    const { input } = definition;
    const timeframe = options?.timeframe ?? definition.timeframe;
    const instrument = options && "instrument" in options ? options.instrument : definition.instrument;
    if (timeframe !== undefined && input !== "bar") throw new TypeError("Candle period requires a bar input");
    return {
      kind: "custom",
      inputs: {
        source: { type: input, timeframe, ...(instrument === undefined ? {} : { instrument }) },
      },
      create() {
        const instance = definition.create() as {
          then?: unknown;
          update(event: unknown): unknown;
        };
        if (
          instance === null ||
          typeof instance !== "object" ||
          typeof instance.then === "function" ||
          typeof instance.update !== "function"
        ) {
          throw new TypeError("Indicator create() must synchronously return an object with an update method");
        }
        return {
          update(_alias: string, event: unknown) {
            return instance.update(event);
          },
        };
      },
    };
  };
}
