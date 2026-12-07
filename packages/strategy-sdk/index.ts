/** Decimal text as serialized by NautilusTrader, preserving its precision. */
export type DecimalString = string;

/** A decimal amount and its currency code, separated by a space. */
export type MoneyString = string;

/** A Unix timestamp in nanoseconds, serialized as an exact integer string. */
export type UnixNanos = string;

/** A Unix timestamp in milliseconds. Values outside the safe integer range are strings. */
export type UnixMillis = number | string;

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
export type TimeInForce =
  | "GTC"
  | "IOC"
  | "FOK"
  | "GTD"
  | "DAY"
  | "AT_THE_OPEN"
  | "AT_THE_CLOSE";
export type OrderStatus =
  | "INITIALIZED"
  | "DENIED"
  | "EMULATED"
  | "RELEASED"
  | "SUBMITTED"
  | "ACCEPTED"
  | "REJECTED"
  | "CANCELED"
  | "EXPIRED"
  | "TRIGGERED"
  | "PENDING_UPDATE"
  | "PENDING_CANCEL"
  | "PARTIALLY_FILLED"
  | "FILLED"
  | "VOIDED";
export type TriggerType =
  | "DEFAULT"
  | "LAST_PRICE"
  | "MARK_PRICE"
  | "INDEX_PRICE"
  | "BID_ASK"
  | "DOUBLE_LAST"
  | "DOUBLE_BID_ASK"
  | "LAST_OR_BID_ASK"
  | "MID_POINT";
export type ContingencyType = "OCO" | "OTO" | "OUO";
export type TrailingOffsetType =
  | "PRICE"
  | "BASIS_POINTS"
  | "TICKS"
  | "PRICE_TIER";
export type PositionSide = "FLAT" | "LONG" | "SHORT";
export type MarginMode = "cross" | "isolated";

export interface QuoteTick {
  readonly type?: "QuoteTick";
  readonly instrument_id: string;
  readonly bid_price: DecimalString;
  readonly ask_price: DecimalString;
  readonly bid_size: DecimalString;
  readonly ask_size: DecimalString;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
}

export type AggressorSide = "NO_AGGRESSOR" | "BUY" | "SELL";

export interface TradeTick {
  readonly type?: "TradeTick";
  readonly instrument_id: string;
  readonly price: DecimalString;
  readonly size: DecimalString;
  readonly aggressor_side: AggressorSide;
  readonly trade_id: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
}

export type BookAction = "ADD" | "UPDATE" | "DELETE" | "CLEAR";

export interface BookOrder {
  readonly side: OrderSide | "NO_ORDER_SIDE";
  readonly price: DecimalString;
  readonly size: DecimalString;
  /** Exact order identifier as a decimal string. */
  readonly order_id: string;
}

export interface OrderBookDelta {
  readonly type: "OrderBookDelta";
  readonly instrument_id: string;
  readonly action: BookAction;
  readonly order: BookOrder;
  readonly flags: number;
  readonly sequence: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
}

export interface OrderBookDeltas {
  readonly instrument_id: string;
  readonly deltas: readonly OrderBookDelta[];
  readonly flags: number;
  readonly sequence: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
}

/** Native bar type including instrument, specification and source. */
export type BarType = string;

export interface Bar {
  readonly type: "Bar";
  readonly bar_type: BarType;
  readonly open: DecimalString;
  readonly high: DecimalString;
  readonly low: DecimalString;
  readonly close: DecimalString;
  readonly volume: DecimalString;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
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

export interface AccountBalance {
  readonly currency: string;
  readonly total: MoneyString;
  readonly locked: MoneyString;
  readonly free: MoneyString;
  readonly currency_identity?: Readonly<{
    code: string;
    precision: number;
    iso4217: number;
    name: string;
    currency_type: "CRYPTO" | "FIAT" | "COMMODITY_BACKED";
  }>;
  readonly total_minor?: string;
  readonly locked_minor?: string;
  readonly free_minor?: string;
}

export interface MarginBalance {
  readonly initial: MoneyString;
  readonly maintenance: MoneyString;
  readonly currency: string;
  readonly instrument_id: string | null;
}

export interface AccountState {
  readonly account_id: string;
  readonly account_type: "CASH" | "MARGIN" | "BETTING" | "WALLET";
  readonly base_currency: string | null;
  readonly balances: readonly AccountBalance[];
  readonly margins: readonly MarginBalance[];
  readonly is_reported: boolean;
  readonly event_id: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
  readonly info?: Readonly<Record<string, unknown>>;
}

export interface PositionStatusReport {
  readonly type: "PositionStatusReport";
  readonly account_id: string;
  readonly instrument_id: string;
  readonly position_side: PositionSide;
  readonly quantity: DecimalString;
  readonly signed_decimal_qty: DecimalString;
  readonly report_id: string;
  readonly ts_last: UnixNanos;
  readonly ts_init: UnixNanos;
  readonly venue_position_id: string | null;
  readonly avg_px_open: DecimalString | null;
  readonly avg_px_open_reconciliation: "MATCH" | "OPENING_ONLY";
  readonly avg_px_open_precision: number | null;
  readonly liquidation_price: DecimalString | null;
}

export interface PositionDetails {
  readonly position: PositionStatusReport;
  readonly mark_price: DecimalString | null;
  readonly unrealized_pnl: MoneyString | null;
  readonly margin_used: MoneyString | null;
  readonly leverage: number | null;
  readonly mode: MarginMode | null;
}

export interface OrderStatusReport {
  readonly type: "OrderStatusReport";
  readonly account_id: string;
  readonly instrument_id: string;
  readonly client_order_id: string | null;
  readonly venue_order_id: string;
  readonly order_side: OrderSide | "NO_ORDER_SIDE";
  readonly order_type: OrderType;
  readonly time_in_force: TimeInForce;
  readonly order_status: OrderStatus;
  readonly quantity: DecimalString;
  readonly filled_qty: DecimalString;
  readonly report_id: string;
  readonly ts_accepted: UnixNanos;
  readonly ts_last: UnixNanos;
  readonly ts_init: UnixNanos;
  readonly order_list_id: string | null;
  readonly venue_position_id: string | null;
  readonly linked_order_ids: readonly string[] | null;
  readonly parent_order_id: string | null;
  readonly contingency_type: ContingencyType | "NO_CONTINGENCY";
  readonly expire_time: UnixNanos | null;
  readonly price: DecimalString | null;
  readonly activation_price: DecimalString | null;
  readonly trigger_price: DecimalString | null;
  readonly trigger_type: TriggerType | "NO_TRIGGER";
  readonly limit_offset: DecimalString | null;
  readonly trailing_offset: DecimalString | null;
  readonly trailing_offset_type: TrailingOffsetType | "NO_TRAILING_OFFSET";
  readonly avg_px: DecimalString | null;
  readonly display_qty: DecimalString | null;
  readonly post_only: boolean;
  readonly reduce_only: boolean;
  readonly cancel_reason: string | null;
  readonly ts_triggered: UnixNanos | null;
}

export interface HyperliquidOrderStatus {
  readonly order: Readonly<{
    coin: string;
    side: "B" | "A";
    limitPx: DecimalString;
    sz: DecimalString;
    oid: string;
    timestamp: UnixMillis;
    origSz: DecimalString;
    cloid: string | null;
    tif: "Alo" | "Ioc" | "Gtc" | "FrontendMarket" | "LiquidationMarket" | null;
    reduceOnly: boolean | null;
    triggerPx: DecimalString | null;
    orderType: string | null;
  }>;
  readonly status: string;
  readonly statusTimestamp: UnixMillis;
}

export interface FillReport {
  readonly type: "FillReport";
  readonly account_id: string;
  readonly instrument_id: string;
  readonly venue_order_id: string;
  readonly trade_id: string;
  readonly order_side: OrderSide;
  readonly last_qty: DecimalString;
  readonly last_px: DecimalString;
  readonly commission: MoneyString;
  readonly liquidity_side: "NO_LIQUIDITY_SIDE" | "MAKER" | "TAKER";
  readonly avg_px: DecimalString | null;
  readonly report_id: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
  readonly client_order_id: string | null;
  readonly venue_position_id: string | null;
}

export interface FundingPayment {
  readonly ts_ms: UnixMillis;
  readonly amount: MoneyString;
  readonly position_size: DecimalString;
  readonly funding_rate: DecimalString;
}

export interface MarginSettings {
  readonly leverage: number;
  readonly mode: MarginMode;
}

export interface TwapHistoryRow {
  readonly twap_id?: string;
  readonly instrument: string;
  readonly side: OrderSide;
  readonly size: DecimalString;
  readonly executed_size: DecimalString;
  readonly executed_notional: DecimalString;
  readonly minutes: number;
  readonly reduce_only: boolean;
  readonly randomize: boolean;
  readonly status: string;
  readonly status_description: string;
  readonly ts_ms: UnixMillis;
}

export interface RecoveryStatus {
  readonly state:
    | "disabled"
    | "initializing"
    | "ready"
    | "waiting_for_reconciliation";
  readonly pending_count: number;
  readonly native_unconfirmed_count: number;
  readonly account_configured: boolean;
  readonly execution_connected: boolean;
  readonly last_error?: string;
}

export interface PendingOrder {
  readonly request_id: string;
  readonly cloid?: string;
  readonly instrument?: string;
  readonly intent: string;
}

export interface PendingOrders {
  readonly total: number;
  readonly orders: readonly PendingOrder[];
}

export interface RiskStatus {
  readonly paused: boolean;
  readonly max_order_notional: DecimalString | null;
  readonly max_market_exposure: DecimalString | null;
}

export interface QueryTimeRange {
  /** A symbol or NautilusTrader instrument ID. */
  readonly instrument?: string;
  /** A positive, safe integer Unix timestamp in milliseconds. */
  readonly from_ms?: number;
  /** A positive, safe integer Unix timestamp in milliseconds at or after `from_ms`. Requires `from_ms`. */
  readonly to_ms?: number;
}

/** An error thrown by a strategy query. Errors reported by velod include a command code. */
export interface StrategyQueryError extends Error {
  readonly code?: string;
}

/** Synchronous read-only queries. Instrument arguments accept a symbol or NautilusTrader instrument ID. */
export interface StrategyQueries {
  /** Latest top-of-book quote. Defaults to the strategy's instrument. */
  quote(instrument?: string): QuoteTick;
  /** Instrument metadata. Defaults to the strategy's instrument. */
  instrument(instrument?: string): InstrumentInfo;
  /** Tradable instruments, starting at page 1. */
  instruments(page?: number): InstrumentPage;
  /** Account balances. An instrument selects the balance view for its market. */
  balance(instrument?: string): AccountState;
  /** Account-wide position reports. */
  positions(instrument?: undefined): readonly PositionStatusReport[];
  /** Position reports with additional market and margin details for an instrument. */
  positions(instrument: string): readonly PositionDetails[];
  positions(
    instrument?: string,
  ): readonly PositionStatusReport[] | readonly PositionDetails[];
  /** Open orders across the account or for a specified instrument. */
  orders(instrument?: string): readonly OrderStatusReport[];
  /** Venue status by order ID or CLOID. Returns null if the order is unknown. */
  order(id: string, instrument?: string): HyperliquidOrderStatus | null;
  /** Order history across the account or for a specified instrument. */
  history(instrument?: string): readonly OrderStatusReport[];
  /** Executed fills across the account, optionally scoped by instrument and time. */
  fills(options?: QueryTimeRange): readonly FillReport[];
  /** Funding payments. Defaults to the strategy's instrument. */
  funding(options?: QueryTimeRange): readonly FundingPayment[];
  /** Current margin mode and leverage. Defaults to the strategy's instrument. */
  leverage(instrument?: string): MarginSettings;
  /** Native TWAP history. Defaults to the strategy's instrument. */
  twap(instrument?: string): readonly TwapHistoryRow[];
  status(): RecoveryStatus;
  pending(): PendingOrders;
  risk(): RiskStatus;
}

/** A command failure reported by velod. */
export interface CommandError {
  readonly code: string;
  readonly message: string;
  readonly offset?: number;
}

/** A rejected trade request. A velod command failure includes a command code. */
export interface StrategyTradeError extends Error {
  readonly code?: string;
}

export interface LimitResult {
  readonly instrument: string;
  readonly quantity: DecimalString;
  readonly limit_price: DecimalString;
  readonly notional: MoneyString;
}

export interface MarketEstimate {
  readonly reference_price: DecimalString;
  readonly quantity: DecimalString;
  readonly notional: MoneyString;
}

export interface CancelResult {
  readonly order_id: string;
}

export interface AmendResult {
  readonly order_id: string;
  readonly cloid: string;
  readonly limit_price: DecimalString;
  readonly quantity?: DecimalString;
}

export type ScaleOrderOutcome =
  | { readonly status: "accepted"; readonly data: OrderStatusReport }
  | { readonly status: "rejected" | "unknown"; readonly data: CommandError };

export interface ScaleOrderResult {
  readonly price: DecimalString;
  readonly quantity: DecimalString;
  readonly cloid: string;
  readonly outcome: ScaleOrderOutcome;
}

export interface ScaleResult {
  readonly instrument: string;
  readonly orders: readonly ScaleOrderResult[];
}

export interface TwapPlacedResult {
  readonly instrument: string;
  readonly side: OrderSide;
  readonly quantity: DecimalString;
  readonly twap_id: string;
  readonly minutes: number;
  readonly randomize: boolean;
  readonly reduce_only: boolean;
}

export interface TwapCancelResult {
  readonly twap_id: string;
}

export interface TrailingStopPlacedResult {
  readonly instrument: string;
  readonly side: OrderSide;
  readonly quantity: DecimalString;
  readonly order_id: string;
  readonly retracement_percent?: DecimalString;
  readonly retracement_price?: DecimalString;
  readonly activation_price?: DecimalString;
  readonly reduce_only: boolean;
}

export interface CancelBatchItem {
  readonly order_id: string;
  readonly status: "canceled" | "rejected" | "unknown" | "not_sent";
  readonly message?: string;
}

export interface CancelBatchResult {
  readonly canceled: number;
  readonly rejected: number;
  readonly unknown: number;
  readonly not_sent: number;
  readonly items: readonly CancelBatchItem[];
}

export interface ProtectionLegResult {
  readonly kind: "stop_loss" | "take_profit";
  readonly cloid: string;
  readonly trigger_price?: DecimalString;
  readonly order?: OrderStatusReport;
  readonly error?: CommandError;
}

export interface AttachedProtectionLeg extends ProtectionLegResult {
  readonly state:
    | "waiting_for_fill"
    | "waiting_for_trigger"
    | "working"
    | "finished"
    | "not_placed"
    | "rejected"
    | "unknown";
}

export interface ProtectedEntryResult {
  readonly entry_cloid: string;
  readonly entry?: OrderStatusReport;
  readonly entry_error?: CommandError;
  readonly legs: readonly AttachedProtectionLeg[];
}

interface ExchangeReply<Kind extends string, Data> {
  readonly kind: Kind;
  readonly data: Data;
}

export type TradeExchangeResult =
  | ExchangeReply<"order", OrderStatusReport>
  | ExchangeReply<"scale", ScaleResult>
  | ExchangeReply<"protected_entry", ProtectedEntryResult>
  | ExchangeReply<"amend", AmendResult>
  | ExchangeReply<"cancel", CancelResult>
  | ExchangeReply<"cancel_batch", CancelBatchResult>
  | ExchangeReply<"twap_placed", TwapPlacedResult>
  | ExchangeReply<"twap_cancel", TwapCancelResult>
  | ExchangeReply<"trailing_stop_placed", TrailingStopPlacedResult>
  | ExchangeReply<"protection", readonly ProtectionLegResult[]>;

export interface TradeResult {
  /** True when velod handled the intent in paper mode. */
  readonly simulated: boolean;
  readonly exchange: TradeExchangeResult | null;
  readonly limit: LimitResult | null;
  readonly market_estimate: MarketEstimate | null;
}

/** Exact amount text such as "0.01", "100$", or "25%", as supported by the order. */
export type TradeAmount = string;

interface TradeOrderOptions {
  readonly side: OrderSide;
  readonly amount: TradeAmount;
  readonly reduce_only?: boolean;
}

interface TradeProtectionOptions {
  /** Absolute trigger price or leveraged loss as a percentage, such as "5%". */
  readonly sl?: string;
  /** Absolute trigger price or leveraged gain as a percentage, such as "10%". */
  readonly tp?: string;
}

export interface TradeMarketOptions
  extends TradeOrderOptions, TradeProtectionOptions {
  readonly slippage_bps?: number;
}

export interface TradeLimitOptions
  extends TradeOrderOptions, TradeProtectionOptions {
  readonly price: DecimalString;
  readonly tif?: "gtc" | "ioc" | "alo";
}

export interface TradeTakeOptions extends TradeOrderOptions {
  readonly trigger: DecimalString;
  readonly limit_price?: DecimalString;
}

export interface TradeStopOptions extends Omit<TradeTakeOptions, "amount"> {
  readonly amount?: TradeAmount;
}

export interface TradeScaleOptions extends TradeOrderOptions {
  readonly slices: number;
  readonly from: DecimalString;
  readonly to: DecimalString;
  readonly cubic?: DecimalString;
}

export interface TradeTwapOptions extends TradeOrderOptions {
  readonly minutes: number;
  readonly randomize?: boolean;
}

export interface TradeTrailingOptions extends TradeOrderOptions {
  /** Absolute price distance or mark-price percentage, such as "1.5%". */
  readonly distance: string;
  readonly activation_price?: DecimalString;
}

export interface TradeCancelOptions {
  readonly order_id: string;
}

export interface TradeAmendOptions extends TradeCancelOptions {
  readonly price?: DecimalString;
  readonly amount?: TradeAmount;
}

export interface TradeCancelTwapOptions {
  readonly twap_id: string;
}

export interface TradeCloseOptions {
  readonly amount?: TradeAmount;
}

export interface TradeProtectOptions
  extends TradeCloseOptions, Required<TradeProtectionOptions> {}

/** Submit trades for the bound instrument during `on_start` and market callbacks. Handle results with `then` or `catch`. */
export interface StrategyTrading {
  market(options: TradeMarketOptions): Promise<TradeResult>;
  limit(options: TradeLimitOptions): Promise<TradeResult>;
  stop(options: TradeStopOptions): Promise<TradeResult>;
  take(options: TradeTakeOptions): Promise<TradeResult>;
  scale(options: TradeScaleOptions): Promise<TradeResult>;
  twap(options: TradeTwapOptions): Promise<TradeResult>;
  trailing(options: TradeTrailingOptions): Promise<TradeResult>;
  /** Cancel a specific order, including from `on_stop`. */
  cancel(options: TradeCancelOptions): Promise<TradeResult>;
  amend(options: TradeAmendOptions): Promise<TradeResult>;
  cancelAll(): Promise<TradeResult>;
  cancelTwap(options: TradeCancelTwapOptions): Promise<TradeResult>;
  close(options?: TradeCloseOptions): Promise<TradeResult>;
  protect(options: TradeProtectOptions): Promise<TradeResult>;
}

export interface StrategyContext {
  /** Access queries from within the current strategy callback. */
  readonly query: StrategyQueries;
  readonly trade: StrategyTrading;
  log(message: string): void;
}

export interface StrategyStopContext extends Omit<StrategyContext, "trade"> {
  /** Submit a cancellation before the strategy host exits. */
  readonly trade: Pick<StrategyTrading, "cancel">;
}

/** Strategy hooks finish synchronously without a return value. */
export interface Strategy {
  on_start?(ctx: StrategyContext): void | undefined;
  on_quote?(ctx: StrategyContext, quote: QuoteTick): void | undefined;
  on_trade?(ctx: StrategyContext, trade: TradeTick): void | undefined;
  on_book_deltas?(ctx: StrategyContext, deltas: OrderBookDeltas): void | undefined;
  on_bar?(ctx: StrategyContext, bar: Bar): void | undefined;
  on_stop?(ctx: StrategyStopContext): void | undefined;
}

export function VeloStrategy(strategy: Strategy): Strategy {
  return strategy;
}
