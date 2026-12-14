/** Decimal text as serialized by NautilusTrader, preserving its precision. */
export type DecimalString = string;

/** A decimal amount and its currency code, separated by a space. */
export type MoneyString = string;

/** A Unix timestamp in nanoseconds, serialized as an exact integer string. */
export type UnixNanos = string;

/** Elapsed nanoseconds, as an exact integer string. */
export type DurationNanos = string;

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

interface ExecutionEvent {
  readonly trader_id: string;
  readonly strategy_id: string;
  readonly instrument_id: string;
  readonly event_id: string;
  readonly ts_event: UnixNanos;
  readonly ts_init: UnixNanos;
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

/** A local order denial before the request was handed to the venue. */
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

/** One private execution, including each partial fill. */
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
  readonly liquidity_side: "NO_LIQUIDITY_SIDE" | "MAKER" | "TAKER";
  readonly position_id: string | null;
  readonly commission: MoneyString | null;
  readonly info: Readonly<Record<string, string>> | null;
}

export type OrderEvent =
  | OrderAccepted | OrderCanceled | OrderDenied | OrderRejected | OrderTriggered | OrderFilled;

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
  readonly realized_pnl: MoneyString | null;
}

interface PositionAfterOpen extends PositionEventFields {
  readonly peak_quantity: DecimalString;
  readonly avg_px_close: DecimalString | null;
  readonly realized_return: number;
  readonly unrealized_pnl: MoneyString;
  readonly ts_opened: UnixNanos;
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
  readonly duration: DurationNanos;
  readonly ts_closed: UnixNanos | null;
}

export type PositionEvent = PositionOpened | PositionChanged | PositionClosed;

export interface SmartOrderSummary {
  readonly parent_id: string;
  readonly kind: "chase" | "swarm" | "local_twap" | string;
  readonly account_id: string;
  readonly instrument_id: string;
  readonly side: OrderSide;
  readonly reduce_only: boolean;
  readonly status:
    | "active"
    | "paused"
    | "canceling"
    | "completed"
    | "canceled"
    | "expired"
    | "failed"
    | "halted"
    | string;
  readonly total_qty: DecimalString;
  readonly filled_qty: DecimalString;
  readonly remaining_qty: DecimalString;
  readonly slice_index: number;
  readonly total_slices?: number;
  readonly price_bound?: DecimalString;
  readonly deadline_ms?: UnixMillis;
  readonly active_child_id?: string;
  readonly seed: UnixMillis;
  readonly owner_epoch: UnixMillis;
  readonly run_epoch: UnixMillis;
  readonly owner_strategy_id?: string;
  readonly created_at_ms: UnixMillis;
  readonly updated_at_ms: UnixMillis;
  readonly last_error?: string;
}

export interface SmartOrderEvent {
  readonly type: "SmartOrderUpdated";
  readonly strategy_id: string;
  readonly instrument_id: string;
  readonly parent: SmartOrderSummary;
}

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
  /** Strategy-owned local smart orders (`Chase`, `Swarm`, `LocalTwap`). */
  algos(instrument?: string): readonly SmartOrderSummary[];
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
  readonly request_id?: number;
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

export type OrderBatchOutcome =
  | { readonly status: "accepted" | "filled" | "canceled"; readonly data: OrderStatusReport }
  | { readonly status: "denied" | "rejected" | "unknown"; readonly data: CommandError };

export interface OrderBatchItem {
  readonly client_order_id: string;
  readonly outcome: OrderBatchOutcome;
}

export interface OrderBatchResult {
  readonly instrument: string;
  readonly accepted: number;
  readonly filled: number;
  readonly canceled: number;
  readonly denied: number;
  readonly rejected: number;
  readonly unknown: number;
  readonly orders: readonly OrderBatchItem[];
}

export interface TwapPlacedResult {
  /** Native execution-price limitation and the LocalTwap alternative. */
  readonly price_protection: string;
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
  readonly omitted?: number;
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
  | ExchangeReply<"order_batch", OrderBatchResult>
  | ExchangeReply<"scale", ScaleResult>
  | ExchangeReply<"protected_entry", ProtectedEntryResult>
  | ExchangeReply<"amend", AmendResult>
  | ExchangeReply<"cancel", CancelResult>
  | ExchangeReply<"cancel_batch", CancelBatchResult>
  | ExchangeReply<"twap_placed", TwapPlacedResult>
  | ExchangeReply<"twap_cancel", TwapCancelResult>
  | ExchangeReply<"smart_order", SmartOrderSummary>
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

export interface TradeDependencyOptions {
  /** Canonical ID or bound trade role. Required for role-based sessions. */
  readonly instrument?: string;
  /** Use the original Promise from an earlier `ctx.trade` call in this instance. Submit only after it succeeds. */
  readonly after?: Promise<TradeResult>;
}

interface TradeOrderOptions extends TradeDependencyOptions {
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

export interface TradeCancelOptions extends TradeDependencyOptions {
  readonly order_id: string;
}

export interface TradeAmendOptions extends TradeCancelOptions {
  readonly price?: DecimalString;
  readonly amount?: TradeAmount;
}

export interface TradeCancelTwapOptions extends TradeDependencyOptions {
  readonly twap_id: string;
}

export interface TradeChaseOptions extends TradeOrderOptions {
  /** Worst-price bound (absolute decimal price, or offset such as "+10", "0.5%", "50bps"). */
  readonly target: string;
  /** Optional relative deadline duration in milliseconds (must be positive). */
  readonly duration_ms?: number;
  /** Optional minimum tick move before canceling and re-pegging (defaults to 1). */
  readonly repeg_threshold_ticks?: number;
}

export interface TradeSwarmOptions extends TradeOrderOptions {
  /** Number of child slices (`1..=500`). */
  readonly slices: number;
  /** Use fixed-seed randomized irregular sizes and timing. */
  readonly irregular?: boolean;
  /** Optional deterministic PRNG seed for irregular slicing. */
  readonly seed?: number;
  /** Optional total execution duration in milliseconds. */
  readonly duration_ms?: number;
  /** Optional IOC limit price bound for each child slice. */
  readonly limit_price?: DecimalString;
}

export interface TradeLocalTwapOptions extends TradeOrderOptions {
  /** Number of child slices (`1..=500`). */
  readonly slices: number;
  /** Optional total duration in milliseconds (defaults to 60000 ms). */
  readonly duration_ms?: number;
  /** Optional IOC limit price bound for each child slice. */
  readonly limit_price?: DecimalString;
}

export interface TradeCancelAlgoOptions extends TradeDependencyOptions {
  /** Parent smart-order ID returned by `chase`, `swarm`, `localTwap`, or `ctx.query.algos()`. */
  readonly parent_id: string;
}

export interface TradeCloseOptions extends TradeDependencyOptions {
  readonly amount?: TradeAmount;
}

export interface TradeProtectOptions
  extends TradeCloseOptions, Required<TradeProtectionOptions> {}

export interface BatchMarketOrderOptions {
  readonly instrument?: string;
  readonly kind: "market";
  readonly side: OrderSide;
  readonly amount: TradeAmount;
  /** Optional slippage cap in basis points (`0..=10000`); defaults to 50 bps when omitted. */
  readonly slippage_bps?: number;
  readonly reduce_only?: boolean;
}

export interface BatchLimitOrderOptions {
  readonly instrument?: string;
  readonly kind: "limit";
  readonly side: OrderSide;
  readonly amount: TradeAmount;
  readonly price: DecimalString;
  readonly tif?: "gtc" | "ioc" | "alo";
  readonly reduce_only?: boolean;
}

export interface BatchStopOrderOptions {
  readonly instrument?: string;
  readonly kind: "stop";
  readonly side: OrderSide;
  /** Explicit order quantity is required for batch stops (use single `ctx.trade.stop` without `amount` for dynamic whole-position stops). */
  readonly amount: TradeAmount;
  readonly trigger: DecimalString;
  readonly limit_price?: DecimalString;
  readonly reduce_only?: boolean;
}

export interface BatchTakeOrderOptions {
  readonly instrument?: string;
  readonly kind: "take";
  readonly side: OrderSide;
  readonly amount: TradeAmount;
  readonly trigger: DecimalString;
  readonly limit_price?: DecimalString;
  readonly reduce_only?: boolean;
}

export type BatchOrderOptions =
  | BatchMarketOrderOptions
  | BatchLimitOrderOptions
  | BatchStopOrderOptions
  | BatchTakeOrderOptions;

export interface TradeBatchOptions extends TradeDependencyOptions {
  readonly orders: readonly BatchOrderOptions[];
}

/** Submit trades for the bound instrument during `on_start` and market callbacks. Handle results with `then` or `catch`. */
export interface StrategyTrading {
  market(options: TradeMarketOptions): Promise<TradeResult>;
  limit(options: TradeLimitOptions): Promise<TradeResult>;
  stop(options: TradeStopOptions): Promise<TradeResult>;
  take(options: TradeTakeOptions): Promise<TradeResult>;
  scale(options: TradeScaleOptions): Promise<TradeResult>;
  /**
   * Submit 1..=50 independent orders packed into one WebSocket batch action (consuming 1 WS rate
   * token). Legs are transmitted together, but matched, partially filled, canceled, or rejected
   * independently on the venue (not all-or-nothing atomic execution).
   */
  batch(options: TradeBatchOptions): Promise<TradeResult>;
  /**
   * Hyperliquid native twapOrder has no limit-price field. max_adverse_price_bps does not apply.
   * Opening requests still require a fresh two-sided book within max_spread_bps.
   * Use ctx.trade.localTwap (LocalTwap) for per-slice adverse-price protection.
   */
  twap(options: TradeTwapOptions): Promise<TradeResult>;
  trailing(options: TradeTrailingOptions): Promise<TradeResult>;
  /** Cancel a specific order, including from `on_stop`. */
  cancel(options: TradeCancelOptions): Promise<TradeResult>;
  amend(options: TradeAmendOptions): Promise<TradeResult>;
  cancelAll(options: Pick<TradeDependencyOptions, "after"> & (
    | { readonly instrument: string; readonly all_owned?: never }
    | { readonly all_owned: true; readonly instrument?: never }
  )): Promise<TradeResult>;
  cancelTwap(options: TradeCancelTwapOptions): Promise<TradeResult>;
  chase(options: TradeChaseOptions): Promise<TradeResult>;
  swarm(options: TradeSwarmOptions): Promise<TradeResult>;
  /** Schedule LocalTwap slices locally. Each opening slice checks max_adverse_price_bps and max_spread_bps. */
  localTwap(options: TradeLocalTwapOptions): Promise<TradeResult>;
  cancelAlgo(options: TradeCancelAlgoOptions): Promise<TradeResult>;
  close(options?: TradeCloseOptions): Promise<TradeResult>;
  protect(options: TradeProtectOptions): Promise<TradeResult>;
}

/** Hyperliquid candle periods. `1m` is one minute and `1M` is one month. */
export type CandleTimeframe =
  | "1m" | "3m" | "5m" | "15m" | "30m"
  | "1h" | "2h" | "4h" | "8h" | "12h"
  | "1d" | "3d" | "1w" | "1M";

/** Native market data accepted by an indicator. */
export interface IndicatorInputData {
  readonly bar: Bar;
  readonly quote: QuoteTick;
  readonly trade: TradeTick;
  readonly book_deltas: OrderBookDeltas;
}

export type IndicatorInput = keyof IndicatorInputData;

export type MovingAverageType =
  | "SIMPLE" | "EXPONENTIAL" | "DOUBLE_EXPONENTIAL" | "WILDER" | "HULL";
export type IndicatorPriceType = "BID" | "ASK" | "MID" | "LAST" | "MARK";
export type RateOfChangeMode = "PERCENTAGE" | "FRACTION" | "RATIO" | "RATIO_PERCENT" | "LOG";
export type StochasticsDMethod = "RATIO" | "MOVING_AVERAGE";

type Period = { readonly period: number };
type MovingAverage = { readonly maType?: MovingAverageType };
type PriceSelection = { readonly priceType?: IndicatorPriceType };
type PriceWindow = Period & PriceSelection;
type SmoothedWindow = Period & MovingAverage;
type TwoPeriods = { readonly fastPeriod: number; readonly slowPeriod: number };
type AtrOptions = { readonly usePrevious?: boolean; readonly atrFloor?: number };
type KeltnerOptions = SmoothedWindow & AtrOptions & {
  readonly kMultiplier: number;
  readonly maTypeAtr?: MovingAverageType;
};
type NoIndicatorOptions = Record<never, never>;

/** Construction parameters for the native NautilusTrader indicator classes. */
export interface NativeIndicatorOptions {
  readonly ama: PriceSelection & {
    readonly periodEfficiencyRatio: number;
    readonly periodFast: number;
    readonly periodSlow: number;
  };
  readonly dema: PriceWindow;
  readonly ema: PriceWindow;
  readonly hma: PriceWindow;
  readonly lr: Period;
  readonly rma: PriceWindow;
  readonly sma: PriceWindow;
  readonly vidya: PriceWindow & { readonly cmoPeriod?: number; readonly cmoMaType?: MovingAverageType };
  readonly vwap: NoIndicatorOptions;
  readonly wma: PriceWindow & { readonly weights?: readonly number[] };
  readonly zscore: PriceWindow;
  readonly imbalance: NoIndicatorOptions;
  readonly amat: TwoPeriods & MovingAverage & { readonly signalPeriod: number };
  readonly aroon: Period;
  readonly bb: SmoothedWindow & { readonly k: number };
  readonly bias: SmoothedWindow;
  readonly cci: SmoothedWindow & { readonly scalar: number };
  readonly cmo: SmoothedWindow;
  readonly dm: Period;
  readonly ichimoku: {
    readonly tenkanPeriod: number;
    readonly kijunPeriod: number;
    readonly senkouPeriod: number;
    readonly displacement: number;
  };
  readonly kvo: TwoPeriods & MovingAverage;
  readonly macd: TwoPeriods & MovingAverage & PriceSelection & { readonly signalPeriod?: number };
  readonly obv: NoIndicatorOptions;
  readonly pressure: SmoothedWindow & { readonly atrFloor?: number };
  readonly psl: SmoothedWindow;
  readonly roc: Period & (
    | { readonly mode?: RateOfChangeMode; readonly useLog?: never }
    | { readonly mode?: never; readonly useLog: boolean }
  );
  readonly rsi: SmoothedWindow;
  readonly stochastics: MovingAverage & {
    readonly periodK: number;
    readonly periodD: number;
    readonly slowing?: number;
    readonly dMethod?: StochasticsDMethod;
  };
  readonly swings: Period;
  readonly vhf: SmoothedWindow;
  readonly efficiency_ratio: PriceWindow;
  readonly spread_analyzer: { readonly capacity: number };
  readonly atr: SmoothedWindow & { readonly usePrevious?: boolean; readonly valueFloor?: number };
  readonly dc: Period;
  readonly fuzzy: Period & {
    readonly threshold1: number;
    readonly threshold2: number;
    readonly threshold3: number;
    readonly threshold4: number;
  };
  readonly kc: KeltnerOptions & { readonly atrPeriod?: number };
  readonly kp: KeltnerOptions;
  readonly rvi: SmoothedWindow & { readonly scalar?: number };
  readonly vpin: { readonly bucketVolume: number; readonly window: number; readonly sigmaWindow?: number };
  readonly vr: Period;
}

export type NativeIndicatorKind = keyof NativeIndicatorOptions;

type QuoteTradeBarIndicator =
  | "ama" | "dema" | "ema" | "hma" | "rma" | "sma" | "vidya" | "wma" | "zscore"
  | "aroon" | "bb" | "macd" | "rsi" | "efficiency_ratio";

type NativeInput<Kind extends NativeIndicatorKind> =
  Kind extends QuoteTradeBarIndicator ? "quote" | "trade" | "bar"
  : Kind extends "vpin" ? "trade" | "bar"
  : Kind extends "spread_analyzer" ? "quote"
  : Kind extends "imbalance" ? "book_deltas"
  : "bar";

type DefaultNativeInput<Kind extends NativeIndicatorKind> =
  Kind extends "spread_analyzer" ? "quote"
  : Kind extends "imbalance" ? "book_deltas"
  : "bar";

type TimeframeOption<Input extends IndicatorInput> = {
  readonly instrument?: string;
  /** For bar input, omit to use the strategy's main candle period. */
  readonly timeframe?: Input extends "bar" ? CandleTimeframe : never;
};

type NativeInputOptions<Kind extends NativeIndicatorKind> = {
  [Input in NativeInput<Kind>]: TimeframeOption<Input> & (
    Input extends DefaultNativeInput<Kind> ? { readonly input?: Input } : { readonly input: Input }
  ) & ("priceType" extends keyof NativeIndicatorOptions[Kind]
    ? { readonly priceType?: Input extends "quote" ? "BID" | "ASK" | "MID" : IndicatorPriceType }
    : NoIndicatorOptions);
}[NativeInput<Kind>];

export type NativeIndicatorConfig<Kind extends NativeIndicatorKind> =
  NativeIndicatorOptions[Kind] & NativeInputOptions<Kind>;

type IndicatorValue = { value: number };
type CountedValue = IndicatorValue & { count: number };
type ChannelValues = { upper: number; middle: number; lower: number };

export interface FuzzyCandle {
  readonly direction: "BULL" | "NONE" | "BEAR";
  readonly size: "NONE" | "VERY_SMALL" | "SMALL" | "MEDIUM" | "LARGE" | "VERY_LARGE" | "EXTREMELY_LARGE";
  readonly body_size: "NONE" | "SMALL" | "MEDIUM" | "LARGE" | "TREND";
  readonly upper_wick_size: "NONE" | "SMALL" | "MEDIUM" | "LARGE";
  readonly lower_wick_size: "NONE" | "SMALL" | "MEDIUM" | "LARGE";
}

interface NativeIndicatorValues {
  ama: CountedValue;
  dema: CountedValue;
  ema: CountedValue & { alpha: number };
  hma: CountedValue;
  lr: IndicatorValue & { slope: number; intercept: number; degree: number; cfo: number; r2: number };
  rma: CountedValue & { alpha: number };
  sma: CountedValue;
  vidya: CountedValue & { alpha: number; cmo_pct: number };
  vwap: IndicatorValue;
  wma: IndicatorValue;
  zscore: CountedValue & { mean: number; std: number };
  imbalance: CountedValue;
  amat: { long_run: boolean; short_run: boolean };
  aroon: CountedValue & { aroon_up: number; aroon_down: number };
  bb: ChannelValues & { stddev: number };
  bias: CountedValue;
  cci: IndicatorValue;
  cmo: CountedValue;
  dm: { pos: number; neg: number };
  ichimoku: {
    tenkan_sen: number;
    kijun_sen: number;
    senkou_span_a: number;
    senkou_span_b: number;
    chikou_span: number;
    has_tenkan: boolean;
    has_kijun: boolean;
    has_senkou_a: boolean;
    has_senkou_b: boolean;
    has_chikou: boolean;
    count: number;
  };
  kvo: IndicatorValue;
  macd: CountedValue & { signal: number; histogram: number };
  obv: IndicatorValue;
  pressure: IndicatorValue & { value_cumulative: number };
  psl: IndicatorValue;
  roc: IndicatorValue;
  rsi: CountedValue;
  stochastics: { value_k: number; value_d: number };
  swings: {
    direction: number;
    changed: boolean;
    high_datetime: number;
    low_datetime: number;
    high_price: number;
    low_price: number;
    length: number;
    duration: number;
    since_high: number;
    since_low: number;
  };
  vhf: IndicatorValue;
  efficiency_ratio: IndicatorValue;
  spread_analyzer: { current: number; average: number };
  atr: CountedValue;
  dc: ChannelValues;
  fuzzy: { value: FuzzyCandle; vector: readonly number[] };
  kc: ChannelValues;
  kp: IndicatorValue;
  rvi: IndicatorValue;
  vpin: CountedValue;
  vr: CountedValue;
}

export type NativeIndicatorResult<Kind extends NativeIndicatorKind> = Readonly<
  NativeIndicatorValues[Kind] & { initialized: true; has_inputs: boolean }
>;

declare const indicatorOutput: unique symbol;

/** An indicator declaration creates independent state for each strategy alias and run. */
export interface IndicatorDeclaration<Output = unknown> {
  readonly kind: NativeIndicatorKind | "custom";
  readonly [indicatorOutput]?: Output;
}

export interface IndicatorHandle<Output> {
  /** The latest result. Native indicators become readable after warming up. */
  read(): Output | undefined;
}

type FactoryArguments<Kind extends NativeIndicatorKind> =
  NoIndicatorOptions extends NativeIndicatorOptions[Kind]
    ? [options?: NativeIndicatorConfig<Kind>]
    : [options: NativeIndicatorConfig<Kind>];

function nativeIndicator<Kind extends NativeIndicatorKind>(
  kind: Kind,
  defaultInput: DefaultNativeInput<Kind>,
) {
  return (...[options]: FactoryArguments<Kind>): IndicatorDeclaration<NativeIndicatorResult<Kind>> => {
    const declaration = { ...options, kind, input: options?.input ?? defaultInput };
    return declaration;
  };
}

/** Indicator factories backed by NautilusTrader. A bar input is the default except for the order book and spread indicators. */
export const Indicators = Object.freeze({
  /** Adaptive Moving Average. */
  ama: nativeIndicator("ama", "bar"),
  /** Double Exponential Moving Average. */
  dema: nativeIndicator("dema", "bar"),
  /** Exponential Moving Average. */
  ema: nativeIndicator("ema", "bar"),
  /** Hull Moving Average. */
  hma: nativeIndicator("hma", "bar"),
  /** Linear Regression. */
  lr: nativeIndicator("lr", "bar"),
  /** Wilder Moving Average. */
  rma: nativeIndicator("rma", "bar"),
  /** Simple Moving Average. */
  sma: nativeIndicator("sma", "bar"),
  /** Variable Index Dynamic Average. */
  vidya: nativeIndicator("vidya", "bar"),
  /** Volume Weighted Average Price. */
  vwap: nativeIndicator("vwap", "bar"),
  /** Weighted Moving Average. */
  wma: nativeIndicator("wma", "bar"),
  /** Z-Score. */
  zscore: nativeIndicator("zscore", "bar"),
  /** Book Imbalance Ratio. */
  imbalance: nativeIndicator("imbalance", "book_deltas"),
  /** Archer Moving Averages Trends. */
  amat: nativeIndicator("amat", "bar"),
  /** Aroon Oscillator. */
  aroon: nativeIndicator("aroon", "bar"),
  /** Bollinger Bands. */
  bb: nativeIndicator("bb", "bar"),
  /** Bias. */
  bias: nativeIndicator("bias", "bar"),
  /** Commodity Channel Index. */
  cci: nativeIndicator("cci", "bar"),
  /** Chande Momentum Oscillator. */
  cmo: nativeIndicator("cmo", "bar"),
  /** Directional Movement. */
  dm: nativeIndicator("dm", "bar"),
  /** Ichimoku Cloud. */
  ichimoku: nativeIndicator("ichimoku", "bar"),
  /** Klinger Volume Oscillator. */
  kvo: nativeIndicator("kvo", "bar"),
  /** Moving Average Convergence Divergence. */
  macd: nativeIndicator("macd", "bar"),
  /** On-Balance Volume. */
  obv: nativeIndicator("obv", "bar"),
  /** Pressure. */
  pressure: nativeIndicator("pressure", "bar"),
  /** Psychological Line. */
  psl: nativeIndicator("psl", "bar"),
  /** Rate of Change. */
  roc: nativeIndicator("roc", "bar"),
  /** Relative Strength Index. */
  rsi: nativeIndicator("rsi", "bar"),
  /** Stochastics. */
  stochastics: nativeIndicator("stochastics", "bar"),
  /** Swing Highs and Lows. */
  swings: nativeIndicator("swings", "bar"),
  /** Vertical Horizontal Filter. */
  vhf: nativeIndicator("vhf", "bar"),
  /** Efficiency Ratio. */
  efficiency_ratio: nativeIndicator("efficiency_ratio", "bar"),
  /** Spread Analyzer. */
  spread_analyzer: nativeIndicator("spread_analyzer", "quote"),
  /** Average True Range. */
  atr: nativeIndicator("atr", "bar"),
  /** Donchian Channel. */
  dc: nativeIndicator("dc", "bar"),
  /** Fuzzy Candlesticks. */
  fuzzy: nativeIndicator("fuzzy", "bar"),
  /** Keltner Channel. */
  kc: nativeIndicator("kc", "bar"),
  /** Keltner Position. */
  kp: nativeIndicator("kp", "bar"),
  /** Relative Volatility Index. */
  rvi: nativeIndicator("rvi", "bar"),
  /** Volume-Synchronized Probability of Informed Trading. */
  vpin: nativeIndicator("vpin", "bar"),
  /** Volatility Ratio. */
  vr: nativeIndicator("vr", "bar"),
} satisfies Record<NativeIndicatorKind, unknown>);

export type IndicatorSource = {
  [Input in IndicatorInput]: { readonly type: Input } & TimeframeOption<Input>;
}[IndicatorInput];

export type IndicatorSources = Readonly<Record<string, IndicatorSource>>;

type CustomUpdateArguments<Inputs extends IndicatorSources> = {
  [Alias in keyof Inputs & string]: [alias: Alias, event: IndicatorInputData[Inputs[Alias]["type"]]];
}[keyof Inputs & string];

type SingleInputIndicator<Input extends IndicatorInput, Output> = TimeframeOption<Input> & {
  readonly input: Input;
  create(): { update(event: IndicatorInputData[Input]): Output | undefined };
};

type MultiInputIndicator<Inputs extends IndicatorSources, Output> = {
  readonly inputs: Inputs;
  create(): { update(...args: CustomUpdateArguments<Inputs>): Output | undefined };
};

type BarInputNames<Inputs extends IndicatorSources> = {
  [Alias in keyof Inputs & string]: Inputs[Alias]["type"] extends "bar" ? Alias : never;
}[keyof Inputs & string];

type NamedTimeframeOptions<Inputs extends IndicatorSources> = {
  /** Overrides candle periods for the selected aliases. */
  readonly timeframes?: [BarInputNames<Inputs>] extends [never]
    ? never
    : Readonly<Partial<Record<BarInputNames<Inputs>, CandleTimeframe>>>;
};

type IndicatorFactoryOptions = {
  readonly instrument?: string;
  readonly timeframe?: CandleTimeframe;
  readonly timeframes?: Readonly<Record<string, CandleTimeframe | undefined>>;
};

type SynchronousOutput<Output> =
  Extract<Output, PromiseLike<unknown>> extends never ? unknown : never;

/** Create a factory for a custom indicator. `update` returns its latest result synchronously. */
export function VeloIndicator<const Input extends IndicatorInput, Output>(
  definition: SingleInputIndicator<Input, Output> & SynchronousOutput<Output>,
): (options?: TimeframeOption<Input>) => IndicatorDeclaration<Output>;
export function VeloIndicator<const Inputs extends IndicatorSources, Output>(
  definition: MultiInputIndicator<Inputs, Output> & SynchronousOutput<Output>,
): (options?: NamedTimeframeOptions<Inputs>) => IndicatorDeclaration<Output>;
export function VeloIndicator(
  definition: { readonly inputs: IndicatorSources; create(): object } | {
    readonly input: IndicatorInput;
    readonly instrument?: string;
    readonly timeframe?: CandleTimeframe;
    create(): object;
  },
): (options?: IndicatorFactoryOptions) => IndicatorDeclaration {
  if ("inputs" in definition) {
    return (options) => {
      const inputs = { ...definition.inputs };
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
        // The host routes only the declared source to this instance.
        const instance = definition.create() as {
          then?: unknown;
          update(event: IndicatorInputData[IndicatorInput]): unknown;
        };
        if (instance === null || typeof instance !== "object" ||
            typeof instance.then === "function" || typeof instance.update !== "function") {
          throw new TypeError("Indicator create() must synchronously return an object with an update method");
        }
        return {
          update(_alias: string, event: IndicatorInputData[IndicatorInput]) {
            return instance.update(event);
          },
        };
      },
    };
  };
}

export type StrategyParamType = "number" | "integer" | "decimal" | "boolean" | "string";

export interface NumberParamSpec {
  readonly type: "number";
  readonly default: number;
  readonly min?: number;
  readonly max?: number;
  readonly unit?: string;
  readonly enum?: readonly number[];
  readonly description?: string;
}

export interface IntegerParamSpec {
  readonly type: "integer";
  readonly default: number;
  readonly min?: number;
  readonly max?: number;
  readonly unit?: string;
  readonly enum?: readonly number[];
  readonly description?: string;
}

export interface DecimalParamSpec {
  readonly type: "decimal";
  readonly default: DecimalString;
  readonly min?: DecimalString;
  readonly max?: DecimalString;
  readonly unit?: string;
  readonly enum?: readonly DecimalString[];
  readonly description?: string;
}

export interface BooleanParamSpec {
  readonly type: "boolean";
  readonly default: boolean;
  readonly unit?: string;
  readonly enum?: readonly boolean[];
  readonly description?: string;
}

export interface StringParamSpec {
  readonly type: "string";
  readonly default: string;
  readonly unit?: string;
  readonly enum?: readonly string[];
  readonly description?: string;
}

export type StrategyParamSpec =
  | NumberParamSpec
  | IntegerParamSpec
  | DecimalParamSpec
  | BooleanParamSpec
  | StringParamSpec;

export type StrategyParamsSchema = Readonly<Record<string, StrategyParamSpec>>;

export type StrategyParamValue<Spec extends StrategyParamSpec> =
  Spec extends { readonly type: "number" | "integer" } ? number
  : Spec extends { readonly type: "decimal" | "string" } ? string
  : Spec extends { readonly type: "boolean" } ? boolean
  : never;

export type StrategyParamValues<Params extends StrategyParamsSchema> = {
  readonly [K in keyof Params]: StrategyParamValue<Params[K]>;
};

export interface StrategyCommandArgSpec {
  readonly type: StrategyParamType;
  readonly required?: boolean;
  readonly default?: number | boolean | string;
  readonly description?: string;
}

export type StrategyCommandArgsSchema = Readonly<Record<string, StrategyCommandArgSpec>>;

type StrategyArgValueForType<T extends StrategyParamType> =
  T extends "number" | "integer" ? number
  : T extends "decimal" | "string" ? string
  : T extends "boolean" ? boolean
  : never;

export type StrategyCommandArgValues<Args extends StrategyCommandArgsSchema> = {
  readonly [K in keyof Args]:
    Args[K]["required"] extends true
      ? StrategyArgValueForType<Args[K]["type"]>
      : Args[K] extends { readonly default: number | boolean | string }
        ? StrategyArgValueForType<Args[K]["type"]>
        : StrategyArgValueForType<Args[K]["type"]> | undefined;
};

export interface StrategyCommandDefinition<
  Declarations extends StrategyIndicators = StrategyIndicators,
  Params extends StrategyParamsSchema = StrategyParamsSchema,
  Args extends StrategyCommandArgsSchema = StrategyCommandArgsSchema,
> {
  readonly name: string;
  readonly description?: string;
  readonly args?: Args;
  execute(
    ctx: StrategyContext<Declarations, Params>,
    args: Readonly<StrategyCommandArgValues<Args>>,
  ): unknown;
}

const REGISTER_COMMAND_HOOK = Symbol.for("velo.strategy.registerCommand");

/** Register a custom strategy CLI command at module top-level before strategy initialization completes. */
export function registerCommand<
  Declarations extends StrategyIndicators = StrategyIndicators,
  Params extends StrategyParamsSchema = StrategyParamsSchema,
  const Args extends StrategyCommandArgsSchema = {},
>(
  command: StrategyCommandDefinition<Declarations, Params, Args>,
): StrategyCommandDefinition<Declarations, Params, Args> {
  const hook = (globalThis as Record<symbol, unknown>)[REGISTER_COMMAND_HOOK];
  if (typeof hook !== "function") {
    throw new TypeError("registerCommand is only available inside the Velo strategy runtime");
  }
  (hook as (cmd: unknown) => void)(command);
  return command;
}

export type StrategyIndicators = Readonly<Record<string, IndicatorDeclaration>>;

export type StrategyIndicatorHandles<Declarations extends StrategyIndicators> = {
  readonly [Alias in keyof Declarations]: Declarations[Alias] extends IndicatorDeclaration<infer Output>
    ? IndicatorHandle<Output>
    : never;
};

export interface StrategyContext<
  Declarations extends StrategyIndicators = {},
  Params extends StrategyParamsSchema = {},
> {
  /** Access queries from within the current strategy callback. */
  readonly query: StrategyQueries;
  readonly trade: StrategyTrading;
  readonly indicators: StrategyIndicatorHandles<Declarations>;
  /** Read-only frozen snapshot of the strategy's current parameter values. */
  readonly params: Readonly<StrategyParamValues<Params>>;
  /** Monotonic parameter version starting at 1 and incrementing on every accepted `strat set`. */
  readonly paramVersion: number;
  log(message: string): void;
}

export interface StrategyParamChangeContext<
  Declarations extends StrategyIndicators = {},
  Params extends StrategyParamsSchema = {},
> extends Omit<StrategyContext<Declarations, Params>, "trade"> {}

export interface StrategyStopContext<
  Declarations extends StrategyIndicators = {},
  Params extends StrategyParamsSchema = {},
> extends Omit<StrategyContext<Declarations, Params>, "trade"> {
  /** Submit a cancellation before the strategy host exits. */
  readonly trade: Pick<StrategyTrading, "cancel" | "cancelAlgo">;
}

/** Strategy hooks finish synchronously without a return value. */
export interface Strategy<
  Declarations extends StrategyIndicators = {},
  Params extends StrategyParamsSchema = {},
> {
  readonly indicators?: Declarations;
  readonly params?: Params;
  readonly commands?: readonly StrategyCommandDefinition<Declarations, Params, any>[];
  on_start?(ctx: StrategyContext<Declarations, Params>): void | undefined;
  on_param_change?(
    ctx: StrategyParamChangeContext<Declarations, Params>,
    nextParams: Readonly<StrategyParamValues<Params>>,
    version: number,
  ): void | undefined;
  on_quote?(ctx: StrategyContext<Declarations, Params>, quote: QuoteTick): void | undefined;
  on_trade?(ctx: StrategyContext<Declarations, Params>, trade: TradeTick): void | undefined;
  on_book_deltas?(ctx: StrategyContext<Declarations, Params>, deltas: OrderBookDeltas): void | undefined;
  on_bar?(ctx: StrategyContext<Declarations, Params>, bar: Bar): void | undefined;
  on_order_event?(ctx: StrategyContext<Declarations, Params>, event: OrderEvent): void | undefined;
  on_position_event?(ctx: StrategyContext<Declarations, Params>, event: PositionEvent): void | undefined;
  on_smart_order_event?(ctx: StrategyContext<Declarations, Params>, event: SmartOrderEvent): void | undefined;
  on_stop?(ctx: StrategyStopContext<Declarations, Params>): void | undefined;
}

export function VeloStrategy<
  const Declarations extends StrategyIndicators = {},
  const Params extends StrategyParamsSchema = {},
>(
  strategy: Strategy<Declarations, Params>,
): Strategy<Declarations, Params> {
  return strategy;
}
