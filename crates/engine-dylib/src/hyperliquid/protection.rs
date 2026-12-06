use std::time::Duration;

use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_hyperliquid::{
    common::{
        enums::HyperliquidOrderStatus,
        parse::{clamp_price_to_precision, derive_limit_from_trigger, round_to_sig_figs},
    },
    http::{
        error::Error as ExchangeError,
        models::{
            AssetId, Cloid, HyperliquidExchangeAction, HyperliquidExchangeGrouping,
            HyperliquidExchangeLimitParams, HyperliquidExchangeOrderKind,
            HyperliquidExchangeOrderStatus, HyperliquidExchangeOrderStatusTag,
            HyperliquidExchangePlaceOrderRequest, HyperliquidExchangeResponse,
            HyperliquidExchangeTif, HyperliquidExchangeTpSl, HyperliquidExchangeTriggerParams,
            RESPONSE_STATUS_OK,
        },
        parse::parse_order_status_report_from_basic,
    },
    websocket::messages::WsBasicOrderData,
};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    identifiers::ClientOrderId,
    instruments::Instrument,
    reports::OrderStatusReport,
    types::{Price, Quantity},
};
use serde_json::{Value, json};

use super::execution::{OrderIdentity, SubmitError, TestnetExecution, TestnetOrder};

#[cfg(test)]
mod tests;

const RECEIPT_LOOKUP_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProtectionKind {
    StopLoss,
    TakeProfit,
}

#[derive(Clone, Copy, Debug)]
pub struct ProtectionSpec<'a> {
    pub kind: ProtectionKind,
    pub trigger: Price,
    pub identity: &'a OrderIdentity,
}

#[derive(Debug)]
#[expect(
    clippy::large_enum_variant,
    reason = "NautilusTrader reports carry account and venue order details"
)]
pub enum ProtectionOutcome {
    Confirmed(OrderStatusReport),
    WaitingForFill,
    WaitingForTrigger,
    Rejected(SubmitError),
    Unknown(SubmitError),
}

#[derive(Debug)]
pub struct BracketOutcome {
    pub parent: Result<OrderStatusReport, SubmitError>,
    pub legs: Vec<ProtectionOutcome>,
}

impl ProtectionSpec<'_> {
    fn order_type(&self) -> OrderType {
        match self.kind {
            ProtectionKind::StopLoss => OrderType::StopMarket,
            ProtectionKind::TakeProfit => OrderType::MarketIfTouched,
        }
    }

    fn label(&self) -> &'static str {
        match self.kind {
            ProtectionKind::StopLoss => "Stop loss",
            ProtectionKind::TakeProfit => "Take profit",
        }
    }

    fn unknown(&self) -> SubmitError {
        unknown_receipt(self.label(), self.identity)
    }

    fn tpsl(&self) -> HyperliquidExchangeTpSl {
        match self.kind {
            ProtectionKind::StopLoss => HyperliquidExchangeTpSl::Sl,
            ProtectionKind::TakeProfit => HyperliquidExchangeTpSl::Tp,
        }
    }

    fn receipt(&self, mut report: OrderStatusReport) -> OrderStatusReport {
        report.order_type = self.order_type();
        report.trigger_type = Some(TriggerType::MarkPrice);
        report
            .with_client_order_id(self.identity.client_order_id)
            .with_trigger_price(self.trigger)
            .with_reduce_only(true)
    }
}

impl TestnetExecution {
    /// Places reduce-only stop and take-profit orders in one position TP/SL group.
    /// The quantity is fixed at placement. Hyperliquid uses mark price to evaluate triggers
    /// and handles cancellation of the paired order when one leg fills.
    /// Identities and outcomes are ordered stop first, then take profit.
    pub async fn protect(
        &self,
        side: OrderSide,
        quantity: Quantity,
        stop: Price,
        take: Price,
        identities: &[OrderIdentity; 2],
    ) -> Result<[Result<OrderStatusReport, SubmitError>; 2], SubmitError> {
        let legs = [
            ProtectionSpec {
                kind: ProtectionKind::StopLoss,
                trigger: stop,
                identity: &identities[0],
            },
            ProtectionSpec {
                kind: ProtectionKind::TakeProfit,
                trigger: take,
                identity: &identities[1],
            },
        ];
        let outcomes = self.protect_legs(side, quantity, &legs).await?;
        let outcomes: [ProtectionOutcome; 2] = outcomes
            .try_into()
            .map_err(|_| SubmitError::new("internal", "Unexpected protection receipt count"))?;
        let [stop, take] = outcomes;
        let [stop_leg, take_leg] = legs;
        let result = |outcome, leg: ProtectionSpec<'_>| match outcome {
            ProtectionOutcome::Confirmed(report) => Ok(report),
            ProtectionOutcome::Rejected(error) | ProtectionOutcome::Unknown(error) => Err(error),
            ProtectionOutcome::WaitingForFill | ProtectionOutcome::WaitingForTrigger => {
                Err(leg.unknown())
            }
        };
        Ok([result(stop, stop_leg), result(take, take_leg)])
    }

    /// Checks protection inputs before submitting an entry that will depend on them.
    pub fn validate_protection_legs(
        &self,
        exit_side: OrderSide,
        legs: &[ProtectionSpec<'_>],
    ) -> Result<(), SubmitError> {
        match legs {
            [_] => {}
            [first, second] => {
                if first.kind == second.kind {
                    return Err(SubmitError::new(
                        "invalid_order",
                        "Use at most one stop loss and one take profit",
                    ));
                }
                if first.identity.cloid == second.identity.cloid {
                    return Err(SubmitError::new(
                        "invalid_order",
                        "Protection legs need distinct CLOIDs",
                    ));
                }
                let (stop, take) = match first.kind {
                    ProtectionKind::StopLoss => (first.trigger, second.trigger),
                    ProtectionKind::TakeProfit => (second.trigger, first.trigger),
                };
                let ordered = match exit_side {
                    OrderSide::Sell => stop < take,
                    OrderSide::Buy => stop > take,
                };
                if !ordered {
                    return Err(SubmitError::new(
                        "invalid_order",
                        "Set the stop below the take-profit for a long position and above it for a short position",
                    ));
                }
            }
            _ => {
                return Err(SubmitError::new(
                    "invalid_order",
                    "Specify one or two protection legs",
                ));
            }
        }
        for leg in legs {
            self.check_protection_trigger(leg)?;
            checked_cloid(leg.identity)?;
        }
        Ok(())
    }

    /// Check proposed replacement triggers before canceling active protection.
    pub async fn validate_protection_against_mark(
        &self,
        exit_side: OrderSide,
        legs: &[ProtectionSpec<'_>],
    ) -> Result<(), SubmitError> {
        let unavailable = || {
            SubmitError::new(
                "protection_mark_unavailable",
                "Could not read the selected perpetual's mark price to validate protection",
            )
        };
        let mark = self
            .mark_price()
            .await
            .map_err(|_| unavailable())?
            .filter(|price| price.is_positive())
            .map(|price| price.as_decimal())
            .ok_or_else(unavailable)?;

        for leg in legs {
            let above = matches!(
                (exit_side, leg.kind),
                (OrderSide::Buy, ProtectionKind::StopLoss)
                    | (OrderSide::Sell, ProtectionKind::TakeProfit)
            );
            let trigger = leg.trigger.as_decimal();
            if (above && trigger <= mark) || (!above && trigger >= mark) {
                let direction = if above { "above" } else { "below" };
                return Err(SubmitError::new(
                    "invalid_order",
                    format!(
                        "{} trigger must be {direction} the current mark price {mark}",
                        leg.label()
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Places one or two venue-managed reduce-only trigger orders against a fixed position size.
    /// Results are returned in the order of the requested legs.
    pub async fn protect_legs(
        &self,
        exit_side: OrderSide,
        quantity: Quantity,
        legs: &[ProtectionSpec<'_>],
    ) -> Result<Vec<ProtectionOutcome>, SubmitError> {
        self.protect_position_legs(exit_side, Some(quantity), legs)
            .await
    }

    /// Places native position triggers with a fixed size, or the full position at trigger time.
    /// Each invocation is one position TP/SL group. Results follow the requested leg order.
    pub async fn protect_position_legs(
        &self,
        exit_side: OrderSide,
        quantity: Option<Quantity>,
        legs: &[ProtectionSpec<'_>],
    ) -> Result<Vec<ProtectionOutcome>, SubmitError> {
        self.validate_protection_legs(exit_side, legs)?;
        let quantity = match quantity {
            Some(quantity) => self.protection_quantity(quantity)?,
            None => Quantity::zero(self.instrument().size_precision()),
        };
        let asset = self.protection_asset()?;
        let orders = legs
            .iter()
            .map(|leg| self.protection_order(asset, exit_side, quantity, leg))
            .collect();
        let response = self
            .post_linked_orders(orders, HyperliquidExchangeGrouping::PositionTpsl)
            .await?;
        let statuses = correlated_statuses(&response, legs.len());
        let mut outcomes = self.protection_outcomes(statuses, exit_side, quantity, legs);
        if outcomes.iter().any(needs_receipt) {
            let orders = self.open_protection_receipts().await;
            self.resolve_leg_receipts(&mut outcomes, legs, &orders, None);
        }
        explain_group_error(&response, &mut outcomes);
        Ok(outcomes)
    }

    /// Submits a resting GTC or post-only opening limit with one or two venue-managed trigger orders.
    /// Protection activates under Hyperliquid's parent-order fill rules.
    pub async fn submit_bracket(
        &self,
        mut entry: TestnetOrder,
        parent: &OrderIdentity,
        legs: &[ProtectionSpec<'_>],
    ) -> Result<BracketOutcome, SubmitError> {
        let (OrderType::Limit, Some(price), None, false) = (
            entry.order_type,
            entry.price,
            entry.trigger_price,
            entry.reduce_only,
        ) else {
            return Err(SubmitError::new(
                "invalid_order",
                "Attached protection requires a plain opening limit order",
            ));
        };
        if entry.time_in_force != TimeInForce::Gtc {
            return Err(SubmitError::new(
                "invalid_order",
                "Native attached protection requires a GTC or post-only opening limit",
            ));
        }
        let price = self.exact_venue_price(price, "Entry limit price")?;
        entry.price = Some(price);
        entry.quantity = self.protection_quantity(entry.quantity)?;
        let parent_cloid = checked_cloid(parent)?;
        let exit_side = entry.side.opposite();
        self.validate_protection_legs(exit_side, legs)?;
        for leg in legs {
            if leg.identity.cloid == parent.cloid {
                return Err(SubmitError::new(
                    "invalid_order",
                    "Entry and protection orders need distinct CLOIDs",
                ));
            }
            let below_entry = matches!(
                (entry.side, leg.kind),
                (OrderSide::Buy, ProtectionKind::StopLoss)
                    | (OrderSide::Sell, ProtectionKind::TakeProfit)
            );
            let correct_side = if below_entry {
                leg.trigger < price
            } else {
                leg.trigger > price
            };
            if !correct_side {
                let direction = if below_entry { "below" } else { "above" };
                return Err(SubmitError::new(
                    "invalid_order",
                    format!(
                        "{} trigger must be {direction} the entry limit",
                        leg.label()
                    ),
                ));
            }
        }

        let asset = self.protection_asset()?;
        let parent_order = HyperliquidExchangePlaceOrderRequest {
            asset,
            is_buy: entry.side == OrderSide::Buy,
            price: price.as_decimal().normalize(),
            size: entry.quantity.as_decimal().normalize(),
            reduce_only: false,
            kind: HyperliquidExchangeOrderKind::Limit {
                limit: HyperliquidExchangeLimitParams {
                    tif: if entry.post_only {
                        HyperliquidExchangeTif::Alo
                    } else {
                        HyperliquidExchangeTif::Gtc
                    },
                },
            },
            cloid: Some(parent_cloid),
        };
        // Hyperliquid's native bracket order is entry, take profit, then stop loss.
        let mut wire_legs = legs.to_vec();
        wire_legs.sort_by_key(|leg| leg.kind == ProtectionKind::StopLoss);
        let orders = std::iter::once(parent_order)
            .chain(
                wire_legs
                    .iter()
                    .map(|leg| self.protection_order(asset, exit_side, entry.quantity, leg)),
            )
            .collect();
        let response = self
            .post_linked_orders(orders, HyperliquidExchangeGrouping::NormalTpsl)
            .await?;
        let (parent_status, leg_statuses) = correlated_statuses(&response, legs.len() + 1)
            .split_first()
            .map_or((None, &[][..]), |(parent, legs)| (Some(parent), legs));
        let mut parent_receipt = self.entry_receipt(parent_status, parent, &entry);
        let mut outcomes =
            self.protection_outcomes(leg_statuses, exit_side, entry.quantity, &wire_legs);
        if wire_legs[0].kind != legs[0].kind {
            outcomes.reverse();
        }
        if receipt_unknown(&parent_receipt) || outcomes.iter().any(needs_receipt) {
            let orders = self.open_protection_receipts().await;
            if receipt_unknown(&parent_receipt)
                && let Some(report) = self.open_receipt(&orders, parent)
            {
                parent_receipt = Ok(report.with_client_order_id(parent.client_order_id));
            }
            let pending_children = if parent_receipt.as_ref().is_ok_and(|report| {
                matches!(
                    report.order_status,
                    OrderStatus::Accepted | OrderStatus::PartiallyFilled
                )
            }) {
                self.open_order(&orders, parent)
                    .and_then(|node| node["children"].as_array())
                    .map(Vec::as_slice)
            } else {
                None
            };
            self.resolve_leg_receipts(&mut outcomes, legs, &orders, pending_children);
        }
        if let Some(reason) = group_error(&response)
            && let Err(error) = &mut parent_receipt
        {
            append_group_error(error, reason);
        }
        explain_group_error(&response, &mut outcomes);
        Ok(BracketOutcome {
            parent: parent_receipt,
            legs: outcomes,
        })
    }

    fn protection_quantity(&self, quantity: Quantity) -> Result<Quantity, SubmitError> {
        let quantity = self
            .instrument()
            .try_normalize_qty(quantity)
            .map_err(|error| SubmitError::new("invalid_order", error.to_string()))?;
        if !quantity.is_positive() {
            return Err(SubmitError::new(
                "invalid_order",
                "Protection quantity must be positive",
            ));
        }
        Ok(quantity)
    }

    fn protection_asset(&self) -> Result<AssetId, SubmitError> {
        self.asset_index()
    }

    fn check_protection_trigger(&self, leg: &ProtectionSpec<'_>) -> Result<(), SubmitError> {
        let trigger = self.exact_price(leg.trigger).map_err(|error| {
            SubmitError::new(
                error.code,
                format!("{} trigger: {}", leg.label(), error.message),
            )
        })?;
        check_significant_figures(trigger, leg.label())
    }

    async fn post_linked_orders(
        &self,
        orders: Vec<HyperliquidExchangePlaceOrderRequest>,
        grouping: HyperliquidExchangeGrouping,
    ) -> Result<HyperliquidExchangeResponse, SubmitError> {
        if !self.socket.is_active() {
            return Err(SubmitError::new(
                "execution_unavailable",
                "Testnet order WebSocket is disconnected",
            ));
        }
        let action = HyperliquidExchangeAction::Order {
            orders,
            grouping,
            builder: self.signer.builder_attribution(),
        };
        self.socket
            .post_action_exec(&self.signer, &action)
            .await
            .map_err(|error| protection_post_error(error, &action))
    }

    async fn open_protection_receipts(&self) -> Vec<Value> {
        let request = self.frontend_open_orders();
        match tokio::time::timeout(RECEIPT_LOOKUP_TIMEOUT, request).await {
            Ok(Ok(Value::Array(orders))) => orders,
            _ => Vec::new(),
        }
    }

    fn open_order<'a>(&self, orders: &'a [Value], identity: &OrderIdentity) -> Option<&'a Value> {
        orders.iter().find(|order| {
            order["coin"] == self.instrument().raw_symbol().as_str()
                && matching_cloid(order, identity)
        })
    }

    fn open_receipt(
        &self,
        orders: &[Value],
        identity: &OrderIdentity,
    ) -> Option<OrderStatusReport> {
        let order = self.open_order(orders, identity)?;
        let order: WsBasicOrderData = serde_json::from_value(order.clone()).ok()?;
        parse_order_status_report_from_basic(
            &order,
            &HyperliquidOrderStatus::Open,
            self.instrument(),
            self.account_id,
            get_atomic_clock_realtime().get_time_ns(),
        )
        .ok()
    }

    fn resolve_leg_receipts(
        &self,
        outcomes: &mut [ProtectionOutcome],
        legs: &[ProtectionSpec<'_>],
        orders: &[Value],
        pending_children: Option<&[Value]>,
    ) {
        for (outcome, leg) in outcomes.iter_mut().zip(legs) {
            if needs_receipt(outcome) {
                if let Some(report) = self.open_receipt(orders, leg.identity) {
                    *outcome = ProtectionOutcome::Confirmed(leg.receipt(report));
                } else if matches!(outcome, ProtectionOutcome::Unknown(_))
                    && pending_children.is_some_and(|children| {
                        children
                            .iter()
                            .any(|child| matching_cloid(child, leg.identity))
                    })
                {
                    *outcome = ProtectionOutcome::WaitingForFill;
                }
            }
        }
    }

    fn protection_order(
        &self,
        asset: AssetId,
        side: OrderSide,
        quantity: Quantity,
        leg: &ProtectionSpec<'_>,
    ) -> HyperliquidExchangePlaceOrderRequest {
        let trigger = leg.trigger.as_decimal().normalize();
        let is_buy = side == OrderSide::Buy;
        let cap =
            derive_limit_from_trigger(trigger, is_buy, self.signer.market_order_slippage_bps());
        let price = clamp_price_to_precision(
            round_to_sig_figs(cap, 5),
            self.instrument().price_precision(),
            is_buy,
        )
        .normalize();
        HyperliquidExchangePlaceOrderRequest {
            asset,
            is_buy,
            price,
            size: quantity.as_decimal().normalize(),
            reduce_only: true,
            kind: HyperliquidExchangeOrderKind::Trigger {
                trigger: HyperliquidExchangeTriggerParams {
                    is_market: true,
                    trigger_px: trigger,
                    tpsl: leg.tpsl(),
                },
            },
            cloid: Some(Cloid::from_client_order_id(leg.identity.client_order_id)),
        }
    }

    fn protection_outcomes(
        &self,
        statuses: &[Value],
        side: OrderSide,
        quantity: Quantity,
        legs: &[ProtectionSpec<'_>],
    ) -> Vec<ProtectionOutcome> {
        legs.iter()
            .enumerate()
            .map(|(index, leg)| match order_ack(statuses.get(index)) {
                Some(HyperliquidExchangeOrderStatus::Tag(
                    HyperliquidExchangeOrderStatusTag::WaitingForFill,
                )) => ProtectionOutcome::WaitingForFill,
                Some(HyperliquidExchangeOrderStatus::Tag(
                    HyperliquidExchangeOrderStatusTag::WaitingForTrigger,
                )) => ProtectionOutcome::WaitingForTrigger,
                Some(HyperliquidExchangeOrderStatus::Error { error }) => {
                    ProtectionOutcome::Rejected(rejected_receipt(leg.label(), leg.identity, &error))
                }
                Some(status) => {
                    let order = TestnetOrder {
                        side,
                        order_type: leg.order_type(),
                        time_in_force: TimeInForce::Gtc,
                        post_only: false,
                        quantity,
                        price: None,
                        trigger_price: Some(leg.trigger),
                        reduce_only: true,
                    };
                    match self.known_receipt(&order, leg.identity.client_order_id, status) {
                        Some(report) => ProtectionOutcome::Confirmed(leg.receipt(report)),
                        None => ProtectionOutcome::Unknown(leg.unknown()),
                    }
                }
                None => ProtectionOutcome::Unknown(leg.unknown()),
            })
            .collect()
    }

    fn entry_receipt(
        &self,
        status: Option<&Value>,
        identity: &OrderIdentity,
        order: &TestnetOrder,
    ) -> Result<OrderStatusReport, SubmitError> {
        match order_ack(status) {
            Some(HyperliquidExchangeOrderStatus::Error { error }) => {
                Err(rejected_receipt("Entry", identity, &error))
            }
            Some(status) => self
                .known_receipt(order, identity.client_order_id, status)
                .ok_or_else(|| unknown_receipt("Entry", identity)),
            None => Err(unknown_receipt("Entry", identity)),
        }
    }

    pub(super) fn known_receipt(
        &self,
        order: &TestnetOrder,
        client_order_id: ClientOrderId,
        status: HyperliquidExchangeOrderStatus,
    ) -> Option<OrderStatusReport> {
        let avg_px = match &status {
            HyperliquidExchangeOrderStatus::Filled { filled } => Some(filled.avg_px),
            _ => None,
        };
        let response = HyperliquidExchangeResponse::Status {
            status: RESPONSE_STATUS_OK.into(),
            response: json!({"type": "order", "data": {"statuses": [status]}}),
        };
        let mut report = self
            .signer
            .build_submit_order_report(
                self.instrument().id(),
                client_order_id,
                order.side,
                order.order_type,
                order.quantity,
                order.time_in_force,
                order.price,
                order.trigger_price,
                response,
            )
            .ok()
            .flatten()?;
        report.avg_px = avg_px;
        Some(
            report
                .with_reduce_only(order.reduce_only)
                .with_post_only(order.post_only),
        )
    }
}

fn check_significant_figures(price: Price, label: &str) -> Result<(), SubmitError> {
    let price = price.as_decimal().normalize();
    if !price.fract().is_zero() && round_to_sig_figs(price, 5) != price {
        return Err(SubmitError::new(
            "invalid_order",
            format!("{label} must follow Hyperliquid's five-significant-digit price rule"),
        ));
    }
    Ok(())
}

fn checked_cloid(identity: &OrderIdentity) -> Result<Cloid, SubmitError> {
    let cloid = Cloid::from_client_order_id(identity.client_order_id);
    if cloid.to_hex() != identity.cloid {
        return Err(SubmitError::new(
            "invalid_order",
            "Protection order identity is inconsistent",
        ));
    }
    Ok(cloid)
}

pub(super) fn correlated_statuses(
    response: &HyperliquidExchangeResponse,
    submitted: usize,
) -> &[Value] {
    // A group verdict cannot be attributed to an individual order.
    order_statuses(response)
        .filter(|statuses| statuses.len() == submitted)
        .unwrap_or_default()
}

pub(super) fn order_ack(status: Option<&Value>) -> Option<HyperliquidExchangeOrderStatus> {
    serde_json::from_value(status?.clone()).ok()
}

fn group_error(response: &HyperliquidExchangeResponse) -> Option<&str> {
    match order_statuses(response) {
        Some([status]) => status["error"].as_str(),
        _ => None,
    }
}

fn order_statuses(response: &HyperliquidExchangeResponse) -> Option<&[Value]> {
    match response {
        HyperliquidExchangeResponse::Status { status, response }
            if status == RESPONSE_STATUS_OK && response["type"] == "order" =>
        {
            response["data"]["statuses"].as_array().map(Vec::as_slice)
        }
        _ => None,
    }
}

fn needs_receipt(outcome: &ProtectionOutcome) -> bool {
    matches!(
        outcome,
        ProtectionOutcome::WaitingForTrigger | ProtectionOutcome::Unknown(_)
    )
}

fn receipt_unknown(result: &Result<OrderStatusReport, SubmitError>) -> bool {
    result
        .as_ref()
        .is_err_and(|error| error.code == "order_outcome_unknown")
}

fn matching_cloid(order: &Value, identity: &OrderIdentity) -> bool {
    order["cloid"]
        .as_str()
        .is_some_and(|cloid| cloid.eq_ignore_ascii_case(&identity.cloid))
}

pub(super) fn rejected_receipt(label: &str, identity: &OrderIdentity, reason: &str) -> SubmitError {
    SubmitError::new(
        "order_rejected",
        format!("{label} rejected: {reason} (CLOID {})", identity.cloid),
    )
}

pub(super) fn unknown_receipt(label: &str, identity: &OrderIdentity) -> SubmitError {
    SubmitError::new(
        "order_outcome_unknown",
        format!(
            "{label} has no confirmed order ID. Check `query order {}` before retrying.",
            identity.cloid
        ),
    )
}

fn explain_group_error(response: &HyperliquidExchangeResponse, outcomes: &mut [ProtectionOutcome]) {
    if let Some(reason) = group_error(response) {
        for outcome in outcomes {
            if let ProtectionOutcome::Unknown(error) = outcome {
                append_group_error(error, reason);
            }
        }
    }
}

fn append_group_error(error: &mut SubmitError, reason: &str) {
    error.message = format!(
        "Hyperliquid reported a group error: {reason}. {}",
        error.message
    );
}

fn protection_post_error(error: ExchangeError, action: &HyperliquidExchangeAction) -> SubmitError {
    let HyperliquidExchangeAction::Order { orders, .. } = action else {
        unreachable!("protection only posts order actions")
    };
    let ids = orders
        .iter()
        .filter_map(|order| order.cloid.as_ref().map(Cloid::to_hex))
        .collect::<Vec<_>>()
        .join(", ");
    match error {
        ExchangeError::Auth(_) => SubmitError::new(
            "order_rejected",
            format!("Hyperliquid rejected the testnet authorization ({ids})"),
        ),
        ExchangeError::BadRequest(ref message) if message.starts_with("API error: ") => {
            SubmitError::new(
                "order_rejected",
                format!("Protection rejected: {error} ({ids})"),
            )
        }
        ExchangeError::RateLimit { .. } | ExchangeError::NonceWindow(_) => SubmitError::new(
            "order_rejected",
            format!("Protection rejected: {error} ({ids})"),
        ),
        _ => SubmitError::new(
            "order_outcome_unknown",
            format!(
                "No definitive protection result (CLOIDs {ids}). Query each order by CLOID before retrying."
            ),
        ),
    }
}
