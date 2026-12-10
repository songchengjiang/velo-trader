use std::time::Duration;

use engine_dylib::hyperliquid::{OrderIdentity, TestnetOrder};
use nautilus_model::{enums::OrderType, instruments::Instrument, reports::OrderStatusReport};
use rust_decimal::Decimal;
use tokio::{task::JoinSet, time::timeout};
use velo_command::protocol::{CommandError, RiskStatus};

#[cfg(test)]
use crate::strategy::latency_probe;
use crate::{
    journal::{JournalError, RiskAdmissionError, RiskLimits, RiskOrderIntent, RiskSnapshot},
    live::LiveExecution,
};

const EXPOSURE_TIMEOUT: Duration = Duration::from_secs(5);
const ORDER_LOOKUP_TIMEOUT: Duration = Duration::from_secs(1);

impl LiveExecution {
    pub(crate) async fn risk_status(&self) -> Result<RiskStatus, CommandError> {
        let (paused, limits) = self
            .journal
            .risk_settings()
            .await
            .map_err(|error| self.risk_error(error))?;
        Ok(RiskStatus {
            paused,
            max_order_notional: limits.max_order_notional,
            max_market_exposure: limits.max_market_exposure,
        })
    }

    pub(crate) async fn set_risk_paused(&self, paused: bool) -> Result<RiskStatus, CommandError> {
        let _update = self.risk_pause_update.lock().await;
        if paused {
            self.opening_gate.close();
        }
        self.journal
            .set_risk_paused(paused)
            .await
            .map_err(|error| self.risk_error(error))?;
        if !paused {
            self.opening_gate.open(self.opening_gate.state().generation);
        }
        self.risk_status().await
    }

    pub(crate) async fn admit_orders(
        &self,
        intents: Vec<RiskOrderIntent>,
    ) -> Result<(), CommandError> {
        let instrument = self.execution.instrument().id().to_string();
        let snapshot = if intents.iter().any(|intent| !intent.reduce_only) {
            #[cfg(test)]
            let settings_started = latency_probe::now();
            let settings = self.journal.risk_settings().await;
            #[cfg(test)]
            latency_probe::elapsed("risk_settings", settings_started);
            let (paused, limits) = settings.map_err(|error| self.risk_error(error))?;
            RiskLimits::check_openings(paused, true)
                .map_err(|error| self.admission_error(error))?;
            if limits.max_market_exposure.is_some() {
                for intent in intents.iter().filter(|intent| !intent.reduce_only) {
                    limits
                        .check_order_notional(intent.notional)
                        .map_err(|error| self.admission_error(error))?;
                }
                #[cfg(test)]
                let snapshot_started = latency_probe::now();
                let snapshot = self
                    .prepare_order(self.exposure_snapshot(&instrument))
                    .await;
                #[cfg(test)]
                latency_probe::elapsed("risk_exchange_snapshot", snapshot_started);
                Some(snapshot?)
            } else {
                None
            }
        } else {
            None
        };
        #[cfg(test)]
        let journal_started = latency_probe::now();
        let admission = self.journal.admit_risk(instrument, intents, snapshot).await;
        #[cfg(test)]
        latency_probe::elapsed("risk_journal_admission", journal_started);
        admission.map_err(|error| self.admission_error(error))
    }

    async fn exposure_snapshot(&self, instrument: &str) -> Result<RiskSnapshot, CommandError> {
        timeout(EXPOSURE_TIMEOUT, async {
            let retirement_epoch = self
                .journal
                .retirement_epoch()
                .await
                .map_err(|error| self.risk_error(error))?;
            let (orders, active_twap) = tokio::try_join!(
                async {
                    self.execution
                        .orders()
                        .await
                        .map_err(|error| risk_unavailable(error.to_string()))
                },
                async {
                    self.execution
                        .has_pending_open_twap()
                        .await
                        .map_err(|error| risk_unavailable(error.message))
                },
            )?;
            if active_twap {
                return Err(risk_unavailable(
                    "An active opening TWAP has no fixed price",
                ));
            }
            let mut known_cloids = Vec::new();
            for order in &orders {
                if let Some(cloid) = self
                    .journal
                    .observed_cloid(order)
                    .map_err(|error| self.risk_error(error))?
                {
                    known_cloids.push(cloid);
                }
            }
            let (open_notional, mut active_cloids) = value_open_orders(orders)?;
            active_cloids.extend(known_cloids);
            self.reconcile_unseen(instrument, &active_cloids).await?;
            let terminal_cloids = self
                .journal
                .risk_terminal_cloids()
                .map_err(|error| self.risk_error(error))?;
            // Check holdings after open orders and terminal evidence to avoid missing intervening fills.
            let position = self
                .execution
                .position_notional()
                .await
                .map_err(|error| risk_unavailable(error.to_string()))?;
            let baseline = open_notional
                .checked_add(position)
                .ok_or_else(|| risk_unavailable("Market exposure is too large"))?;
            Ok(RiskSnapshot {
                baseline,
                active_cloids,
                terminal_cloids,
                retirement_epoch,
            })
        })
        .await
        .map_err(|_| risk_unavailable("Hyperliquid exposure query timed out"))?
    }

    async fn reconcile_unseen(
        &self,
        instrument: &str,
        active_cloids: &[String],
    ) -> Result<(), CommandError> {
        let cloids = self
            .journal
            .risk_unobserved_cloids(instrument, active_cloids)
            .await
            .map_err(|error| self.risk_error(error))?;
        let mut lookups = JoinSet::new();
        for cloid in cloids {
            let execution = self.execution.clone();
            lookups.spawn(async move {
                let result = timeout(ORDER_LOOKUP_TIMEOUT, execution.order_status(&cloid)).await;
                (cloid, result)
            });
        }
        while let Some(lookup) = lookups.join_next().await {
            // An unavailable or not-found lookup leaves the full reservation in place.
            if let Ok((cloid, Ok(Ok(Some(status))))) = lookup
                && let Err(error) =
                    self.journal
                        .record_recovery(&cloid, self.execution.instrument().id(), &status)
            {
                self.journal_error("reconcile_risk_order", error);
            }
        }
        Ok(())
    }

    pub(crate) fn risk_intent(
        &self,
        expression: &str,
        identity: &OrderIdentity,
        order: &TestnetOrder,
    ) -> Result<RiskOrderIntent, CommandError> {
        let amount = if order.reduce_only {
            None
        } else {
            let price = self
                .execution
                .order_wire_price(order)
                .map_err(|error| CommandError::new(error.code, error.message))?;
            Some(notional(order.quantity.as_decimal(), price)?)
        };
        Ok(intent(
            expression,
            identity,
            order.order_type,
            order.reduce_only,
            amount,
        ))
    }

    pub(crate) fn admission_error(&self, error: RiskAdmissionError) -> CommandError {
        match error {
            RiskAdmissionError::Unavailable(error) => self.risk_error(error),
            error => admission_error(error),
        }
    }

    fn risk_error(&self, error: JournalError) -> CommandError {
        let result = risk_unavailable(error.to_string());
        self.journal_error("risk", error);
        result
    }
}

pub(crate) fn admission_error(error: RiskAdmissionError) -> CommandError {
    match error {
        RiskAdmissionError::Paused => CommandError::new(
            "risk_paused",
            "Opening orders are paused for this account. Use 'resume' to resume opening.",
        ),
        RiskAdmissionError::PriceUnbounded => unbounded(),
        RiskAdmissionError::OrderLimit { notional, limit } => CommandError::new(
            "risk_order_limit",
            format!("Order notional {notional} exceeds the per-order limit {limit}"),
        ),
        RiskAdmissionError::MarketLimit {
            observed,
            reserved,
            proposed,
            limit,
        } => CommandError::new(
            "risk_market_limit",
            format!(
                "Market exposure exceeds {limit} (venue {observed}, reserved {reserved}, new {proposed})"
            ),
        ),
        RiskAdmissionError::Unavailable(error) => risk_unavailable(error.to_string()),
    }
}

pub(crate) fn value_open_orders(
    orders: impl IntoIterator<Item = OrderStatusReport>,
) -> Result<(Decimal, Vec<String>), CommandError> {
    let mut open_notional = Decimal::ZERO;
    let mut active_cloids = Vec::new();
    for order in orders.into_iter().filter(|order| !order.reduce_only) {
        if matches!(
            order.order_type,
            OrderType::TrailingStopMarket | OrderType::TrailingStopLimit
        ) {
            return Err(risk_unavailable(
                "An active opening trailing stop has no fixed price",
            ));
        }
        let remaining = order.quantity.as_decimal() - order.filled_qty.as_decimal();
        if remaining <= Decimal::ZERO {
            continue;
        }
        let price = order
            .price
            .filter(|price| price.is_positive())
            .ok_or_else(|| risk_unavailable("An open order has no valid price"))?;
        open_notional = open_notional
            .checked_add(notional(remaining, price.as_decimal())?)
            .ok_or_else(|| risk_unavailable("Open exposure is too large"))?;
        if let Some(cloid) = order.client_order_id {
            active_cloids.push(cloid.as_str().to_ascii_lowercase());
        }
    }
    Ok((open_notional, active_cloids))
}

pub(crate) fn intent(
    expression: &str,
    identity: &OrderIdentity,
    order_type: nautilus_model::enums::OrderType,
    reduce_only: bool,
    notional: Option<Decimal>,
) -> RiskOrderIntent {
    RiskOrderIntent {
        cloid: identity.cloid.clone(),
        client_order_id: identity.client_order_id.to_string(),
        intent: expression.to_owned(),
        reduce_only,
        order_type,
        notional,
    }
}

pub(crate) fn notional(quantity: Decimal, price: Decimal) -> Result<Decimal, CommandError> {
    quantity
        .checked_mul(price)
        .filter(|amount| *amount > Decimal::ZERO)
        .ok_or_else(|| risk_unavailable("Order notional is outside the supported range"))
}

fn unbounded() -> CommandError {
    CommandError::new(
        "risk_price_unbounded",
        "Opening orders require a fixed price when a risk limit is configured",
    )
}

fn risk_unavailable(message: impl Into<String>) -> CommandError {
    CommandError::new("risk_unavailable", message)
}
