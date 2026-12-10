use std::{collections::HashMap, fmt::Display};

use engine_dylib::hyperliquid::HyperliquidOrderStatus;
use nautilus_model::{
    enums::OrderStatus, identifiers::VenueOrderId, instruments::Instrument,
    reports::OrderStatusReport,
};
use serde_json::Value;
use tokio::time::timeout;
use velo_command::dsl::{Action, compile};

use super::{LiveExecution, REQUEST_TIMEOUT};
use crate::{
    journal::{RecoveryNative, RecoveryOrder, intent_expression},
    reporting::ExecutionStatus,
};

#[derive(Default)]
struct AccountOpenOrders {
    by_id: HashMap<VenueOrderId, OrderStatusReport>,
    by_cloid: HashMap<String, VenueOrderId>,
}

impl AccountOpenOrders {
    fn original(&self, cloid: &str, oid: Option<&str>) -> Option<&OrderStatusReport> {
        let oid = self
            .by_cloid
            .get(&cloid.to_ascii_lowercase())
            .copied()
            .or_else(|| oid.and_then(|oid| VenueOrderId::new_checked(oid).ok()))?;
        self.by_id.get(&oid)
    }
}

impl LiveExecution {
    pub(super) async fn reconcile(&self) -> Result<(), String> {
        let open = self.reconciliation_open_orders().await?;
        let orders = self
            .journal
            .recovery_orders()
            .await
            .map_err(|error| error.to_string())?;
        let mut terminal = Vec::new();
        let mut pending = None;
        for order in orders {
            let cloid = order.cloid.clone();
            match self.recover_order(order, &open).await {
                Ok(true) => terminal.push(cloid),
                Ok(false) => {}
                Err(error) => {
                    self.journal
                        .mark_order_verified(&cloid, false)
                        .map_err(|error| error.to_string())?;
                    self.status(ExecutionStatus::OrderRecoveryPending { cloid });
                    pending.get_or_insert(error);
                }
            }
        }
        let (native, native_pending) = self.recover_native(&open).await?;
        self.check_account_holdings().await?;
        self.journal
            .retire(terminal, native)
            .await
            .map_err(|error| error.to_string())?;
        if self.strategy_execution.lock().await.has_subscribers() {
            self.recover_fills().await?;
        }
        pending.or(native_pending).map_or(Ok(()), Err)
    }

    pub(super) async fn checkpoint(&self) -> Result<(), String> {
        let terminal = self
            .journal
            .terminal_candidates()
            .map_err(|error| error.to_string())?;
        if terminal.is_empty()
            && self
                .journal
                .recovery_native()
                .await
                .map_err(|error| error.to_string())?
                .is_empty()
        {
            return Ok(());
        }
        let open = self.reconciliation_open_orders().await?;
        let terminal: Vec<_> = terminal
            .into_iter()
            .filter_map(|(cloid, oid)| {
                (!open.by_id.contains_key(&VenueOrderId::new(oid))).then_some(cloid)
            })
            .collect();
        let (native, pending) = self.recover_native(&open).await?;
        if !terminal.is_empty() || !native.is_empty() {
            // Holdings must be read after the terminal evidence and the open-order sweep.
            self.check_account_holdings().await?;
            self.journal
                .retire(terminal, native)
                .await
                .map_err(|error| error.to_string())?;
        }
        if let Some(reason) = pending {
            self.request_recovery();
            return Err(reason);
        }
        Ok(())
    }

    async fn reconciliation_open_orders(&self) -> Result<AccountOpenOrders, String> {
        let mut open = AccountOpenOrders::default();
        for order in
            venue_request("Account open orders", self.execution.account_open_orders()).await?
        {
            let id = order.venue_order_id;
            if id.as_str() == "0" {
                return Err("Account open order has no valid venue ID".into());
            }
            if let Some(cloid) = order.client_order_id
                && open
                    .by_cloid
                    .insert(cloid.as_str().to_ascii_lowercase(), id)
                    .is_some()
            {
                return Err(format!("Duplicate CLOID {cloid} in account open orders"));
            }
            if open.by_id.insert(id, order).is_some() {
                return Err(format!(
                    "Duplicate venue order ID {id} in account open orders"
                ));
            }
        }
        Ok(open)
    }

    async fn check_account_holdings(&self) -> Result<(), String> {
        tokio::try_join!(
            venue_request(
                "Account positions",
                self.execution.account_perpetual_positions()
            ),
            venue_request(
                "Account balances",
                self.execution.recovery_balances(self.instruments())
            ),
        )?;
        Ok(())
    }

    async fn recover_order(
        &self,
        order: RecoveryOrder,
        open: &AccountOpenOrders,
    ) -> Result<bool, String> {
        let RecoveryOrder {
            cloid,
            venue_order_id,
            instrument,
            reduce_only,
        } = order;
        let venue_order_id = venue_order_id.or(self
            .journal
            .observed_order_id(&cloid)
            .map_err(|error| error.to_string())?);
        if let Some(report) = open.original(&cloid, venue_order_id.as_deref()) {
            let mut report = report.clone();
            if report.client_order_id.is_none() {
                report.client_order_id =
                    Some(nautilus_model::identifiers::ClientOrderId::new(&cloid));
            }
            self.journal
                .record_order(&report, true)
                .map_err(|error| format!("{cloid}: {error}"))?;
            return Ok(false);
        }

        let mut status = None;
        if cloid.starts_with("0x") {
            status =
                venue_request(&cloid, self.execution.order_status_for_recovery(&cloid)).await?;
        }
        if status.is_none()
            && let Some(oid) = &venue_order_id
        {
            let numeric = oid
                .parse::<u64>()
                .map_err(|_| format!("Order {cloid} has an invalid stored venue ID"))?;
            status = venue_request(oid, self.execution.order_status_for_recovery(oid)).await?;
            if status
                .as_ref()
                .is_some_and(|status| status["order"]["oid"].as_u64() != Some(numeric))
            {
                return Err(format!("Order {cloid} returned a mismatched venue ID"));
            }
        }
        if status.is_none()
            && reduce_only == Some(true)
            && let Some(market) = self.instruments().iter().find(|market| {
                instrument
                    .as_ref()
                    .is_some_and(|id| market.id().to_string() == *id)
            })
            && venue_request(
                "Pending protection legs",
                self.execution
                    .for_instrument(market)
                    .has_pending_protection(&cloid),
            )
            .await?
        {
            self.journal
                .mark_order_verified(&cloid, true)
                .map_err(|error| error.to_string())?;
            return Ok(false);
        }
        let status =
            status.ok_or_else(|| format!("Order {cloid} is still unknown at the venue"))?;
        let coin = status["order"]["coin"]
            .as_str()
            .ok_or_else(|| format!("Order {cloid} has no venue market"))?;
        let instrument = self
            .instruments()
            .iter()
            .find(|market| {
                market.raw_symbol().as_str() == coin
                    && instrument
                        .as_ref()
                        .is_none_or(|id| market.id().to_string() == *id)
            })
            .ok_or_else(|| format!("Order {cloid} returned an unexpected market {coin}"))?;
        let oid = status["order"]["oid"]
            .as_u64()
            .filter(|oid| *oid > 0)
            .ok_or_else(|| format!("Order {cloid} has no valid venue ID"))?;
        let venue = VenueOrderId::new(oid.to_string());
        let is_terminal = terminal_status(&status)?;
        if !is_terminal && !open.by_id.contains_key(&venue) {
            return Err(format!(
                "Order {cloid} is active but missing from account open orders"
            ));
        }
        let advanced = self
            .journal
            .record_recovery(&cloid, instrument.id(), &status)
            .map_err(|error| format!("Order {cloid}: {error}"))?;
        self.strategy_execution
            .lock()
            .await
            .recovered_order(&self.journal, instrument, venue)
            .map_err(|error| error.to_string())?;
        if advanced {
            self.status(ExecutionStatus::OrderRecovered { cloid, status });
        }
        Ok(is_terminal && !open.by_id.contains_key(&venue))
    }

    async fn recover_native(
        &self,
        open: &AccountOpenOrders,
    ) -> Result<(Vec<i64>, Option<String>), String> {
        let attempts = self
            .journal
            .recovery_native()
            .await
            .map_err(|error| error.to_string())?;
        let mut terminal = Vec::new();
        let mut pending = None;
        for attempt in attempts {
            let sequence = attempt.sequence;
            let result = self.native_terminal(attempt, open).await;
            self.journal
                .mark_native_pending(sequence, result.is_err())
                .map_err(|error| error.to_string())?;
            match result {
                Ok(true) => terminal.push(sequence),
                Ok(false) => {}
                Err(error) => {
                    pending
                        .get_or_insert_with(|| format!("Native order native-{sequence}: {error}"));
                }
            }
        }
        Ok((terminal, pending))
    }

    async fn native_terminal(
        &self,
        attempt: RecoveryNative,
        open: &AccountOpenOrders,
    ) -> Result<bool, String> {
        let instrument = self
            .instruments()
            .iter()
            .find(|market| market.id().to_string() == attempt.instrument)
            .ok_or_else(|| format!("market {} is unavailable", attempt.instrument))?;
        let id = attempt
            .venue_order_id
            .and_then(|id| id.parse::<u64>().ok())
            .filter(|id| *id > 0)
            .ok_or("submission has no unique venue identifier")?;
        let execution = self.execution.for_instrument(instrument);
        match compile(intent_expression(&attempt.intent))
            .map_err(|error| error.to_string())?
            .action
        {
            Action::NativeTwap { .. } => {
                venue_request("TWAP history", execution.twap_terminal_for_recovery(id))
                    .await?
                    .ok_or_else(|| format!("TWAP ID {id} is missing or has an unknown status"))
            }
            Action::TrailingStop { .. } => {
                let venue = VenueOrderId::new(id.to_string());
                if let Some(order) = open.by_id.get(&venue)
                    && order.instrument_id == instrument.id()
                {
                    return Ok(false);
                }
                let entry = venue_request(
                    "Trailing order status",
                    execution.order_status(&id.to_string()),
                )
                .await?
                .ok_or_else(|| format!("trailing order ID {id} is unknown"))?;
                if entry["order"]["oid"].as_u64() == Some(id) && terminal_status(&entry)? {
                    Ok(true)
                } else {
                    Err(format!(
                        "trailing order ID {id} is active but missing from account open orders"
                    ))
                }
            }
            _ => Err("original native order type is unavailable".into()),
        }
    }
}

fn terminal_status(entry: &Value) -> Result<bool, String> {
    let status: HyperliquidOrderStatus = serde_json::from_value(entry["status"].clone())
        .map_err(|error| format!("Invalid order status: {error}"))?;
    Ok(!matches!(
        status,
        HyperliquidOrderStatus::ScheduledCancel | HyperliquidOrderStatus::Triggered
    ) && OrderStatus::from(status).is_closed())
}

async fn venue_request<T, E: Display>(
    label: &str,
    future: impl Future<Output = Result<T, E>>,
) -> Result<T, String> {
    timeout(REQUEST_TIMEOUT, future)
        .await
        .map_err(|_| format!("{label}: request timed out"))?
        .map_err(|error| format!("{label}: {error}"))
}
