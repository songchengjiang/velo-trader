// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded status updates and local order denials for both strategy drivers.
use nautilus_core::UUID4;
use nautilus_model::{
    events::OrderDenied,
    identifiers::{ClientOrderId, InstrumentId, StrategyId, TraderId},
};
use std::collections::VecDeque;
use tokio::sync::watch;
use velo_command::{protocol::CommandError, strategy::StrategyStatus};
use velo_strategy_step::StrategyExecutionEvent;

pub const MAX_LOGS: usize = 16;
pub const MAX_MESSAGE_CHARS: usize = 256;

#[must_use]
pub fn bounded_message(message: &str) -> String {
    message
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_MESSAGE_CHARS)
        .collect()
}

pub fn push_recent_logs(recent: &mut VecDeque<String>, logs: impl IntoIterator<Item = String>) {
    for message in logs {
        if recent.len() == MAX_LOGS {
            recent.pop_front();
        }
        recent.push_back(bounded_message(&message));
    }
}

pub fn publish_strategy_status(
    status: &watch::Sender<StrategyStatus>,
    recent: &mut VecDeque<String>,
    logs: Vec<String>,
    update: impl FnOnce(&mut StrategyStatus),
) {
    push_recent_logs(recent, logs);
    status.send_modify(|current| {
        current.recent_logs = recent.iter().cloned().collect();
        update(current);
    });
}

#[must_use]
pub fn synthetic_order_denied(
    strategy_id: StrategyId,
    instrument_id: InstrumentId,
    cloid: &str,
    err: &CommandError,
    ts_ns: u64,
) -> StrategyExecutionEvent {
    let cid = ClientOrderId::from(if cloid.is_empty() {
        "VELO-DENIED"
    } else {
        cloid
    });
    StrategyExecutionEvent::OrderDenied(OrderDenied::new(
        TraderId::from("TRADER-VELO"),
        strategy_id,
        instrument_id,
        cid,
        format!("{}: {}", err.code, err.message).into(),
        UUID4::new(),
        ts_ns.into(),
        ts_ns.into(),
    ))
}
