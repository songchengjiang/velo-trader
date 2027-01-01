//! Connects the venue order gate to the engine risk guard.

use std::sync::Arc;

use velo_live_core::risk_supervisor::OpeningGate;
use velo_venues::OrderGate;

/// Adapts a [`velo_venues::OrderGate`] into `velo-engine-core`'s [`OpeningGate`] trait.
#[derive(Clone, Debug)]
pub struct VenueOpeningGate(pub OrderGate);

impl VenueOpeningGate {
    #[must_use]
    pub fn into_arc(gate: OrderGate) -> Arc<dyn OpeningGate> {
        Arc::new(Self(gate))
    }
}

impl OpeningGate for VenueOpeningGate {
    fn set_strategy_paused(&self, strategy: &str, paused: bool) {
        self.0.set_strategy_paused(strategy, paused);
    }

    fn account_snapshot_current(&self) -> bool {
        self.0.account_snapshot_current()
    }

    fn close(&self) {
        self.0.close();
    }

    fn open(&self) {
        let generation = self.0.subscribe().borrow().generation;
        self.0.open(generation);
    }
}
