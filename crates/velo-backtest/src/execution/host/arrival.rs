// SPDX-License-Identifier: LGPL-3.0-or-later
//! A native timer settles delayed exchange commands even when only another
//! instrument has market data. StaticLatencyModel remains the sole delay owner.

use std::{cell::RefCell, collections::HashSet, rc::Rc};

use nautilus_backtest::{config::SimulatedVenueConfig, modules::SimulationModuleHandle};
use nautilus_common::{
    clock::Clock, messages::execution::TradingCommand, timer::TimeEventCallback,
};
use nautilus_core::{DurationNanos, UnixNanos};
use nautilus_execution::models::latency::{LatencyModel, LatencyModelHandle};
use velo_venues_core::{InsertDelay, build_simulated_venue_config};

use super::SimulatedVenueSpec;

pub fn build_backtest_venue_config(
    spec: &SimulatedVenueSpec,
    clock: Rc<RefCell<dyn Clock>>,
    modules: Vec<SimulationModuleHandle>,
) -> anyhow::Result<SimulatedVenueConfig> {
    let mut config = build_simulated_venue_config(spec, InsertDelay::Buffered, modules)?;
    config.latency_model = config.latency_model.map(|model| {
        LatencyModelHandle::new(ArrivalClock {
            model,
            clock,
            pending: Rc::default(),
        })
    });
    Ok(config)
}

struct ArrivalClock {
    model: LatencyModelHandle,
    clock: Rc<RefCell<dyn Clock>>,
    pending: Rc<RefCell<HashSet<UnixNanos>>>,
}

impl std::fmt::Debug for ArrivalClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ArrivalClock").field(&self.model).finish()
    }
}

impl ArrivalClock {
    fn wake(
        &self,
        cmd: &TradingCommand,
        now: UnixNanos,
        delay: DurationNanos,
    ) -> anyhow::Result<DurationNanos> {
        let due = cmd
            .ts_init()
            .checked_add(delay)
            .ok_or_else(|| anyhow::anyhow!("Simulation arrival timestamp overflow"))?;
        if due > now && !self.pending.borrow().contains(&due) {
            // Clock names are interned for the lifetime of the process. Reuse
            // slots after the timer fires instead of interning timestamps.
            let mut clock = self.clock.borrow_mut();
            let mut slot = self.pending.borrow().len();
            let name = loop {
                let name = format!("velo-arrival-{slot}");
                if !clock.timer_exists(&ustr::Ustr::from(&name)) {
                    break name;
                }
                slot += 1;
            };
            let pending = self.pending.clone();
            let callback: Rc<dyn Fn(nautilus_common::timer::TimeEvent)> = Rc::new(move |_| {
                pending.borrow_mut().remove(&due);
            });
            clock.set_time_alert_ns(&name, due, Some(TimeEventCallback::from(callback)), None)?;
            self.pending.borrow_mut().insert(due);
        }
        Ok(delay)
    }
}

impl LatencyModel for ArrivalClock {
    fn get_insert_latency(
        &self,
        cmd: &TradingCommand,
        now: UnixNanos,
    ) -> anyhow::Result<DurationNanos> {
        self.model.get_insert_latency(cmd, now)
    }

    fn get_update_latency(
        &self,
        cmd: &TradingCommand,
        now: UnixNanos,
    ) -> anyhow::Result<DurationNanos> {
        self.wake(cmd, now, self.model.get_update_latency(cmd, now)?)
    }

    fn get_delete_latency(
        &self,
        cmd: &TradingCommand,
        now: UnixNanos,
    ) -> anyhow::Result<DurationNanos> {
        self.wake(cmd, now, self.model.get_delete_latency(cmd, now)?)
    }

    fn get_base_latency(&self) -> DurationNanos {
        self.model.get_base_latency()
    }
}
