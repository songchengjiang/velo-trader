// SPDX-License-Identifier: LGPL-3.0-or-later
use std::{
    collections::HashMap,
    panic::{self, AssertUnwindSafe},
};

use nautilus_indicators::indicator::Indicator;
use nautilus_model::{
    data::{Bar, BarType, OrderBookDeltas, QuoteTick, TradeTick},
    enums::{BookAction, BookType, RecordFlag},
    identifiers::InstrumentId,
    orderbook::OrderBook,
};
use serde::Deserialize;
use serde_json::{Value, json};
use velo_strategy_step::InputGap;

mod catalog;

// Native indicators can allocate outside V8's heap. Bound both slots and windows.
const MAX_INDICATORS: usize = 64;
const MAX_WINDOW: usize = 16_384;

#[derive(Clone, Copy)]
pub(crate) enum Input<'a> {
    Quote(&'a QuoteTick),
    Trade(&'a TradeTick),
    BookDeltas(&'a OrderBookDeltas),
    Bar(&'a Bar),
}

#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum InputKind {
    Quote,
    Trade,
    BookDeltas,
    Bar,
}

fn snapshot(d: &OrderBookDeltas) -> bool {
    RecordFlag::F_SNAPSHOT.matches(d.flags)
        || d.deltas
            .first()
            .is_some_and(|e| e.action == BookAction::Clear)
}
#[derive(Default)]
pub(crate) struct IndicatorRegistry {
    slots: Vec<Slot>,
    books: HashMap<InstrumentId, OrderBook>,
    last_bar: HashMap<BarType, u64>,
    last_book: HashMap<InstrumentId, u64>,
}

struct Slot {
    indicator: Box<dyn RegisteredIndicator>,
    instrument: InstrumentId,
    input: InputKind,
    bar_type: Option<BarType>,
}

trait RegisteredIndicator {
    fn native(&mut self) -> &mut dyn Indicator;
    fn snapshot(&self) -> Result<Option<Value>, String>;
}

struct Native<T> {
    indicator: T,
    output: fn(&T) -> Value,
}

impl<T: Indicator> RegisteredIndicator for Native<T> {
    fn native(&mut self) -> &mut dyn Indicator {
        &mut self.indicator
    }

    fn snapshot(&self) -> Result<Option<Value>, String> {
        if !self.indicator.initialized() {
            return Ok(None);
        }
        let mut output = (self.output)(&self.indicator);
        let fields = output
            .as_object_mut()
            .ok_or("Indicator output is not an object")?;
        if fields.values().any(Value::is_null) {
            return Err(format!(
                "{} produced a non-finite value",
                self.indicator.name()
            ));
        }
        fields.insert("initialized".into(), json!(true));
        fields.insert("has_inputs".into(), json!(self.indicator.has_inputs()));
        Ok(Some(output))
    }
}

impl IndicatorRegistry {
    pub fn invalidate(&mut self, id: InstrumentId, source: InputGap) {
        let (kind, bt) = match source {
            InputGap::Quote => (InputKind::Quote, None),
            InputGap::Trade => (InputKind::Trade, None),
            InputGap::BookDeltas => {
                self.books.remove(&id);
                self.last_book.remove(&id);
                (InputKind::BookDeltas, None)
            }
            InputGap::Bar(bt) => {
                self.last_bar.remove(&bt);
                (InputKind::Bar, Some(bt))
            }
        };
        for slot in &mut self.slots {
            if slot.instrument == id && slot.input == kind && slot.bar_type == bt {
                slot.indicator.native().reset()
            }
        }
    }

    pub fn discontinuity(&self, input: Input<'_>) -> Option<(InstrumentId, InputGap)> {
        match input {
            Input::Bar(bar) => {
                let bt = bar.bar_type;
                let last = self.last_bar.get(&bt)?;
                if !bt.spec().is_time_aggregated() {
                    return None;
                }
                let dt = u64::try_from(bt.spec().timedelta().as_nanos()).ok()?;
                (last.checked_add(dt) != Some(bar.ts_event.as_u64()))
                    .then_some((bt.instrument_id(), InputGap::Bar(bt)))
            }
            Input::BookDeltas(d) if !snapshot(d) => {
                // Several levels may share one sequence. Validate every
                // transition before applying any part of the batch.
                let mut previous = self.last_book.get(&d.instrument_id).copied();
                for delta in &d.deltas {
                    let seq = delta.sequence;
                    if previous.is_some_and(|last| seq < last || seq > last.saturating_add(1)) {
                        return Some((d.instrument_id, InputGap::BookDeltas));
                    }
                    previous = Some(seq);
                }
                None
            }
            _ => None,
        }
    }
    pub fn waiting_for_snapshot(&self, input: Input<'_>) -> bool {
        matches!(input,Input::BookDeltas(d) if !snapshot(d) && !self.last_book.contains_key(&d.instrument_id))
    }

    pub(crate) fn validate_declarations(
        declarations: &std::collections::BTreeMap<String, Value>,
    ) -> Result<(), String> {
        if declarations.len() > MAX_INDICATORS {
            return Err(format!(
                "Strategy cannot register more than {MAX_INDICATORS} native indicators"
            ));
        }
        for (alias, declaration) in declarations {
            let mut config = declaration.clone();
            config
                .as_object_mut()
                .ok_or("invalid indicator")?
                .remove("instrument");
            Self::construct(config, InstrumentId::from("PREFLIGHT.SIM"))
                .map_err(|e| format!("Indicator '{alias}': {e}"))?;
        }
        Ok(())
    }

    fn construct(
        config: Value,
        instrument: InstrumentId,
    ) -> Result<(InputKind, Box<dyn RegisteredIndicator>), String> {
        let mut options = catalog::Options::new(config)?;
        let kind: String = options.required("kind")?;
        let input: InputKind = options.required("input")?;
        let timeframe: Option<String> = options.optional("timeframe")?;
        if input != InputKind::Bar && timeframe.is_some() {
            return Err("Only bar indicators accept a timeframe".into());
        }
        // Several upstream checked constructors are crate-private. Their public constructors
        // enforce the same rules, so translate invalid parameters into a strategy error.
        let indicator = panic::catch_unwind(AssertUnwindSafe(|| {
            catalog::build(&kind, input, instrument, &mut options)
        }))
        .map_err(|payload| {
            let detail = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("invalid constructor options");
            format!("Invalid {kind} indicator: {detail}")
        })??;
        options.finish()?;
        Ok((input, indicator))
    }

    pub(crate) fn add(
        &mut self,
        config: Value,
        instrument: InstrumentId,
        bar_type: Option<BarType>,
    ) -> Result<u32, String> {
        if self.slots.len() == MAX_INDICATORS {
            return Err(format!(
                "Strategy cannot register more than {MAX_INDICATORS} native indicators"
            ));
        }
        let (input, indicator) = Self::construct(config, instrument)?;
        if input == InputKind::Bar {
            if !bar_type.is_some_and(|bt| bt.instrument_id() == instrument) {
                return Err("Bar indicator requires a bar type for the strategy instrument".into());
            }
        } else if bar_type.is_some() {
            return Err("Only bar indicators accept a timeframe".into());
        }
        let id = self.slots.len() as u32;
        self.slots.push(Slot {
            indicator,
            instrument,
            input,
            bar_type,
        });
        Ok(id)
    }

    pub(crate) fn is_warmed(&self, id: u32) -> bool {
        self.slots
            .get(id as usize)
            .is_some_and(|s| s.indicator.snapshot().ok().flatten().is_some())
    }

    pub(crate) fn get(&self, id: u32) -> Result<Option<Value>, String> {
        self.slots
            .get(id as usize)
            .ok_or_else(|| format!("Unknown indicator ID {id}"))?
            .indicator
            .snapshot()
    }

    pub(crate) fn update(&mut self, input: Input<'_>) -> Result<(), String> {
        if let Some((id, gap)) = self.discontinuity(input) {
            self.invalidate(id, gap)
        }
        if self.waiting_for_snapshot(input) {
            return Ok(());
        }
        if let Input::Bar(b) = input {
            self.last_bar.insert(b.bar_type, b.ts_event.as_u64());
        }
        if let Input::BookDeltas(d) = input {
            // Presence means the feed has delivered a snapshot, including
            // unsequenced feeds whose sequence is always zero.
            self.last_book.insert(d.instrument_id, d.sequence);
        }
        let (kind, instrument, bar_type) = match input {
            Input::Quote(tick) => (InputKind::Quote, tick.instrument_id, None),
            Input::Trade(tick) => (InputKind::Trade, tick.instrument_id, None),
            Input::BookDeltas(deltas) => (InputKind::BookDeltas, deltas.instrument_id, None),
            Input::Bar(bar) => (
                InputKind::Bar,
                bar.bar_type.instrument_id(),
                Some(bar.bar_type),
            ),
        };
        let mut slots = self
            .slots
            .iter_mut()
            .filter(|slot| {
                slot.input == kind && slot.instrument == instrument && slot.bar_type == bar_type
            })
            .peekable();
        if slots.peek().is_none() {
            return Ok(());
        }
        if let Input::BookDeltas(deltas) = input {
            // Initial incremental messages cannot establish a complete book.
            let is_snapshot = snapshot(deltas);
            if is_snapshot {
                self.books
                    .insert(instrument, OrderBook::new(instrument, BookType::L2_MBP));
            }
            let Some(book) = self.books.get_mut(&instrument) else {
                return Ok(());
            };
            book.apply_deltas(deltas)
                .map_err(|error| error.to_string())?;
            for slot in slots {
                slot.indicator.native().handle_book(book);
            }
            return Ok(());
        }
        for slot in slots {
            let native = slot.indicator.native();
            match input {
                Input::Quote(tick) => native
                    .handle_quote(tick)
                    .map_err(|error| error.to_string())?,
                Input::Trade(tick) => native.handle_trade(tick),
                Input::Bar(bar) => native.handle_bar(bar),
                Input::BookDeltas(_) => unreachable!("Book deltas handled in the preceding branch"),
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
