//! Single-use, event-clock input for the offline Paper fixture only.
use super::*;
use anyhow::{Result, ensure};
use serde::Deserialize;
use velo_command::protocol::{parse_adverse_price_bps, parse_risk_decimal, parse_spread_bps};
use velo_venues_core::{
    Frame, HistoricalDataDecoder, HyperliquidL2ParquetDecoder, Level,
    funding::{FundingPlan, Settlement},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Script {
    from_ms: u64,
    to_ms: u64,
    initial_balance: String,
    max_order_notional: String,
    max_market_exposure: String,
    max_adverse_price_bps: String,
    max_spread_bps: String,
    instruments: HashMap<InstrumentId, u8>,
    frames: Vec<Row>,
    plan: Vec<Payment>,
}

#[derive(Deserialize)]
struct Row {
    ts_ms: u64,
    instrument_id: InstrumentId,
    bid: Decimal,
    ask: Decimal,
    size: Decimal,
}

#[derive(Deserialize)]
struct Payment {
    instrument_id: InstrumentId,
    event_ms: u64,
    hourly_rate: Decimal,
    oracle_price: Decimal,
}

pub struct Config {
    pub balance: Money,
    pub window: FundingWindow,
    pub order: Decimal,
    pub exposure: Decimal,
    pub adverse: u32,
    pub spread: u32,
}

// The fixture, simulation client and supervisor all run on the node's
// current-thread executor. Never install this state in an online process.
struct Fixture {
    instruments: Vec<InstrumentAny>,
    frames: VecDeque<QuoteTick>,
    simulation: Option<PaperSimState>,
}
thread_local! {
    static FIXTURE: RefCell<Option<Fixture>> = const { RefCell::new(None) };
}

pub fn install(path: &std::path::Path) -> Result<Config> {
    let script: Script = serde_json::from_slice(&std::fs::read(path)?)?;
    let positive =
        |s: &str| parse_risk_decimal(s).ok_or_else(|| anyhow::anyhow!("expected positive decimal"));
    let mut decoders = HashMap::new();
    for (id, decimals) in script.instruments {
        ensure!(
            id.venue.as_str() == "HYPERLIQUID",
            "unexpected fixture venue"
        );
        decoders.insert(id, HyperliquidL2ParquetDecoder::perpetual(id, decimals)?);
    }
    let mut frames = VecDeque::new();
    for row in script.frames {
        ensure!(
            (script.from_ms..script.to_ms).contains(&row.ts_ms)
                && frames
                    .back()
                    .is_none_or(|q: &QuoteTick| q.ts_event.as_millis() < row.ts_ms),
            "expected strictly increasing Paper frame times inside the funding window"
        );
        let decoder = decoders
            .get(&row.instrument_id)
            .ok_or_else(|| anyhow::anyhow!("unknown fixture instrument"))?;
        let frame = decoder.decode_frame(&Frame {
            time_ms: row.ts_ms,
            sequence: frames.len() as u64 + 1,
            levels: [row.bid, row.ask].map(|px| {
                vec![Level {
                    px,
                    sz: row.size,
                    n: 1,
                }]
            }),
        })?;
        frames.push_back(frame.quote);
    }
    ensure!(!frames.is_empty(), "empty Paper feed");
    let mut plan = FundingPlan::default();
    for row in script.plan {
        ensure!(
            decoders.contains_key(&row.instrument_id) && row.oracle_price > Decimal::ZERO,
            "invalid settlement"
        );
        plan.insert(
            row.instrument_id,
            Settlement {
                event_ms: row.event_ms,
                hourly_rate: Some(row.hourly_rate),
                oracle_price: Some(row.oracle_price),
                evidence: serde_json::json!({"source":"offline_fixture"}),
            },
        )?;
    }
    let config = Config {
        balance: Money::from_decimal(positive(&script.initial_balance)?, Currency::USDC())?,
        window: FundingWindow {
            from_ms: script.from_ms,
            to_ms: script.to_ms,
            plan,
        },
        order: positive(&script.max_order_notional)?,
        exposure: positive(&script.max_market_exposure)?,
        adverse: parse_adverse_price_bps(&script.max_adverse_price_bps)
            .map_err(anyhow::Error::msg)?,
        spread: parse_spread_bps(&script.max_spread_bps).map_err(anyhow::Error::msg)?,
    };
    let clock = get_atomic_clock_realtime();
    clock.make_static();
    clock.set_time(UnixNanos::from_millis(script.from_ms));
    FIXTURE.with_borrow_mut(|slot| {
        *slot = Some(Fixture {
            instruments: decoders.values().map(|d| d.instrument().clone()).collect(),
            frames,
            simulation: None,
        })
    });
    Ok(config)
}

pub(crate) fn enabled() -> bool {
    FIXTURE.with_borrow(Option::is_some)
}

pub(super) fn bind(sim: &PaperSimState) {
    FIXTURE.with_borrow_mut(|slot| {
        if let Some(f) = slot {
            f.simulation = Some(sim.clone());
        }
    });
}

pub(super) fn instruments() -> Option<Vec<InstrumentAny>> {
    FIXTURE.with_borrow(|slot| slot.as_ref().map(|f| f.instruments.clone()))
}

pub struct Playback {
    simulation: PaperSimState,
    frames: VecDeque<QuoteTick>,
    current: Option<QuoteTick>,
    count: usize,
}

impl Playback {
    pub fn take() -> Option<Self> {
        FIXTURE.with_borrow_mut(|slot| {
            let f = slot.as_mut()?;
            Some(Self {
                simulation: f.simulation.take()?,
                frames: std::mem::take(&mut f.frames),
                current: None,
                count: 0,
            })
        })
    }

    pub fn send_next(&mut self) -> Result<bool> {
        let Some(q) = self.frames.pop_front() else {
            return Ok(false);
        };
        get_atomic_clock_realtime().set_time(q.ts_event);
        self.current = Some(q);
        self.count += 1;
        get_data_event_sender()
            .send(DataEvent::Data(Data::Quote(q)))
            .map_err(|_| anyhow::anyhow!("Paper data engine stopped"))?;
        Ok(true)
    }

    pub fn settled(&self, delivered: Option<UnixNanos>) -> Result<bool> {
        let sim = &self.simulation;
        sim.check()?;
        let Some(quote) = self.current else {
            return Ok(true);
        };
        Ok(delivered == Some(quote.ts_event)
            && sim.last_settlement.get() == Some(quote.ts_event)
            && sim.events.borrow().is_empty()
            && sim.arrivals.borrow().is_empty()
            && !sim.exchange.borrow().has_pending_commands(quote.ts_event)
            && sim
                .cache
                .borrow()
                .orders_inflight_count(None, None, None, None, None)
                == 0)
    }

    pub fn report(&self) -> serde_json::Value {
        let funding = self
            .simulation
            .funding
            .as_ref()
            .map(|(clock, _)| clock.journal().borrow().events.clone());
        serde_json::json!({"event":"paper_sim_feed_complete", "frames":self.count, "funding":funding})
    }
}
