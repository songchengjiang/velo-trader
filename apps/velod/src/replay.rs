use std::{
    error::Error,
    io,
    panic::AssertUnwindSafe,
    sync::{Arc, Mutex},
    time::Duration,
};

use engine_dylib::hyperliquid::{
    WsBboData, WsBookData, WsLevelData, parse_ws_order_book_deltas_with_sequence,
    parse_ws_quote_tick,
};
use futures_util::FutureExt;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{OrderBookDeltas, QuoteTick},
    enums::OrderSide,
    identifiers::{InstrumentId, Symbol},
    instruments::{CryptoPerpetual, Instrument, InstrumentAny},
    types::{Currency, Money, Price, Quantity},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::json;
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep_until, timeout},
};
use velo_command::{
    dsl::{ReplayCommand, ReplayInput},
    protocol::{CommandError, ReplayState, ReplayStatus},
    strategy::StrategyMarketCallbacks,
};
use velo_replay::{Frame, Level, ReplayReader};

use crate::{
    journal::RiskLimits,
    market_data::{
        MarketFeed, MarketPublisher, MarketQuotes, ReplayClock, StrategyMarketEvent, replay_channel,
    },
    reporting::{Report, Reports},
    strategy::{MarketSource, market_transport::MarketTransport},
};

const CALLBACK_BUDGET: Duration = Duration::from_secs(5);

pub(crate) mod callbacks;
pub(crate) mod execution;
use callbacks::ReplayCallbacks;
use execution::SimVenue;

type ReplayError = Box<dyn Error + Send + Sync>;

pub(crate) struct ReplayJobs {
    enabled: bool,
    risk_limits: RiskLimits,
    instrument: Arc<InstrumentAny>,
    state: Mutex<JobsState>,
    reports: Reports,
}

#[derive(Default)]
struct JobsState {
    input: Option<ReplayInput>,
    initial_balance: Option<Money>,
    current: Option<Job>,
    last_id: u64,
    closing: bool,
}

impl JobsState {
    fn status(&self) -> ReplayStatus {
        let mut status = self.current.as_ref().map_or_else(
            || ReplayStatus {
                state: if self.input.is_some() {
                    ReplayState::Ready
                } else {
                    ReplayState::Idle
                },
                ..ReplayStatus::default()
            },
            |job| job.status.borrow().clone(),
        );
        status.configured_initial_balance = self.initial_balance;
        status
    }

    fn require_inactive(&self) -> Result<(), CommandError> {
        if self.closing {
            return Err(CommandError::new(
                "replay_shutting_down",
                "The replay service is shutting down",
            ));
        }
        if self
            .current
            .as_ref()
            .is_some_and(|job| job.status.borrow().state.is_active())
        {
            return Err(CommandError::new(
                "replay_busy",
                "A replay job is already active",
            ));
        }
        Ok(())
    }
}

struct Job {
    status: watch::Receiver<ReplayStatus>,
    binding: ReplayBinding,
    controls: mpsc::Sender<ControlRequest>,
    worker: JoinHandle<()>,
}

#[derive(Clone)]
pub(crate) struct ReplayBinding {
    pub(crate) instrument: Arc<InstrumentAny>,
    pub(crate) quotes: MarketQuotes,
    pub(crate) execution: Arc<SimVenue>,
    pub(crate) callbacks: Arc<ReplayCallbacks>,
}

#[derive(Clone, Copy)]
enum Control {
    Pause,
    Resume,
    Stop,
}

type ControlReply = oneshot::Sender<Result<ReplayStatus, CommandError>>;

struct ControlRequest {
    action: Control,
    reply: ControlReply,
}

impl Drop for Job {
    fn drop(&mut self) {
        self.worker.abort();
        self.binding.execution.finish();
        self.binding.callbacks.close();
    }
}

impl ReplayJobs {
    pub(crate) fn new(
        enabled: bool,
        reports: Reports,
        risk_limits: RiskLimits,
    ) -> Result<Self, ReplayError> {
        Ok(Self {
            enabled,
            risk_limits,
            instrument: Arc::new(instrument()?),
            state: Mutex::default(),
            reports,
        })
    }

    pub(crate) fn status(&self) -> ReplayStatus {
        self.state.lock().expect("replay jobs poisoned").status()
    }

    pub(crate) fn binding(&self) -> Option<ReplayBinding> {
        self.state
            .lock()
            .expect("replay jobs poisoned")
            .current
            .as_ref()
            .map(|job| job.binding.clone())
    }

    pub(crate) fn strategy_binding(&self) -> Option<ReplayBinding> {
        self.state
            .lock()
            .expect("replay jobs poisoned")
            .current
            .as_ref()
            .filter(|job| job.status.borrow().state.is_active())
            .map(|job| job.binding.clone())
    }

    pub(crate) fn instrument(&self) -> &InstrumentAny {
        &self.instrument
    }

    pub(crate) async fn handle(
        &self,
        command: &ReplayCommand,
    ) -> Result<ReplayStatus, CommandError> {
        if matches!(command, ReplayCommand::Status { .. }) {
            return Ok(self.status());
        }
        if !self.enabled {
            return Err(CommandError::new(
                "replay_execution_required",
                "Start velod --environment replay --execute to configure and run jobs",
            ));
        }
        match command {
            ReplayCommand::Status { .. } => Ok(self.status()),
            ReplayCommand::Input { spec } => self.configure(spec.clone()).await,
            ReplayCommand::Account { balance_usdc } => self.configure_account(*balance_usdc),
            ReplayCommand::Start => self.start(),
            ReplayCommand::Pause => self.control(Control::Pause).await,
            ReplayCommand::Resume => self.control(Control::Resume).await,
            ReplayCommand::Stop => self.control(Control::Stop).await,
        }
    }

    async fn configure(&self, spec: ReplayInput) -> Result<ReplayStatus, CommandError> {
        self.state
            .lock()
            .expect("replay jobs poisoned")
            .require_inactive()?;
        let speed = replay_speed(spec.speed).map_err(invalid_replay_input)?;
        let span = spec
            .to
            .checked_sub(spec.from)
            .ok_or_else(|| invalid_replay_input("replay from must be at or before to"))?;
        let window = delay(span, speed).map_err(invalid_replay_input)?;
        Instant::now()
            .checked_add(window)
            .ok_or_else(|| invalid_replay_input("replay duration exceeds the wall clock range"))?;
        let ReplayInput { path, from, to, .. } = spec.clone();
        tokio::task::spawn_blocking(move || {
            ReplayReader::open(&path, from, to)
                .map(|_| ())
                .map_err(|error| invalid_replay_input(format!("{}: {error}", path.display())))
        })
        .await
        .map_err(invalid_replay_input)??;
        let mut state = self.state.lock().expect("replay jobs poisoned");
        state.require_inactive()?;
        state.input = Some(spec);
        state.current = None;
        Ok(state.status())
    }

    fn configure_account(&self, usdc: Decimal) -> Result<ReplayStatus, CommandError> {
        let mut state = self.state.lock().expect("replay jobs poisoned");
        state.require_inactive()?;
        state.initial_balance = Some(
            Money::from_decimal_exact(usdc, Currency::USDC())
                .ok()
                .filter(|balance| !balance.is_negative())
                .ok_or_else(|| {
                    CommandError::new(
                        "invalid_replay_account",
                        "Balance must be a nonnegative amount representable in USDC",
                    )
                })?,
        );
        Ok(state.status())
    }

    fn start(&self) -> Result<ReplayStatus, CommandError> {
        let mut state = self.state.lock().expect("replay jobs poisoned");
        state.require_inactive()?;
        let spec = state.input.clone().ok_or_else(|| {
            CommandError::new(
                "replay_not_configured",
                "Configure a Parquet input with replay input first",
            )
        })?;
        let clock = ReplayClock::new(source_timestamp(spec.from).map_err(invalid_replay_input)?);
        state.last_id += 1;
        let job_id = state.last_id;
        let initial = state
            .initial_balance
            .unwrap_or_else(|| Money::zero(Currency::USDC()));
        let accepted = ReplayStatus {
            job_id: Some(job_id),
            state: ReplayState::Running,
            configured_initial_balance: state.initial_balance,
            job_initial_balance: Some(initial),
            ..ReplayStatus::default()
        };
        let (progress, status) = watch::channel(accepted.clone());
        let (controls, requests) = mpsc::channel(32);
        let (publisher, feed) = replay_channel(clock.clone());
        let quotes = MarketQuotes::with_strategy_source(
            Some(feed.latest.clone()),
            Some(&feed.strategy_events),
        );
        let binding = ReplayBinding {
            instrument: Arc::clone(&self.instrument),
            quotes,
            execution: Arc::new(SimVenue::new(
                job_id,
                Arc::clone(&self.instrument),
                initial,
                self.risk_limits,
                self.reports.clone(),
            )),
            callbacks: Arc::new(ReplayCallbacks::default()),
        };
        let run_binding = binding.clone();
        let reports = self.reports.clone();
        let worker = tokio::spawn(async move {
            let run = run_job(
                job_id,
                spec,
                clock,
                publisher,
                feed,
                &run_binding,
                requests,
                &progress,
                &reports,
            );
            let (terminal, error, stopped) = match AssertUnwindSafe(run).catch_unwind().await {
                Ok(Ok(Some(reply))) => (ReplayState::Stopped, None, Some(reply)),
                Ok(Ok(None)) => (ReplayState::Completed, None, None),
                Ok(Err(error)) => (
                    ReplayState::Failed,
                    Some(error.to_string().chars().take(4096).collect()),
                    None,
                ),
                Err(_) => (
                    ReplayState::Failed,
                    Some("Replay worker stopped unexpectedly".to_owned()),
                    None,
                ),
            };
            run_binding.execution.finish();
            let _ = timeout(CALLBACK_BUDGET, run_binding.callbacks.deliver(None)).await;
            run_binding.callbacks.close();
            progress.send_modify(|status| {
                status.state = terminal;
                status.error = error;
            });
            let final_status = progress.borrow().clone();
            let summary = run_binding.execution.summary();
            reports.send(Report::Replay(json!({
                "event": "replay_finished",
                "status": final_status,
                "summary": summary.as_ref().ok(),
                "summary_error": summary.err().map(|error| error.message),
            })));
            if let Some(reply) = stopped {
                let _ = reply.send(Ok(final_status));
            }
        });
        state.current = Some(Job {
            status,
            binding,
            controls,
            worker,
        });
        Ok(accepted)
    }

    async fn control(&self, action: Control) -> Result<ReplayStatus, CommandError> {
        let not_active = || {
            CommandError::new(
                "replay_not_active",
                "There is no active replay job to control",
            )
        };
        let controls = self
            .state
            .lock()
            .expect("replay jobs poisoned")
            .current
            .as_ref()
            .filter(|job| job.status.borrow().state.is_active())
            .map(|job| job.controls.clone())
            .ok_or_else(not_active)?;
        let (reply, result) = oneshot::channel();
        controls
            .send(ControlRequest { action, reply })
            .await
            .map_err(|_| not_active())?;
        result.await.map_err(|_| not_active())?
    }

    pub(crate) fn shutdown(&self) {
        let mut state = self.state.lock().expect("replay jobs poisoned");
        state.closing = true;
        state.current.take();
    }
}

fn invalid_replay_input(error: impl std::fmt::Display) -> CommandError {
    CommandError::new("invalid_replay_input", error.to_string())
}

fn replay_speed(speed: Decimal) -> Result<f64, ReplayError> {
    speed
        .to_f64()
        .filter(|speed| *speed > 0.0)
        .ok_or_else(|| io::Error::other("invalid replay speed").into())
}

fn instrument() -> Result<InstrumentAny, ReplayError> {
    // Use the recorded BTC precision, including historical five-decimal sizes.
    Ok(InstrumentAny::CryptoPerpetual(
        CryptoPerpetual::builder()
            .instrument_id(InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"))
            .raw_symbol(Symbol::from("BTC"))
            .base_currency(Currency::BTC())
            .quote_currency(Currency::USDC())
            .settlement_currency(Currency::USDC())
            .is_inverse(false)
            .price_precision(1)
            .size_precision(5)
            .price_increment(Price::from("0.1"))
            .size_increment(Quantity::from("0.00001"))
            .margin_init(Decimal::ONE)
            .ts_event(0.into())
            .ts_init(0.into())
            .build()?,
    ))
}

fn convert_level(level: &Level, instrument: &InstrumentAny) -> io::Result<WsLevelData> {
    if level.px.normalize().scale() > u32::from(instrument.price_precision())
        || level.sz.normalize().scale() > u32::from(instrument.size_precision())
        || level.px <= Decimal::ZERO
        || level.sz <= Decimal::ZERO
    {
        return Err(io::Error::other(
            "invalid price or size at the BTC replay precision",
        ));
    }
    let n = u32::try_from(level.n).map_err(|_| io::Error::other("negative order count"))?;
    Ok(WsLevelData {
        px: level.px,
        sz: level.sz,
        n,
    })
}

fn source_timestamp(time_ms: u64) -> io::Result<UnixNanos> {
    i64::try_from(time_ms)
        .ok()
        .and_then(UnixNanos::from_millis_checked)
        .ok_or_else(|| io::Error::other("time exceeds the native nanosecond range"))
}

fn market_data(
    frame: &Frame,
    instrument: &InstrumentAny,
) -> Result<(OrderBookDeltas, QuoteTick), ReplayError> {
    let convert_side = |side: &[Level]| {
        side.iter()
            .map(|level| convert_level(level, instrument))
            .collect::<io::Result<Vec<_>>>()
    };
    let bids = convert_side(&frame.levels[0])?;
    let asks = convert_side(&frame.levels[1])?;
    if bids.windows(2).any(|pair| pair[0].px <= pair[1].px)
        || asks.windows(2).any(|pair| pair[0].px >= pair[1].px)
    {
        return Err(io::Error::other("expected bids and asks in best-price-first order").into());
    }
    let coin = instrument.raw_symbol().inner();
    let time = frame.time_ms;
    let ts = source_timestamp(time)?;
    let bbo = WsBboData {
        coin,
        time,
        bbo: [bids.first().cloned(), asks.first().cloned()],
    };
    let quote = parse_ws_quote_tick(&bbo, instrument, ts)?;
    if quote.ask_price < quote.bid_price {
        return Err(io::Error::other("crossed BTC replay book").into());
    }
    let book = WsBookData {
        coin,
        time,
        levels: [bids, asks],
    };
    let deltas = parse_ws_order_book_deltas_with_sequence(&book, instrument, ts, frame.sequence)?;
    Ok((deltas, quote))
}

fn delay(milliseconds: u64, speed: f64) -> Result<Duration, ReplayError> {
    Duration::try_from_secs_f64(milliseconds as f64 / 1_000.0 / speed)
        .map_err(|_| io::Error::other("replay duration exceeds the wall clock range").into())
}

enum NextFrame {
    Frame(Frame),
    End,
    Stop(ControlReply),
}

struct Playback {
    start: Instant,
    paused_at: Option<Instant>,
    paused_for: Duration,
    requests: mpsc::Receiver<ControlRequest>,
}

impl Playback {
    async fn next(
        &mut self,
        frames: &mut mpsc::Receiver<Frame>,
        from: u64,
        speed: f64,
        progress: &watch::Sender<ReplayStatus>,
    ) -> Result<NextFrame, ReplayError> {
        let mut pending_frame: Option<Frame> = None;
        loop {
            let deadline = match pending_frame.as_ref() {
                Some(frame) => {
                    let offset = delay(frame.time_ms - from, speed)?;
                    self.start
                        .checked_add(self.paused_for)
                        .and_then(|start| start.checked_add(offset))
                        .ok_or_else(|| {
                            io::Error::other("replay duration exceeds the wall clock range")
                        })?
                }
                None => self.start,
            };
            let playing = self.paused_at.is_none();
            tokio::select! {
                biased;
                request = self.requests.recv() => {
                    let ControlRequest { action, reply } = request.ok_or_else(|| io::Error::other("replay control channel closed"))?;
                    let result = match (action, self.paused_at) {
                        (Control::Pause, None) => {
                            self.paused_at = Some(Instant::now());
                            progress.send_modify(|status| status.state = ReplayState::Paused);
                            Ok(progress.borrow().clone())
                        }
                        (Control::Resume, Some(paused_at)) => {
                            self.paused_for += paused_at.elapsed();
                            self.paused_at = None;
                            progress.send_modify(|status| status.state = ReplayState::Running);
                            Ok(progress.borrow().clone())
                        }
                        (Control::Stop, _) => return Ok(NextFrame::Stop(reply)),
                        (Control::Pause, _) => Err(CommandError::new("replay_already_paused", "Replay is already paused")),
                        (Control::Resume, _) => Err(CommandError::new("replay_not_paused", "Pause the replay before resuming it")),
                    };
                    let _ = reply.send(result);
                }
                frame = frames.recv(), if playing && pending_frame.is_none() => {
                    let Some(frame) = frame else { return Ok(NextFrame::End); };
                    pending_frame = Some(frame);
                }
                () = async { if Instant::now() < deadline { sleep_until(deadline).await; } }, if playing && pending_frame.is_some() => {
                    return Ok(NextFrame::Frame(pending_frame.take().expect("frame loaded")));
                }
            }
        }
    }
}

async fn run_job(
    job_id: u64,
    spec: ReplayInput,
    mut clock: ReplayClock,
    publisher: MarketPublisher,
    feed: MarketFeed,
    binding: &ReplayBinding,
    requests: mpsc::Receiver<ControlRequest>,
    progress: &watch::Sender<ReplayStatus>,
    reports: &Reports,
) -> Result<Option<ControlReply>, ReplayError> {
    let ReplayInput {
        path,
        from,
        to,
        speed,
    } = spec;
    let speed = replay_speed(speed)?;
    let whole_window = delay(to - from, speed)?;
    let instrument = &binding.instrument;
    let current_quote = || binding.quotes.fresh_default(instrument.id());
    let mut consumer = timeout(
        CALLBACK_BUDGET,
        MarketTransport::create(
            instrument.id(),
            MarketSource::Replay {
                events: Arc::clone(&feed.strategy_events),
                instrument: Arc::clone(instrument),
            },
            None,
            &mut Default::default(),
        )?
        .activate(
            StrategyMarketCallbacks {
                quote: true,
                book_deltas: true,
                ..Default::default()
            },
            vec![],
        ),
    )
    .await??;

    let (send, mut frames) = mpsc::channel(1);
    let reader = tokio::task::spawn_blocking(move || -> Result<(), ReplayError> {
        let mut reader = ReplayReader::open(&path, from, to)
            .map_err(|error| io::Error::other(format!("{}: {error}", path.display())))?;
        while let Some(frame) = reader.next_frame()? {
            if send.blocking_send(frame).is_err() {
                break;
            }
        }
        Ok(())
    });
    reports.send(Report::Replay(json!({
        "event": "replay_started", "job_id": job_id, "instrument_id": instrument.id(),
        "from_ms": from, "to_ms": to, "speed": speed,
        "initial_balance": progress.borrow().job_initial_balance,
        "orders_authorized": feed.strategy_events.order_gate.state().ready,
    })));

    let start = Instant::now();
    start
        .checked_add(whole_window)
        .ok_or_else(|| io::Error::other("replay duration exceeds the wall clock range"))?;
    let mut playback = Playback {
        start,
        paused_at: None,
        paused_for: Duration::ZERO,
        requests,
    };
    let mut consumed = 0u64;
    let stopped = loop {
        let frame = match playback.next(&mut frames, from, speed, progress).await? {
            NextFrame::Frame(frame) => frame,
            NextFrame::End => break None,
            NextFrame::Stop(reply) => break Some(reply),
        };
        let (book, quote) = market_data(&frame, instrument)
            .map_err(|error| io::Error::other(format!("replay row {}: {error}", frame.sequence)))?;
        clock.advance_to(quote.ts_event)?;
        let quote_fresh_before_publish = current_quote().is_some();
        let book = Arc::new(book);
        binding.execution.frame(&book, quote)?;

        // Allow one complete frame in flight. The live queues keep their existing policy.
        publisher.publish_book(Arc::clone(&book));
        if !publisher.publish_quote(instrument, quote, None, None) {
            return Err(io::Error::other("replay quote was rejected by the market cache").into());
        }
        let (observed_book, observed_quote) = timeout(CALLBACK_BUDGET, async {
            let observed_book = consumer.next().await?;
            let observed_quote = consumer.next().await?;
            match (observed_book, observed_quote) {
                (
                    StrategyMarketEvent::BookDeltas(observed_book),
                    StrategyMarketEvent::Quote(observed_quote),
                ) if observed_book.as_ref() == book.as_ref()
                    && observed_book.deltas == book.deltas
                    && observed_quote == quote =>
                {
                    Ok((observed_book, observed_quote))
                }
                _ => Err(io::Error::other(format!(
                    "unexpected market callbacks for replay row {}",
                    frame.sequence
                ))),
            }
        })
        .await??;
        timeout(CALLBACK_BUDGET, async {
            binding
                .callbacks
                .deliver(Some(StrategyMarketEvent::BookDeltas(Arc::clone(
                    &observed_book,
                ))))
                .await;
            binding
                .callbacks
                .deliver(Some(StrategyMarketEvent::Quote(observed_quote)))
                .await;
        })
        .await
        .map_err(|_| io::Error::other("Replay strategy did not finish the frame callback"))?;

        consumed += 1;
        let time_ms = observed_book.ts_event.as_millis();
        progress.send_modify(|status| {
            status.frames = consumed;
            status.time_ms = Some(time_ms);
        });
        let bids = observed_book
            .deltas
            .iter()
            .filter(|delta| delta.order.side == Some(OrderSide::Buy));
        let asks = observed_book
            .deltas
            .iter()
            .filter(|delta| delta.order.side == Some(OrderSide::Sell));
        reports.send(Report::Replay(json!({
            "event": "replay_frame", "job_id": job_id, "frame": consumed, "source_sequence": observed_book.sequence,
            "time_ms": time_ms, "bid_levels": bids.clone().count(), "ask_levels": asks.count(),
            "bid5": bids.clone().nth(4).map(|delta| delta.order.price.to_string()),
            "quote_fresh_before_publish": quote_fresh_before_publish,
            "quote_fresh_after_publish": current_quote() == Some(quote),
            "quote": observed_quote,
        })));
    };

    drop(consumer);
    drop(frames);
    let outcome = reader.await;
    if stopped.is_none() {
        outcome??;
    }
    Ok(stopped)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn daemon_replay_jobs_validate_input_and_can_restart_a_failed_job() {
        let reporter = crate::reporting::Reporter::start().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let spec = ReplayInput {
            path: directory.path().join("missing input.parquet"),
            from: 0,
            to: 1,
            speed: Decimal::ONE,
        };
        let disabled = ReplayJobs::new(false, reporter.sender(), RiskLimits::default()).unwrap();
        assert_eq!(disabled.status().state, ReplayState::Idle);
        assert_eq!(
            disabled
                .handle(&ReplayCommand::Start)
                .await
                .unwrap_err()
                .code,
            "replay_execution_required"
        );
        let jobs = ReplayJobs::new(true, reporter.sender(), RiskLimits::default()).unwrap();
        assert_eq!(jobs.status().state, ReplayState::Idle);
        assert_eq!(jobs.start().unwrap_err().code, "replay_not_configured");
        assert_eq!(
            jobs.configure(spec.clone()).await.unwrap_err().code,
            "invalid_replay_input"
        );
        assert_eq!(jobs.status().state, ReplayState::Idle);
        // A validated file can disappear between configuration and starting the job.
        jobs.state.lock().unwrap().input = Some(spec.clone());
        jobs.configure_account(Decimal::new(100_025, 2)).unwrap();
        assert_eq!(jobs.status().state, ReplayState::Ready);
        assert_eq!(jobs.start().unwrap().job_id, Some(1));
        assert_eq!(jobs.start().unwrap_err().code, "replay_busy");
        timeout(CALLBACK_BUDGET, async {
            while jobs.status().state == ReplayState::Running {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        let failed = jobs.status();
        assert_eq!(failed.state, ReplayState::Failed);
        assert!(failed.error.unwrap().contains("missing input.parquet"));
        let next = jobs.start().unwrap();
        assert_eq!(next.job_id, Some(2));
        assert_eq!(next.frames, 0);
        assert_eq!(next.time_ms, None);
        assert_eq!(next.error, None);
        assert_eq!(
            next.job_initial_balance.unwrap().as_decimal(),
            Decimal::new(100_025, 2)
        );
        jobs.shutdown();
        assert_eq!(jobs.start().unwrap_err().code, "replay_shutting_down");
    }

    #[tokio::test]
    async fn historical_snapshot_matches_live_parser_transport_and_order_sizing() {
        use crate::{
            execution::{explicit_order_quantity, prepare_order_with},
            market_data::channel,
        };
        use engine_dylib::hyperliquid::{DEFAULT_MARKET_SLIPPAGE_BPS, market_order_price};
        use velo_command::dsl::compile;

        let instrument = Arc::new(instrument().unwrap());
        let frame = Frame {
            sequence: 11,
            time_ms: 1_704_083_259_443,
            levels: [
                vec![Level {
                    px: Decimal::from(42_300),
                    sz: Decimal::new(2, 3),
                    n: 1,
                }],
                vec![Level {
                    px: Decimal::from(42_310),
                    sz: Decimal::new(3, 3),
                    n: 2,
                }],
            ],
        };
        let (replay_book, replay_quote) = market_data(&frame, &instrument).unwrap();
        let bid = json!({"px": "42300.0", "sz": "0.00200", "n": 1});
        let ask = json!({"px": "42310.0", "sz": "0.00300", "n": 2});
        let bbo: WsBboData = serde_json::from_value(json!({
            "coin": "BTC", "time": frame.time_ms, "bbo": [bid, ask],
        }))
        .unwrap();
        let book: WsBookData = serde_json::from_value(json!({
            "coin": "BTC", "time": frame.time_ms, "levels": [[bid], [ask]],
        }))
        .unwrap();
        let live_book = parse_ws_order_book_deltas_with_sequence(
            &book,
            &instrument,
            replay_quote.ts_init,
            frame.sequence,
        )
        .unwrap();
        let live_quote = parse_ws_quote_tick(&bbo, &instrument, replay_quote.ts_init).unwrap();
        let (live_publisher, live_feed) = channel();
        let (replay_publisher, replay_feed) =
            replay_channel(ReplayClock::new(replay_quote.ts_event));
        let mut sequences = Vec::new();
        for (publisher, source, (book, quote)) in [
            (
                live_publisher,
                MarketSource::Live {
                    events: Arc::clone(&live_feed.strategy_events),
                    instrument: Arc::clone(&instrument),
                },
                (live_book, live_quote),
            ),
            (
                replay_publisher,
                MarketSource::Replay {
                    events: Arc::clone(&replay_feed.strategy_events),
                    instrument: Arc::clone(&instrument),
                },
                (replay_book, replay_quote),
            ),
        ] {
            let mut transport =
                MarketTransport::create(instrument.id(), source, None, &mut Default::default())
                    .unwrap()
                    .activate(
                        StrategyMarketCallbacks {
                            quote: true,
                            book_deltas: true,
                            ..Default::default()
                        },
                        vec![],
                    )
                    .await
                    .unwrap();
            publisher.publish_book(Arc::new(book));
            assert!(publisher.publish_quote(&instrument, quote, None, Some(0)));
            let StrategyMarketEvent::BookDeltas(book) = transport.next().await.unwrap() else {
                panic!("Expected native book");
            };
            let StrategyMarketEvent::Quote(quote) = transport.next().await.unwrap() else {
                panic!("Expected native quote");
            };
            let command = compile("buy 500$").unwrap();
            let order = prepare_order_with(
                &command,
                instrument.as_ref(),
                |side, slippage| {
                    market_order_price(
                        instrument.as_ref(),
                        &quote,
                        side,
                        slippage,
                        DEFAULT_MARKET_SLIPPAGE_BPS,
                    )
                    .map_err(crate::command::invalid)
                },
                |order, amount| explicit_order_quantity(instrument.as_ref(), order, amount),
            )
            .unwrap();
            sequences.push((book.deltas.clone(), quote, order.quantity, order.price));
        }
        assert_eq!(sequences[0], sequences[1]);
        assert_eq!(sequences[0].2, Quantity::from("0.01175"));
    }

    #[tokio::test(start_paused = true)]
    async fn pausing_a_pending_frame_offsets_its_deadline_without_consuming_it() {
        let start = Instant::now();
        let (controls, requests) = mpsc::channel(1);
        let (send, mut frames) = mpsc::channel(1);
        let (progress, status) = watch::channel(ReplayStatus {
            state: ReplayState::Running,
            ..ReplayStatus::default()
        });
        send.send(Frame {
            sequence: 2,
            time_ms: 10_000,
            levels: [vec![], vec![]],
        })
        .await
        .unwrap();
        let worker = tokio::spawn(async move {
            let mut playback = Playback {
                start,
                paused_at: None,
                paused_for: Duration::ZERO,
                requests,
            };
            playback.next(&mut frames, 0, 1.0, &progress).await.unwrap()
        });
        let (reply, result) = oneshot::channel();
        controls
            .send(ControlRequest {
                action: Control::Pause,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(result.await.unwrap().unwrap().state, ReplayState::Paused);
        tokio::time::advance(Duration::from_secs(90)).await;
        assert!(!worker.is_finished());
        assert_eq!(status.borrow().frames, 0);
        assert_eq!(status.borrow().time_ms, None);
        let (reply, result) = oneshot::channel();
        controls
            .send(ControlRequest {
                action: Control::Resume,
                reply,
            })
            .await
            .unwrap();
        assert_eq!(result.await.unwrap().unwrap().state, ReplayState::Running);
        assert!(matches!(worker.await.unwrap(), NextFrame::Frame(frame) if frame.sequence == 2));
        assert!(
            (Duration::from_secs(100)..Duration::from_millis(100_002)).contains(&start.elapsed())
        );
    }

    #[tokio::test(start_paused = true)]
    async fn long_source_gap_expires_the_cached_quote_at_both_playback_speeds() {
        let first_ms = 1_704_069_164_193;
        let next_ms = 1_704_069_298_426;
        let instrument = instrument().unwrap();
        let quote = |time_ms: u64, bid: &str| {
            let timestamp = UnixNanos::from_millis(time_ms);
            QuoteTick::new(
                instrument.id(),
                Price::from(bid),
                Price::from("42320.0"),
                Quantity::from("1.00000"),
                Quantity::from("1.00000"),
                timestamp,
                timestamp,
            )
        };

        for speed in [4.0, 100.0] {
            let mut clock = ReplayClock::new(UnixNanos::from_millis(first_ms));
            let (publisher, feed) = replay_channel(clock.clone());
            let quotes =
                MarketQuotes::with_strategy_source(Some(feed.latest), Some(&feed.strategy_events));
            let fresh = || quotes.fresh_default(instrument.id());
            let first = quote(first_ms, "42317.0");
            let next = quote(next_ms, "42318.0");
            assert!(publisher.publish_quote(&instrument, first, None, None));

            sleep_until(Instant::now() + delay(next_ms - first_ms, speed).unwrap()).await;
            assert_eq!(fresh(), Some(first));
            clock.advance_to(next.ts_event).unwrap();
            assert_eq!(fresh(), None, "before the next quote at {speed}x");
            assert!(publisher.publish_quote(&instrument, next, None, None));
            assert_eq!(fresh(), Some(next), "after the next quote at {speed}x");
        }
    }
}
