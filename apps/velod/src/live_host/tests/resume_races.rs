use super::*;
use crate::nuke_manager::{EmergencyFreezeSummary, EmergencyStopParticipant, execute_kill_switch};
use nautilus_model::enums::TradingState;
use std::{path::Path, sync::atomic::AtomicUsize};
use velo_command::protocol::NukeReport;
use velo_engine_core::risk_guard::OpeningGate;
use velo_storage::RiskConfigStore;

#[derive(Clone, Copy, PartialEq)]
enum Stage {
    BeforePersist,
    AfterWrite,
    BeforeSync,
}

pub(in crate::live_host) struct Hook {
    stage: Stage,
    entered: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

thread_local! {
    static HOOK: RefCell<Option<Hook>> = const { RefCell::new(None) };
}

pub(in crate::live_host) fn take_hook() -> Option<Hook> {
    HOOK.take()
}

impl Hook {
    pub(in crate::live_host) fn before_persist(&self) -> bool {
        self.stage == Stage::BeforePersist
    }

    pub(in crate::live_host) fn before_sync(&self) -> bool {
        self.stage == Stage::BeforeSync
    }

    pub(in crate::live_host) fn block(self) {
        self.entered.send(()).unwrap();
        self.release.blocking_recv().unwrap();
    }

    pub(in crate::live_host) async fn wait(self) {
        self.entered.send(()).unwrap();
        self.release.await.unwrap();
    }
}

#[derive(Debug, Default)]
struct Gate {
    open: AtomicBool,
    openings: AtomicUsize,
}

impl OpeningGate for Gate {
    fn close(&self) {
        self.open.store(false, Ordering::Release);
    }

    fn open(&self) {
        self.open.store(true, Ordering::Release);
        self.openings.fetch_add(1, Ordering::Relaxed);
    }
}

async fn race(ctx: &mut LiveNodeContext, path: &Path, stage: Stage, fail: bool) -> NukeReport {
    let store = Arc::new(RiskConfigStore::new(path.join("risk.json")));
    let gate = VeloRiskGuard::with_store(store.clone(), None).unwrap();
    gate.on_equity_update(100.into());
    ctx.execution.risk_gate = gate.clone();
    let participant: Rc<dyn EmergencyStopParticipant> = Rc::new(Freeze {
        ctx: ctx.clone(),
        fail,
    });
    if stage != Stage::AfterWrite {
        ctx.register_emergency_participant(Rc::downgrade(&participant));
    }
    ctx.execute_manual_command(&Command::Halt, None)
        .await
        .unwrap();
    let opening = Arc::new(Gate::default());
    gate.register_opening_gate(opening.clone());
    assert!(store.load().unwrap().paused);
    let (entered, reached) = oneshot::channel();
    let (release, released) = oneshot::channel();
    HOOK.set(Some(Hook {
        stage,
        entered,
        release: released,
    }));
    let (result, report) =
        tokio::join!(ctx.execute_manual_command(&Command::Resume, None), async {
            reached.await.unwrap();
            assert_eq!(store.load().unwrap().paused, stage == Stage::BeforePersist);
            assert!(gate.is_paused());
            assert!(!opening.open.load(Ordering::Acquire));
            let report = execute_kill_switch(ctx, None, false).await.unwrap();
            assert!(!ctx.is_nuke_in_progress());
            release.send(()).unwrap();
            report
        });
    assert_eq!(result.unwrap_err().code, "resume_superseded");
    assert!(gate.status().paused && gate.config().paused && store.load().unwrap().paused);
    assert_eq!(opening.openings.load(Ordering::Relaxed), 0);
    assert_eq!(
        ctx.node.risk_engine.borrow().trading_state(),
        TradingState::Reducing
    );
    assert!(ctx.latest_nuke_report().unwrap().latched);
    report
}

// The caller drives the late ACK, terminal event and subsequent legal resume.
pub(super) async fn nuke_after_write(ctx: &mut LiveNodeContext, path: &Path) -> NukeReport {
    race(ctx, path, Stage::AfterWrite, false).await
}

struct Freeze {
    ctx: LiveNodeContext,
    fail: bool,
}

#[async_trait::async_trait(?Send)]
impl EmergencyStopParticipant for Freeze {
    fn participant_name(&self) -> &'static str {
        "test"
    }

    async fn freeze_and_cancel_pending(&self) -> EmergencyFreezeSummary {
        assert!(self.ctx.is_nuke_in_progress());
        assert_eq!(
            self.ctx
                .execute_manual_command(&Command::Resume, None)
                .await
                .unwrap_err()
                .code,
            "nuke_in_progress"
        );
        assert_opening_blocked(&self.ctx).await;
        let mut result = EmergencyFreezeSummary::default();
        if self.fail {
            result.errors.push("manual review".into());
        }
        result
    }
}

async fn assert_opening_blocked(ctx: &LiveNodeContext) {
    let buy = Command::parse_repl("limit buy 0.01 49000").unwrap();
    assert_eq!(
        ctx.execute_manual_command(&buy, Some("BTC"))
            .await
            .unwrap_err()
            .code,
        "trading_halted"
    );
    let exit = ProposedRiskOrder {
        client_order_id: ClientOrderId::from("O-EXIT-01"),
        instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        strategy_id: Some(StrategyId::from(
            crate::manual_desk::MANUAL_DESK_STRATEGY_ID,
        )),
        side: OrderSide::Sell,
        price: Price::from("50000.0"),
        quantity: Decimal::new(1, 2),
        reduce_only: true,
        notional: None,
        is_resting_limit: true,
    };
    ctx.execution
        .risk_gate
        .admit(std::slice::from_ref(&exit))
        .unwrap();
    ctx.execution.risk_gate.release(&exit.client_order_id);
    assert_eq!(
        ctx.node.risk_engine.borrow().trading_state(),
        TradingState::Reducing
    );
}

fn run_race(stage: Stage, fail: bool) {
    let _lock = LIVE_NODE_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let rt = Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(LocalSet::new().run_until(async {
        let host = LiveNodeHost::build_paper(
            TraderId::from("TRADER-RESUME"),
            HyperliquidAdapter::venue_id(),
            Money::from("10000 USDC"),
            true,
            None,
            None,
            None,
        )
        .unwrap();
        host.run_hosted(move |mut ctx| async move {
            ctx.wait_until_running(Duration::from_secs(5)).await?;
            let dir = tempfile::tempdir().unwrap();
            let report = race(&mut ctx, dir.path(), stage, fail).await;
            assert_eq!(
                report.state,
                if fail {
                    NukeTaskState::HaltedForManualReview
                } else {
                    NukeTaskState::CompletedLatched
                }
            );
            assert_opening_blocked(&ctx).await;
            ctx.execute_manual_command(&Command::Resume, None)
                .await
                .unwrap();
            assert!(!ctx.latest_nuke_report().unwrap().latched);
            assert!(!ctx.execution.risk_gate.is_paused());
            assert!(
                !RiskConfigStore::new(dir.path().join("risk.json"))
                    .load()
                    .unwrap()
                    .paused
            );
            assert_eq!(
                ctx.node.risk_engine.borrow().trading_state(),
                TradingState::Active
            );
            Ok(())
        })
        .await
        .unwrap();
    }));
}

#[test]
fn nuke_after_admission_before_persist_lock_rejects_stale_resume() {
    run_race(Stage::BeforePersist, false);
}

#[test]
fn nuke_after_blocking_task_before_local_sync_keeps_manual_review_latched() {
    run_race(Stage::BeforeSync, true);
}
