use std::{
    collections::HashMap,
    sync::atomic::{AtomicU64, Ordering},
};

use nautilus_model::{
    data::Bar,
    identifiers::{InstrumentId, StrategyId},
    types::{Price, Quantity},
};
use velo_command::strategy::StrategyTrade;
use velod::bridge::MarketMailbox;

use super::{
    SupervisorBackend,
    execution::{dispatch_strategy_trade_fire_and_forget, offline_paper_fixture_default_quote},
    registry::check_run_epoch,
};

#[test]
fn live_market_mailbox_conflates_quotes_and_preserves_bars() {
    let instrument = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let bar = Bar::new(
        nautilus_model::data::BarType::from("BTC-USD-PERP.HYPERLIQUID-1-MINUTE-LAST-EXTERNAL"),
        Price::from("50000.0"),
        Price::from("50001.0"),
        Price::from("49999.0"),
        Price::from("50000.0"),
        Quantity::from("0.001"),
        60_000_000_000u64.into(),
        60_000_000_000u64.into(),
    );
    let quote = offline_paper_fixture_default_quote(instrument);
    let mailbox = MarketMailbox::new(vec![instrument]);
    assert!(!mailbox.push_quote(quote));
    assert!(mailbox.push_quote(quote));
    assert!(!mailbox.push_bar(bar));

    let mut batch = velo_command::strategy_step::StepBatch::default();
    assert!(mailbox.drain_into_batch(&mut batch));
    assert_eq!(batch.quotes, vec![quote]);
    assert_eq!(batch.bars, vec![bar]);
    assert_eq!(mailbox.conflated_quotes.load(Ordering::Relaxed), 1);
}

#[test]
fn stale_run_epoch_trade_intent_is_deterministically_rejected() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let gate = AtomicU64::new(1);
        assert!(check_run_epoch(1, &gate).is_ok());

        gate.store(2, Ordering::Release);
        let err = check_run_epoch(1, &gate).unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
        assert!(err.message.contains("stale run_epoch 1"), "{}", err.message);

        let inst = nautilus_model::instruments::InstrumentAny::CryptoPerpetual(
            crate::command::instrument().unwrap(),
        );
        let trade = StrategyTrade::Market {
            instrument_id: nautilus_model::identifiers::InstrumentId::from(
                "BTC-USD-PERP.HYPERLIQUID",
            ),
            side: nautilus_model::enums::OrderSide::Buy,
            amount: "0.01".into(),
            slippage_bps: None,
            sl: None,
            tp: None,
            reduce_only: false,
            ttl_ms: None,
            client_order_id: Some("S1-1".into()),
        };
        let action = velo_command::strategy_step::StrategyTradeAction {
            cloid: "S1-1".into(),
            trade,
        };
        let (_, err) = dispatch_strategy_trade_fire_and_forget(
            &SupervisorBackend::OfflinePaperFixture,
            StrategyId::from("VELO-STRAT-STALE"),
            std::slice::from_ref(&inst),
            None,
            &action,
            &HashMap::new(),
            1,
            &gate,
        )
        .unwrap_err();
        assert_eq!(err.code, "stale_run_epoch");
    });
}

#[test]
fn ordered_ingress_preserves_quotes_versions_and_fences_before_delivery() {
    use std::sync::Arc;
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let epoch = Arc::new(AtomicU64::new(9));
    let version = Arc::new(AtomicU64::new(42));
    let inbox = MarketMailbox::strict_ordered(vec![id], epoch.clone(), 9, version.clone(), true);
    let quote = offline_paper_fixture_default_quote(id);
    for seq in 42..44 {
        version.store(seq, Ordering::Release);
        assert!(!inbox.push_quote(quote));
        if seq == 42 {
            assert!(!inbox.push_timer(1000));
        }
    }
    for seq in 42..44 {
        let mut batch = velo_command::strategy_step::StepBatch::default();
        assert!(inbox.drain_into_batch(&mut batch));
        assert_eq!(inbox.frame_version(), Some(seq));
        assert_eq!(batch.quotes, vec![quote]);
        if seq == 42 {
            assert!(inbox.drain_into_batch(&mut batch));
            assert_eq!(inbox.frame_version(), Some(42));
            assert_eq!(batch.timer_now_ms, Some(1000));
            assert!(batch.quotes.is_empty());
        }
    }
    for _ in 0..4097 {
        inbox.push_quote(quote);
    }
    assert_eq!(epoch.load(Ordering::Acquire), 10);
    assert!(inbox.depth() <= 4096);
}

#[tokio::test(flavor = "current_thread")]
async fn invalid_source_fails_startup_on_worker_thread() {
    let file = tempfile::Builder::new()
        .suffix(".velo.mjs")
        .tempfile()
        .unwrap();
    std::fs::write(file.path(), "const !invalid").unwrap();
    let res = super::driver::spawn_strategy(file.path(), None, 8).await;
    assert!(res.is_err());
}

#[tokio::test]
async fn expired_mailbox_revokes_even_without_new_input_or_a_worker_reply() {
    use std::{sync::Arc, time::Duration};
    let id = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
    let epoch = Arc::new(AtomicU64::new(13));
    let inbox = MarketMailbox::strict_ordered(
        vec![id],
        epoch.clone(),
        13,
        Arc::new(AtomicU64::new(0)),
        true,
    );
    inbox.push_quote(offline_paper_fixture_default_quote(id));
    tokio::time::timeout(Duration::from_secs(3), inbox.wait_for_overload())
        .await
        .unwrap();
    assert_eq!(epoch.load(Ordering::Acquire), 14);
    assert!(check_run_epoch(13, &epoch).is_err());
}

mod emergency;
mod history;
