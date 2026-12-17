use std::{collections::BTreeMap, fs};
use velo_command::strategy_step::{Session, StepReply, StepRequest};
use velo_ts_runtime::driver::spawn_strategy;

#[tokio::test(flavor = "current_thread")]
async fn wedged_and_heap_exhausted_workers_do_not_block_a_healthy_strategy() {
    use std::time::Duration;
    use tokio::time::timeout;
    let tmp = tempfile::tempdir().unwrap();
    let mut workers = Vec::new();
    for (name, body) in [
        ("healthy", "ctx.log('alive')"),
        (
            "wedged",
            "ctx.trade.market({side:'BUY',amount:'0.01'}); while(true) {}",
        ),
        (
            "heap",
            "const sink=[]; while(true){sink.push(new Array(262144).fill('retained'));}",
        ),
    ] {
        let path = tmp.path().join(format!("{name}.ts"));
        fs::write(
            &path,
            format!("export default {{ on_start(ctx) {{ {body} }} }};"),
        )
        .unwrap();
        workers.push(spawn_strategy(&path, None, 8).await.unwrap().driver);
    }
    for worker in workers.iter_mut().rev() {
        worker
            .send(
                StepRequest::Start {
                    session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
                    bar_type: None,
                    indicator_bars: BTreeMap::new(),
                    bar_type_table: vec![],
                    initial_params: BTreeMap::new(),
                },
                5,
                1,
            )
            .unwrap();
    }
    let mut healthy = workers.remove(0);
    let reply = timeout(Duration::from_secs(2), healthy.receive())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(reply,StepReply::StepDone{ref trades,ref logs} if trades.is_empty() && logs==&["alive"])
    );
    assert!(matches!(
        workers[0].exit.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    for (mut worker, reason) in workers.into_iter().zip(["time limit", "heap limit"]) {
        let reply = timeout(Duration::from_secs(8), worker.receive())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(reply,StepReply::Failed{ref message} if message.contains(reason)),
            "{reply:?}"
        );
        timeout(Duration::from_secs(2), &mut worker.exit)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    for request in [StepRequest::Stop, StepRequest::FinishStop] {
        healthy.send(request, 5, 2).unwrap();
        assert!(matches!(
            healthy.receive().await.unwrap(),
            StepReply::StepDone { .. }
        ));
    }
    timeout(Duration::from_secs(2), healthy.exit)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
#[tokio::test]
async fn indicator_aliases_are_validated_before_ready() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("aliases.ts");
    let duplicate =
        r#"{ avg:{kind:"ema",input:"quote",period:2}, avg:{kind:"ema",input:"trade",period:3} }"#;
    let good = r#"{ avg:{kind:"ema",input:"quote",period:2} }"#;
    let cases = [
        (
            format!("const indicators={duplicate}; export default {{ indicators }};"),
            false,
        ),
        (
            format!("const defs={duplicate}; export default {{ indicators:defs }};"),
            false,
        ),
        (format!("export default {{indicators:{duplicate}}};"), false),
        (
            format!("const indicators={good}; export default {{ indicators }};"),
            true,
        ),
        (
            format!("const indicators={duplicate}; export default {{ indicators:{good} }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate} as const; const indicators=defs; export default {{ indicators }};"
            ),
            false,
        ),
        (
            format!("const defs={good}; export default {{ indicators: defs }};"),
            true,
        ),
        (
            format!(
                "const defs={duplicate}; function make() {{ const defs={good}; return {{indicators:defs}}; }} export default make();"
            ),
            true,
        ),
        (
            format!(r#"const names={{"":"fallback",trend:"up"}};const ui={{indicators:names}};
                export default {{indicators:{good},on_start(ctx){{ctx.log(ui.indicators[""]);}}}};"#),
            true,
        ),
        (
            format!(r#"const indicators={good};
                function label(){{ const indicators={{"":"none",x:"x"}};return {{indicators}}; }}
                export default {{indicators,on_start(ctx){{ctx.log(label().indicators[""]);}}}};"#),
            true,
        ),
        (
            format!("const indicators={good};function run(){{const indicators={duplicate};return {{indicators}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={good};function run(){{const defs={duplicate};return {{indicators:defs}};}} export default run();"),
            false,
        ),
        (
            format!("const defs={duplicate};const build=()=>({{indicators:defs}});export default build();"),
            false,
        ),
        (
            format!("const strategy={{indicators:{duplicate}}};export {{strategy as default}};"),
            false,
        ),
        (
            format!(r#"import {{VeloStrategy as make}} from "@velo/strategy-sdk";
                const strategy = make({{indicators:{duplicate}}}); export default strategy;"#),
            false,
        ),
        (
            format!(r#"import * as sdk from "@velo/strategy-sdk";
                export default sdk.VeloStrategy({{indicators:{duplicate}}});"#),
            false,
        ),
        (
            r#"const indicators={"":{kind:"ema",input:"quote",period:2}};export default {indicators};"#.into(),
            false,
        ),
    ];
    for (i, (source, valid)) in cases.into_iter().enumerate() {
        fs::write(&path, source).unwrap();

        let ready = spawn_strategy(&path, None, 8).await;
        if valid {
            let mut ready = ready.unwrap();
            assert!(
                ready.indicators.inputs.quote && !ready.indicators.inputs.trade,
                "{i}"
            );
            ready
                .driver
                .send(
                    StepRequest::Start {
                        session: Session::all("BTC-USD-PERP.HYPERLIQUID".into()),
                        bar_type: None,
                        indicator_bars: BTreeMap::new(),
                        bar_type_table: vec![],
                        initial_params: BTreeMap::new(),
                    },
                    1,
                    0,
                )
                .unwrap();
            assert!(matches!(
                ready.driver.receive().await.unwrap(),
                StepReply::StepDone { .. }
            ));
        } else {
            assert!(
                ready
                    .err()
                    .unwrap()
                    .to_string()
                    .contains("Duplicate or empty indicator alias"),
                "{i}"
            );
        }
    }
}
