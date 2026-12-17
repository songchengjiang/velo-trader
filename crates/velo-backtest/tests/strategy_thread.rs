use std::{collections::BTreeMap, fs};
use velo_command::strategy_step::{Session, StepReply, StepRequest};
use velo_ts_runtime::driver::spawn_strategy;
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
