use super::*;
use std::fs;
use velo_strategy_bundler::{Project, build};

fn put(root: &Path, file: &str, code: &str) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, code).unwrap();
}

fn fixture(root: &Path, action: &str, tier: Tier) -> PreparedStrategy {
    put(
        root,
        "src/index.ts",
        &format!(
            r#"
import {{ defineStrategy, Indicators }} from "@velo/strategy-sdk";
import Custom from "@velo/indicators/my-ind";
import {{ count, bump, deep }} from "./signals";
import add, {{ fail }} from "math-kit";
import config from "./config.json";
export default defineStrategy({{
  indicators: {{fast:Indicators.ema({{period:2,input:"quote"}}), custom:Custom()}},
  timer_ms:250,
  on_timer(){{deep()}},
  on_start(ctx){{
    bump();
    if(count!==2 || add(config.value,count)!==6) throw Error("bad module graph");
    {action}
  }}
}});
"#
        ),
    );
    put(root, "src/signals/index.ts", "export * from './deep';");
    put(
        root,
        "src/signals/deep.ts",
        &format!(
            "import {{step}} from './cycle';\nexport let count:number=1;\nexport function bump(){{count+=step()}}\n{}export function deep() {{\n  throw new Error('deep error');\n}}",
            "\n".repeat(12)
        ),
    );
    put(
        root,
        "src/signals/cycle.ts",
        "import {count} from './deep'; export const step=()=>count;",
    );
    put(root, "src/config.json", r#"{"value":4}"#);
    put(
        root,
        "indicators/my-ind.ts",
        r#"import {VeloIndicator} from '@velo/strategy-sdk';
import add from 'math-kit';
export default VeloIndicator({input:'quote',create:()=>({update:()=>({value:add(1,2)})})})"#,
    );
    put(
        root,
        "node_modules/math-kit/package.json",
        r#"{"name":"math-kit","version":"1.2.3","module":"./esm.mjs","main":"./missing.js"}"#,
    );
    put(
        root,
        "node_modules/math-kit/esm.mjs",
        "export {default,fail} from './math.cjs';",
    );
    put(
        root,
        "node_modules/math-kit/math.cjs",
        r#"if (typeof process !== 'undefined' && process.env) require('fs');
const {sum} = require('./sum');
module.exports = sum;
module.exports.fail = function fail() {
  throw new Error('cjs error');
};"#,
    );
    put(
        root,
        "node_modules/math-kit/sum.js",
        "exports.sum = (a,b) => a+b;",
    );
    let artifact = build(&Project {
        root,
        entry: "src/index.ts",
        name: "demo",
        version: "1",
        sdk_version: "0.1.0",
        sourcemap: true,
        indicators_dir: "indicators",
        test_mode: false,
        tier,
    })
    .unwrap();
    fs::rename(root.join("node_modules"), root.join("detached")).unwrap();
    let map = root.join("demo.velo.mjs.map");
    fs::write(&map, artifact.map.unwrap()).unwrap();
    let hash = artifact.meta["bundle_sha256"].as_str();
    let mut bytes = artifact.code.into_bytes();
    bytes[0] ^= 1;
    assert!(
        matches!(PreparedStrategy::from_bundle(&bytes,hash,None),Err(e) if e.contains("bundle_hash_mismatch"))
    );
    bytes[0] ^= 1;
    PreparedStrategy::from_bundle(&bytes, hash, Some(map)).unwrap()
}

#[tokio::test]
async fn standalone_bundle_and_lazy_source_frames() {
    for (action, expected, tier) in [
        ("ctx.log('ok');", None, Tier::Standard),
        (
            "new Uint8Array(20*1024*1024); ctx.log('ok');",
            None,
            Tier::Extended,
        ),
        ("deep();", Some("src/signals/deep.ts:17:9:"), Tier::Standard),
        (
            "fail();",
            Some("npm:math-kit@1.2.3/math.cjs:5:9:"),
            Tier::Extended,
        ),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let prepared = fixture(dir.path(), action, tier);
        let map = prepared.sourcemap.as_ref().unwrap();
        let (mut rt, _, _) = TsStrategyCore::from_prepared(&prepared, None, None, None)
            .await
            .unwrap();
        assert!(!map.parsed());
        let res = rt
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await;
        if let Some(frame) = expected {
            let err = res.unwrap_err();
            assert!(
                err.starts_with(frame) && err.contains("src/index.ts:"),
                "{err}"
            );
            assert!(map.parsed());
        } else {
            assert_eq!(res.unwrap(), ["ok"]);
            assert!(!map.parsed());
            let timer = rt.invoke_timer(250).await.unwrap_err();
            assert!(timer.starts_with("src/signals/deep.ts:17:9:"), "{timer}");
        }
    }
}

#[tokio::test]
async fn historical_clock_and_quota_profiles() {
    for (tier, heap, buffer, live, bt) in [
        (Tier::Standard, 64, 16, 4, 5),
        (Tier::Extended, 128, 32, 6, 8),
    ] {
        for seed in [None, Some(1)] {
            let config = RuntimeGuardConfig {
                historical_seed: seed,
                ..Default::default()
            }
            .with_bundle_tier(tier);
            assert_eq!(
                (config.heap_limit_bytes, config.buffer_limit_bytes),
                (heap << 20, buffer << 20)
            );
            assert_eq!(
                config.start_timeout.as_secs(),
                if seed.is_some() { bt } else { live }
            );
        }
    }
    let config = RuntimeGuardConfig {
        historical_seed: Some(0),
        ..Default::default()
    };
    for expr in ["Date.now()", "new Date()", "Date()"] {
        let source = format!("export default {{ on_start(){{{expr}}} }}");
        let (mut rt, _, _) = TsStrategyCore::new_with_guard(
            Path::new("check.ts"),
            &source,
            None,
            None,
            Some(config.clone()),
        )
        .await
        .unwrap();
        let err = rt
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap_err();
        assert!(err.contains("DeterminismError"), "{err}");
    }
    let (mut rt,_,_)=TsStrategyCore::new_with_guard(Path::new("check.ts"),"export default { on_start(ctx) {ctx.log(String(new Date(Date.UTC(2000,0,1,2)).getUTCHours()))} }",None,None,Some(config)).await.unwrap();
    assert_eq!(
        rt.start(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            None,
            BTreeMap::new()
        )
        .await
        .unwrap(),
        ["2"]
    );
}

#[test]
fn verify_before_isolate() {
    for (source, expected) in [
        ("import 'fs'", "FORBIDDEN_IMPORT"),
        ("new Worker('')", "NATIVE_OR_WASM"),
        ("import(x)", "DYNAMIC_CODE"),
        ("fetch()", "ASYNC_OR_IO"),
        ("console.log(1)", "FORBIDDEN_GLOBAL"),
        ("Date.now()", "NONDETERMINISTIC_CLOCK"),
        ("import '@velo/strategy-sdk/testing'", "TEST_ONLY_IMPORT"),
    ] {
        let err = PreparedStrategy::compile(Path::new("demo.velo.mjs"), source)
            .err()
            .unwrap();
        assert!(err.contains(expected), "{err}");
    }
    let map = tempfile::NamedTempFile::new().unwrap();
    map.as_file().set_len((8 << 20) + 1).unwrap();
    assert!(LazyMap::new(map.path().to_owned()).is_err());
}
