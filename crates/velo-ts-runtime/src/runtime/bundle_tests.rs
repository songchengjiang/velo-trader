// SPDX-License-Identifier: LGPL-3.0-or-later
use super::*;
use std::fs;
use velo_strategy_bundler::{Project, build};

mod esm;

fn put(root: &Path, file: &str, code: &str) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, code).unwrap();
}

fn compile_bundle(root: &Path, tier: Tier) -> velo_strategy_bundler::Artifact {
    build(&Project {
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
    .unwrap()
}

fn prepare(root: &Path, source: &str, tier: Tier) -> PreparedStrategy {
    put(root, "src/index.ts", source);
    let artifact = compile_bundle(root, tier);
    PreparedStrategy::from_bundle(artifact.code.as_bytes(), None, None).unwrap()
}

async fn run_bundle(root: &Path, source: &str, tier: Tier) -> Result<Vec<String>, String> {
    let prepared = prepare(root, source, tier);
    let (mut rt, _, _) = TsStrategyCore::from_prepared(&prepared, None, None, None).await?;
    rt.start(
        InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
        None,
        BTreeMap::new(),
    )
    .await
}

#[tokio::test]
async fn star_cycles_link_before_evaluation_and_keep_binding_identity() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(
        root,
        "src/a.ts",
        "export * from './bridge'; export * from './other'; export const own=1;",
    );
    put(
        root,
        "src/bridge.ts",
        "export * from './a'; export * from './b'; export * as group from './b';",
    );
    put(
        root,
        "src/b.ts",
        r#"
        import {early} from './c';
        export function f(){return 40}
        export let value=early;
        export function inc(){value++}
        export const ambiguous=1, own=2;
        export default 99;
    "#,
    );
    put(
        root,
        "src/c.ts",
        "import {f} from './a'; export const early=f();",
    );
    put(
        root,
        "src/other.ts",
        r#"
        export {group} from './bridge';
        import {value as v} from './b';
        export {v as value};
        export {inc} from './b';
        export const ambiguous=2, own=3;
    "#,
    );
    let source = r#"
        import * as ns from './a';
        export default {on_start(ctx){
            if('default' in ns || 'ambiguous' in ns) throw Error('star conflict');
            ns.group.inc();
            ctx.log(String(ns.value+ns.own))
        }}
    "#;
    assert_eq!(
        run_bundle(root, source, Tier::Standard).await.unwrap(),
        ["42"]
    );
    put(
        root,
        "src/default.ts",
        "import './first'; export default function(){return 42}",
    );
    put(
        root,
        "src/first.ts",
        "import {fn} from './relay'; export const value=fn();",
    );
    put(
        root,
        "src/relay.ts",
        "export {default as fn} from './default';",
    );
    let hoisted = "import './default'; import {value} from './first'; export default {on_start(ctx){ctx.log(String(value))}}";
    assert_eq!(
        run_bundle(root, hoisted, Tier::Standard).await.unwrap(),
        ["42"]
    );
    let invalid = "import {ambiguous} from './a'; export default {on_start(){return ambiguous}}";
    let err = run_bundle(root, invalid, Tier::Standard).await.unwrap_err();
    assert!(err.contains("Ambiguous export"), "{err}");
    put(
        root,
        "src/c.ts",
        "import {value} from './a'; export const early=value;",
    );
    let err = run_bundle(root, source, Tier::Standard).await.unwrap_err();
    assert!(err.contains("ReferenceError"), "{err}");
}

#[tokio::test]
async fn dead_branches_preserve_only_escaping_var_names() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(
        root,
        "node_modules/calc/package.json",
        r#"{"name":"calc","version":"1.0.1","main":"index.cjs"}"#,
    );
    put(
        root,
        "node_modules/calc/index.cjs",
        r#"
        if(typeof process !== 'undefined'){var n=require('fs');}
        module.exports=n ?? 42;
    "#,
    );
    let source = r#"
        import answer from 'calc';
        if(typeof process !== 'undefined'){var n=1}
        export default {on_start(ctx){
            let inner=1, arrow=2, stat=3;
            if(typeof Buffer === 'undefined') {
                if(false){var a=fetch()}
            } else {
                for(var {x:b} of process.env) {var [c]=Buffer.from('');}
                while(true){var d=1}
                switch(process){case 0: var e=1}
                try {var f=1} catch(err){var g=1} finally {var h=1}
                function nested(){var inner=1}
                const ignored=()=>{var arrow=2};
                class Hidden {static {var stat=3}}
            }
            if([n,a,b,c,d,e,f,g,h].some(v=>v!==undefined)) throw Error('initializer');
            ctx.log(String(answer))
        }}
    "#;
    assert_eq!(
        run_bundle(root, source, Tier::Standard).await.unwrap(),
        ["42"]
    );
}

#[tokio::test]
async fn injected_names_avoid_local_nested_and_free_identifiers() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(root, "src/a.ts", "export const n=40;");
    put(root, "src/other.cjs", "const module=1; exports.x=module;");
    put(
        root,
        "src/c.cjs",
        r#"
        const __velo_require=0, exports=1;
        module.exports=require('./other.cjs').x+exports;
    "#,
    );
    let source = r#"
        import {n} from './a';
        import c from './c.cjs';
        import {defineStrategy} from '@velo/strategy-sdk';
        const __velo_default=1, __velo_exports=2, __velo_module=3, __velo_ns0=4,
          __velo_sdk=5, __velo_modules=6, __velo_import=7, __velo_star=8,
          __velo_interop_cjs=9, __velo_export=10, __velo_register=11, __velo_api=12;
        const \u005f_velo1_default=13;
        export default defineStrategy({on_start(ctx){
            const __velo_dep0={}, __velo2_dep0={}, __velo_require=3;
            if(typeof __velo_registry !== 'undefined' || typeof __velo3_registry !== 'undefined')
                throw Error("captured global");
            ctx.log(String(n+c+__velo_default-1));
        }});
    "#;
    assert_eq!(
        run_bundle(root, source, Tier::Standard).await.unwrap(),
        ["42"]
    );
}

// A warm V8 platform can hide races between background compilation and
// teardown. Also run the allocation test as the first isolate in a new host.
#[test]
fn cold_process_survives_heap_exhaustion() {
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("large_object_oom_during_evaluation_and_callbacks")
        .output()
        .unwrap();
    assert!(
        output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
        "{}\n{}\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[tokio::test]
async fn large_object_oom_during_evaluation_and_callbacks() {
    let dir = tempfile::tempdir().unwrap();
    for tier in [Tier::Standard, Tier::Extended] {
        let allocate = "new Array(19*1024*1024).fill(7)";
        let load = format!(
            "const arr={allocate}; export default {{on_start(ctx){{ctx.log(String(arr.length))}}}}"
        );
        let prepared = prepare(dir.path(), &load, tier);
        let err = TsStrategyCore::from_prepared(&prepared, None, None, None)
            .await
            .err()
            .unwrap();
        assert_eq!(err, GuardFault::OutOfMemory.message());

        // Trigger a second allocation while the large object is live to
        // exercise the promotion/near-limit path as well as no-GC returns.
        for extra in [
            "",
            "for(let i=0;i<4;i++) sink.push(new Array(262144).fill(i));",
        ] {
            let source = format!(
                "const sink=[]; export default {{timer_ms:250,on_timer(){{sink.push({allocate}); {extra}}}}}"
            );
            let prepared = prepare(dir.path(), &source, tier);
            let (mut rt, _, _) = TsStrategyCore::from_prepared(&prepared, None, None, None)
                .await
                .unwrap();
            assert_eq!(
                rt.invoke_timer(250).await.unwrap_err(),
                GuardFault::OutOfMemory.message()
            );
            assert!(rt.is_oom());
            assert_eq!(
                rt.invoke_timer(500).await.unwrap_err(),
                GuardFault::OutOfMemory.message()
            );
        }
        let medium = "const arr=new Array(10*1024*1024).fill(7); export default {on_start(ctx){ctx.log(String(arr[0]))}}";
        let result = run_bundle(dir.path(), medium, tier).await;
        match tier {
            Tier::Standard => assert_eq!(result.unwrap_err(), GuardFault::OutOfMemory.message()),
            Tier::Extended => assert_eq!(result.unwrap(), ["7"]),
        }
    }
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
    let artifact = compile_bundle(root, tier);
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

#[tokio::test]
async fn untrusted_probes_are_rejected_before_either_mode_loads() {
    let dir = tempfile::tempdir().unwrap();
    put(dir.path(), "src/index.ts", "export default {};");
    let artifact = compile_bundle(dir.path(), Tier::Standard);
    for (body, expected) in [
        (
            r#"if (typeof Atomics !== "undefined") { Date.now(); eval("20+22"); }"#,
            "ERR_SANDBOX_NATIVE_OR_WASM",
        ),
        (
            r#"if (typeof queueMicrotask !== "undefined") { Date.now(); eval("42"); }"#,
            "ERR_SANDBOX_ASYNC_OR_IO",
        ),
        (
            r#"globalThis["pro" + "cess"] = 1;
               if (typeof process !== "undefined") { Date.now(); eval("20+22"); new Function("return 99")(); }"#,
            "ERR_SANDBOX_FORBIDDEN_GLOBAL",
        ),
    ] {
        let source = format!("{}\n{body}", artifact.code);
        let bytes = source.as_bytes();
        let hash = velo_strategy_bundler::sha256(bytes);
        let err = PreparedStrategy::from_bundle(bytes, Some(&hash), None)
            .err()
            .unwrap();
        assert!(err.starts_with(expected), "{err}");
        for historical_seed in [None, Some(123)] {
            let config = RuntimeGuardConfig {
                historical_seed,
                ..Default::default()
            };
            let err = TsStrategyCore::new_with_guard(
                Path::new("demo.velo.mjs"),
                &source,
                None,
                None,
                Some(config),
            )
            .await
            .err()
            .unwrap();
            assert!(err.starts_with(expected), "{err}");
        }
    }
}

#[tokio::test]
async fn built_probes_and_shadowed_names_work_in_both_sandboxes() {
    let dir = tempfile::tempdir().unwrap();
    let prepared = prepare(
        dir.path(),
        r#"
        if (typeof process !== "undefined") process.exit();
        if (typeof Atomics !== "undefined") Atomics.load();
        function local(process, Atomics, globalThis) {
            return [typeof process, typeof Atomics, globalThis.globalThis.Date.now()];
        }
        export default { on_start(ctx) {
            const denied = [
                "Deno", "process", "Buffer", "__dirname", "__filename", "global", "console",
                "WebAssembly", "SharedArrayBuffer", "Atomics", "ShadowRealm", "Worker",
                "setTimeout", "setInterval", "setImmediate", "queueMicrotask", "fetch",
                "XMLHttpRequest", "WebSocket", "EventSource", "window", "document", "Bun"
            ];
            for (const name of denied) if (name in globalThis) throw Error(name);
            const time = new globalThis.globalThis.Date(42).getTime();
            ctx.log(local(1, true, {globalThis: {Date: {now: () => time}}}).join(","));
        }}
    "#,
        Tier::Standard,
    );
    for historical_seed in [None, Some(123)] {
        let config = RuntimeGuardConfig {
            historical_seed,
            ..Default::default()
        };
        let (mut rt, _, _) = TsStrategyCore::from_prepared(&prepared, None, None, Some(config))
            .await
            .unwrap();
        let allowed = rt
            .runtime
            .run(false, async |js| {
                deno_core::scope!(scope, js);
                Ok(scope
                    .get_current_context()
                    .is_code_generation_from_strings_allowed())
            })
            .await
            .unwrap();
        assert!(!allowed);
        let logs = rt
            .start(
                InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
                None,
                BTreeMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(logs, ["number,boolean,42"]);
    }
}
