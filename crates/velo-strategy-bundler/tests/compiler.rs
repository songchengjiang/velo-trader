// SPDX-License-Identifier: MIT OR Apache-2.0
use serde_json::Value;
use std::{fs, path::Path};
use velo_strategy_bundler::*;

fn project(root: &Path) -> Project<'_> {
    Project {
        root,
        name: "test",
        version: "1.0.0",
        entry: "src/index.ts",
        indicators_dir: "indicators",
        sdk_version: "0.1.0",
        tier: Tier::Standard,
        sourcemap: true,
        test_mode: false,
    }
}
fn put(root: &Path, file: &str, source: &str) {
    let path = root.join(file);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, source).unwrap();
}

#[test]
fn deterministic_self_contained_graph() {
    let build_at = |newline: &str| {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        for (path, code) in [
            (
                "src/index.ts",
                r#"import {defineStrategy, Indicators} from '@velo/strategy-sdk';
import Custom from '@velo/indicators/my-ind';
import {b} from '~signals/b';
import value from '#config';
import compute from '@org/calc';
import {x} from './sub';
export default defineStrategy({indicators:{ema:Indicators.ema({period:4}),custom:Custom},on_start(ctx){ctx.log(String(b+compute(value.p)+x))}});"#,
            ),
            (
                "tsconfig.json",
                r#"{"compilerOptions":{"paths":{"~signals/*":["./src/signals/*"]}}}"#,
            ),
            (
                "package.json",
                r##"{"imports":{"#config":"./config.json"}}"##,
            ),
            ("config.json", r#"{"p":2}"#),
            ("src/signals/b.ts", "export const b: number = 3;"),
            ("src/sub/index.mts", "export const x=5;"),
            (
                "indicators/my-ind.ts",
                "import c from 'c'; export default c;",
            ),
            (
                "node_modules/c/package.json",
                r#"{"name":"c","version":"2.0.0","main":"c.cjs"}"#,
            ),
            (
                "node_modules/c/c.cjs",
                r#"if (typeof process !== "undefined" && process.versions.node) require("fs");
const x = typeof Buffer === "undefined" ? 1 : Buffer.from("a");
module.exports = (v) => x + v;"#,
            ),
            (
                "node_modules/@org/calc/package.json",
                r#"{"name":"@org/calc","version":"1.1.0","exports":{".":{"node":"./no.js","browser":"./no.js","velo":"./index.mjs","default":"./no.js"}}}"#,
            ),
            (
                "node_modules/@org/calc/index.mjs",
                "export {default} from 'c';",
            ),
            (
                "node_modules/@velo/strategy-sdk/index.js",
                "throw Error('must never include this');",
            ),
        ] {
            put(root, path, &code.replace('\n', newline))
        }
        let artifact = build(&project(root)).unwrap();
        assert!(!artifact.code.contains("must never include"));
        assert!(!artifact.code.contains("process.versions"));
        assert!(!artifact.code.contains("Buffer.from"));
        assert!(!artifact.code.contains(&root.display().to_string()));
        assert_eq!(artifact.meta["module_count"], 7);
        assert_eq!(artifact.meta["dependencies"].as_array().unwrap().len(), 2);
        let map: Value = serde_json::from_str(artifact.map.as_ref().unwrap()).unwrap();
        assert_eq!(map["version"], 3);
        assert!(map.get("sourcesContent").is_none());
        assert!(
            map["sources"]
                .as_array()
                .unwrap()
                .iter()
                .any(|v| v == "npm:c@2.0.0/c.cjs")
        );
        artifact
    };
    let a = build_at("\n");
    let b = build_at("\r\n");
    assert_eq!(a.code, b.code);
    assert_eq!(a.map, b.map);
    assert_eq!(a.meta, b.meta);
    let digest = a.meta["bundle_sha256"].as_str().unwrap();
    // All CI operating systems must produce the same bytes, even when
    // their checkout paths and line endings differ.
    assert_eq!(
        digest,
        "37e2955edf4c16b18618ab01ca2af961a507925fa7b405bf33e38364b0d9e532"
    );
    verify_bundle(a.code.as_bytes(), Some(digest), "0.1.99").unwrap();
    assert!(verify_bundle(a.code.as_bytes(), None, "0.2.0").is_err());
    let mut bytes = a.code.into_bytes();
    bytes[1] ^= 1;
    assert!(
        verify_bundle(&bytes, Some(digest), "0.1.0")
            .unwrap_err()
            .contains("bundle_hash_mismatch")
    );
}

#[test]
fn sparse_map_preserves_unmapped_registry_lines() {
    let dir = tempfile::tempdir().unwrap();
    let p = project(dir.path());
    put(p.root, p.entry, "export default {};");
    let artifact = build(&p).unwrap();
    let map: Value = serde_json::from_str(artifact.map.as_ref().unwrap()).unwrap();
    assert_eq!(map["file"], "test.velo.mjs");
    assert_eq!(map["sources"][0], p.entry);
    assert!(map.get("sourcesContent").is_none());
    let line = artifact
        .code
        .lines()
        .position(|s| s.contains("const __velo_default"))
        .unwrap();
    assert_eq!(
        map["mappings"].as_str().unwrap().find(|c| c != ';'),
        Some(line)
    );
}

#[test]
fn static_policy_on_source_and_untrusted_output() {
    let dir = tempfile::tempdir().unwrap();
    let p = project(dir.path());
    for (kind, samples) in [
        (
            "FORBIDDEN_IMPORT",
            &[
                "import 'node:http'",
                "import 'fs'",
                "import 'child_process'",
                "import 'https://example.invalid'",
            ][..],
        ),
        (
            "NATIVE_OR_WASM",
            &[
                "import './lib.wasm'",
                "import 'x.node'",
                "void WebAssembly",
                "new SharedArrayBuffer(8)",
                "Atomics.load(a,0)",
            ],
        ),
        (
            "DYNAMIC_CODE",
            &[
                "eval('1')",
                "new Function('')",
                "globalThis.globalThis.globalThis.eval('1')",
                "new (globalThis['globalThis'].globalThis['Function'])('')",
                "(globalThis?.globalThis)?.globalThis.Function('')",
                "import('./ok')",
                "require(key)",
                "import.meta.resolve('x')",
                "with ({}) {}",
            ],
        ),
        (
            "ASYNC_OR_IO",
            &[
                "await p",
                "export default { async on_quote(){} }",
                "const f = async () => {}; export default { on_quote: f };",
                "setTimeout(f)",
                "fetch('')",
                "queueMicrotask(f)",
            ],
        ),
        (
            "FORBIDDEN_GLOBAL",
            &[
                "process.env",
                "Buffer.from('')",
                "console.log(1)",
                "globalThis.console.log(1)",
                "globalThis.globalThis.globalThis.process",
                "typeof (globalThis?.['globalThis'])?.globalThis?.['process']",
            ],
        ),
        (
            "NONDETERMINISTIC_CLOCK",
            &[
                "new Date()",
                "Date.now()",
                "Date()",
                "performance.now()",
                "Intl.DateTimeFormat().resolvedOptions()",
                "globalThis.Date['now']()",
                "globalThis.globalThis.Date.now()",
                "new globalThis.globalThis.Date()",
                "globalThis.globalThis.Date()",
                "globalThis.globalThis.performance.now()",
                "globalThis.globalThis.Intl.DateTimeFormat().resolvedOptions()",
                "globalThis['globalThis']['Date']['now']()",
                "new ((globalThis).globalThis.Date)()",
                "(globalThis?.globalThis)?.Date?.()",
                "((globalThis?.globalThis)?.Intl.DateTimeFormat()).resolvedOptions()",
                "globalThis[('globalThis')].globalThis?.[('Date')][('now')]()",
                "globalThis.globalThis.globalThis.globalThis.globalThis.performance.now()",
            ],
        ),
        ("TEST_ONLY_IMPORT", &["import '@velo/strategy-sdk/testing'"]),
    ] {
        for code in samples {
            put(p.root, p.entry, code);
            for failure in [
                build(&p).unwrap_err(),
                audit_bundle(code.as_bytes()).unwrap_err(),
            ] {
                assert!(
                    failure.contains(&format!("ERR_SANDBOX_{kind}")),
                    "{code} => {failure}"
                );
            }
        }
    }
    let code = r#"function local(process){return typeof process === "object" && process.env}
if(typeof Deno!=="undefined")Deno.exit();
typeof WebAssembly!=="undefined" && WebAssembly.compile();
const ok = typeof process === "undefined" ? Date.UTC(2000,1,2) : Date.now();
export default {on_start(){Math.random();new Date(ok).getHours();new Date(ok).getUTCHours()}}"#;
    put(p.root, p.entry, code);
    let a = build(&p).unwrap();
    assert_eq!(a.warnings.len(), 2);
    assert!(a.code.contains("process.env"));
    assert!(!a.code.contains("Date.now"));
    verify_bundle(a.code.as_bytes(), None, p.sdk_version).unwrap();
    put(
        p.root,
        p.entry,
        "import '@velo/strategy-sdk/testing';export default {};",
    );
    assert!(
        build(&Project {
            test_mode: true,
            ..p
        })
        .is_ok()
    );
}

#[test]
fn quotas_and_optional_map() {
    let dir = tempfile::tempdir().unwrap();
    let mut p = project(dir.path());
    p.sourcemap = false;
    for (tier, size, ok, warn) in [
        (Tier::Standard, 512 * 1024, true, true),
        (Tier::Standard, 1 << 20, false, false),
        (Tier::Extended, 2 << 20, true, false),
        (Tier::Extended, 4 << 20, false, false),
    ] {
        p.tier = tier;
        put(
            p.root,
            p.entry,
            &format!("export default '{}';", "x".repeat(size)),
        );
        let result = build(&p);
        if ok {
            let a = result.unwrap();
            assert_eq!(!a.warnings.is_empty(), warn);
            assert!(a.map.is_none());
            assert_eq!(
                verify_bundle(a.code.as_bytes(), None, "0.1.0")
                    .unwrap()
                    .tier,
                tier
            )
        } else {
            assert!(result.unwrap_err().contains("ERR_BUNDLE_TOO_LARGE"))
        }
    }
}

#[test]
fn diagnostics_and_project_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    let p = project(&root);
    put(p.root, p.entry, "import './deep'; export default {}");
    put(dir.path(), "outside.ts", "export default 0;");
    for (line, reason) in [
        ("import '../../outside';", "outside project"),
        ("import './bad.css';", "bad.css"),
        ("import '@velo/indicators/Invalid';", "invalid indicator"),
        ("require(name);", "DYNAMIC_CODE"),
        ("Date.now();", "NONDETERMINISTIC_CLOCK"),
    ] {
        put(p.root, "src/deep.ts", &format!("\n{line}"));
        let err = build(&p).unwrap_err();
        assert!(
            err.contains("src/deep.ts:2")
                && err.contains(reason)
                && err.contains("src/index.ts -> src/deep.ts"),
            "{err}"
        );
    }
    put(
        p.root,
        p.entry,
        "import {defineStrategy} from '@velo/strategy-sdk'; export default defineStrategy({indicators:{dup:1,dup:2}})",
    );
    assert!(build(&p).unwrap_err().contains("Duplicate"));
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path().join("outside.ts"), root.join("src/link.ts"))
            .unwrap();
        put(p.root, p.entry, "import './link';");
        assert!(build(&p).unwrap_err().contains("outside project"));
    }
}

#[test]
fn node_modules_links_stay_in_the_project() {
    fn link(parent: &Path, name: &str, dest: &str) {
        #[cfg(unix)]
        std::os::unix::fs::symlink(dest, parent.join(name)).unwrap();
        #[cfg(windows)]
        assert!(
            std::process::Command::new("cmd")
                .current_dir(parent)
                .args(["/d", "/c", "mklink", "/J", name, &dest.replace('/', "\\")])
                .output()
                .unwrap()
                .status
                .success()
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("project");
    let p = project(&root);
    put(
        p.root,
        p.entry,
        "import sum from 'calc'; export default sum(1);",
    );
    put(
        p.root,
        "node_modules/.pnpm/calc@1/node_modules/calc/package.json",
        r#"{"version":"1","name":"calc","main":"index.js"}"#,
    );
    put(
        p.root,
        "node_modules/.pnpm/calc@1/node_modules/calc/index.js",
        "module.exports=require('./factory')();",
    );
    put(
        p.root,
        "node_modules/.pnpm/calc@1/node_modules/calc/factory.js",
        "module.exports=()=>(x)=>x;",
    );
    link(
        &root.join("node_modules"),
        "calc",
        ".pnpm/calc@1/node_modules/calc",
    );
    let artifact = build(&p).unwrap();
    assert!(!artifact.code.contains(".pnpm"));
    assert!(artifact.code.contains("npm:calc@1/factory.js"));
    put(dir.path(), "outside/index.ts", "export default {};");
    link(&root.join("src"), "escape", "../../outside");
    put(
        p.root,
        p.entry,
        "import './escape/index.ts'; export default {};",
    );
    let err = build(&p).unwrap_err();
    assert!(err.contains("outside project"), "{err}");
}

#[test]
fn reachable_package_policy_has_chain_and_line() {
    let dir = tempfile::tempdir().unwrap();
    let p = project(dir.path());
    put(
        p.root,
        p.entry,
        "import {clock} from 'bad'; export default clock();",
    );
    put(
        p.root,
        "node_modules/bad/index.js",
        "export function clock(){\n  return Date.now();\n}",
    );
    let err = build(&p).unwrap_err();
    assert!(
        err.contains("NONDETERMINISTIC_CLOCK")
            && err.contains("npm:bad@unknown/index.js:2")
            && err.contains("src/index.ts -> npm:bad@unknown/index.js"),
        "{err}"
    );
}
