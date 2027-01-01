// SPDX-License-Identifier: LGPL-3.0-or-later
//! Compare the same module graph with V8's native ESM loader. All inputs
//! are local fixtures, independent of Node, the network and the daemon.
use super::{Tier, put, run_bundle};
use deno_core::{FsModuleLoader, JsRuntime, ModuleSpecifier, RuntimeOptions};
use std::{path::Path, rc::Rc};

async fn native(root: &Path, expected: &str) -> Result<(), String> {
    crate::init_platform();
    let mut js = JsRuntime::new(RuntimeOptions {
        module_loader: Some(Rc::new(FsModuleLoader)),
        ..Default::default()
    });
    let spec = ModuleSpecifier::from_file_path(root.join("src/check.mjs")).unwrap();
    let check = format!(
        "import strategy from './runner.mjs';
         let result;
         strategy.on_start({{log(x){{result=x}}}});
         if(result!=={}) throw Error('unexpected value: '+result);",
        serde_json::json!(expected)
    );
    let id = js
        .load_main_es_module_from_code(&spec, check)
        .await
        .map_err(|e| e.to_string())?;
    let result = js.mod_evaluate(id);
    js.run_event_loop(Default::default())
        .await
        .map_err(|e| e.to_string())?;
    result.await.map_err(|e| e.to_string())
}

async fn check(files: &[(&str, &str)], imports: &str, expr: &str, want: Result<&str, &str>) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (name, body) in files {
        let ext = if name.ends_with(".json") { "" } else { ".mjs" };
        put(root, &format!("src/{name}{ext}"), body);
    }
    let source = format!("{imports}; export default {{on_start(ctx){{ctx.log(String({expr}))}}}}");
    put(root, "src/runner.mjs", &source);
    let reference = native(root, want.unwrap_or("")).await;
    let bundled = run_bundle(root, &source, Tier::Standard).await;
    match want {
        Ok(value) => {
            assert_eq!(reference, Ok(()), "{source} {files:?}");
            assert_eq!(bundled, Ok(vec![value.to_owned()]), "{source} {files:?}");
        }
        Err(kind) => {
            for err in [reference.unwrap_err(), bundled.unwrap_err()] {
                assert!(err.contains(kind), "{source} {files:?}: {err}");
            }
        }
    }
}

const STAR: &str = "export * from './b.mjs';";
const BOTH: &str = "export * from './b.mjs'; export * from './c.mjs'";
const VALUE: &str = "import {v} from './a.mjs'";
const NS: &str = "import * as ns from './a.mjs'";
const SYNTAX: Result<&str, &str> = Err("SyntaxError");
const ANSWER: Result<&str, &str> = Ok("42");

#[tokio::test]
async fn invalid_links_precede_all_module_side_effects() {
    // If any dependency starts executing, Error masks the expected SyntaxError.
    let first = ("first", "throw Error('executed before linking')");
    let missing = [
        first,
        ("a", STAR),
        ("b", "export default 1; export const v=42"),
    ];
    check(&missing, NS, "'default' in ns ? 0 : ns.v", ANSWER).await;
    check(
        &missing,
        "import './first.mjs'; import {unused} from './a.mjs'",
        "42",
        SYNTAX,
    )
    .await;
    check(
        &missing,
        "import './first.mjs'; import f from './a.mjs'",
        "f ?? 42",
        SYNTAX,
    )
    .await;
    check(
        &missing,
        "import './first.mjs'; import {absent} from './a.mjs'",
        "absent ?? 42",
        SYNTAX,
    )
    .await;
    for b in ["export const z=1", "export {v} from './a.mjs'"] {
        let files = [first, ("a", "export {v} from './b.mjs'"), ("b", b)];
        check(&files, VALUE, "v ?? 42", SYNTAX).await;
        // Even a re-export that is never consumed must resolve.
        check(
            &files,
            "import './first.mjs'; import './a.mjs'",
            "42",
            SYNTAX,
        )
        .await;
    }
    check(
        &[
            first,
            ("a", "import {unused} from './b.mjs'"),
            ("b", "export {}"),
        ],
        "import './first.mjs'; import './a.mjs'",
        "42",
        SYNTAX,
    )
    .await;
}

#[tokio::test]
async fn star_conflict_uses_local_binding_identity() {
    let local = "import * as x from './d.mjs'; export {x as s}";
    let direct = "export * as s from './d.mjs'";
    let src = ("d", "export const n=42");
    let import = "import {s} from './a.mjs'";
    for (b, c) in [(direct, local), (local, local), (direct, direct)] {
        let files = [("a", BOTH), ("b", b), ("c", c), src];
        check(&files, import, "s.n", SYNTAX).await;
        check(&files, NS, "'s' in ns ? 0 : 42", ANSWER).await;
    }
    // Sharing the namespace object does not imply sharing its local binding.
    for (body, want) in [
        ("import * as x from './e.mjs'; export {x, x as y}", ANSWER),
        (
            "import * as x from './e.mjs'; import * as y from './e.mjs'; export {x,y}",
            SYNTAX,
        ),
    ] {
        let files = [
            ("a", BOTH),
            ("b", "export {x as s} from './d.mjs'"),
            ("c", "export {y as s} from './d.mjs'"),
            ("d", body),
            ("e", "export const n=42"),
        ];
        check(&files, import, "s.n", want).await;
    }
    let explicit = format!("{BOTH}; export {{s}} from './b.mjs'");
    for (a, c) in [
        (BOTH, "export {s} from './b.mjs'"),
        (explicit.as_str(), local),
    ] {
        check(
            &[("a", a), ("b", local), ("c", c), src],
            import,
            "s.n",
            ANSWER,
        )
        .await;
    }
    for (a, want) in [
        (BOTH, SYNTAX),
        (
            "export * from './b.mjs';export * from './c.mjs';export const v=42",
            ANSWER,
        ),
        (
            "export * from './b.mjs';export * from './c.mjs';export {v} from './d.mjs'",
            ANSWER,
        ),
    ] {
        let files = [
            ("a", a),
            ("b", "export const v=1"),
            ("c", "export const v=2"),
            ("d", "export const v=42"),
        ];
        check(&files, VALUE, "v", want).await;
        if want.is_err() {
            check(&files, NS, "'v' in ns ? 0 : 42", ANSWER).await;
        }
    }
}

#[tokio::test]
async fn aliases_and_cycles_retain_live_bindings_and_tdz() {
    let origin = ("d", "export let x=41; export function bump(){x++}");
    let bump = "import {v,bump} from './a.mjs'; bump()";
    check(
        &[
            ("a", BOTH),
            ("b", "export {x as v,bump} from './d.mjs'"),
            ("c", "import {x,bump} from './d.mjs'; export {x as v,bump}"),
            origin,
        ],
        bump,
        "v",
        ANSWER,
    )
    .await;
    check(
        &[
            ("a", BOTH),
            ("b", "export {foo as v} from './d.mjs'"),
            ("c", "export {bar as v} from './d.mjs'"),
            ("d", "const x=42; export {x as foo,x as bar}"),
        ],
        VALUE,
        "v",
        ANSWER,
    )
    .await;
    check(
        &[
            ("a", BOTH),
            ("b", "export * from './a.mjs'; export * from './d.mjs'"),
            ("c", STAR),
            ("d", "export let v=41;export function bump(){v++}"),
        ],
        bump,
        "v",
        ANSWER,
    )
    .await;
    check(
        &[
            ("a", "export {default as v,bump} from './b.mjs'"),
            (
                "b",
                "let n=41; export {n as default}; export function bump(){n++}",
            ),
        ],
        bump,
        "v",
        ANSWER,
    )
    .await;
    check(
        &[
            ("a", "export let v=41; export function bump(){v++}"),
            ("b", "import {bump} from './a.mjs';bump()"),
        ],
        "import './b.mjs'; import {v} from './a.mjs'",
        "v",
        ANSWER,
    )
    .await;
    let hoist = "import {c} from './c.mjs'; export function f(){return 42} export const v=c";
    for (b, c, want) in [
        (
            hoist,
            "import {f} from './a.mjs';export const c=f()",
            ANSWER,
        ),
        (
            hoist,
            "import * as ns from './a.mjs';export const c=ns.f()",
            ANSWER,
        ),
        (
            "import {c} from './c.mjs'; export const f=42,v=c",
            "import {f} from './a.mjs';export const c=f",
            Err("ReferenceError"),
        ),
    ] {
        check(&[("a", STAR), ("b", b), ("c", c)], VALUE, "v", want).await;
    }
}

#[tokio::test]
async fn anonymous_defaults_are_named_before_first_observation() {
    let relay = ("a", "export {default as f} from './b.mjs'");
    let import = "import {f} from './a.mjs'";
    let cycle = [
        ("a", STAR),
        ("b", "export * from './c.mjs'; export * from './a.mjs'"),
        ("c", "export {default as f,v} from './d.mjs'"),
        (
            "d",
            "import {g} from './e.mjs'; export default function(){return 42} export const v=g",
        ),
        ("e", "import {f} from './a.mjs'; export const g=f()"),
    ];
    check(&cycle, VALUE, "v", ANSWER).await;
    check(&cycle, import, "f.name", Ok("default")).await;
    check(
        &[
            relay,
            (
                "b",
                "import {v} from './c.mjs'; export default function(){return 42} export {v}",
            ),
            (
                "c",
                "import {f} from './a.mjs'; export const v=f.name==='default'?f():0",
            ),
        ],
        "import {v} from './b.mjs'",
        "v",
        ANSWER,
    )
    .await;
    let anon = "export default function(){return 42}";
    check(&[relay, ("b", anon)], import, "f.name", Ok("default")).await;
    check(
        &[relay, ("b", anon)],
        import,
        "f.name==='default'?f():0",
        ANSWER,
    )
    .await;
    for source in [
        anon,
        "export default (function(){})",
        "export default ()=>42",
        "export default function*(){}",
        "export default class {}",
        "export default (class {})",
        "const __velo_default=1, Object=0; export default function(){return __velo_default}",
    ] {
        check(
            &[relay, ("b", source)],
            import,
            "((d)=>d.value==='default' && d.configurable && !d.enumerable && !d.writable ?
                42 : 0)(Object.getOwnPropertyDescriptor(f,'name'))",
            ANSWER,
        )
        .await;
    }
    for (body, expr, name) in [
        (
            "export default class {static observed=this.name}",
            "f.observed",
            "default",
        ),
        ("export default class {static name='own'}", "f.name", "own"),
        ("export default function named(){}", "f.name", "named"),
        ("const fn=()=>42; export default fn", "f.name", "fn"),
    ] {
        check(&[relay, ("b", body)], import, expr, Ok(name)).await;
    }
}

#[tokio::test]
async fn namespace_key_order_and_prototype_names() {
    let files = [("a", STAR), ("b", "export const z=0,a=42")];
    check(&files, NS, "Object.keys(ns).join(',')", Ok("a,z")).await;
    check(&files, NS, "ns[Object.keys(ns)[0]]", ANSWER).await;
    check(
        &files,
        NS,
        "!Object.isExtensible(ns) && !Reflect.set(ns,'a',0) && !Reflect.deleteProperty(ns,'a')
         && Object.getOwnPropertyDescriptor(ns,'a').writable
         && Reflect.defineProperty(ns,'a',{value:42}) && !Reflect.defineProperty(ns,'a',{value:0})
         ? Object.getOwnPropertyDescriptor(ns,'a').value : 0",
        ANSWER,
    )
    .await;
    check(
        &[
            ("a", "import {x} from './b.mjs'; export const v=x"),
            (
                "b",
                "import * as ns from './a.mjs'; export const x=Object.keys(ns).length",
            ),
        ],
        VALUE,
        "v",
        Err("ReferenceError"),
    )
    .await;
    // U+10000 sorts before U+E000 by UTF-16 code units, unlike code points.
    let files = [
        ("a", STAR),
        (
            "b",
            r#"const n=14;
        export {n as '\uE000', n as '\u{10000}', n as __proto__, n as constructor, n as toString}"#,
        ),
    ];
    check(
        &files,
        NS,
        "Object.keys(ns).join(',')",
        Ok("__proto__,constructor,toString,\u{10000},\u{e000}"),
    )
    .await;
    check(
        &files,
        NS,
        "Object.getPrototypeOf(ns)===null && ns[Symbol.toStringTag]==='Module' ?
        ns.__proto__+ns.constructor+ns.toString : 0",
        ANSWER,
    )
    .await;
}

#[tokio::test]
async fn namespace_stars_drop_ambiguity_at_each_level_but_named_links_reject_it() {
    const D: &str = "export * from './d.mjs';";
    const CD: &str = "export * from './c.mjs'; export * from './d.mjs';";
    const BD: &str = "export * from './b.mjs'; export * from './d.mjs';";
    let c = ("c", "export const n=40");
    let d = ("d", "export const n=2");
    for (a, b, expected) in [
        (BD, CD, "2"),
        ("export * from './d.mjs'; export * from './b.mjs'", CD, "2"),
        (BD, "export * from './d.mjs'; export * from './c.mjs'", "2"),
        (BOTH, CD, "40"),
        (STAR, CD, "42"),
        (CD, D, "42"),
        (BD, D, "2"),
        (BD, "export * from './e.mjs'", "2"),
        (BD, "export * from './a.mjs'; export * from './e.mjs'", "2"),
        (BD, "export * from './a.mjs'; export * from './c.mjs'", "42"),
        (
            "export * from './b.mjs'; export {n} from './c.mjs'",
            CD,
            "40",
        ),
    ] {
        let files = [("a", a), ("b", b), c, d, ("e", CD)];
        check(
            &files,
            NS,
            "Object.keys(ns).join(',')===('n' in ns?'n':'') ? ns.n ?? 42 : 0",
            Ok(expected),
        )
        .await;
    }
    // c and d form a conflicting cycle. Traversing d first establishes
    // c's binding from x, even if the first runtime read is of c.
    check(
        &[
            ("a", "export * from './d.mjs'"),
            ("d", "export * from './y.mjs'; export * from './c.mjs'"),
            ("c", "export * from './d.mjs'; export * from './x.mjs'"),
            ("x", "export const n=42"),
            ("y", "export const n=2"),
        ],
        "import * as a from './a.mjs'; import * as c from './c.mjs'",
        "c.n && !('n' in a) ? c.n : 0",
        ANSWER,
    )
    .await;
    for a in [BD, "export * from './d.mjs'; export * from './b.mjs'"] {
        check(
            &[("a", a), ("b", CD), c, d],
            "import {n} from './a.mjs'",
            "n",
            SYNTAX,
        )
        .await;
    }
}

// The same graph can expose a different cell if a namespace request runs
// before its component has finished linking. Compare the top-level snapshot,
// keys and descriptor with a second read from the strategy callback.
async fn cycle_view(files: &[(&str, &str)], expected: &str) {
    check(
        files,
        r#"import * as a from './a.mjs';
           const inspect=()=>JSON.stringify([a.n??42,'n' in a,Object.keys(a),
               Object.getOwnPropertyDescriptor(a,'n')?.value]);
           const before=inspect()"#,
        "before===inspect()?before:'changed'",
        Ok(expected),
    )
    .await;
}

#[tokio::test]
async fn namespace_requests_follow_component_pop_order_before_parent_links() {
    const PICK: &str = "import * as a from './a.mjs'; const before=a.n??42";
    const NAMED: &str = "import {n} from './a.mjs'";
    const TWO: &str = r#"[2,true,["n","readu","readv"],2]"#;
    const OVERRIDE: &str = "export {n} from './y.mjs'";
    let y = ("y", "export const n=2");
    let z = ("z", "export const n=40");

    // select, orig, loss-named, over. f requests b before d requests e.
    let mut loss = [
        ("a", "export * from './b.mjs'; export * from './y.mjs';"),
        ("b", "export * from './e.mjs'; export * from './f.mjs'"),
        ("e", "export * from './d.mjs'; export * from './a.mjs'"),
        (
            "d",
            "import * as u from './e.mjs'; export function readu(){return u.n}",
        ),
        (
            "f",
            "import * as v from './b.mjs'; export function readv(){return v.n}
               export * from './z.mjs'",
        ),
        y,
        z,
    ];
    check(&loss, PICK, "before", Ok("2")).await;
    cycle_view(&loss, TWO).await;
    check(&loss, NAMED, "n", Ok("2")).await;
    let over = format!("{}{OVERRIDE}", loss[0].1);
    loss[0].1 = &over;
    cycle_view(&loss, TWO).await;

    // gain, gain-named, gain-reverse, gain-over. Swapping c's requests
    // changes which namespace is initialized first, before any value read.
    let mut gain = [
        ("a", "export * from './c.mjs'; export * from './y.mjs';"),
        ("c", "export * from './b.mjs'; export * from './d.mjs'"),
        (
            "b",
            "import * as u from './c.mjs'; export function readu(){return u.n}
               export * from './a.mjs'",
        ),
        (
            "d",
            "import * as v from './b.mjs'; export function readv(){return v.n}
               export * from './z.mjs'",
        ),
        y,
        z,
    ];
    cycle_view(&gain, r#"[42,false,["readu","readv"],null]"#).await;
    check(&gain, NAMED, "n", SYNTAX).await;
    let mut reverse = gain;
    reverse[1].1 = "export * from './d.mjs'; export * from './b.mjs'";
    cycle_view(&reverse, TWO).await;
    let over = format!("{}{OVERRIDE}", gain[0].1);
    gain[0].1 = &over;
    cycle_view(&gain, TWO).await;

    // flip, flip-pick, flip-named. The cell chosen through the back edge
    // must also win when the parent links an indirect export under an alias.
    let flip = [
        (
            "a",
            "import * as a0 from './a.mjs'; export function reada0(){return a0.n}
               export * from './b.mjs'; export * from './c.mjs'; export * from './d.mjs'",
        ),
        (
            "b",
            "import * as b0 from './b.mjs'; export function readb0(){return b0.n}
               export * from './d.mjs'",
        ),
        (
            "c",
            "import * as c0 from './a.mjs'; export function readc0(){return c0.n}
               export * from './y.mjs'; export * from './b.mjs'",
        ),
        (
            "d",
            "import * as d0 from './d.mjs'; export function readd0(){return d0.n}
               export * from './a.mjs'; export * from './z.mjs'; export * from './b.mjs'",
        ),
        y,
        z,
    ];
    cycle_view(
        &flip,
        r#"[40,true,["n","reada0","readb0","readc0","readd0"],40]"#,
    )
    .await;
    check(&flip, PICK, "before", Ok("40")).await;
    check(&flip, NAMED, "n", Ok("40")).await;
    let mut aliased = flip.to_vec();
    aliased.push(("relay", "export {n as value} from './a.mjs'"));
    check(
        &aliased,
        "import {value} from './relay.mjs'; import * as a from './a.mjs'",
        "a.reada0()===value ? value : 0",
        Ok("40"),
    )
    .await;
}

#[tokio::test]
async fn named_links_inside_cycle_precede_namespace_initialization() {
    let mut files = [
        ("a", "export * from './b.mjs'; export * from './y.mjs'"),
        (
            "b",
            "import * as ns from './a.mjs'; import {n as own} from './a.mjs';
               export function read(){return [own,ns.n].join(',')}
               export * from './y.mjs'",
        ),
        ("y", "export let n=2; export function bump(){n++}"),
        ("z", "export const n=40"),
    ];
    check(&files, NS, "(ns.bump(),ns.read())", Ok("3,3")).await;
    files[1].1 = "import * as ns from './a.mjs'; import {n as own} from './a.mjs';
                  export function read(){return own+ns.n}
                  export * from './y.mjs'; export * from './z.mjs'";
    check(&files, NS, "ns.read()", SYNTAX).await;
}

// Inspect the same object during top-level evaluation and in on_start.
// An extensible proxy target or a stale descriptor must fail either check.
const INSPECT: &str = r#"
    function inspect(ns, names, key, value) {
        const d=Reflect.getOwnPropertyDescriptor(ns,key);
        return !Object.isExtensible(ns) && d && !d.configurable && d.writable && d.enumerable
            && d.value===value && Reflect.get(ns,key)===value && Reflect.has(ns,key)
            && !Reflect.deleteProperty(ns,key) && Reflect.deleteProperty(ns,'absent')
            && Object.keys(ns).join(',')===names && Reflect.ownKeys(ns).at(-1)===Symbol.toStringTag
            && ns[Symbol.toStringTag]==='Module' && Object.getPrototypeOf(ns)===null
            && Reflect.setPrototypeOf(ns,null) && !Reflect.setPrototypeOf(ns,{})
            && !Reflect.set(ns,key,value) && !Reflect.defineProperty(ns,'absent',{value})
            && !Reflect.defineProperty(ns,key,{configurable:true})
            && !Reflect.defineProperty(ns,key,{writable:false})
            && !Reflect.defineProperty(ns,key,{value:0})
            && Reflect.defineProperty(ns,key,{value}) && Reflect.preventExtensions(ns)
            && Object.isSealed(ns);
    }
    const before=verify();
"#;

#[tokio::test]
async fn attributed_json_has_a_default_cell_even_before_evaluation() {
    let json = ("data.json", r#"{"n":42,"extra":1,"__esModule":true}"#);
    let a = "export const n=42; export {default as x} from './data.json' with {type:'json'};
             export * from './data.json' with {type:'json'};
             export * as group from './data.json' with {type:'json'}";
    let imports = format!(
        "{NS}; import * as j from './data.json' with {{type:'json'}};
         function verify() {{
             return inspect(ns,'group,n,x','n',42) && inspect(ns,'group,n,x','x',j.default)
                 && inspect(j,'default','default',ns.x) && ns.group===j && ns.x.n===42;
         }} {INSPECT}"
    );
    check(
        &[("a", a), json],
        &imports,
        "before && verify() ? ns.n : 0",
        ANSWER,
    )
    .await;
    check(
        &[
            (
                "a",
                "import './b.mjs'; export {default as x} from './data.json' with {type:'json'}",
            ),
            (
                "b",
                "import * as ns from './a.mjs';
                 if(Object.isExtensible(ns) || Object.keys(ns).join()!=='x'
                 || Reflect.deleteProperty(ns,'x') || ns.x!==undefined) throw Error('early')",
            ),
            json,
        ],
        NS,
        "ns.x.n",
        ANSWER,
    )
    .await;
}

#[tokio::test]
async fn cjs_namespace_shape_is_final_on_first_read_including_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(
        root,
        "src/data.cjs",
        "module.exports={z:21}; module.exports['n'+'']=42; module.exports.a=21",
    );
    let entry = format!(
        "import * as ns from './a.mjs'; import * as c from './data.cjs';
         import obj from './data.cjs';
         function verify() {{
             return inspect(c,'a,default,n,z','n',obj.n) && c.default===obj &&
                 inspect(ns,'a,alias,n,obj,z','n',obj.n) && ns.alias===obj.n && ns.obj===obj;
         }}
         {INSPECT}
         obj.n++;
         export default {{on_start(ctx){{ctx.log(String(before && verify() ? ns.n-1 : 0))}}}}"
    );
    put(
        root,
        "src/a.mjs",
        "export {n as alias,default as obj} from './data.cjs'; export * from './data.cjs'",
    );
    assert_eq!(
        run_bundle(root, &entry, Tier::Standard).await.unwrap(),
        ["42"]
    );

    for export in [
        "export * from './data.cjs'",
        "export {n} from './data.cjs'",
        "export {default as n} from './data.cjs'",
    ] {
        put(
            root,
            "src/a.mjs",
            &format!("import './early.mjs'; {export}"),
        );
        put(
            root,
            "src/early.mjs",
            "import * as ns from './a.mjs';
             if(Object.isExtensible(ns) || Reflect.deleteProperty(ns,'n') ||
                Object.getOwnPropertyDescriptor(ns,'n').configurable ||
                !Object.keys(ns).includes('n')) throw Error('early');
             export const early=ns",
        );
        let src = "import * as ns from './a.mjs'; import {early} from './early.mjs';
                   export default {on_start(ctx){ctx.log(String(early===ns ? ns.n.n??ns.n : 0))}}";
        assert_eq!(run_bundle(root, src, Tier::Standard).await.unwrap(), ["42"]);
    }
    // An early read that runs CJS can synchronously come back via require.
    put(
        root,
        "src/a.mjs",
        "import './early.mjs'; export {n} from './data.cjs'",
    );
    put(
        root,
        "src/data.cjs",
        "exports.n=42; exports.ref=require('./a.mjs')",
    );
    let src = "import * as ns from './a.mjs'; import obj from './data.cjs';
               export default {on_start(ctx){ctx.log(String(obj.ref===ns ? ns.n : 0))}}";
    assert_eq!(run_bundle(root, src, Tier::Standard).await.unwrap(), ["42"]);
}

#[tokio::test]
async fn only_cjs_paths_defer_missing_names_until_evaluation() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(root, "src/c.cjs", "module.exports={z:1, a:20}");
    put(
        root,
        "src/bridge.mjs",
        "export * from './c.cjs'; export {default as obj} from './c.cjs'; export const mid=2",
    );
    put(root, "src/alias.mjs", "export {a as v} from './bridge.mjs'");
    let entry = r#"
        import {v} from './alias.mjs';
        import {obj} from './bridge.mjs';
        import * as ns from './bridge.mjs';
        import direct,{a} from './c.cjs';
        export default {on_start(ctx){
            if(obj!==direct || Object.keys(ns).join(',')!=='a,mid,obj,z') throw Error('CJS');
            ctx.log(String(v+a+ns.mid))
        }}
    "#;
    assert_eq!(
        run_bundle(root, entry, Tier::Standard).await.unwrap(),
        ["42"]
    );
    put(root, "src/c.cjs", "throw Error('executed before linking')");
    put(root, "src/other.mjs", "export {v} from './bridge.mjs'");
    for (bad, binding) in [
        ("export * from './c.cjs'", "v"),
        (
            "export * from './c.cjs'; export {v} from './other.mjs'",
            "{v}",
        ),
    ] {
        put(root, "src/bridge.mjs", bad);
        let entry = format!(
            "import v0 from './c.cjs'; import {binding} from './bridge.mjs'; export default {{on_start(){{return v ?? v0}}}}"
        );
        let err = run_bundle(root, &entry, Tier::Standard).await.unwrap_err();
        assert!(err.contains("SyntaxError"), "{err}");
    }
}

#[tokio::test]
async fn unused_value_imports_still_evaluate_but_types_do_not() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(
        root,
        "src/state.ts",
        "export let n=41; export function inc(){n++}",
    );
    put(
        root,
        "src/dep.ts",
        "import {inc} from './state'; inc(); export const unused=1",
    );
    let source = r#"
        import {unused} from './dep';
        import {n, type A, B} from './state';
        import type {C} from './missing';
        import {type D} from './missing';
        import {E} from './missing';
        export default {on_start(ctx:A & B & C & D & E){ctx.log(String(n))}}
    "#;
    assert_eq!(
        run_bundle(root, source, Tier::Standard).await.unwrap(),
        ["42"]
    );
}

#[tokio::test]
async fn folded_declarations_and_generated_names_in_esm_and_cjs() {
    let dead = r#"
        let calls=0; function side(){calls++; return 11}
        function inner(){
            let l=1,m=2,n=3;
            if(typeof process!=='undefined'){
                for(var {x:k=side(),y:[w]} of []){var j=side()}
                for(var key in {}){var q=side()}
                do{var u=side()}while(false);
                try {var [r,...t]=[side()]} catch(error) {var z=side()} finally {var b=side()}
                switch(1){case 1: var e=side()}
                function nested(){var l=side()} const arr=()=>{var m=side()}; class T {static {var n=side()}}
            } else if(false){var hidden=side()}
            return [k,w,j,key,q,u,r,t,z,b,e,hidden].every(x=>x===undefined)&&l+m+n===6&&calls===0?42:0
        }"#;
    check(&[], dead, "inner()", ANSWER).await;
    check(
        &[("a", "export const v=40")],
        r#"import {v} from './a.mjs';
            const __velo_api=1,__velo_exports=2,__velo_default=3,__velo1_require=4,\u005f_velo2_default=5;
            function f(__velo_dep0){const __velo3_dep0=0;return v+__velo_exports}"#,
        "typeof __velo4_registry==='undefined' && typeof __velo_registry==='undefined'?f(0):0",
        ANSWER,
    ).await;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    put(
        root,
        "node_modules/calc/package.json",
        r#"{"main":"./index.cjs","version":"1.0.1"}"#,
    );
    put(
        root,
        "node_modules/calc/helper.cjs",
        "const module=41;exports.n=module",
    );
    for module in [
        &format!("{dead}\nmodule.exports=inner()"),
        r#"const exports=1,__velo_require=0,\u005f_velo1_require=0;
           function f(__velo2_require){return require('./helper.cjs').n+exports}
           module.exports=f(0)"#,
        "function f(require){return require('inner')} module.exports=f(x=>42);",
    ] {
        put(root, "node_modules/calc/index.cjs", module);
        let entry = "import v from 'calc';export default {on_start(ctx){ctx.log(String(v))}}";
        assert_eq!(
            run_bundle(root, entry, Tier::Standard).await.unwrap(),
            ["42"]
        );
    }
}
