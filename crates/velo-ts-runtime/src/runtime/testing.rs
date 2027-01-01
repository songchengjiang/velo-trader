// SPDX-License-Identifier: LGPL-3.0-or-later
//! One ephemeral guarded isolate per test file. Only the test loader exposes the harness.
use super::*;
use serde::Deserialize;
use serde_json::json;
use std::time::{Duration, Instant};
use velo_command::sdk_assets::{SDK_TESTING, SDK_VERSION};

#[derive(Deserialize)]
struct Startup {
    session: Session,
    declaration: StrategyIndicatorSubscriptions,
    bar_type: Option<BarType>,
    indicator_bars: BTreeMap<String, BarType>,
}
struct Harness {
    session: Session,
    native: NativeIndicators,
    schema: BTreeMap<String, StrategyParamSpec>,
    defaults: BTreeMap<String, Value>,
}
fn harness(state: &mut OpState, id: u32) -> Result<&mut Harness, JsErrorBox> {
    state
        .borrow_mut::<Vec<Harness>>()
        .get_mut(id as usize)
        .ok_or_else(|| JsErrorBox::type_error("invalid harness"))
}
fn parse<T: serde::de::DeserializeOwned>(s: &str) -> Result<T, JsErrorBox> {
    serde_json::from_str(s).map_err(|e| JsErrorBox::type_error(e.to_string()))
}

#[op2(fast)]
fn op_test_init(
    state: &mut OpState,
    #[string] startup: &str,
    #[string] native: &str,
    #[string] params: &str,
) -> Result<u32, JsErrorBox> {
    let all = state.borrow_mut::<Vec<Harness>>();
    if all.len() >= 64 {
        return Err(JsErrorBox::type_error("too many harnesses"));
    }
    let Startup {
        session,
        declaration,
        bar_type,
        indicator_bars,
    } = parse(startup)?;
    let table = build_bar_type_table(bar_type, &indicator_bars);
    session
        .validate_start(&declaration, bar_type, &indicator_bars, &table)
        .map_err(JsErrorBox::type_error)?;
    let declarations = parse(native)?;
    IndicatorRegistry::validate_declarations(&declarations).map_err(JsErrorBox::type_error)?;
    let native = bind_native(&session, declarations, bar_type, &indicator_bars)
        .map_err(JsErrorBox::type_error)?;
    let (schema, defaults) =
        validate_param_schema(parse(params)?).map_err(JsErrorBox::type_error)?;
    all.push(Harness {
        session,
        native,
        schema,
        defaults,
    });
    Ok(all.len() as u32 - 1)
}

#[op2]
#[serde]
fn op_test_params(
    state: &mut OpState,
    id: u32,
    #[string] raw: &str,
) -> Result<BTreeMap<String, Value>, JsErrorBox> {
    let h = harness(state, id)?;
    let updates: BTreeMap<String, Value> = parse(raw)?;
    if updates.is_empty() {
        return Ok(h.defaults.clone());
    }
    validate_param_updates(&h.schema, &h.defaults, &updates).map_err(JsErrorBox::type_error)
}

#[op2]
#[serde]
fn op_test_read(
    state: &mut OpState,
    id: u32,
    #[string] alias: &str,
) -> Result<Option<Value>, JsErrorBox> {
    let native = &harness(state, id)?.native;
    let key = native
        .aliases
        .get(alias)
        .ok_or_else(|| JsErrorBox::type_error("unknown indicator"))?;
    native.registry.get(*key).map_err(JsErrorBox::type_error)
}

#[op2]
#[serde]
fn op_test_trade(
    state: &mut OpState,
    id: u32,
    #[buffer] bytes: &[u8],
) -> Result<serde_json::Value, JsErrorBox> {
    let session = &harness(state, id)?.session;
    let action = decode_trade_action_binary(bytes, session)
        .map_err(|e| JsErrorBox::type_error(e.to_string()))?;
    if !session.authorize(&action.trade) {
        return Err(JsErrorBox::type_error("unauthorized_instrument"));
    }
    let mut trade = json!(action.trade);
    trade["cloid"] = json!(action.cloid);
    Ok(trade)
}

#[op2(fast)]
fn op_test_market(
    state: &mut OpState,
    id: u32,
    #[string] kind: &str,
    #[string] event: &str,
) -> Result<(), JsErrorBox> {
    let native = &mut harness(state, id)?.native;
    if native.aliases.is_empty() {
        return Ok(());
    }
    let mut data: Value = parse(event)?;
    // The SDK uses milliseconds and numbers, Nautilus wire data uses nanos and fixed point strings.
    fn normalize(row: &mut Value) {
        for k in ["ts_event", "ts_init"] {
            if let Some(ms) = row[k].as_u64() {
                row[k] = json!(ms.saturating_mul(1_000_000));
            }
        }
        for k in [
            "open",
            "high",
            "low",
            "close",
            "volume",
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "price",
            "size",
        ] {
            if row[k].is_number() {
                row[k] = json!(row[k].to_string());
            }
        }
    }
    normalize(&mut data);
    if let Some(deltas) = data.get_mut("deltas").and_then(Value::as_array_mut) {
        for delta in deltas {
            normalize(delta);
            normalize(&mut delta["order"]);
        }
    }
    let raw = data.to_string();
    match kind {
        "bar" => native.registry.update(Input::Bar(&parse(&raw)?)),
        "quote" => native.registry.update(Input::Quote(&parse(&raw)?)),
        "trade" => native.registry.update(Input::Trade(&parse(&raw)?)),
        "book_deltas" => native.registry.update(Input::BookDeltas(&parse(&raw)?)),
        _ => Err("unknown market event".into()),
    }
    .map_err(JsErrorBox::type_error)
}
deno_core::extension!(
    test_ops,
    ops = [
        op_test_init,
        op_test_market,
        op_test_read,
        op_test_trade,
        op_test_params
    ]
);

struct TestLoader(StrategyLoader, String);
const TESTING: &str = "velo:testing";
impl ModuleLoader for TestLoader {
    fn resolve(&self, s: &str, r: &str, k: ResolutionKind) -> Result<ModuleSpecifier, JsErrorBox> {
        if matches!(k, ResolutionKind::Import) && s == "@velo/strategy-sdk/testing" {
            return ModuleSpecifier::parse(TESTING).map_err(|e| JsErrorBox::generic(e.to_string()));
        }
        self.0.resolve(s, r, k)
    }
    fn load(
        &self,
        s: &ModuleSpecifier,
        r: Option<&ModuleLoadReferrer>,
        o: ModuleLoadOptions,
    ) -> ModuleLoadResponse {
        if s.as_str() == TESTING {
            return ModuleLoadResponse::Sync(Ok(ModuleSource::new(
                ModuleType::JavaScript,
                ModuleSourceCode::String(self.1.clone().into()),
                s,
                None,
            )));
        }
        self.0.load(s, r, o)
    }
}

#[derive(Deserialize)]
pub struct TestFile {
    code: String,
    sha256: String,
    map: String,
    filter: String,
    timeout_ms: u64,
    bail: bool,
}

fn eval(js: &mut JsRuntime, expr: String) -> Result<String, String> {
    let result = js
        .execute_script("velo:test", expr)
        .map_err(|e| e.to_string())?;
    deno_core::scope!(scope, js);
    let local = v8::Local::new(scope, result);
    Ok(local.to_rust_string_lossy(scope))
}

pub async fn run(file: TestFile) -> Result<Vec<Value>, String> {
    let header =
        velo_strategy_bundler::verify_test_bundle(file.code.as_bytes(), &file.sha256, SDK_VERSION)?;
    let mut config = RuntimeGuardConfig::default().with_bundle_tier(header.tier);
    config.callback_timeout = Duration::from_millis(file.timeout_ms.clamp(1, 60000));
    crate::init_platform();
    let budget = MemoryBudget::new(config.buffer_limit_bytes, config.heap_limit_bytes);
    let loader = TestLoader(
        StrategyLoader {
            sdk: transpiled_sdk()?,
        },
        transpile(Path::new("testing.ts"), SDK_TESTING, false)?,
    );
    let raw = JsRuntime::try_new(RuntimeOptions {
        extensions: vec![test_ops::init()],
        module_loader: Some(Rc::new(loader)),
        create_params: Some(
            v8::CreateParams::default()
                .heap_limits(0, config.heap_limit_bytes)
                .array_buffer_allocator(budget.allocator()),
        ),
        ..Default::default()
    })
    .map_err(|e| e.to_string())?;
    let mut rt = GuardedJsRuntime::new(raw, Some(&config), budget)?;
    rt.sourcemap = Some(Arc::new(LazyMap::inline(&file.map)?));
    let names: Vec<String> = rt
        .run(true, async move |js| {
            js.op_state().borrow_mut().put(Vec::<Harness>::new());
            // Capture only test operations before bootstrap removes Deno.
            eval(
                js,
                "globalThis.__veloHistorical=true;globalThis.__testOps=Deno.core.ops;".into(),
            )?;
            eval(js, format!("globalThis.__dispatcher={BOOTSTRAP}"))?;
            eval(js, include_str!("test_runner.js").into())?;
            {
                deno_core::scope!(scope, js);
                scope
                    .get_current_context()
                    .set_allow_generation_from_strings(false);
            }
            let spec = ModuleSpecifier::parse(STRATEGY_MODULE).map_err(|e| e.to_string())?;
            let id = js
                .load_main_es_module_from_code(&spec, file.code)
                .await
                .map_err(|e| e.to_string())?;
            let pending = js.mod_evaluate(id);
            js.with_event_loop_promise(pending, PollEventLoopOptions::default())
                .await
                .map_err(|e| e.to_string())?;
            serde_json::from_str(&eval(js, "__veloTests.names()".into())?)
                .map_err(|e| e.to_string())
        })
        .await?;
    let mut results = Vec::new();
    for (idx, name) in names.into_iter().enumerate() {
        if !name.contains(&file.filter) {
            continue;
        }
        let start = Instant::now();
        let result = rt
            .run(false, async |js| {
                eval(js, format!("__veloTests.run({idx})"))
            })
            .await;
        let error = result.err();
        let fault = rt.guard_fault().is_some();
        let logs = if fault {
            None
        } else {
            rt.run(false, async |js| eval(js, "__veloTests.logs()".into()))
                .await
                .ok()
                .and_then(|s| serde_json::from_str::<Vec<String>>(&s).ok())
        };
        results.push(json!({"name":name,"passed":error.is_none(),"duration_ms":start.elapsed().as_secs_f64()*1000.,"error":error,"logs":logs.unwrap_or_default()}));
        if fault || (file.bail && error.is_some()) {
            break;
        }
    }
    Ok(results)
}
