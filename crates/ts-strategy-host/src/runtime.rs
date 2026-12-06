use std::{path::Path, rc::Rc};

use deno_core::{
    JsRuntime, ModuleLoadOptions, ModuleLoadReferrer, ModuleLoadResponse, ModuleLoader,
    ModuleSource, ModuleSourceCode, ModuleSpecifier, ModuleType, PollEventLoopOptions,
    ResolutionKind, RuntimeOptions, serde_v8, v8,
};
use deno_error::JsErrorBox;
use nautilus_model::data::QuoteTick;
use oxc::{
    allocator::Allocator,
    codegen::Codegen,
    parser::Parser,
    semantic::SemanticBuilder,
    span::SourceType,
    transformer::{TransformOptions, Transformer},
};

const STRATEGY_MODULE: &str = "velo:strategy.ts";
const SDK_IMPORT: &str = "@velo/strategy-sdk";
const SDK_MODULE: &str = "velo:strategy-sdk";
const SDK_SOURCE: &str = include_str!("../../../packages/strategy-sdk/index.ts");
const BOOTSTRAP: &str = include_str!("bootstrap.js");
const HEAP_LIMIT_BYTES: usize = 64 * 1024 * 1024;

pub struct StrategyRuntime {
    invoke: v8::Global<v8::Function>,
    runtime: JsRuntime,
}

impl StrategyRuntime {
    pub async fn new(path: &Path, source: &str) -> Result<Self, String> {
        let source = transpile(path, source)?;
        let sdk = transpile(Path::new("strategy-sdk.ts"), SDK_SOURCE)?;
        let mut runtime = JsRuntime::try_new(RuntimeOptions {
            module_loader: Some(Rc::new(StrategyLoader { sdk })),
            create_params: Some(v8::CreateParams::default().heap_limits(0, HEAP_LIMIT_BYTES)),
            ..Default::default()
        })
        .map_err(|error| error.to_string())?;
        let bootstrap = runtime
            .execute_script("velo:bootstrap", BOOTSTRAP)
            .map_err(|error| error.to_string())?;
        let bootstrap = as_function(&mut runtime, bootstrap)?;

        let specifier =
            ModuleSpecifier::parse(STRATEGY_MODULE).map_err(|error| error.to_string())?;
        let entry = runtime
            .load_main_es_module_from_code(&specifier, source)
            .await
            .map_err(|error| error.to_string())?;
        let evaluation = runtime.mod_evaluate(entry);
        runtime
            .with_event_loop_promise(evaluation, PollEventLoopOptions::default())
            .await
            .map_err(|error| error.to_string())?;
        let namespace = runtime
            .get_module_namespace(entry)
            .map_err(|error| error.to_string())?;
        let namespace = {
            deno_core::scope!(scope, &mut runtime);
            let namespace = v8::Local::new(scope, namespace);
            v8::Global::new(scope, v8::Local::<v8::Value>::from(namespace))
        };
        let invoke = runtime
            .call_with_args(&bootstrap, &[namespace])
            .await
            .map_err(|error| error.to_string())?;
        let invoke = as_function(&mut runtime, invoke)?;
        Ok(Self { invoke, runtime })
    }

    pub async fn invoke(
        &mut self,
        hook: &str,
        quote: Option<&QuoteTick>,
    ) -> Result<Vec<String>, String> {
        let args = {
            deno_core::scope!(scope, &mut self.runtime);
            let hook = v8::String::new(scope, hook).ok_or("Could not allocate hook name")?;
            let quote = match quote {
                Some(quote) => serde_v8::to_v8(scope, quote).map_err(|error| error.to_string())?,
                None => v8::undefined(scope).into(),
            };
            [
                v8::Global::new(scope, v8::Local::<v8::Value>::from(hook)),
                v8::Global::new(scope, quote),
            ]
        };
        let result = self
            .runtime
            .call_with_args(&self.invoke, &args)
            .await
            .map_err(|error| error.to_string())?;
        deno_core::scope!(scope, &mut self.runtime);
        let logs = v8::Local::new(scope, result);
        serde_v8::from_v8(scope, logs).map_err(|error| error.to_string())
    }
}

fn as_function(
    runtime: &mut JsRuntime,
    value: v8::Global<v8::Value>,
) -> Result<v8::Global<v8::Function>, String> {
    deno_core::scope!(scope, runtime);
    let value = v8::Local::new(scope, value);
    let function = v8::Local::<v8::Function>::try_from(value).map_err(|error| error.to_string())?;
    Ok(v8::Global::new(scope, function))
}

fn transpile(path: &Path, source: &str) -> Result<String, String> {
    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts()).parse();
    if let Some(error) = parsed.errors.first() {
        return Err(format!("TypeScript parse error: {error}"));
    }
    let mut program = parsed.program;
    let analysis = SemanticBuilder::new()
        .with_check_syntax_error(true)
        .build(&program);
    if let Some(error) = analysis.errors.first() {
        return Err(format!("TypeScript syntax error: {error}"));
    }

    let result = Transformer::new(&allocator, path, &TransformOptions::default())
        .build_with_scoping(analysis.semantic.into_scoping(), &mut program);
    if let Some(error) = result.errors.first() {
        return Err(format!("TypeScript transform error: {error}"));
    }
    Ok(Codegen::new().build(&program).code)
}

struct StrategyLoader {
    sdk: String,
}

impl ModuleLoader for StrategyLoader {
    fn resolve(
        &self,
        specifier: &str,
        _referrer: &str,
        kind: ResolutionKind,
    ) -> Result<ModuleSpecifier, JsErrorBox> {
        let resolved = match (kind, specifier) {
            (ResolutionKind::MainModule, STRATEGY_MODULE) => STRATEGY_MODULE,
            (ResolutionKind::Import, SDK_IMPORT) => SDK_MODULE,
            _ => {
                return Err(JsErrorBox::generic(format!(
                    "Strategy import is not allowed: {specifier}"
                )));
            }
        };
        ModuleSpecifier::parse(resolved).map_err(|error| JsErrorBox::generic(error.to_string()))
    }

    fn load(
        &self,
        specifier: &ModuleSpecifier,
        _referrer: Option<&ModuleLoadReferrer>,
        _options: ModuleLoadOptions,
    ) -> ModuleLoadResponse {
        let result = if specifier.as_str() == SDK_MODULE {
            Ok(ModuleSource::new(
                ModuleType::JavaScript,
                ModuleSourceCode::String(self.sdk.clone().into()),
                specifier,
                None,
            ))
        } else {
            Err(JsErrorBox::generic("Unknown strategy module"))
        };
        ModuleLoadResponse::Sync(result)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        identifiers::InstrumentId,
        types::{Price, Quantity},
    };

    use super::*;

    #[tokio::test]
    async fn native_quote_keeps_exact_timestamps_in_typescript() {
        let source = r#"
            export default {
                on_quote(ctx, quote) {
                    ctx.log(JSON.stringify([quote.type, quote.ts_event, quote.ts_init]));
                },
            };
        "#;
        let tick = QuoteTick::new(
            InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            Price::from("44000.10"),
            Price::from("44000.20"),
            Quantity::from("0.00300"),
            Quantity::from("0.00400"),
            1_765_000_000_000_000_001u64.into(),
            1_765_000_000_000_000_002u64.into(),
        );
        let mut runtime = StrategyRuntime::new(Path::new("quote.ts"), source)
            .await
            .unwrap();
        let logs = runtime.invoke("on_quote", Some(&tick)).await.unwrap();
        assert_eq!(
            logs,
            [r#"["QuoteTick","1765000000000000001","1765000000000000002"]"#]
        );
    }
}
