// SPDX-License-Identifier: MIT OR Apache-2.0
//! Fold only side-effect-free feature probes. Binding resolution precedes
//! folding so a local parameter called "process" keeps its real semantics.
use super::{SDK_IMPORT, TESTING};
use oxc::{
    allocator::{Allocator, TakeIn},
    ast::{AstBuilder, AstKind, ast::*},
    ast_visit::{Visit, VisitMut, walk_mut},
    parser::Parser,
    semantic::{IsGlobalReference, Scoping, Semantic, SemanticBuilder},
    span::{GetSpan, SourceType, Span},
};

const IMPORT: &str = "ERR_SANDBOX_FORBIDDEN_IMPORT";
const NATIVE: &str = "ERR_SANDBOX_NATIVE_OR_WASM";
const DYNAMIC: &str = "ERR_SANDBOX_DYNAMIC_CODE";
const ASYNC: &str = "ERR_SANDBOX_ASYNC_OR_IO";
const GLOBAL: &str = "ERR_SANDBOX_FORBIDDEN_GLOBAL";
const CLOCK: &str = "ERR_SANDBOX_NONDETERMINISTIC_CLOCK";
const TEST: &str = "ERR_SANDBOX_TEST_ONLY_IMPORT";

fn blocked(name: &str) -> Option<&'static str> {
    Some(match name {
        "WebAssembly" | "SharedArrayBuffer" | "Atomics" | "ShadowRealm" | "Worker" => NATIVE,
        "eval" | "Function" => DYNAMIC,
        "setTimeout" | "setInterval" | "setImmediate" | "queueMicrotask" | "fetch"
        | "XMLHttpRequest" | "WebSocket" | "EventSource" => ASYNC,
        "Deno" | "process" | "Buffer" | "__dirname" | "__filename" | "global" | "console"
        | "window" | "document" | "Bun" => GLOBAL,
        _ => return None,
    })
}

pub(crate) fn specifier(s: &str, test: bool, bundle: bool) -> Option<&'static str> {
    if s == SDK_IMPORT || (s == TESTING && test) {
        return None;
    }
    if s == TESTING {
        return Some(TEST);
    }
    if [".node", ".wasm", ".dll", ".so", ".dylib"]
        .iter()
        .any(|suffix| s.to_ascii_lowercase().ends_with(suffix))
    {
        return Some(NATIVE);
    }
    if bundle
        || s.contains([':', '\\', '\0'])
        || s.starts_with('/')
        || s.starts_with("@velo/strategy-sdk/")
        || matches!(
            s.split('/').next()?,
            "fs" | "net"
                | "http"
                | "https"
                | "http2"
                | "dgram"
                | "tls"
                | "dns"
                | "child_process"
                | "worker_threads"
                | "cluster"
                | "os"
                | "process"
                | "crypto"
                | "stream"
                | "zlib"
                | "vm"
                | "v8"
                | "inspector"
                | "perf_hooks"
                | "async_hooks"
                | "readline"
                | "repl"
                | "tty"
                | "module"
                | "path"
                | "url"
                | "util"
                | "querystring"
                | "buffer"
                | "events"
                | "timers"
                | "diagnostics_channel"
                | "assert"
                | "wasi"
                | "sqlite"
                | "console"
                | "constants"
                | "domain"
                | "punycode"
                | "string_decoder"
                | "sys"
                | "trace_events"
                | "test"
                | "sea"
        )
    {
        return Some(IMPORT);
    }
    None
}

struct Fold<'s, 'a> {
    ast: AstBuilder<'a>,
    scope: &'s Scoping,
}

fn truth(e: &Expression) -> Option<bool> {
    match e.get_inner_expression() {
        Expression::BooleanLiteral(b) => Some(b.value),
        Expression::StringLiteral(s) => Some(!s.value.is_empty()),
        Expression::UnaryExpression(u) if u.operator.as_str() == "!" => Some(!truth(&u.argument)?),
        Expression::BinaryExpression(b) if b.operator.is_equality() => {
            let (Expression::StringLiteral(x), Expression::StringLiteral(y)) = (
                b.left.get_inner_expression(),
                b.right.get_inner_expression(),
            ) else {
                return None;
            };
            Some((x.value == y.value) != b.operator.as_str().starts_with('!'))
        }
        _ => None,
    }
}

// VarDeclaredNames of the discarded statement. Walking statements also
// reaches loop headers and catch/finally blocks. Expressions cannot contain
// escaping vars, and function bodies and class static blocks have own scopes.
struct Hoisted<'a> {
    ast: AstBuilder<'a>,
    declarations: oxc::allocator::Vec<'a, VariableDeclarator<'a>>,
}

impl<'a> Visit<'a> for Hoisted<'a> {
    fn visit_expression(&mut self, _: &Expression<'a>) {}
    fn visit_function(&mut self, _: &Function<'a>, _: oxc::syntax::scope::ScopeFlags) {}
    fn visit_class(&mut self, _: &Class<'a>) {}

    fn visit_variable_declaration(&mut self, decl: &VariableDeclaration<'a>) {
        if decl.kind == VariableDeclarationKind::Var {
            for var in &decl.declarations {
                for id in var.id.get_binding_identifiers() {
                    let pattern = self.ast.binding_pattern(
                        self.ast
                            .binding_pattern_kind_binding_identifier(id.span, id.name),
                        oxc::ast::NONE,
                        false,
                    );
                    self.declarations.push(
                        self.ast
                            .variable_declarator(id.span, decl.kind, pattern, None, false),
                    );
                }
            }
        }
    }
}

impl<'a> VisitMut<'a> for Fold<'_, 'a> {
    fn visit_expression(&mut self, e: &mut Expression<'a>) {
        walk_mut::walk_expression(self, e);
        match e {
            Expression::UnaryExpression(u) if u.operator.as_str() == "typeof" => {
                // Only fold bare, unbound names. Reading a member can invoke a getter.
                if let Expression::Identifier(id) = u.argument.get_inner_expression()
                    && id.is_global_reference(self.scope)
                    && blocked(&id.name).is_some()
                    && blocked(&id.name) != Some(DYNAMIC)
                {
                    *e = self
                        .ast
                        .expression_string_literal(u.span, "undefined", None);
                }
            }
            Expression::LogicalExpression(l) if l.operator.as_str() != "??" => {
                if let Some(v) = truth(&l.left) {
                    *e = if v == (l.operator.as_str() == "&&") {
                        l.right.take_in(self.ast)
                    } else {
                        l.left.take_in(self.ast)
                    };
                }
            }
            Expression::ConditionalExpression(c) => {
                if let Some(v) = truth(&c.test) {
                    *e = if v {
                        c.consequent.take_in(self.ast)
                    } else {
                        c.alternate.take_in(self.ast)
                    }
                }
            }
            _ => {}
        }
    }
    fn visit_statement(&mut self, s: &mut Statement<'a>) {
        walk_mut::walk_statement(self, s);
        if let Statement::IfStatement(i) = s
            && let Some(v) = truth(&i.test)
        {
            let ast = self.ast;
            let then = i.consequent.take_in(ast);
            let otherwise = i
                .alternate
                .take()
                .unwrap_or_else(|| ast.statement_empty(i.span));
            let (live, dead) = if v {
                (then, otherwise)
            } else {
                (otherwise, then)
            };
            let mut vars = Hoisted {
                ast,
                declarations: ast.vec(),
            };
            vars.visit_statement(&dead);
            *s = if vars.declarations.is_empty() {
                live
            } else {
                let decl = ast.declaration_variable(
                    dead.span(),
                    VariableDeclarationKind::Var,
                    vars.declarations,
                    false,
                );
                ast.statement_block(i.span, ast.vec_from_array([decl.into(), live]))
            };
        }
    }
}

pub fn fold<'a>(ast: AstBuilder<'a>, scope: &Scoping, program: &mut Program<'a>) {
    Fold { ast, scope }.visit_program(program);
}

pub fn location(source: &str, span: Span) -> usize {
    1 + source.as_bytes()[..span.start as usize]
        .iter()
        .filter(|b| **b == b'\n')
        .count()
}

fn computed_key<'a>(member: &ComputedMemberExpression<'a>) -> Option<&'a str> {
    match member.expression.get_inner_expression() {
        Expression::StringLiteral(s) => Some(s.value.as_str()),
        Expression::TemplateLiteral(t) => t.single_quasi().map(|s| s.as_str()),
        _ => None,
    }
}

fn member_key<'a>(member: &MemberExpression<'a>) -> Option<&'a str> {
    match member {
        MemberExpression::ComputedMemberExpression(m) => computed_key(m),
        _ => member.static_property_name(),
    }
}

fn global(mut e: &Expression, mut name: &str, scope: &Scoping) -> bool {
    // get_member_expr also unwraps parentheses and optional member chains.
    // Every qualifier must be globalThis, rooted at an unshadowed binding.
    while let Some(m) = e.get_member_expr() {
        if member_key(m) != Some(name) {
            return false;
        }
        e = m.object();
        name = "globalThis";
    }
    e.get_inner_expression()
        .is_global_reference_name(name, scope)
}

fn async_function(expr: &Expression, sem: &Semantic) -> bool {
    let expr = expr.get_inner_expression();
    if let Expression::Identifier(id) = expr
        && let Some(reference) = id.reference_id.get()
        && let Some(symbol) = sem.scoping().get_reference(reference).symbol_id()
    {
        match sem.symbol_declaration(symbol).kind() {
            AstKind::Function(f) => return f.r#async,
            AstKind::VariableDeclarator(v) => {
                return v
                    .init
                    .as_ref()
                    .is_some_and(|e| is_async_literal(e.get_inner_expression()));
            }
            _ => {}
        }
    }
    is_async_literal(expr)
}

fn is_async_literal(expr: &Expression) -> bool {
    match expr {
        Expression::FunctionExpression(f) => f.r#async,
        Expression::ArrowFunctionExpression(f) => f.r#async,
        _ => false,
    }
}

fn member(object: &Expression, name: &str, scope: &Scoping) -> Option<&'static str> {
    if let Some(code) = blocked(name)
        && global(object, "globalThis", scope)
    {
        return Some(code);
    }
    if name == "now" && (global(object, "Date", scope) || global(object, "performance", scope)) {
        return Some(CLOCK);
    }
    if name == "resolve" && matches!(object, Expression::MetaProperty(_)) {
        return Some(DYNAMIC);
    }
    if name == "resolvedOptions" {
        let callee = match object.get_inner_expression() {
            Expression::CallExpression(c) => &c.callee,
            Expression::NewExpression(c) => &c.callee,
            Expression::ChainExpression(chain) => match &chain.expression {
                ChainElement::CallExpression(c) => &c.callee,
                _ => return None,
            },
            _ => return None,
        };
        if let Some(m) = callee.get_member_expr()
            && global(m.object(), "Intl", scope)
            && member_key(m) == Some("DateTimeFormat")
        {
            return Some(CLOCK);
        }
    }
    None
}

#[derive(Default)]
pub struct Report {
    pub warnings: Vec<String>,
    pub requires: Vec<(Span, String)>,
    pub cjs: bool,
}

pub fn inspect(
    sem: &Semantic,
    source: &str,
    file: &str,
    bundle: bool,
    test: bool,
) -> Result<Report, String> {
    let scope = sem.scoping();
    let mut report = Report::default();
    for node in sem.nodes().iter() {
        let span = node.kind().span();
        let parent = sem.nodes().parent_kind(node.id());
        let import = |s: &str| specifier(s, test, bundle);
        let code = match node.kind() {
            AstKind::ImportDeclaration(i) => import(&i.source.value),
            AstKind::ExportNamedDeclaration(i) => i.source.as_ref().and_then(|s| import(&s.value)),
            AstKind::ExportAllDeclaration(i) => import(&i.source.value),
            AstKind::ImportExpression(_) | AstKind::WithStatement(_) => Some(DYNAMIC),
            AstKind::AwaitExpression(_)
            | AstKind::ForOfStatement(ForOfStatement { r#await: true, .. })
                if !sem.nodes().ancestors(node.id()).any(|n| {
                    matches!(
                        n.kind(),
                        AstKind::Function(_) | AstKind::ArrowFunctionExpression(_)
                    )
                }) =>
            {
                Some(ASYNC)
            }
            AstKind::Function(f)
                if f.r#async && f.id.as_ref().is_some_and(|id| id.name.starts_with("on_")) =>
            {
                Some(ASYNC)
            }
            AstKind::ObjectProperty(p)
                if p.key.static_name().is_some_and(|n| n.starts_with("on_"))
                    && async_function(&p.value, sem) =>
            {
                Some(ASYNC)
            }
            AstKind::MethodDefinition(m)
                if m.value.r#async && m.key.static_name().is_some_and(|n| n.starts_with("on_")) =>
            {
                Some(ASYNC)
            }
            AstKind::IdentifierReference(id) if id.is_global_reference(scope) => {
                match id.name.as_str() {
                    "require" if !matches!(parent,AstKind::CallExpression(c) if c.callee.span()==id.span) => {
                        Some(DYNAMIC)
                    }
                    "module" | "exports" => {
                        report.cjs = true;
                        None
                    }
                    name => blocked(name),
                }
            }
            AstKind::NewExpression(n)
                if global(&n.callee, "Date", scope) && n.arguments.is_empty() =>
            {
                Some(CLOCK)
            }
            AstKind::CallExpression(c) if global(&c.callee, "Date", scope) => Some(CLOCK),
            AstKind::CallExpression(c) if c.callee.is_global_reference_name("require", scope) => {
                if let [Argument::StringLiteral(s)] = c.arguments.as_slice() {
                    report.cjs = true;
                    report.requires.push((span, s.value.to_string()));
                    import(&s.value)
                } else {
                    Some(DYNAMIC)
                }
            }
            AstKind::StaticMemberExpression(m) => member(&m.object, &m.property.name, scope),
            AstKind::ComputedMemberExpression(m) => {
                computed_key(m).and_then(|p| member(&m.object, p, scope))
            }
            AstKind::CallExpression(c) => {
                if let Some(m) = c.callee.get_member_expr()
                    && let Some(key) = member_key(m)
                {
                    let warning = match key {
                        "random" if global(m.object(), "Math", scope) => {
                            Some("Math.random(): seeded in backtests, V8 PRNG in live trading")
                        }
                        "getHours" | "getMinutes" | "getSeconds" | "getDay" | "getFullYear"
                        | "getMonth" | "getDate" | "getTimezoneOffset" | "toLocaleString"
                        | "getMilliseconds" | "getYear" | "toDateString" | "toTimeString"
                        | "setDate" | "setFullYear" | "setMonth" | "setHours" | "setMinutes"
                        | "setSeconds" | "setMilliseconds" | "toLocaleDateString"
                        | "toLocaleTimeString" => Some("local time zone; prefer UTC methods"),
                        _ => None,
                    };
                    if let Some(msg) = warning {
                        report
                            .warnings
                            .push(format!("{file}:{}: {key}: {msg}", location(source, span)));
                    }
                }
                None
            }
            _ => None,
        };
        if let Some(code) = code {
            let hint = match code {
                CLOCK => "use event.ts_event or now_ms",
                GLOBAL => "use ctx.log for logging",
                _ => "use static imports and synchronous pure JS",
            };
            let snippet = span
                .source_text(source)
                .chars()
                .take(100)
                .collect::<String>();
            return Err(format!(
                "{code}: {file}:{}: {snippet} ({hint})",
                location(source, span)
            ));
        }
    }
    Ok(report)
}

pub fn bundle(source: &str, test: bool) -> Result<Vec<String>, String> {
    let alloc = Allocator::default();
    let parsed = Parser::new(&alloc, source, SourceType::mjs()).parse();
    if let Some(err) = parsed.errors.first() {
        return Err(format!("invalid bundle: {err}"));
    }
    // Only the builder emits folded code. V8 loads these bytes verbatim,
    // so no part of the input may be discarded during verification.
    let analysis = SemanticBuilder::new()
        .with_check_syntax_error(true)
        .build(&parsed.program);
    let report = inspect(&analysis.semantic, source, "bundle", true, test)?;
    if let Some(err) = analysis.errors.first() {
        return Err(format!("invalid bundle: {err}"));
    }
    Ok(report.warnings)
}
