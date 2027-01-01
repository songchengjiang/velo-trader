// SPDX-License-Identifier: MIT OR Apache-2.0
//! Lower ESM syntax while retaining original spans on the body handed to OXC.
//! Namespace objects exist before evaluation. Getters precede dependency
//! execution, and imported bindings are read from those objects, never copied.
use super::{audit::location, *};
use oxc::{
    allocator::Allocator,
    ast::{AstBuilder, ast::*},
    ast_visit::{VisitMut, walk_mut},
    codegen::{Codegen, CodegenOptions, CommentOptions},
    parser::Parser,
    semantic::{Scoping, SemanticBuilder, SymbolId},
    span::{SourceType, Span},
    transformer::{TransformOptions, Transformer},
};
use serde_json::json;
use std::collections::{HashMap, HashSet};

pub struct Module {
    pub params: String,
    pub prefix: String,
    pub code: String,
    pub map: Option<oxc_sourcemap::SourceMap>,
    pub cjs: bool,
    pub warnings: Vec<String>,
}

// Reserve entire generated identifier families, including in nested scopes
// where a rewritten import or require could otherwise be captured. Use OXC's
// decoded names, so Unicode escapes and free references count too.
#[derive(Default)]
pub struct Names(HashSet<String>);

impl Names {
    fn reserve(&mut self, scope: &Scoping) {
        for name in scope
            .symbol_names()
            .chain(scope.root_unresolved_references().keys().copied())
        {
            if let Some(rest) = name.strip_prefix("__velo")
                && let Some((suffix, _)) = rest.split_once('_')
                && suffix.bytes().all(|c| c.is_ascii_digit())
            {
                self.0.insert(suffix.to_owned());
            }
        }
    }

    pub fn prefix(&self) -> String {
        if !self.0.contains("") {
            return "__velo_".into();
        }
        let mut index = 1;
        while self.0.contains(&index.to_string()) {
            index += 1;
        }
        format!("__velo{index}_")
    }
}

struct Rewrite<'s, 'a> {
    ast: AstBuilder<'a>,
    scope: &'s Scoping,
    bindings: HashMap<SymbolId, (String, String)>,
    requires: HashMap<Span, String>,
    require: String,
}

impl<'a> VisitMut<'a> for Rewrite<'_, 'a> {
    fn visit_object_property(&mut self, p: &mut ObjectProperty<'a>) {
        if p.shorthand
            && let Expression::Identifier(i) = &p.value
            && let Some(r) = i.reference_id.get()
            && self
                .scope
                .get_reference(r)
                .symbol_id()
                .is_some_and(|s| self.bindings.contains_key(&s))
        {
            p.shorthand = false;
        }
        walk_mut::walk_object_property(self, p)
    }
    fn visit_expression(&mut self, e: &mut Expression<'a>) {
        let ast = self.ast;
        if let Expression::Identifier(i) = e
            && let Some(r) = i.reference_id.get()
            && let Some(symbol) = self.scope.get_reference(r).symbol_id()
            && let Some((ns, key)) = self.bindings.get(&symbol)
        {
            let span = i.span;
            let object = ast.expression_identifier(span, ast.atom(ns));
            // A bare imported function call has undefined 'this'.
            let prop = ast.expression_string_literal(span, ast.atom(key), None);
            let member = ast.member_expression_computed(span, object, prop, false);
            let zero = ast.expression_numeric_literal(
                span,
                0.,
                None,
                oxc::syntax::number::NumberBase::Decimal,
            );
            *e = ast.expression_sequence(span, ast.vec_from_array([zero, member.into()]));
            return;
        }
        if let Expression::CallExpression(call) = e
            && let Some(id) = self.requires.get(&call.span)
        {
            call.callee = ast.expression_identifier(call.span, ast.atom(&self.require));
            if let Argument::StringLiteral(s) = &mut call.arguments[0] {
                s.value = ast.atom(id);
                s.raw = None;
            }
            return;
        }
        walk_mut::walk_expression(self, e)
    }
}

fn default_value<'a>(
    ast: AstBuilder<'a>,
    span: Span,
    name: &str,
    expr: Expression<'a>,
) -> Statement<'a> {
    // Let V8 perform NamedEvaluation via {default: expr}. In particular a
    // class's static initializers must already see "default" as this.name.
    let expr = if expr.is_anonymous_function_definition() {
        let property = ast.object_property_kind_object_property(
            span,
            PropertyKind::Init,
            ast.property_key_static_identifier(span, "default"),
            expr,
            false,
            false,
            false,
        );
        let object = ast.expression_object(span, ast.vec1(property));
        ast.member_expression_static(span, object, ast.identifier_name(span, "default"), false)
            .into()
    } else {
        expr
    };
    let kind = VariableDeclarationKind::Const;
    let pattern = ast.binding_pattern(
        ast.binding_pattern_kind_binding_identifier(span, ast.atom(name)),
        oxc::ast::NONE,
        false,
    );
    let decl = ast.variable_declarator(span, kind, pattern, Some(expr), false);
    ast.declaration_variable(span, kind, ast.vec1(decl), false)
        .into()
}

pub fn compile(
    id: &str,
    source: &str,
    project: &Project,
    globals: &mut Names,
    mut resolve: impl FnMut(&str) -> Result<String, String>,
) -> Result<Module, String> {
    if id.ends_with(".json") {
        let v: serde_json::Value =
            serde_json::from_str(source).map_err(|e| format!("{id}: {e}"))?;
        return Ok(Module {
            code: format!("module.exports = JSON.parse({});", json!(v.to_string())),
            params: "module, exports".into(),
            prefix: String::new(),
            cjs: true,
            map: None,
            warnings: vec![],
        });
    }
    let alloc = Allocator::default();
    let ast = AstBuilder::new(&alloc);
    let ty = if id.ends_with(".ts") || id.ends_with(".mts") {
        SourceType::ts()
    } else {
        SourceType::mjs()
    };
    let parsed = Parser::new(&alloc, source, ty).parse();
    if let Some(err) = parsed.errors.first() {
        return Err(format!("{id}: parse error: {err}"));
    }
    let mut program = parsed.program;
    let analysis = SemanticBuilder::new()
        .with_check_syntax_error(true)
        .build(&program);
    if let Some(err) = analysis.errors.first() {
        let code = if analysis
            .semantic
            .nodes()
            .iter()
            .any(|node| matches!(node.kind(), oxc::ast::AstKind::WithStatement(_)))
        {
            "ERR_SANDBOX_DYNAMIC_CODE"
        } else {
            "syntax error"
        };
        return Err(format!("{id}: {code}: {err}"));
    }
    super::aliases::validate(&program, &analysis.semantic)?;
    // Check declared imports even if TypeScript erases an unused binding.
    for stmt in &program.body {
        if let Statement::ImportDeclaration(i) = stmt
            && let Some(code) = audit::specifier(&i.source.value, project.test_mode, false)
        {
            return Err(format!(
                "{code}: {id}:{}: {}",
                location(source, i.span),
                i.source.value
            ));
        }
    }
    // Preserve unused value imports: they still link and run dependencies.
    // Keep eliding type-only references, including implicit TS imports.
    let scoping = analysis.semantic.into_scoping();
    let mut options = TransformOptions::default();
    if ty.is_typescript() {
        options.typescript.only_remove_type_imports = true;
        for stmt in &mut program.body {
            if let Statement::ImportDeclaration(d) = stmt
                && let Some(specs) = &mut d.specifiers
                && !specs.is_empty()
            {
                specs.retain(|spec| {
                    if matches!(spec, ImportDeclarationSpecifier::ImportSpecifier(s) if s.import_kind.is_type()) {
                        return false;
                    }
                    let id = spec.local().symbol_id();
                    scoping.get_resolved_reference_ids(id).is_empty()
                        || scoping.get_resolved_references(id).any(|r| !r.is_type())
                });
                if specs.is_empty() {
                    d.import_kind = ImportOrExportKind::Type;
                }
            }
        }
    }
    let result =
        Transformer::new(&alloc, Path::new(id), &options).build_with_scoping(scoping, &mut program);
    if let Some(err) = result.errors.first() {
        return Err(format!("{id}: transform error: {err}"));
    }
    audit::fold(ast, &result.scoping, &mut program);
    let sem = SemanticBuilder::new().build(&program).semantic;
    let report = audit::inspect(&sem, source, id, false, project.test_mode)?;
    let scope = sem.into_scoping();
    let mut reserved = Names::default();
    reserved.reserve(&scope);
    let p = reserved.prefix();
    globals.0.extend(reserved.0);
    let default = format!("{p}default");
    let mut rewrite = Rewrite {
        ast,
        scope: &scope,
        bindings: HashMap::new(),
        requires: HashMap::new(),
        require: format!("{p}require"),
    };
    let mut resolve_at = |s: &str, span: Span| {
        resolve(s).map_err(|e| format!("{id}:{}: {s}: {e}", location(source, span)))
    };
    for (span, s) in report.requires {
        rewrite.requires.insert(span, resolve_at(&s, span)?);
    }
    let mut prefix = String::new();
    let mut imports = HashMap::new();
    let mut checks = Vec::new();
    let mut evaluate = String::new();
    let mut names = HashMap::new();
    let mut esm = false;
    for (index, stmt) in program.body.iter().enumerate() {
        let (source, attributes) = match stmt {
            Statement::ImportDeclaration(d) => (Some(&d.source), &d.with_clause),
            Statement::ExportAllDeclaration(d) => (Some(&d.source), &d.with_clause),
            Statement::ExportNamedDeclaration(d) => (d.source.as_ref(), &d.with_clause),
            Statement::ExportDefaultDeclaration(_) => {
                esm = true;
                continue;
            }
            _ => continue,
        };
        esm = true;
        let Some(s) = source else { continue };
        let dep = resolve_at(&s.value, s.span)?;
        let ns = format!("{p}dep{index}");
        let mut source = format!("{p}api.modules[{}].ns", json!(dep));
        if dep.ends_with(".json")
            && attributes.as_ref().is_some_and(|attrs| {
                attrs
                    .with_entries
                    .iter()
                    .any(|a| a.key.as_atom() == "type" && a.value.value == "json")
            })
        {
            source = format!("{p}api.json({source})");
        }
        prefix.push_str(&format!(
            "const {ns} = {p}api.request({p}exports, {source});\n"
        ));
        evaluate.push_str(&format!("{p}api.evaluate({});\n", json!(dep)));
        if let Statement::ImportDeclaration(d) = stmt
            && let Some(specs) = &d.specifiers
        {
            for spec in specs {
                let key = match spec {
                    ImportDeclarationSpecifier::ImportSpecifier(s) => {
                        Some(s.imported.name().to_string())
                    }
                    ImportDeclarationSpecifier::ImportDefaultSpecifier(_) => {
                        Some("default".to_string())
                    }
                    ImportDeclarationSpecifier::ImportNamespaceSpecifier(_) => None,
                };
                let local = spec.local();
                let (binding, value) = if let Some(name) = &key {
                    checks.push((
                        local.name.to_string(),
                        format!("{p}api.check({p}exports, {ns}, {});\n", json!(name)),
                    ));
                    ((ns.clone(), name.clone()), ns.clone())
                } else {
                    prefix.push_str(&format!(
                        "const {ns}View = {p}api.record({p}exports, {ns});\n"
                    ));
                    (
                        (format!("{ns}View"), "view".into()),
                        format!("{ns}View.view"),
                    )
                };
                names.insert(local.name.to_string(), (value, key));
                rewrite.bindings.insert(
                    local.symbol_id.get().ok_or("missing import binding")?,
                    binding,
                );
            }
        }
        // Namespace re-exports are namespace requests too. Interleave them
        // with imports in source order, including inside a cycle.
        if matches!(stmt, Statement::ExportAllDeclaration(d) if d.exported.is_some()) {
            prefix.push_str(&format!(
                "const {ns}View = {p}api.record({p}exports, {ns});\n"
            ));
        }
        imports.insert(index, ns);
    }
    // V8 visits regular imports in order of their local binding names.
    checks.sort_by(|a, b| a.0.encode_utf16().cmp(b.0.encode_utf16()));
    for (_, check) in checks {
        prefix.push_str(&check);
    }
    let cjs = !esm && (report.cjs || id.ends_with(".cjs"));
    let params = if cjs {
        // Only bind the conventional CJS parameters that are actually free.
        let param = |name: &str| {
            if scope.get_root_binding(name).is_some() {
                format!("{p}{name}")
            } else {
                name.to_owned()
            }
        };
        format!("{}, {}, {p}require", param("module"), param("exports"))
    } else {
        format!("{p}api, {p}exports, {p}require")
    };
    let mut export = |key: &str, value: &str, from: Option<&str>| {
        let key = json!(key);
        if let Some(ns) = from {
            prefix.push_str(&format!(
                "{p}api.forward({p}exports, {key}, {ns}, {});\n",
                json!(value)
            ));
        } else {
            prefix.push_str(&format!(
                "{p}api.local({p}exports, {key}, {}, () => {value});\n",
                json!(value)
            ));
        }
    };
    let mut instantiate = String::new();
    let mut body = ast.vec();
    for (index, stmt) in program.body.drain(..).enumerate() {
        match stmt {
            Statement::ImportDeclaration(_) => {}
            Statement::ExportAllDeclaration(d) => {
                let ns = &imports[&index];
                if let Some(key) = &d.exported {
                    // Each namespace declaration has its own binding, even
                    // when another declaration points at the same object.
                    export(&key.name(), &format!("{ns}View.view"), None);
                } else {
                    instantiate.push_str(&format!("{p}api.star({p}exports, {ns});\n"))
                }
            }
            Statement::ExportNamedDeclaration(d) => {
                for spec in &d.specifiers {
                    let local = spec.local.name();
                    let key = spec.exported.name();
                    if let Some(ns) = imports.get(&index) {
                        export(&key, &local, Some(ns));
                    } else if let Some((ns, imported)) = names.get(local.as_str()) {
                        if let Some(name) = imported {
                            export(&key, name, Some(ns));
                        } else {
                            instantiate.push_str(&format!(
                                "{p}api.local({p}exports, {}, {}, () => {ns});\n",
                                json!(key.as_str()),
                                json!(local.as_str())
                            ));
                        }
                    } else {
                        export(&key, &local, None);
                    }
                }
                if let Some(decl) = d.unbox().declaration {
                    if let Declaration::VariableDeclaration(v) = &decl {
                        for var in &v.declarations {
                            for binding in var.id.get_binding_identifiers() {
                                export(&binding.name, &binding.name, None)
                            }
                        }
                    } else if let Some(i) = decl.id() {
                        export(&i.name, &i.name, None)
                    }
                    body.push(decl.into());
                }
            }
            Statement::ExportDefaultDeclaration(d) => {
                let span = d.span;
                use ExportDefaultDeclarationKind as DefaultKind;
                let value = match d.unbox().declaration {
                    DefaultKind::FunctionDeclaration(mut f) => {
                        // Rename the hoisted function before any module runs.
                        let name = f.id.get_or_insert_with(|| {
                            instantiate.push_str(&format!("{p}api.defaultName({default});\n"));
                            ast.binding_identifier(span, ast.atom(&default))
                        });
                        export("default", &name.name, None);
                        body.push(Statement::FunctionDeclaration(f));
                        continue;
                    }
                    DefaultKind::ClassDeclaration(c) if c.id.is_some() => {
                        export("default", &c.id.as_ref().unwrap().name, None);
                        body.push(Statement::ClassDeclaration(c));
                        continue;
                    }
                    DefaultKind::ClassDeclaration(c) => Expression::ClassExpression(c),
                    DefaultKind::TSInterfaceDeclaration(_) => continue,
                    other => other.into_expression(),
                };
                export("default", &default, None);
                body.push(default_value(ast, span, &default, value));
            }
            other => body.push(other),
        }
    }
    program.body = body;
    program.hashbang = None;
    rewrite.visit_program(&mut program);
    if !cjs {
        prefix.push_str(&instantiate);
        prefix.push_str("yield;\n");
        prefix.push_str(&evaluate);
    }
    let result = Codegen::new()
        .with_options(CodegenOptions {
            source_map_path: project.sourcemap.then(|| id.into()),
            comments: CommentOptions::disabled(),
            ..Default::default()
        })
        .build(&program);
    let mut map = result.map;
    if let Some(m) = &mut map {
        m.set_sources([id])
    }
    Ok(Module {
        params,
        prefix,
        code: result.code,
        map,
        cjs,
        warnings: report.warnings,
    })
}
