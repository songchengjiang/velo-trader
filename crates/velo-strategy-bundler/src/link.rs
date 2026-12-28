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
use std::collections::HashMap;

pub struct Module {
    pub prefix: String,
    pub code: String,
    pub map: Option<oxc_sourcemap::SourceMap>,
    pub cjs: bool,
    pub warnings: Vec<String>,
}

fn virtual_name(id: &str) -> Option<&'static str> {
    match id {
        SDK_IMPORT => Some("__velo_sdk"),
        TESTING => Some("__velo_testing"),
        _ => None,
    }
}

struct Rewrite<'s, 'a> {
    ast: AstBuilder<'a>,
    scope: &'s Scoping,
    bindings: HashMap<SymbolId, (String, Option<String>)>,
    requires: HashMap<Span, String>,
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
            *e = if let Some(key) = key {
                // A bare imported function call has undefined 'this'.
                let prop = ast.expression_string_literal(span, ast.atom(key), None);
                let member = ast.member_expression_computed(span, object, prop, false);
                let zero = ast.expression_numeric_literal(
                    span,
                    0.,
                    None,
                    oxc::syntax::number::NumberBase::Decimal,
                );
                ast.expression_sequence(span, ast.vec_from_array([zero, member.into()]))
            } else {
                object
            };
            return;
        }
        if let Expression::CallExpression(call) = e
            && let Some(id) = self.requires.get(&call.span)
        {
            if let Some(ns) = virtual_name(id) {
                *e = ast.expression_identifier(call.span, ns)
            } else {
                call.callee = ast.expression_identifier(call.span, "__velo_require");
                if let Argument::StringLiteral(s) = &mut call.arguments[0] {
                    s.value = ast.atom(id);
                    s.raw = None;
                }
            }
            return;
        }
        walk_mut::walk_expression(self, e)
    }
}

fn default_value<'a>(ast: AstBuilder<'a>, span: Span, expr: Expression<'a>) -> Statement<'a> {
    let kind = VariableDeclarationKind::Const;
    let pattern = ast.binding_pattern(
        ast.binding_pattern_kind_binding_identifier(span, "__velo_default"),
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
    mut resolve: impl FnMut(&str) -> Result<String, String>,
) -> Result<Module, String> {
    if id.ends_with(".json") {
        let v: serde_json::Value =
            serde_json::from_str(source).map_err(|e| format!("{id}: {e}"))?;
        return Ok(Module {
            code: format!("module.exports = JSON.parse({});", json!(v.to_string())),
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
    let result = Transformer::new(&alloc, Path::new(id), &TransformOptions::default())
        .build_with_scoping(analysis.semantic.into_scoping(), &mut program);
    if let Some(err) = result.errors.first() {
        return Err(format!("{id}: transform error: {err}"));
    }
    audit::fold(ast, &result.scoping, &mut program);
    let sem = SemanticBuilder::new().build(&program).semantic;
    let report = audit::inspect(&sem, source, id, false, project.test_mode)?;
    let scope = sem.into_scoping();
    let mut rewrite = Rewrite {
        ast,
        scope: &scope,
        bindings: HashMap::new(),
        requires: HashMap::new(),
    };
    let mut resolve_at = |s: &str, span: Span| {
        resolve(s).map_err(|e| format!("{id}:{}: {s}: {e}", location(source, span)))
    };
    for (span, s) in report.requires {
        rewrite.requires.insert(span, resolve_at(&s, span)?);
    }
    let mut prefix = String::new();
    let mut imports = HashMap::new();
    let mut evaluate = String::new();
    let mut stars = String::new();
    let mut names = HashMap::new();
    let mut esm = false;
    for (index, stmt) in program.body.iter().enumerate() {
        let source = match stmt {
            Statement::ImportDeclaration(d) => Some(&d.source),
            Statement::ExportAllDeclaration(d) => Some(&d.source),
            Statement::ExportNamedDeclaration(d) => d.source.as_ref(),
            Statement::ExportDefaultDeclaration(_) => None,
            _ => continue,
        };
        esm = true;
        let Some(s) = source else { continue };
        let dep = resolve_at(&s.value, s.span)?;
        let ns = if let Some(ns) = virtual_name(&dep) {
            ns.to_owned()
        } else {
            let ns = format!("__velo_dep{index}");
            prefix.push_str(&format!(
                "const {ns} = __velo_modules[{}].ns;\n",
                json!(dep)
            ));
            evaluate.push_str(&format!("__velo_import({});\n", json!(dep)));
            ns
        };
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
                let value = key
                    .as_ref()
                    .map_or_else(|| ns.clone(), |k| format!("{ns}[{}]", json!(k)));
                names.insert(local.name.to_string(), value);
                rewrite.bindings.insert(
                    local.symbol_id.get().ok_or("missing import binding")?,
                    (ns.clone(), key),
                );
            }
        }
        imports.insert(index, ns);
    }
    let cjs = !esm && (report.cjs || id.ends_with(".cjs"));
    let mut export = |key: &str, value: &str| {
        prefix.push_str(&format!(
            "__velo_export(__velo_exports, {}, () => {value});\n",
            json!(key)
        ))
    };
    let mut body = ast.vec();
    for (index, stmt) in program.body.drain(..).enumerate() {
        match stmt {
            Statement::ImportDeclaration(_) => {}
            Statement::ExportAllDeclaration(d) => {
                let ns = &imports[&index];
                if let Some(key) = &d.exported {
                    export(&key.name(), ns)
                } else {
                    stars.push_str(&format!("__velo_star(__velo_exports, {ns});\n"))
                }
            }
            Statement::ExportNamedDeclaration(d) => {
                for spec in &d.specifiers {
                    let local = spec.local.name();
                    let value = if let Some(ns) = imports.get(&index) {
                        format!("{ns}[{}]", json!(local.as_str()))
                    } else {
                        names
                            .get(local.as_str())
                            .cloned()
                            .unwrap_or_else(|| local.to_string())
                    };
                    export(&spec.exported.name(), &value)
                }
                if let Some(decl) = d.unbox().declaration {
                    if let Declaration::VariableDeclaration(v) = &decl {
                        for var in &v.declarations {
                            for binding in var.id.get_binding_identifiers() {
                                export(&binding.name, &binding.name)
                            }
                        }
                    } else if let Some(i) = decl.id() {
                        export(&i.name, &i.name)
                    }
                    body.push(decl.into());
                }
            }
            Statement::ExportDefaultDeclaration(d) => {
                let span = d.span;
                use ExportDefaultDeclarationKind as DefaultKind;
                let value = match d.unbox().declaration {
                    DefaultKind::FunctionDeclaration(f) if f.id.is_some() => {
                        export("default", &f.id.as_ref().unwrap().name);
                        body.push(Statement::FunctionDeclaration(f));
                        continue;
                    }
                    DefaultKind::ClassDeclaration(c) if c.id.is_some() => {
                        export("default", &c.id.as_ref().unwrap().name);
                        body.push(Statement::ClassDeclaration(c));
                        continue;
                    }
                    DefaultKind::FunctionDeclaration(f) => Expression::FunctionExpression(f),
                    DefaultKind::ClassDeclaration(c) => Expression::ClassExpression(c),
                    DefaultKind::TSInterfaceDeclaration(_) => continue,
                    other => other.into_expression(),
                };
                export("default", "__velo_default");
                body.push(default_value(ast, span, value));
            }
            other => body.push(other),
        }
    }
    program.body = body;
    program.hashbang = None;
    rewrite.visit_program(&mut program);
    prefix.push_str(&evaluate);
    prefix.push_str(&stars);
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
        prefix,
        code: result.code,
        map,
        cjs,
        warnings: report.warnings,
    })
}
