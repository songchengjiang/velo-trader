// SPDX-License-Identifier: MIT OR Apache-2.0
//! Check duplicate keys before JavaScript object creation loses them. Start
//! from the strategy export so UI data and callbacks can use arbitrary keys.

use std::collections::{BTreeSet, HashSet};

use oxc::{
    ast::{
        AstKind,
        ast::{
            Expression, FunctionBody, IdentifierReference, ModuleExportName, ObjectExpression,
            ObjectPropertyKind, Program, Statement, VariableDeclarationKind,
        },
    },
    semantic::Semantic,
    span::GetSpan,
};

pub fn validate<'a>(program: &Program<'a>, semantic: &Semantic<'a>) -> Result<(), String> {
    let resolver = Resolver(semantic);
    let export = program.body.iter().find_map(|statement| match statement {
        Statement::ExportDefaultDeclaration(export) => export.declaration.as_expression(),
        Statement::ExportNamedDeclaration(export) if export.source.is_none() => {
            export.specifiers.iter().find_map(|specifier| {
                if specifier.exported.name() == "default"
                    && let ModuleExportName::IdentifierReference(reference) = &specifier.local
                {
                    return resolver.initializer(reference);
                }
                None
            })
        }
        _ => None,
    });
    let Some(strategy) = export.and_then(|expr| resolver.object(expr)) else {
        return Ok(());
    };
    for prop in &strategy.properties {
        if let ObjectPropertyKind::ObjectProperty(prop) = prop
            && prop.key.static_name().as_deref() == Some("indicators")
            && let Some(aliases) = resolver.object(&prop.value)
        {
            let mut seen = BTreeSet::new();
            for alias in &aliases.properties {
                if let ObjectPropertyKind::ObjectProperty(alias) = alias
                    && let Some(key) = alias.key.static_name()
                    && (key.is_empty() || !seen.insert(key.clone()))
                {
                    return Err(format!("Duplicate or empty indicator alias '{key}'"));
                }
            }
        }
    }
    Ok(())
}

struct Resolver<'s, 'a>(&'s Semantic<'a>);

impl<'a> Resolver<'_, 'a> {
    fn declaration(&self, reference: &IdentifierReference<'a>) -> Option<AstKind<'a>> {
        let symbol = self
            .0
            .scoping()
            .get_reference(reference.reference_id.get()?)
            .symbol_id()?;
        Some(self.0.symbol_declaration(symbol).kind())
    }

    fn sdk_import(&self, reference: &IdentifierReference<'a>) -> bool {
        let Some(id) = reference.reference_id.get() else {
            return false;
        };
        let Some(symbol) = self.0.scoping().get_reference(id).symbol_id() else {
            return false;
        };
        let node = self.0.symbol_declaration(symbol);
        matches!(self.0.nodes().parent_kind(node.id()), AstKind::ImportDeclaration(import) if import.source.value == super::SDK_IMPORT)
    }

    fn initializer(&self, reference: &IdentifierReference<'a>) -> Option<&'a Expression<'a>> {
        let AstKind::VariableDeclarator(binding) = self.declaration(reference)? else {
            return None;
        };
        if binding.kind != VariableDeclarationKind::Const
            || binding.id.get_binding_identifier().is_none()
        {
            return None;
        }
        binding.init.as_ref()
    }

    // Local identifiers are resolved by lexical symbol, including shorthand,
    // nested scopes and chained const references. Bound traversal on cycles.
    fn resolve<'b>(&self, expr: &'b Expression<'a>) -> Option<&'b Expression<'a>>
    where
        'a: 'b,
    {
        let mut value = expr.get_inner_expression();
        let mut visited = HashSet::new();
        while let Expression::Identifier(reference) = value
            && let Some(init) = self.initializer(reference)
        {
            if !visited.insert(reference.span.start) {
                return None;
            }
            value = init.get_inner_expression();
        }
        Some(value)
    }

    // Follow direct factory returns and the SDK identity wrapper only. Do
    // not descend into arbitrary arguments, callbacks or unrelated functions.
    fn object<'b>(&self, mut expr: &'b Expression<'a>) -> Option<&'b ObjectExpression<'a>>
    where
        'a: 'b,
    {
        let mut calls = HashSet::new();
        loop {
            let value = self.resolve(expr)?;
            let call = match value {
                Expression::ObjectExpression(object) => return Some(object),
                Expression::CallExpression(call) if calls.insert(value.span().start) => call,
                _ => return None,
            };
            expr = match self.resolve(&call.callee)? {
                Expression::Identifier(reference) => match self.declaration(reference)? {
                    AstKind::ImportSpecifier(import)
                        if matches!(
                            import.imported.name().as_str(),
                            "VeloStrategy" | "defineStrategy"
                        ) && self.sdk_import(reference) =>
                    {
                        call.arguments.first()?.as_expression()?
                    }
                    AstKind::Function(function) => returned(function.body.as_ref()?)?,
                    _ => return None,
                },
                Expression::StaticMemberExpression(member)
                    if matches!(
                        member.property.name.as_str(),
                        "VeloStrategy" | "defineStrategy"
                    ) && let Expression::Identifier(namespace) =
                        self.resolve(&member.object)?
                        && matches!(
                            self.declaration(namespace)?,
                            AstKind::ImportNamespaceSpecifier(_)
                        )
                        && self.sdk_import(namespace) =>
                {
                    call.arguments.first()?.as_expression()?
                }
                Expression::FunctionExpression(function) => returned(function.body.as_ref()?)?,
                Expression::ArrowFunctionExpression(function) => function
                    .get_expression()
                    .or_else(|| returned(&function.body))?,
                _ => return None,
            };
        }
    }
}

fn returned<'b, 'a>(body: &'b FunctionBody<'a>) -> Option<&'b Expression<'a>> {
    body.statements
        .iter()
        .find_map(|statement| match statement {
            Statement::ReturnStatement(ret) => ret.argument.as_ref(),
            _ => None,
        })
}
