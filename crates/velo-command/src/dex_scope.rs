// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright (C) 2026 Velo contributors.

//! Dependency-light scope grammar shared by the CLI and the execution adapter.
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Reserve the remaining subscription slots for execution and market data.
pub const MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS: usize = 800;

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum PerpDexScope {
    #[default]
    AutoAll,
    Explicit {
        dexes: Vec<String>,
    },
}

impl PerpDexScope {
    pub fn allows_dex(&self, dex: Option<&str>) -> bool {
        match (self, dex) {
            (Self::Explicit { dexes }, Some(name)) if !name.is_empty() => {
                dexes.iter().any(|d| d == name)
            }
            _ => true,
        }
    }

    pub fn declared(&self) -> Option<&[String]> {
        match self {
            Self::AutoAll => None,
            Self::Explicit { dexes } => Some(dexes),
        }
    }

    pub fn dex_scope_summary(&self) -> String {
        self.declared().map_or_else(
            || "auto_all".into(),
            |names| {
                std::iter::once("default")
                    .chain(names.iter().map(String::as_str))
                    .collect::<Vec<_>>()
                    .join(",")
            },
        )
    }
}

pub fn parse_perp_dex_scope(value: Option<&str>) -> Result<PerpDexScope, String> {
    let Some(value) = value else {
        return Ok(PerpDexScope::AutoAll);
    };
    let mut names = BTreeSet::new();
    for part in value.split(',') {
        let name = part.trim();
        if name.is_empty()
            || part.chars().any(char::is_control)
            || name.contains([':', ' '])
            || name.chars().any(char::is_whitespace)
        {
            return Err(format!("Invalid --perp-dexes entry {part:?}"));
        }
        if name != "default" {
            names.insert(name.to_owned());
        }
    }
    if names.len() > MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS {
        return Err(format!(
            "--perp-dexes exceeds {MIRROR_MAX_OPEN_ORDER_SUBSCRIPTIONS} builder DEXes"
        ));
    }
    Ok(PerpDexScope::Explicit {
        dexes: names.into_iter().collect(),
    })
}

pub fn resolve_perp_dex_scope(cli: Option<&str>, enabled: bool) -> Result<PerpDexScope, String> {
    let env = if cli.is_none() {
        std::env::var_os("VELO_PERP_DEXES")
            .map(|s| s.into_string().map_err(|_| "Invalid VELO_PERP_DEXES"))
            .transpose()?
    } else {
        None
    };
    let value = cli.or(env.as_deref());
    if value.is_some() && !enabled {
        return Err("--perp-dexes requires testnet or mainnet without --offline".into());
    }
    parse_perp_dex_scope(value)
}

#[test]
fn canonical_perp_scope() {
    assert_eq!(parse_perp_dex_scope(None).unwrap(), PerpDexScope::AutoAll);
    assert_eq!(
        parse_perp_dex_scope(Some("default")).unwrap().declared(),
        Some([].as_slice())
    );
    let scope = parse_perp_dex_scope(Some(" xyz,abc,default,xyz")).unwrap();
    assert_eq!(scope.dex_scope_summary(), "default,abc,xyz");
    assert!(
        scope.allows_dex(None) && scope.allows_dex(Some("xyz")) && !scope.allows_dex(Some("x"))
    );
    for invalid in ["", "x,", "a,,b", "a:b", "a b", "a\t"] {
        assert!(parse_perp_dex_scope(Some(invalid)).is_err());
    }
    assert!(
        parse_perp_dex_scope(Some(
            &(0..801)
                .map(|n| n.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ))
        .is_err()
    );
}

#[test]
fn dex_scope_matches_adapter_wire_grammar() {
    for (value, expected) in [
        (None, serde_json::json!({"mode":"auto_all"})),
        (
            Some("default"),
            serde_json::json!({"mode":"explicit","dexes":[]}),
        ),
        (
            Some("z,a,z,default"),
            serde_json::json!({"mode":"explicit","dexes":["a","z"]}),
        ),
    ] {
        let scope = parse_perp_dex_scope(value).unwrap();
        assert_eq!(serde_json::to_value(&scope).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<PerpDexScope>(expected).unwrap(),
            scope
        );
    }
}
