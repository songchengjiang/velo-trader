// SPDX-License-Identifier: MIT OR Apache-2.0
//! Normalize manifest and shorthand inputs through the same path.
//! Keep duplicate-bearing inputs as lists until validation is complete.
use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    Observe,
    Trade,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct RoleSpec {
    pub name: String,
    pub permission: Permission,
    pub inputs: Vec<String>,
    #[serde(default)]
    pub depends_on: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct IndicatorInput {
    pub role: String,
    pub input: String,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Role {
    pub name: String,
    pub trade: bool,
    pub depends_on: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BindingSpec {
    Single(String),
    Roles(Vec<(String, String)>),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingInput {
    pub strategy: String,
    pub binding_id: Option<String>,
    pub spec: BindingSpec,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub enum Targets {
    Single(String),
    Roles(BTreeMap<String, String>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Binding {
    pub binding_id: String,
    pub strategy: String,
    pub targets: Targets,
    pub tradable: BTreeSet<String>,
}
fn valid(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

/// The catalog v1 ID namespace is reserved even for markets outside this run.
pub fn is_canonical_instrument_id(name: &str) -> bool {
    name.strip_suffix("-USD-PERP.HYPERLIQUID")
        .is_some_and(|base| {
            !base.is_empty()
                && base
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b':' | b'_'))
        })
}

pub fn valid_role_name(name: &str) -> bool {
    valid(name) && !is_canonical_instrument_id(name)
}

impl BindingSpec {
    /// A single market is a role-free Form A binding. Do not silently
    /// reinterpret incomplete role lists as single-symbol launches.
    pub fn parse(arg: &str) -> Result<Self, String> {
        if arg.contains('=') {
            return Self::parse_roles(arg);
        }
        if arg.is_empty() || arg.contains([',', '*']) || arg.contains(char::is_whitespace) {
            return Err("expected a symbol or role=SYMBOL,...".into());
        }
        Ok(Self::Single(arg.to_owned()))
    }

    pub fn parse_roles(arg: &str) -> Result<Self, String> {
        let mut roles = BTreeSet::new();
        let mut targets = BTreeSet::new();
        let mut pairs = Vec::new();
        for pair in arg.split(',') {
            let (role, symbol) = pair.split_once('=').ok_or("expected role=SYMBOL,...")?;
            if !valid_role_name(role)
                || symbol.is_empty()
                || symbol.contains(['=', '*'])
                || symbol.contains(char::is_whitespace)
                || !roles.insert(role)
                || !targets.insert(symbol)
            {
                return Err("invalid or duplicate role or symbol".into());
            }
            pairs.push((role.to_owned(), symbol.to_owned()));
        }
        Ok(Self::Roles(pairs))
    }
}

pub fn validate_roles(roles: &[Role]) -> Result<(), String> {
    let mut remaining = BTreeMap::new();
    for role in roles {
        let deps = role.depends_on.iter().collect::<BTreeSet<_>>();
        if !valid_role_name(&role.name)
            || deps.len() != role.depends_on.len()
            || remaining.insert(&role.name, deps).is_some()
        {
            return Err("invalid or duplicate role/dependency".into());
        }
    }
    while !remaining.is_empty() {
        let Some((&name, _)) = remaining.iter().find(|(_, deps)| deps.is_empty()) else {
            return Err("undeclared or cyclic role dependency".into());
        };
        remaining.remove(name);
        for deps in remaining.values_mut() {
            deps.remove(name);
        }
    }
    Ok(())
}

pub fn normalize_bindings(
    inputs: Vec<BindingInput>,
    declarations: &BTreeMap<String, Vec<Role>>,
    resolve: impl Fn(&str) -> Result<String, String>,
) -> Result<Vec<Binding>, String> {
    let resolve = |name: &str| {
        let id = resolve(name)?;
        if is_canonical_instrument_id(&id) {
            Ok(id)
        } else {
            Err(format!("invalid canonical instrument id: {id}"))
        }
    };
    let mut bindings = BTreeMap::new();
    if inputs.is_empty() {
        return Err("missing bindings".into());
    }
    for BindingInput {
        strategy,
        binding_id,
        spec,
    } in inputs
    {
        if !valid(&strategy) {
            return Err("expected logical strategy id".into());
        }
        let roles = declarations.get(&strategy).ok_or("unknown strategy")?;
        validate_roles(roles)?;
        let mut tradable = BTreeSet::new();
        let targets = match spec {
            BindingSpec::Single(name) if roles.is_empty() => {
                let id = resolve(&name)?;
                tradable.insert(id.clone());
                Targets::Single(id)
            }
            BindingSpec::Roles(pairs) if !roles.is_empty() && pairs.len() == roles.len() => {
                let mut map = BTreeMap::new();
                let mut seen = BTreeSet::new();
                for (name, alias) in pairs {
                    let role = roles
                        .iter()
                        .find(|r| r.name == name)
                        .ok_or("unknown role")?;
                    let id = resolve(&alias)?;
                    if map.insert(name, id.clone()).is_some() || !seen.insert(id.clone()) {
                        return Err("duplicate role or instrument".into());
                    }
                    if role.trade {
                        tradable.insert(id);
                    }
                }
                Targets::Roles(map)
            }
            _ => return Err("binding does not match declarations".into()),
        };
        let binding_id = match binding_id {
            Some(id) if valid(&id) => id,
            Some(_) => return Err("invalid binding id".into()),
            None => format!(
                "{:x}",
                Sha256::digest(
                    serde_json::to_vec(&(&strategy, &targets)).map_err(|e| e.to_string())?
                )
            ),
        };
        let binding = Binding {
            binding_id: binding_id.clone(),
            strategy,
            targets,
            tradable,
        };
        if bindings.insert(binding_id, binding).is_some() {
            return Err("duplicate binding id".into());
        }
    }
    Ok(bindings.into_values().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn resolve(name: &str) -> Result<String, String> {
        match name {
            "BTC" | "BTC-USD-PERP.HYPERLIQUID" => Ok(String::from("BTC-USD-PERP.HYPERLIQUID")),
            "ETH" => Ok(String::from("ETH-USD-PERP.HYPERLIQUID")),
            _ => Err("unknown".into()),
        }
    }
    fn single(name: &str) -> BindingInput {
        BindingInput {
            strategy: "sma".into(),
            binding_id: None,
            spec: BindingSpec::Single(name.into()),
        }
    }
    #[test]
    fn symbols_and_manifest() {
        let d = BTreeMap::from([("sma".into(), vec![])]);
        assert!(normalize_bindings(vec![single("BTC")], &d, |_| Ok("BTC".into())).is_err());
        let run = |v| normalize_bindings(v, &d, resolve);
        let a = run(vec![single("BTC"), single("ETH")]).unwrap();
        assert_eq!(a, run(vec![single("ETH"), single("BTC")]).unwrap());
        assert_eq!(a,run(serde_json::from_str(r#"[{"strategy":"sma","spec":{"single":"BTC-USD-PERP.HYPERLIQUID"}},{"strategy":"sma","spec":{"single":"ETH"}}]"#).unwrap()).unwrap());
        assert!(run(vec![single("BTC"), single("BTC-USD-PERP.HYPERLIQUID")]).is_err());
        let mut x = single("BTC");
        x.binding_id = Some("id".into());
        assert_eq!(run(vec![x.clone()]).unwrap()[0].binding_id, "id");
        assert!(run(vec![x.clone(), x]).is_err());
    }
    #[test]
    fn directed_roles() {
        let role = |n: &str, d: &str| Role {
            name: n.into(),
            trade: n == "target",
            depends_on: if d.is_empty() { vec![] } else { vec![d.into()] },
        };
        let roles = vec![role("leader", ""), role("target", "leader")];
        let run = |pairs: Vec<(&str, &str)>| {
            normalize_bindings(
                vec![BindingInput {
                    strategy: "pair".into(),
                    binding_id: None,
                    spec: BindingSpec::Roles(
                        pairs
                            .into_iter()
                            .map(|(a, b)| (a.into(), b.into()))
                            .collect(),
                    ),
                }],
                &BTreeMap::from([("pair".into(), roles.clone())]),
                resolve,
            )
        };
        let a = run(vec![("leader", "BTC"), ("target", "ETH")]).unwrap();
        assert_eq!(
            a,
            run(vec![
                ("target", "ETH"),
                ("leader", "BTC-USD-PERP.HYPERLIQUID")
            ])
            .unwrap()
        );
        assert_ne!(
            a[0].binding_id,
            run(vec![("leader", "ETH"), ("target", "BTC")]).unwrap()[0].binding_id
        );
        for pairs in [
            vec![],
            vec![("leader", "BTC")],
            vec![("leader", "BTC"), ("leader", "ETH")],
            vec![("leader", "BTC"), ("target", "BTC-USD-PERP.HYPERLIQUID")],
            vec![("leader", "BTC"), ("other", "ETH")],
            vec![("leader", "BTC"), ("target", "ETH"), ("extra", "ETH")],
        ] {
            assert!(run(pairs).is_err())
        }
        for roles in [
            vec![role("a", "a")],
            vec![role("a", "b")],
            vec![role("a", "b"), role("b", "a")],
            vec![role("a", ""), role("a", "")],
        ] {
            assert!(validate_roles(&roles).is_err())
        }
    }
}
