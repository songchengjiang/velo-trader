//! Resolve Form B role declarations once, before mounting or attaching any strategy.

use super::*;
use crate::{
    strategy::{StrategyIndicatorSubscriptions, StrategyMarketCallbacks},
    strategy_step::{InputGap, Session},
};
use nautilus_model::data::BarType;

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

pub type Feed = (InstrumentId, InputGap);

#[derive(Clone, Default, Debug, PartialEq, Eq)]
pub struct Requirements {
    pub feeds: Vec<Feed>,
    pub indicators: BTreeSet<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RolePlan {
    pub contract: Vec<RoleSpec>,
    pub indicator_inputs: BTreeMap<String, Vec<IndicatorInput>>,
    pub session: Session,
    pub bars: BTreeMap<String, BarType>,
    pub required: BTreeMap<InstrumentId, Requirements>,
}

fn same_bar_period(declared: BarType, resolved: BarType) -> bool {
    use nautilus_model::enums::PriceType;
    declared == resolved
        || (resolved.is_internally_aggregated()
            && !resolved.is_composite()
            && resolved.instrument_id() == declared.instrument_id()
            && declared.spec().aggregation == resolved.spec().aggregation
            && declared.spec().step == resolved.spec().step
            && matches!(
                resolved.spec().price_type,
                PriceType::Last | PriceType::Mid | PriceType::Ask | PriceType::Bid
            ))
}

impl RolePlan {
    /// Keep the session and dependency leases on the same resolved BarType.
    pub fn map_bars(
        &mut self,
        mut resolve: impl FnMut(BarType) -> Result<BarType, String>,
    ) -> Result<(), String> {
        let mut mapping = BTreeMap::new();
        for value in self.bars.values_mut() {
            let resolved = resolve(*value)?;
            if !same_bar_period(*value, resolved) {
                return Err("bar source changed the bound instrument or timeframe".into());
            }
            mapping.insert(*value, resolved);
            *value = resolved;
        }
        for required in self.required.values_mut() {
            for (_, input) in &mut required.feeds {
                if let InputGap::Bar(bt) = input {
                    *bt = *mapping.get(bt).ok_or("unbound bar dependency")?;
                }
            }
        }
        Ok(())
    }

    pub fn compile(
        decl: &StrategyIndicatorSubscriptions,
        bindings: &BTreeMap<String, InstrumentId>,
    ) -> Result<Option<Self>, String> {
        if bindings.is_empty() && decl.roles.is_empty() {
            return Ok(None);
        }
        if bindings.is_empty() || bindings.len() != decl.roles.len() || bindings.len() > 65_536 {
            return Err("binding does not match declared roles".into());
        }
        let mut session = Session::all(*bindings.values().next().unwrap());
        session.instrument_table.clear();
        session.subscriptions.clear();
        session.tradable_indices.clear();
        let (mut sources, mut bars, mut by_name) =
            (BTreeMap::new(), BTreeMap::new(), BTreeMap::new());
        for role in &decl.roles {
            if !valid_role_name(&role.name)
                || by_name.insert(&role.name, role).is_some()
                || role.inputs.is_empty()
            {
                return Err("invalid or duplicate role, or missing role inputs".into());
            }
        }
        for (name, &id) in bindings {
            let role = by_name
                .get(name)
                .ok_or_else(|| format!("undeclared role {name}"))?;
            let index = session.instrument_table.len() as u16;
            session.roles.push((name.clone(), index));
            session.instrument_table.push(id);
            let mut sub = StrategyMarketCallbacks::default();
            if role.permission == Permission::Trade {
                session.tradable_indices.push(index);
                // The target's two-sided quote is mandatory even for bar-only strategies.
                sub.quote = true;
            } else if !role.depends_on.is_empty() {
                return Err("only a trade role can declare depends_on".into());
            }
            for input in &role.inputs {
                let source = match input.as_str() {
                    "quote" => {
                        sub.quote = true;
                        InputGap::Quote
                    }
                    "trade" => {
                        sub.trade = true;
                        InputGap::Trade
                    }
                    "book_deltas" => {
                        sub.book_deltas = true;
                        InputGap::BookDeltas
                    }
                    _ => {
                        let tf = input.strip_prefix("bar:").ok_or("invalid role input")?;
                        let (step, unit) = tf
                            .split_at_checked(tf.len().saturating_sub(1))
                            .ok_or("invalid timeframe")?;
                        let period = match (step, unit) {
                            ("1" | "3" | "5" | "15" | "30", "m") => "MINUTE",
                            ("1" | "2" | "4" | "8" | "12", "h") => "HOUR",
                            ("1" | "3", "d") => "DAY",
                            ("1", "w") => "WEEK",
                            _ => return Err("invalid fixed timeframe".into()),
                        };
                        let bt: BarType = format!("{id}-{step}-{period}-LAST-EXTERNAL")
                            .parse()
                            .map_err(|_| "invalid bar type")?;
                        bars.insert(format!("{id}/{tf}"), bt);
                        sub.bar = true;
                        InputGap::Bar(bt)
                    }
                };
                if sources
                    .insert(format!("{name}/{input}"), (id, source))
                    .is_some()
                {
                    return Err("duplicate role input".into());
                }
            }
            session.subscriptions.push(sub);
        }
        session
            .validate(&bars.values().copied().collect::<Vec<_>>())
            .map_err(|e| e.to_string())?;
        for inputs in decl.indicator_inputs.values() {
            if inputs.is_empty()
                || inputs
                    .iter()
                    .any(|i| !sources.contains_key(&format!("{}/{}", i.role, i.input)))
            {
                return Err("indicator requires a declared role input".into());
            }
        }
        let (mut required, mut graph) = (BTreeMap::new(), Vec::new());
        for role in &decl.roles {
            let id = bindings[&role.name];
            let (mut needs, mut deps, mut seen) =
                (Requirements::default(), BTreeSet::new(), BTreeSet::new());
            for key in &role.depends_on {
                if !seen.insert(key) {
                    return Err("duplicate dependency".into());
                }
                if let Some(alias) = key.strip_prefix("indicator:") {
                    let inputs = decl
                        .indicator_inputs
                        .get(alias)
                        .ok_or("undeclared indicator dependency")?;
                    needs.indicators.insert(alias.to_string());
                    for i in inputs {
                        deps.insert(i.role.clone());
                        needs
                            .feeds
                            .push(sources[&format!("{}/{}", i.role, i.input)]);
                    }
                } else if let Some((dep, _)) = key.split_once('/') {
                    deps.insert(dep.to_string());
                    needs
                        .feeds
                        .push(*sources.get(key).ok_or("undeclared input dependency")?);
                } else {
                    deps.insert(key.clone());
                    for input in &by_name.get(key).ok_or("undeclared role dependency")?.inputs {
                        needs.feeds.push(sources[&format!("{key}/{input}")]);
                    }
                }
            }
            let trade = role.permission == Permission::Trade;
            graph.push(Role {
                name: role.name.clone(),
                trade,
                depends_on: deps.into_iter().collect(),
            });
            if trade {
                needs.feeds.push((id, InputGap::Quote));
                if role.inputs.iter().any(|s| s == "book_deltas") {
                    needs.feeds.push((id, InputGap::BookDeltas));
                }
                required.insert(id, needs);
            }
        }
        validate_roles(&graph)?;
        let mut contract = decl.roles.clone();
        contract.sort_by(|a, b| a.name.cmp(&b.name));
        for r in &mut contract {
            r.inputs.sort();
            r.depends_on.sort();
        }
        Ok(Some(Self {
            session,
            bars,
            required,
            contract,
            indicator_inputs: decl.indicator_inputs.clone(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_ids_are_reserved_even_outside_the_binding() {
        let btc = InstrumentId::from("BTC-USD-PERP.HYPERLIQUID");
        for name in ["leader", "target", "a", "b", "feed", "exec", "v1.feed"] {
            assert!(BindingSpec::parse_roles(&format!("{name}={btc}")).is_ok());
        }
        for name in [
            "SOL-USD-PERP.HYPERLIQUID",
            "xyz:ABC_42-USD-PERP.HYPERLIQUID",
            "kPEPE-USD-PERP.HYPERLIQUID",
        ] {
            assert!(is_canonical_instrument_id(name));
            assert!(BindingSpec::parse_roles(&format!("{name}=BTC")).is_err());
            let decl = StrategyIndicatorSubscriptions {
                roles: vec![RoleSpec {
                    name: name.into(),
                    permission: Permission::Trade,
                    inputs: vec!["quote".into()],
                    depends_on: vec![],
                }],
                ..Default::default()
            };
            let bindings = BTreeMap::from([(name.into(), btc)]);
            assert!(RolePlan::compile(&decl, &bindings).is_err());
            let mut session = Session::all(btc);
            session.roles.push((name.into(), 0));
            assert!(session.validate(&[]).is_err());
            assert!(session.resolve(Some(name)).is_err());
        }
    }

    #[test]
    fn declarations_require_exact_unique_bindings_and_acyclic_input_graph() {
        let map = BTreeMap::from([
            ("a".into(), InstrumentId::from("BTC-USD-PERP.HYPERLIQUID")),
            ("b".into(), InstrumentId::from("ETH-USD-PERP.HYPERLIQUID")),
        ]);
        let role = |name: &str, deps: &[&str]| RoleSpec {
            name: name.into(),
            permission: Permission::Trade,
            inputs: vec!["bar:1m".into()],
            depends_on: deps.iter().map(|k| k.to_string()).collect(),
        };
        let compile = |roles, bindings: &BTreeMap<_, _>| {
            RolePlan::compile(
                &StrategyIndicatorSubscriptions {
                    roles,
                    ..Default::default()
                },
                bindings,
            )
        };
        let valid = vec![role("a", &[]), role("b", &["a/bar:1m"])];
        assert!(compile(valid.clone(), &map).is_ok());
        let mut duplicate = map.clone();
        duplicate.insert("b".into(), map["a"]);
        assert!(compile(valid, &duplicate).is_err());
        for roles in [
            vec![],
            vec![role("a", &[])],
            vec![role("a", &[]), role("a", &[])],
            vec![role("a", &[]), role("b", &[]), role("c", &[])],
            vec![role("a", &["a"]), role("b", &[])],
            vec![role("a", &["b"]), role("b", &["a/bar:1m"])],
            vec![role("a", &["c"]), role("b", &[])],
            vec![role("a", &["b/quote"]), role("b", &[])],
            vec![role("a", &["indicator:unknown"]), role("b", &[])],
        ] {
            assert!(compile(roles, &map).is_err());
        }
    }
}
