use std::collections::{BTreeMap, BTreeSet};

use nautilus_model::{
    enums::{OrderSide, TimeInForce},
    identifiers::ClientOrderId,
    types::Quantity,
};
use rust_decimal::Decimal;

use crate::strategy::{validate_custom_command_name, validate_param_name};

use super::{
    Action, ActionKind, BUILTIN_ACTIONS, CompiledCommand, DslError, Expr, Expression,
    MAX_NATIVE_TWAP_MINUTES, MIN_NATIVE_TWAP_MINUTES, MarginMode, ReplayCommand, ReplayInput,
    RequiredCapability, StrategyArgValue, StrategyCommand, StrategyParameter, UnaryOp, Unit,
    expr::require,
    lex::{Kind, Token, lex},
};

pub(super) struct Parser<'a> {
    input: &'a str,
    tokens: Vec<Token<'a>>,
    position: usize,
    dependencies: BTreeSet<String>,
}

impl<'a> Parser<'a> {
    pub(super) fn new(input: &'a str) -> Result<Self, DslError> {
        Ok(Self {
            input,
            tokens: lex(input)?,
            position: 0,
            dependencies: BTreeSet::new(),
        })
    }

    pub(super) fn compile(mut self) -> Result<CompiledCommand, DslError> {
        let token = self.next("a command such as limit, cancel, or query")?;
        if token.is("if") {
            self.condition()?;
            return Err(DslError::new(
                "missing_action",
                token.start,
                "Expected a command before if",
            ));
        }
        let mut action = if let Some(side) = order_side(token) {
            self.market(side)?
        } else if let Some(kind) = BUILTIN_ACTIONS.iter().copied().find(|kind| {
            token.is(kind.as_str())
                || (matches!(kind, ActionKind::Connect | ActionKind::Disconnect)
                    && token.kind == Kind::Word
                    && token.text.eq_ignore_ascii_case(kind.as_str()))
        }) {
            self.action(kind)?
        } else if token.kind == Kind::Word && validate_custom_command_name(token.text).is_ok() {
            let (args, _) = self.key_value_args(false)?;
            self.expect_end()?;
            Action::CustomStrategyCommand {
                command: token.text.to_owned(),
                args,
            }
        } else {
            return Err(DslError::new(
                "unknown_action",
                token.start,
                format!("Unknown action {:?}", token.text),
            ));
        };

        let mut edge = false;
        let mut reduce_only = false;
        let mut condition = None;
        let mut instrument = None;
        let account_scope = matches!(action, Action::CloseAll) && self.accept("--account");
        if account_scope {
            self.expect_end()?;
        }
        let accepts_instrument = action.supports_explicit_trade_instrument()
            || matches!(
                action,
                Action::Strategy {
                    command: StrategyCommand::Start { .. }
                } | Action::Handover { .. }
            );
        while let Some(token) = self.peek() {
            let launch = match &mut action {
                Action::Strategy {
                    command: StrategyCommand::Start { launch, .. },
                }
                | Action::Handover { launch, .. } => Some(launch),
                _ => None,
            };
            if token.is("--bind")
                && let Some(launch) = launch
            {
                if !launch.roles.is_empty() || instrument.is_some() || !launch.params.is_empty() {
                    return Err(unexpected(token));
                }
                self.advance();
                let value = self.identifier("a symbol or comma-separated role=SYMBOL mappings")?;
                match crate::binding::BindingSpec::parse(value)
                    .map_err(|e| DslError::new("invalid_argument", token.start, e))?
                {
                    crate::binding::BindingSpec::Single(symbol) => instrument = Some(symbol),
                    crate::binding::BindingSpec::Roles(pairs) => launch.roles = pairs,
                }
            } else if self
                .tokens
                .get(self.position + 1)
                .is_some_and(|next| next.is("="))
                && let Some(launch) = launch
            {
                launch.params = self.key_value_args(false)?.0;
                self.expect_end()?;
            } else if token.is("for") && instrument.is_none() && accepts_instrument {
                if launch.is_some_and(|a| !a.roles.is_empty()) {
                    return Err(unexpected(token));
                }
                self.advance();
                instrument = Some(self.venue_symbol()?.to_owned());
            } else if token.is("candle")
                && let Action::Strategy {
                    command:
                        StrategyCommand::Start {
                            candle_interval, ..
                        },
                } = &mut action
            {
                if candle_interval.is_some() {
                    return Err(DslError::new(
                        "invalid_candle_interval",
                        token.start,
                        "Specify one candle interval per strategy run",
                    ));
                }
                self.advance();
                *candle_interval = Some(self.strategy_candle_interval()?);
            } else if matches!(action, Action::Close { .. } | Action::CloseAll) {
                return Err(unexpected(token));
            } else if token.is("--edge") && !edge {
                self.advance();
                edge = true;
            } else if token.is("reduce") && !reduce_only && supports_reduce(&action) {
                self.advance();
                reduce_only = true;
            } else if token.is("if") && condition.is_none() {
                self.advance();
                condition = Some(self.condition()?);
            } else {
                return Err(unexpected(token));
            }
        }
        if let Action::Strategy {
            command: StrategyCommand::Start { target, launch, .. },
        } = &action
            && instrument.is_none()
            && launch.roles.is_empty()
            && !target.split_once('-').is_some_and(|(p, n)| {
                p.parse::<u32>().is_ok() && n.len() >= 19 && n.parse::<u128>().is_ok()
            })
        {
            return Err(DslError::new(
                "instrument_required",
                self.input.len(),
                "strat start requires for <SYMBOL> or --bind <SYMBOL>",
            ));
        }
        reduce_only |= matches!(
            &action,
            Action::Close { .. }
                | Action::CloseAll
                | Action::Protect { .. }
                | Action::Stop { amount: None, .. }
        );
        let mut required_capabilities = action.required_capabilities().to_vec();
        if edge {
            required_capabilities.push(RequiredCapability::Edge);
        }

        Ok(CompiledCommand {
            action,
            account_scope,
            instrument,
            condition,
            dependencies: self.dependencies.into_iter().collect(),
            required_capabilities,
            edge,
            reduce_only,
        })
    }

    fn action(&mut self, kind: ActionKind) -> Result<Action, DslError> {
        Ok(match kind {
            ActionKind::Limit => self.limit()?,
            ActionKind::Cancel if self.accept("all") => Action::CancelAll,
            ActionKind::Cancel if self.accept("twap") => {
                let token = self.next("a numeric TWAP ID")?;
                let twap_id = token
                    .text
                    .parse::<u64>()
                    .ok()
                    .filter(|&id| id > 0 && token.kind == Kind::Number(Unit::Scalar))
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            token.start,
                            "Expected a positive TWAP ID",
                        )
                    })?;
                Action::CancelTwap { twap_id }
            }
            ActionKind::Cancel if self.accept("algo") => {
                let parent_id = self.identifier("a smart-order parent ID")?.to_owned();
                Action::CancelAlgo { parent_id }
            }
            ActionKind::Cancel => Action::Cancel {
                order_id: self.order_id()?,
            },
            ActionKind::Resolve => {
                if !self.accept("twap") {
                    return Err(self.expected("twap <attempt-seq> <twap-id|none>"));
                }
                let seq_tok = self.next("a positive native attempt sequence")?;
                let attempt_seq = seq_tok
                    .text
                    .parse::<i64>()
                    .ok()
                    .filter(|&seq| seq > 0 && seq_tok.kind == Kind::Number(Unit::Scalar))
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            seq_tok.start,
                            "Expected a positive native attempt sequence",
                        )
                    })?;
                let twap_id = if self.accept("none") {
                    None
                } else {
                    let id_tok = self.next("a positive TWAP ID or `none`")?;
                    let parsed = id_tok
                        .text
                        .parse::<u64>()
                        .ok()
                        .filter(|&id| id > 0 && id_tok.kind == Kind::Number(Unit::Scalar))
                        .ok_or_else(|| {
                            DslError::new(
                                "invalid_argument",
                                id_tok.start,
                                "Expected a positive TWAP ID or `none`",
                            )
                        })?;
                    Some(parsed)
                };
                Action::ResolveTwap {
                    attempt_seq,
                    twap_id,
                }
            }
            ActionKind::Halt => {
                self.expect_end()?;
                Action::Halt
            }
            ActionKind::Resume => {
                self.expect_end()?;
                Action::Resume
            }
            ActionKind::Connect => self.connect()?,
            ActionKind::Disconnect => {
                self.expect_end()?;
                Action::Disconnect
            }
            ActionKind::Amend => self.amend()?,
            ActionKind::Protect => {
                let amount = self
                    .peek()
                    .is_some_and(|token| {
                        matches!(token.kind, Kind::Number(_)) || token.is("-") || token.is("+")
                    })
                    .then(|| self.position_size_literal())
                    .transpose()?;
                let (mut stop, mut take) = (None, None);
                while self.protection_modifier(&mut stop, &mut take, amount.is_none())? {}
                Action::Protect {
                    amount,
                    stop: stop.ok_or_else(|| self.expected("sl <price|percent>"))?,
                    take: take.ok_or_else(|| self.expected("tp <price|percent>"))?,
                }
            }
            ActionKind::Close => self.close()?,
            ActionKind::Leverage => self.leverage()?,
            ActionKind::Margin => self.margin()?,
            ActionKind::Use => Action::Use {
                symbol: self.venue_symbol()?.to_owned(),
            },
            ActionKind::Query => self.query()?,
            ActionKind::Market => {
                let side = self.side()?;
                self.market(side)?
            }
            ActionKind::Stop => {
                let side = self.side()?;
                let amount = (!self.at("at")).then(|| self.amount(false)).transpose()?;
                let (price, limit_price) = self.trigger_prices()?;
                Action::Stop {
                    side,
                    amount,
                    price,
                    limit_price,
                }
            }
            ActionKind::Take => {
                let side = self.side()?;
                let amount = self.amount(false)?;
                let (price, limit_price) = self.trigger_prices()?;
                Action::Take {
                    side,
                    amount,
                    price,
                    limit_price,
                }
            }
            ActionKind::Chase => {
                let side = self.side()?;
                let (amount, risk, stop) = self.sized_order()?;
                self.expect("to")?;
                let target = self.price(true)?;
                let deadline = self
                    .accept("deadline")
                    .then(|| self.typed(Unit::Scalar))
                    .transpose()?;
                Action::Chase {
                    side,
                    amount,
                    risk,
                    stop,
                    target,
                    deadline,
                }
            }
            ActionKind::Scale => {
                let (side, amount, slices) = self.sliced()?;
                self.expect("from")?;
                let from = self.price(false)?;
                self.expect("to")?;
                let to = self.price(false)?;
                let cubic = self
                    .accept("cubic")
                    .then(|| self.typed(Unit::Scalar))
                    .transpose()?;
                Action::Scale {
                    side,
                    amount,
                    slices,
                    from,
                    to,
                    cubic,
                }
            }
            ActionKind::Swarm => {
                let (side, amount, slices) = self.sliced()?;
                let mut irregular = false;
                let mut seed = None;
                let mut duration = None;
                let mut limit_price = None;
                while let Some(token) = self.peek() {
                    if token.is("irregular") && !irregular {
                        self.advance();
                        irregular = true;
                    } else if token.is("seed") && seed.is_none() {
                        self.advance();
                        let val_tok = self.next("a nonnegative 64-bit integer seed")?;
                        let parsed = (val_tok.kind == Kind::Number(Unit::Scalar))
                            .then(|| val_tok.text.parse::<u64>().ok())
                            .flatten()
                            .ok_or_else(|| {
                                DslError::new(
                                    "invalid_argument",
                                    val_tok.start,
                                    "Expected a nonnegative 64-bit integer seed",
                                )
                            })?;
                        seed = Some(parsed);
                    } else if token.is("over") && duration.is_none() {
                        self.advance();
                        duration = Some(self.typed(Unit::Scalar)?);
                    } else if token.is("limit") && limit_price.is_none() {
                        self.advance();
                        limit_price = Some(self.price(false)?);
                    } else {
                        break;
                    }
                }
                Action::Swarm {
                    side,
                    amount,
                    slices,
                    irregular,
                    seed,
                    duration,
                    limit_price,
                }
            }
            ActionKind::Twap => self.twap()?,
            ActionKind::Trailing => self.trailing()?,
            ActionKind::Strategy => Action::Strategy {
                command: self.strategy()?,
            },
            ActionKind::Replay => Action::Replay {
                command: self.replay()?,
            },
            ActionKind::Handover => {
                let from = self
                    .identifier("a source strategy name or run ID")?
                    .to_owned();
                self.expect("to")?;
                let to = self.identifier("a target strategy name")?.to_owned();
                Action::Handover {
                    from,
                    to,
                    launch: Default::default(),
                }
            }
            ActionKind::CustomStrategyCommand => {
                unreachable!("CustomStrategyCommand is parsed outside BUILTIN_ACTIONS")
            }
            ActionKind::Nuke => {
                let mut all = false;
                let mut force_close_all = false;
                loop {
                    if self.at("--all") {
                        let tok = self.peek().expect("checked --all");
                        if all {
                            return Err(DslError::new(
                                "invalid_argument",
                                tok.start,
                                "Duplicate --all flag",
                            ));
                        }
                        self.advance();
                        all = true;
                    } else if self.at("--force-close-all") {
                        let tok = self.peek().expect("checked --force-close-all");
                        if force_close_all {
                            return Err(DslError::new(
                                "invalid_argument",
                                tok.start,
                                "Duplicate --force-close-all flag",
                            ));
                        }
                        self.advance();
                        force_close_all = true;
                    } else {
                        break;
                    }
                }
                Action::Nuke {
                    all,
                    force_close_all,
                }
            }
        })
    }

    fn connect(&mut self) -> Result<Action, DslError> {
        let mut max_order_notional: Option<Decimal> = None;
        let mut max_market_exposure: Option<Decimal> = None;
        let mut max_account_exposure: Option<Decimal> = None;
        let mut max_adverse_price_bps: Option<u32> = None;
        let mut max_spread_bps: Option<u32> = None;
        let mut clear_risk_limits = false;
        let mut clear_offset: Option<usize> = None;
        let mut ws_action_inflight: Option<u16> = None;

        while let Some(token) = self.peek() {
            if token.kind != Kind::Word {
                return Err(unexpected(token));
            }
            if token.is("max-notional") {
                if max_order_notional.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'max-notional'",
                    ));
                }
                let opt_start = token.start;
                self.advance();
                let val_tok = self.next("a positive decimal amount for max-notional")?;
                let amount = matches!(val_tok.kind, Kind::Number(Unit::Scalar | Unit::QuoteAmount))
                    .then(|| crate::protocol::parse_risk_decimal(val_tok.text))
                    .flatten()
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected a positive decimal amount for max-notional",
                        )
                    })?;
                if clear_risk_limits {
                    return Err(DslError::new(
                        "conflicting_options",
                        opt_start,
                        "clear-risk-limits cannot be combined with max-notional, max-exposure, or max-account-exposure",
                    ));
                }
                max_order_notional = Some(amount);
            } else if token.is("max-exposure") {
                if max_market_exposure.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'max-exposure'",
                    ));
                }
                let opt_start = token.start;
                self.advance();
                let val_tok = self.next("a positive decimal amount for max-exposure")?;
                let amount = matches!(val_tok.kind, Kind::Number(Unit::Scalar | Unit::QuoteAmount))
                    .then(|| crate::protocol::parse_risk_decimal(val_tok.text))
                    .flatten()
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected a positive decimal amount for max-exposure",
                        )
                    })?;
                if clear_risk_limits {
                    return Err(DslError::new(
                        "conflicting_options",
                        opt_start,
                        "clear-risk-limits cannot be combined with max-notional, max-exposure, or max-account-exposure",
                    ));
                }
                max_market_exposure = Some(amount);
            } else if token.is("max-account-exposure") {
                if max_account_exposure.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'max-account-exposure'",
                    ));
                }
                let opt_start = token.start;
                self.advance();
                let val_tok = self.next("a positive decimal amount for max-account-exposure")?;
                let amount = matches!(val_tok.kind, Kind::Number(Unit::Scalar | Unit::QuoteAmount))
                    .then(|| crate::protocol::parse_risk_decimal(val_tok.text))
                    .flatten()
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected a positive decimal amount for max-account-exposure",
                        )
                    })?;
                if clear_risk_limits {
                    return Err(DslError::new(
                        "conflicting_options",
                        opt_start,
                        "clear-risk-limits cannot be combined with max-notional, max-exposure, or max-account-exposure",
                    ));
                }
                max_account_exposure = Some(amount);
            } else if token.is("max-adverse-bps") {
                if max_adverse_price_bps.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'max-adverse-bps'",
                    ));
                }
                self.advance();
                let val_tok = self.next("a positive integer in 1..=9999 for max-adverse-bps")?;
                let bps = (val_tok.kind == Kind::Number(Unit::Scalar))
                    .then(|| crate::protocol::parse_adverse_price_bps(val_tok.text).ok())
                    .flatten()
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected a positive integer in 1..=9999 for max-adverse-bps",
                        )
                    })?;
                max_adverse_price_bps = Some(bps);
            } else if token.is("max-spread-bps") {
                if max_spread_bps.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'max-spread-bps'",
                    ));
                }
                self.advance();
                let val_tok = self.next("a positive integer in 1..=10000 for max-spread-bps")?;
                let bps = (val_tok.kind == Kind::Number(Unit::Scalar))
                    .then(|| crate::protocol::parse_spread_bps(val_tok.text).ok())
                    .flatten()
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected a positive integer in 1..=10000 for max-spread-bps",
                        )
                    })?;
                max_spread_bps = Some(bps);
            } else if token.is("clear-risk-limits") {
                if clear_risk_limits {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'clear-risk-limits'",
                    ));
                }
                if max_order_notional.is_some()
                    || max_market_exposure.is_some()
                    || max_account_exposure.is_some()
                {
                    return Err(DslError::new(
                        "conflicting_options",
                        token.start,
                        "clear-risk-limits cannot be combined with max-notional, max-exposure, or max-account-exposure",
                    ));
                }
                clear_offset = Some(token.start);
                self.advance();
                clear_risk_limits = true;
            } else if token.is("ws-inflight") {
                if ws_action_inflight.is_some() {
                    return Err(DslError::new(
                        "duplicate_option",
                        token.start,
                        "Duplicate option 'ws-inflight'",
                    ));
                }
                self.advance();
                let val_tok = self.next("an integer in 1..=100 for ws-inflight")?;
                let inflight = (val_tok.kind == Kind::Number(Unit::Scalar))
                    .then(|| val_tok.text.parse::<u16>().ok())
                    .flatten()
                    .filter(|value| (1..=100).contains(value))
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            val_tok.start,
                            "Expected an integer in 1..=100 for ws-inflight",
                        )
                    })?;
                ws_action_inflight = Some(inflight);
            } else {
                return Err(unexpected(token));
            }
        }
        if clear_risk_limits
            && (max_order_notional.is_some()
                || max_market_exposure.is_some()
                || max_account_exposure.is_some())
        {
            return Err(DslError::new(
                "conflicting_options",
                clear_offset.unwrap_or(0),
                "clear-risk-limits cannot be combined with max-notional, max-exposure, or max-account-exposure",
            ));
        }

        Ok(Action::Connect {
            max_order_notional,
            max_market_exposure,
            max_account_exposure,
            max_adverse_price_bps,
            max_spread_bps,
            clear_risk_limits,
            ws_action_inflight,
        })
    }

    fn limit(&mut self) -> Result<Action, DslError> {
        let side = self.side()?;
        let amount = self.amount(false)?;
        self.expect("at")?;
        let price = self.price(false)?;
        let (mut sl, mut tp) = (None, None);
        let mut time_in_force = None;
        let mut post_only = false;
        while let Some(token) = self.peek() {
            if token.is("tif") && time_in_force.is_none() {
                self.advance();
                let token = self.next("gtc, ioc, or alo")?;
                post_only = token.is("alo");
                time_in_force = Some(if token.is("gtc") || post_only {
                    TimeInForce::Gtc
                } else if token.is("ioc") {
                    TimeInForce::Ioc
                } else {
                    return Err(DslError::new(
                        "invalid_argument",
                        token.start,
                        "Expected gtc, ioc, or alo",
                    ));
                });
            } else if !self.protection_modifier(&mut sl, &mut tp, false)? {
                break;
            }
        }
        Ok(Action::Limit {
            side,
            amount,
            price,
            time_in_force,
            post_only,
            sl,
            tp,
        })
    }

    fn amend(&mut self) -> Result<Action, DslError> {
        let order_id = self.order_id()?;
        let (mut price, mut amount) = (None, None);
        while let Some(token) = self.peek() {
            if token.is("at") && price.is_none() {
                self.advance();
                price = Some(self.price(false)?);
            } else if token.is("size") && amount.is_none() {
                self.advance();
                amount = Some(self.quantity_literal()?);
            } else {
                break;
            }
        }
        if price.is_none() && amount.is_none() {
            return Err(self.expected("at <price> or size <quantity>"));
        }
        Ok(Action::Amend {
            order_id,
            price,
            amount,
        })
    }

    fn trigger_prices(&mut self) -> Result<(Expr, Option<Expr>), DslError> {
        self.expect("at")?;
        let trigger = self.price(false)?;
        let limit = self
            .accept("limit")
            .then(|| self.price(false))
            .transpose()?;
        Ok((trigger, limit))
    }

    fn query(&mut self) -> Result<Action, DslError> {
        let ledger = self.accept("ledger");
        let target = self.identifier("a query target")?.to_owned();
        if ledger && !matches!(target.as_str(), "order" | "history" | "fills") {
            return Err(DslError::new(
                "invalid_argument",
                self.offset(),
                "Expected ledger order, history or fills",
            ));
        }
        let order_id = if target == "order" {
            let offset = self.offset();
            let id = self.identifier("a venue order ID or 0x client order ID")?;
            let numeric = id.bytes().all(|byte| byte.is_ascii_digit()) && id.parse::<u64>().is_ok();
            let hexadecimal = id.strip_prefix("0x").is_some_and(|hex| {
                hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
            });
            let nautilus_id = id.contains('-')
                && id.bytes().next().is_some_and(|b| b.is_ascii_alphabetic())
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
            if !numeric && !hexadecimal && !nautilus_id {
                return Err(DslError::new(
                    "invalid_argument",
                    offset,
                    "Expected a venue order ID or a 0x-prefixed 32-digit hexadecimal client order ID",
                ));
            }
            Some(id.to_owned())
        } else {
            None
        };

        let has_argument = self
            .peek()
            .is_some_and(|token| !token.is("if") && !token.is("--edge"));
        let mut instrument = match target.as_str() {
            "instrument" if has_argument => Some(self.venue_symbol()?.to_owned()),
            "balance" | "balances" | "positions" | "orders" | "algos" | "history" | "fills"
            | "order"
                if self.accept("for") =>
            {
                Some(self.venue_symbol()?.to_owned())
            }
            _ => None,
        };
        let (start_ms, end_ms) = if matches!(target.as_str(), "fills" | "funding") {
            self.query_range()?
        } else {
            (None, None)
        };
        if target == "fills" && instrument.is_none() && start_ms.is_some() && self.accept("for") {
            instrument = Some(self.venue_symbol()?.to_owned());
        }
        let page = if target == "instruments" && has_argument {
            let token = self.next("a positive page number")?;
            let page = token
                .text
                .parse::<u32>()
                .ok()
                .filter(|&page| page > 0 && token.kind == Kind::Number(Unit::Scalar))
                .ok_or_else(|| {
                    DslError::new(
                        "invalid_argument",
                        token.start,
                        "Expected a positive page number",
                    )
                })?;
            Some(page)
        } else {
            None
        };

        Ok(Action::Query {
            target: if ledger {
                format!("ledger {target}")
            } else {
                target
            },
            instrument,
            order_id,
            start_ms,
            end_ms,
            page,
        })
    }

    fn query_range(&mut self) -> Result<(Option<u64>, Option<u64>), DslError> {
        let start_ms = self.accept("from").then(|| self.unix_ms()).transpose()?;
        let offset = self.offset();
        if start_ms.is_none() && self.at("to") {
            return Err(DslError::new(
                "invalid_argument",
                offset,
                "Specify from <unix-ms> before to <unix-ms>",
            ));
        }
        let end_ms = self.accept("to").then(|| self.unix_ms()).transpose()?;
        if start_ms.zip(end_ms).is_some_and(|(start, end)| start > end) {
            return Err(DslError::new(
                "invalid_argument",
                offset,
                "The end timestamp must be at or after the start timestamp",
            ));
        }
        Ok((start_ms, end_ms))
    }

    fn unix_ms(&mut self) -> Result<u64, DslError> {
        let message = "a positive Unix timestamp in milliseconds";
        let token = self.next(message)?;
        token
            .text
            .parse::<u64>()
            .ok()
            .filter(|&value| value > 0 && token.kind == Kind::Number(Unit::Scalar))
            .ok_or_else(|| {
                DslError::new(
                    "invalid_argument",
                    token.start,
                    format!("Expected {message}"),
                )
            })
    }

    fn leverage(&mut self) -> Result<Action, DslError> {
        let token = self.next("a positive integer leverage")?;
        let leverage = token
            .text
            .parse::<u32>()
            .ok()
            .filter(|&value| value > 0 && token.kind == Kind::Number(Unit::Scalar))
            .ok_or_else(|| {
                DslError::new(
                    "invalid_argument",
                    token.start,
                    "Expected a positive integer leverage",
                )
            })?;
        let mode = self.peek().and_then(margin_mode);
        if mode.is_some() {
            self.advance();
        }
        Ok(Action::Leverage { leverage, mode })
    }

    fn margin(&mut self) -> Result<Action, DslError> {
        let token = self.next("cross, isolated, add, or remove")?;
        if let Some(mode) = margin_mode(token) {
            return Ok(Action::Margin { mode });
        }
        let add = token.is("add");
        if !add && !token.is("remove") {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                "Expected cross, isolated, add, or remove",
            ));
        }
        let amount = self.next("a positive USDC amount such as 50$")?;
        if amount.kind != Kind::Number(Unit::QuoteAmount)
            || !amount
                .text
                .bytes()
                .any(|digit| matches!(digit, b'1'..=b'9'))
        {
            return Err(DslError::new(
                "invalid_argument",
                amount.start,
                "Expected a positive USDC amount such as 50$",
            ));
        }
        Ok(Action::IsolatedMargin {
            add,
            amount: Expr {
                unit: Unit::QuoteAmount,
                value: Expression::Number {
                    decimal: amount.text.to_owned(),
                },
            },
        })
    }

    fn replay(&mut self) -> Result<ReplayCommand, DslError> {
        let operation = self.next("load, input, account, start, pause, resume, stop, or status")?;
        let command = if operation.is("load") {
            ReplayCommand::Load {
                path: self
                    .identifier("a catalog directory or run manifest")?
                    .into(),
            }
        } else if operation.is("input") {
            let path = self.next("a quoted Parquet path")?;
            if path.kind != Kind::Quoted || path.text.is_empty() {
                return Err(DslError::new(
                    "invalid_argument",
                    path.start,
                    "Expected a nonempty quoted Parquet path",
                ));
            }
            self.expect("from")?;
            let from = self.replay_time()?;
            self.expect("to")?;
            let to = self.replay_time()?;
            if from > to {
                return Err(DslError::new(
                    "invalid_argument",
                    operation.start,
                    "Replay from must be at or before to",
                ));
            }
            self.expect("speed")?;
            let token = self.next("a positive replay speed")?;
            let speed = Decimal::from_str_exact(token.text)
                .ok()
                .filter(|speed| token.kind == Kind::Number(Unit::Scalar) && *speed > Decimal::ZERO)
                .ok_or_else(|| {
                    DslError::new(
                        "invalid_argument",
                        token.start,
                        "Expected a positive replay speed",
                    )
                })?;
            ReplayCommand::Input {
                spec: ReplayInput {
                    path: path.text.into(),
                    from,
                    to,
                    speed,
                },
            }
        } else if operation.is("status") {
            ReplayCommand::Status {
                watch: self.accept("--watch"),
            }
        } else if operation.is("start") {
            ReplayCommand::Start
        } else if operation.is("pause") {
            ReplayCommand::Pause
        } else if operation.is("resume") {
            ReplayCommand::Resume
        } else if operation.is("stop") {
            ReplayCommand::Stop
        } else if operation.is("account") {
            self.expect("balance")?;
            self.accept("USDC");
            ReplayCommand::Account {
                balance_usdc: self.replay_decimal("a nonnegative USDC balance", true)?,
            }
        } else {
            return Err(unexpected(operation));
        };
        self.expect_end()?;
        Ok(command)
    }

    fn replay_decimal(&mut self, expected: &str, allow_zero: bool) -> Result<Decimal, DslError> {
        let token = self.next(expected)?;
        Decimal::from_str_exact(token.text)
            .ok()
            .filter(|value| {
                token.kind == Kind::Number(Unit::Scalar)
                    && (*value > Decimal::ZERO || (allow_zero && value.is_zero()))
            })
            .ok_or_else(|| {
                DslError::new(
                    "invalid_argument",
                    token.start,
                    format!("Expected {expected}"),
                )
            })
    }

    fn replay_time(&mut self) -> Result<u64, DslError> {
        let token = self.next("Unix milliseconds")?;
        token
            .text
            .parse::<u64>()
            .ok()
            .filter(|_| token.kind == Kind::Number(Unit::Scalar))
            .ok_or_else(|| {
                DslError::new(
                    "invalid_argument",
                    token.start,
                    "Expected nonnegative Unix milliseconds",
                )
            })
    }

    fn strategy(&mut self) -> Result<StrategyCommand, DslError> {
        let operation = self.next(
            "a strategy operation (start, pause, resume, stop, status, set, commands, or cmd)",
        )?;
        if operation.is("status") {
            let target = if self
                .peek()
                .is_some_and(|token| !token.is("if") && token.kind != Kind::Flag)
            {
                Some(
                    self.identifier("a strategy name, run ID, or '*'")?
                        .to_owned(),
                )
            } else {
                None
            };
            return Ok(StrategyCommand::Status { target });
        }
        if operation.is("commands") {
            let target = if self
                .peek()
                .is_some_and(|token| !token.is("if") && token.kind != Kind::Flag)
            {
                Some(self.identifier("a strategy name or run ID")?.to_owned())
            } else {
                None
            };
            return Ok(StrategyCommand::Commands { target });
        }
        if !matches!(
            operation.text,
            "start" | "pause" | "resume" | "stop" | "set" | "cmd"
        ) || operation.kind != Kind::Word
        {
            return Err(DslError::new(
                "invalid_argument",
                operation.start,
                "Unknown strategy operation",
            ));
        }
        let expected = match operation.text {
            "start" | "set" | "cmd" => "a strategy name or run ID",
            _ => "a strategy name, run ID, or '*'",
        };
        let target = self.identifier(expected)?.to_owned();
        Ok(match operation.text {
            "start" => StrategyCommand::Start {
                launch: Default::default(),
                target,
                candle_interval: None,
            },
            "pause" => StrategyCommand::Pause { target },
            "resume" => StrategyCommand::Resume { target },
            "stop" => StrategyCommand::Stop { target },
            "set" => {
                let (parameters, expected_version) = self.strategy_parameters()?;
                StrategyCommand::Set {
                    target,
                    parameters,
                    expected_version,
                }
            }
            "cmd" => {
                let cmd_tok = self.next("a custom command name")?;
                if cmd_tok.kind != Kind::Word {
                    return Err(DslError::new(
                        "invalid_argument",
                        cmd_tok.start,
                        "Expected a custom command name",
                    ));
                }
                if let Err(msg) = validate_custom_command_name(cmd_tok.text) {
                    return Err(DslError::new("invalid_argument", cmd_tok.start, msg));
                }
                let (args, expected_version) = self.key_value_args(true)?;
                StrategyCommand::InvokeCommand {
                    target,
                    command: cmd_tok.text.to_owned(),
                    args,
                    expected_version,
                }
            }
            _ => unreachable!(),
        })
    }

    fn strategy_candle_interval(&mut self) -> Result<String, DslError> {
        let invalid_interval = |offset| {
            DslError::new(
                "invalid_candle_interval",
                offset,
                "Expected a positive whole candle interval such as 1m, 4h, or 1M",
            )
        };
        let count = self.next("a candle interval such as 1m")?;
        if count.kind != Kind::Number(Unit::Scalar)
            || count.text.starts_with('0')
            || !count.text.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(invalid_interval(count.start));
        }
        let unit = self.next("a candle interval unit such as m")?;
        if count.end != unit.start
            || unit.kind != Kind::Word
            || !matches!(unit.text, "m" | "h" | "d" | "w" | "M")
        {
            return Err(invalid_interval(count.start));
        }
        if let Some(token) = self
            .peek()
            .filter(|token| token.is(",") || matches!(token.kind, Kind::Number(_)))
        {
            return Err(DslError::new(
                "invalid_candle_interval",
                token.start,
                "Specify one candle interval per strategy run",
            ));
        }
        Ok(self.input[count.start..unit.end].to_owned())
    }

    fn strategy_parameters(&mut self) -> Result<(Vec<StrategyParameter>, Option<u64>), DslError> {
        let mut parameters = Vec::new();
        let mut names = BTreeSet::new();
        let mut expected_version = None;

        while let Some(token) = self.peek() {
            if token.is("if") || token.kind == Kind::Flag {
                break;
            }
            if token.is("version")
                && !self
                    .tokens
                    .get(self.position + 1)
                    .is_some_and(|next| next.is("="))
            {
                if expected_version.is_some() {
                    return Err(DslError::new(
                        "invalid_argument",
                        token.start,
                        "Duplicate parameter version guard",
                    ));
                }
                self.advance();
                let ver_tok = self.next("a positive integer parameter version")?;
                let parsed = ver_tok
                    .text
                    .parse::<u64>()
                    .ok()
                    .filter(|&v| v > 0 && ver_tok.kind == Kind::Number(Unit::Scalar))
                    .ok_or_else(|| {
                        DslError::new(
                            "invalid_argument",
                            ver_tok.start,
                            "Expected a positive integer parameter version",
                        )
                    })?;
                expected_version = Some(parsed);
                continue;
            }

            let parameter = self.next("a parameter assignment such as spread=0.35")?;
            if !matches!(parameter.kind, Kind::Word | Kind::Variable) {
                return Err(DslError::new(
                    "invalid_syntax",
                    parameter.start,
                    "Expected a strategy parameter name",
                ));
            }
            if let Err(msg) = validate_param_name(parameter.text) {
                return Err(DslError::new("invalid_argument", parameter.start, msg));
            }
            if !names.insert(parameter.text) {
                return Err(DslError::new(
                    "invalid_argument",
                    parameter.start,
                    "Duplicate strategy parameter",
                ));
            }
            self.expect("=")?;
            let value = self.strategy_arg_value()?;
            parameters.push(StrategyParameter {
                name: parameter.text.to_owned(),
                value,
            });
        }

        if parameters.is_empty() {
            return Err(self.expected("a parameter assignment such as spread=0.35"));
        }
        Ok((parameters, expected_version))
    }

    fn key_value_args(
        &mut self,
        allow_version_guard: bool,
    ) -> Result<(BTreeMap<String, StrategyArgValue>, Option<String>), DslError> {
        let mut args = BTreeMap::new();
        let mut expected_version = None;

        while let Some(token) = self.peek() {
            if token.is("if") || token.kind == Kind::Flag {
                break;
            }
            if allow_version_guard
                && token.is("version")
                && !self
                    .tokens
                    .get(self.position + 1)
                    .is_some_and(|next| next.is("="))
            {
                if expected_version.is_some() {
                    return Err(DslError::new(
                        "invalid_argument",
                        token.start,
                        "Duplicate strategy version guard",
                    ));
                }
                self.advance();
                let ver = self.identifier("a strategy version hash")?.to_owned();
                expected_version = Some(ver);
                continue;
            }

            let key = self.next("a key=value argument")?;
            if !matches!(key.kind, Kind::Word | Kind::Variable) {
                return Err(DslError::new(
                    "invalid_syntax",
                    key.start,
                    "Expected a key=value argument",
                ));
            }
            if let Err(msg) = validate_param_name(key.text) {
                return Err(DslError::new("invalid_argument", key.start, msg));
            }
            self.expect("=")?;
            if args.contains_key(key.text) {
                return Err(DslError::new(
                    "invalid_argument",
                    key.start,
                    format!("Duplicate argument {:?}", key.text),
                ));
            }
            let value = self.strategy_arg_value()?;
            args.insert(key.text.to_owned(), value);
        }

        Ok((args, expected_version))
    }

    fn strategy_arg_value(&mut self) -> Result<StrategyArgValue, DslError> {
        let token = self.next("a value")?;
        if token.kind == Kind::Quoted {
            return Ok(StrategyArgValue::String {
                value: token.text.to_owned(),
            });
        }
        if token.kind == Kind::Word
            && matches!(token.text, "true" | "false")
            && !self
                .peek()
                .is_some_and(|next| next.start == token.end && !next.is("="))
        {
            return Ok(StrategyArgValue::Boolean {
                value: token.text == "true",
            });
        }
        if (token.is("-") || token.is("+"))
            && let Some(num) = self.peek().filter(|next| {
                next.start == token.end && matches!(next.kind, Kind::Number(Unit::Scalar))
            })
        {
            self.advance();
            if let Some(extra) = self.peek().filter(|next| next.start == num.end) {
                return Err(unexpected(extra));
            }
            let sign = if token.is("-") { "-" } else { "" };
            return Ok(StrategyArgValue::Number {
                value: format!("{sign}{}", num.text),
            });
        }
        if let Kind::Number(unit) = token.kind {
            if unit != Unit::Scalar {
                return Err(DslError::new(
                    "invalid_argument",
                    token.start,
                    "Unit suffixes ($, %, bps) are not valid in strategy parameter values",
                ));
            }
            let mut end = token.end;
            let mut joined = false;
            while let Some(next) = self
                .peek()
                .filter(|next| next.start == end && !next.is("="))
            {
                self.advance();
                end = next.end;
                joined = true;
            }
            return if joined {
                Ok(StrategyArgValue::String {
                    value: self.input[token.start..end].to_owned(),
                })
            } else {
                Ok(StrategyArgValue::Number {
                    value: token.text.to_owned(),
                })
            };
        }
        if token.kind == Kind::Word {
            let mut end = token.end;
            while let Some(next) = self
                .peek()
                .filter(|next| next.start == end && !next.is("="))
            {
                self.advance();
                end = next.end;
            }
            return Ok(StrategyArgValue::String {
                value: self.input[token.start..end].to_owned(),
            });
        }
        Err(DslError::new(
            "invalid_argument",
            token.start,
            "Expected a number, boolean, or string value",
        ))
    }

    fn market(&mut self, side: OrderSide) -> Result<Action, DslError> {
        let (amount, risk, stop) = self.sized_order()?;
        let protection_offset = self.offset();
        let (mut sl, mut tp) = (None, None);
        let mut slippage_bps = None;
        while let Some(token) = self.peek() {
            if token.is("slippage") && slippage_bps.is_none() {
                self.advance();
                let value = self.next("slippage as a percentage or in basis points")?;
                slippage_bps = Some(parse_slippage_bps(value).ok_or_else(|| {
                    DslError::new(
                        "invalid_argument",
                        value.start,
                        "Slippage must be 0 to 10000 whole basis points, such as 0.5% or 50bps",
                    )
                })?);
            } else if !self.protection_modifier(&mut sl, &mut tp, false)? {
                break;
            }
        }
        if (risk || stop.is_some()) && (sl.is_some() || tp.is_some()) {
            return Err(DslError::new(
                "invalid_argument",
                protection_offset,
                "Use sl and tp with a plain entry amount. Risk sizing and legacy stop use their own syntax.",
            ));
        }
        Ok(Action::Market {
            side,
            amount,
            risk,
            stop,
            slippage_bps,
            sl,
            tp,
        })
    }

    fn protection_modifier(
        &mut self,
        sl: &mut Option<Expr>,
        tp: &mut Option<Expr>,
        allow_legacy_labels: bool,
    ) -> Result<bool, DslError> {
        let Some(token) = self.peek() else {
            return Ok(false);
        };
        let (protection, leg) = if token.is("sl") || (allow_legacy_labels && token.is("stop")) {
            (sl, "stop-loss")
        } else if token.is("tp") || (allow_legacy_labels && token.is("take")) {
            (tp, "take-profit")
        } else {
            return Ok(false);
        };
        if protection.is_some() {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                format!("Duplicate {leg} modifier"),
            ));
        }
        self.advance();
        *protection = Some(if token.is("sl") || token.is("tp") {
            self.protection_price()?
        } else {
            self.price(false)?
        });
        Ok(true)
    }

    fn position_size_literal(&mut self) -> Result<Expr, DslError> {
        let Some(token) = self
            .peek()
            .filter(|token| token.kind == Kind::Number(Unit::Percent))
        else {
            return self.quantity_literal();
        };
        let (whole, fraction) = token.text.split_once('.').unwrap_or((token.text, ""));
        let whole = whole.trim_start_matches('0');
        let has_fraction = fraction.bytes().any(|digit| digit != b'0');
        let zero = whole.is_empty() && !has_fraction;
        let exceeds_full = whole.len() > 2 && (whole != "100" || has_fraction);
        if zero || exceeds_full {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                "Enter a positive position percentage up to 100%",
            ));
        }
        self.advance();
        Ok(Expr {
            unit: Unit::Percent,
            value: Expression::Number {
                decimal: token.text.to_owned(),
            },
        })
    }

    fn protection_price(&mut self) -> Result<Expr, DslError> {
        let number_position = self.position + usize::from(self.at("+") || self.at("-"));
        let Some(token) = self
            .tokens
            .get(number_position)
            .copied()
            .filter(|token| token.kind == Kind::Number(Unit::Percent))
        else {
            let offset = self.offset();
            let price = self.price(false)?;
            if matches!(&price.value, Expression::RelativePrice { offset } if offset.unit == Unit::Percent)
            {
                return Err(DslError::new(
                    "invalid_argument",
                    offset,
                    "Expected a positive percentage such as 2%",
                ));
            }
            return Ok(price);
        };
        if self.at("-") || !token.text.bytes().any(|digit| matches!(digit, b'1'..=b'9')) {
            return Err(DslError::new(
                "invalid_argument",
                self.offset(),
                "Expected a positive percentage such as 2%",
            ));
        }
        self.accept("+");
        self.advance();
        Ok(Expr {
            unit: Unit::Percent,
            value: Expression::Number {
                decimal: token.text.to_owned(),
            },
        })
    }

    fn close(&mut self) -> Result<Action, DslError> {
        if self.accept("all") {
            return Ok(Action::CloseAll);
        }
        let amount = self
            .peek()
            .is_some_and(|token| !token.is("for"))
            .then(|| self.position_size_literal())
            .transpose()?;
        Ok(Action::Close { amount })
    }

    fn quantity_literal(&mut self) -> Result<Expr, DslError> {
        let token = self.next("a positive base-asset quantity")?;
        if token.kind != Kind::Number(Unit::Scalar)
            || !token
                .text
                .parse::<Quantity>()
                .is_ok_and(|qty| !qty.is_zero())
        {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                "Expected a positive base-asset quantity",
            ));
        }
        Ok(Expr {
            unit: Unit::Quantity,
            value: Expression::Number {
                decimal: token.text.to_owned(),
            },
        })
    }

    fn sized_order(&mut self) -> Result<(Expr, bool, Option<Expr>), DslError> {
        let risk = self.accept("risk");
        let amount = self.amount(risk)?;
        let stop = if self.accept("stop") {
            Some(self.price(false)?)
        } else if risk {
            return Err(self.expected("stop"));
        } else {
            None
        };
        Ok((amount, risk, stop))
    }

    fn sliced(&mut self) -> Result<(OrderSide, Expr, Expr), DslError> {
        let side = self.side()?;
        let amount = self.amount(false)?;
        self.expect("into")?;
        Ok((side, amount, self.typed(Unit::Scalar)?))
    }

    fn twap(&mut self) -> Result<Action, DslError> {
        let side = self.side()?;
        let amount_offset = self.offset();
        let amount = self.amount(false)?;
        if self.accept("into") {
            let slices = self.typed(Unit::Scalar)?;
            let mut duration = None;
            let mut limit_price = None;
            while let Some(token) = self.peek() {
                if token.is("over") && duration.is_none() {
                    self.advance();
                    duration = Some(self.typed(Unit::Scalar)?);
                } else if token.is("limit") && limit_price.is_none() {
                    self.advance();
                    limit_price = Some(self.price(false)?);
                } else {
                    break;
                }
            }
            return Ok(Action::Twap {
                side,
                amount,
                slices,
                duration,
                limit_price,
            });
        }

        if !self.accept("over") {
            return Err(self.expected("over <minutes> or into <slices>"));
        }
        validate_native_amount(&amount, amount_offset)?;
        let token = self.next("5 to 10080 whole minutes")?;
        let minutes = token
            .text
            .parse::<u32>()
            .ok()
            .filter(|minutes| {
                token.kind == Kind::Number(Unit::Scalar)
                    && (MIN_NATIVE_TWAP_MINUTES..=MAX_NATIVE_TWAP_MINUTES).contains(minutes)
            })
            .ok_or_else(|| {
                DslError::new(
                    "invalid_argument",
                    token.start,
                    "Expected 5 to 10080 whole minutes",
                )
            })?;
        Ok(Action::NativeTwap {
            side,
            amount,
            minutes,
            randomize: self.accept("randomize"),
        })
    }

    fn trailing(&mut self) -> Result<Action, DslError> {
        let side = self.side()?;
        let amount_offset = self.offset();
        let amount = self.amount(false)?;
        validate_native_amount(&amount, amount_offset)?;
        self.expect("by")?;

        let retracement_offset = self.offset();
        let mut retracement = self.expression()?;
        if retracement.unit != Unit::Percent {
            require(&mut retracement, Unit::Price, retracement_offset)?;
        }
        require_positive_literal(
            &retracement,
            retracement_offset,
            "Expected a positive retracement percentage or price distance",
        )?;

        let activation_price = if self.accept("activate") {
            let offset = self.offset();
            let price = self.typed(Unit::Price)?;
            require_positive_literal(&price, offset, "Expected a positive activation price")?;
            Some(price)
        } else {
            None
        };
        Ok(Action::TrailingStop {
            side,
            amount,
            retracement,
            activation_price,
        })
    }

    fn amount(&mut self, risk: bool) -> Result<Expr, DslError> {
        if risk {
            return self.typed(Unit::QuoteAmount);
        }

        let offset = self.offset();
        let mut amount = self.expression()?;
        if !matches!(
            amount.unit,
            Unit::QuoteAmount | Unit::Percent | Unit::Quantity
        ) {
            require(&mut amount, Unit::Quantity, offset)?;
        }
        if amount.unit == Unit::Percent {
            validate_order_percentage(&amount, offset)?;
        }
        Ok(amount)
    }

    fn price(&mut self, allow_ratio: bool) -> Result<Expr, DslError> {
        let offset = self.offset();
        let relative = self.at("+") || self.at("-");
        let mut price = self.expression()?;
        if allow_ratio
            && matches!(
                price.unit,
                Unit::Percent | Unit::BasisPoints | Unit::Unspecified
            )
        {
            return Ok(price);
        }
        if !relative || !matches!(price.unit, Unit::Percent | Unit::BasisPoints) {
            require(&mut price, Unit::Price, offset)?;
        }
        if relative {
            self.dependency("$mid".to_owned());
            price = Expr {
                unit: Unit::Price,
                value: Expression::RelativePrice {
                    offset: Box::new(price),
                },
            };
        }
        Ok(price)
    }

    fn condition(&mut self) -> Result<Expr, DslError> {
        self.typed(Unit::Boolean)
    }

    fn typed(&mut self, unit: Unit) -> Result<Expr, DslError> {
        let offset = self.offset();
        let mut expression = self.expression()?;
        require(&mut expression, unit, offset)?;
        Ok(expression)
    }

    fn side(&mut self) -> Result<OrderSide, DslError> {
        let token = self.next("buy or sell")?;
        order_side(token)
            .ok_or_else(|| DslError::new("invalid_argument", token.start, "Expected buy or sell"))
    }

    fn order_id(&mut self) -> Result<ClientOrderId, DslError> {
        let offset = self.offset();
        let id = self.identifier("a venue order ID or client order ID")?;
        ClientOrderId::new_checked(id)
            .map_err(|error| DslError::new("invalid_argument", offset, error.to_string()))
    }

    fn venue_symbol(&mut self) -> Result<&'a str, DslError> {
        if let Some(token) = self.peek().filter(|token| {
            token.kind == Kind::Variable
                || (token.kind == Kind::Symbol && token.text.starts_with('#'))
        }) {
            self.advance();
            return Ok(&self.input[token.start..token.end]);
        }
        self.identifier("a venue symbol such as BTC")
    }

    fn identifier(&mut self, expected: &str) -> Result<&'a str, DslError> {
        let token = self.next(expected)?;
        if token.kind == Kind::Quoted && !token.text.is_empty() {
            return Ok(token.text);
        }
        if !matches!(token.kind, Kind::Word | Kind::Number(_)) && !token.is("*") {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                format!("Expected {expected}"),
            ));
        }
        // Keep adjacent tokens together for unquoted IDs such as a UUID.
        let mut end = token.end;
        while let Some(next) = self.peek().filter(|next| next.start == end) {
            self.advance();
            end = next.end;
        }
        Ok(&self.input[token.start..end])
    }

    pub(super) fn peek(&self) -> Option<Token<'a>> {
        self.tokens.get(self.position).copied()
    }

    pub(super) fn offset(&self) -> usize {
        self.peek().map_or(self.input.len(), |token| token.start)
    }

    pub(super) fn advance(&mut self) {
        self.position += 1;
    }

    pub(super) fn next(&mut self, expected: &str) -> Result<Token<'a>, DslError> {
        let token = self.peek().ok_or_else(|| self.expected(expected))?;
        self.advance();
        Ok(token)
    }

    fn at(&self, text: &str) -> bool {
        self.peek().is_some_and(|token| token.is(text))
    }

    fn accept(&mut self, text: &str) -> bool {
        if self.at(text) {
            self.advance();
            true
        } else {
            false
        }
    }

    pub(super) fn expect(&mut self, text: &str) -> Result<(), DslError> {
        if self.accept(text) {
            Ok(())
        } else {
            Err(self.expected(text))
        }
    }

    fn expect_end(&self) -> Result<(), DslError> {
        match self.peek() {
            Some(token) => Err(unexpected(token)),
            None => Ok(()),
        }
    }

    fn expected(&self, expected: &str) -> DslError {
        let code = if self.peek().is_some() {
            "invalid_syntax"
        } else {
            "incomplete_input"
        };
        DslError::new(code, self.offset(), format!("Expected {expected}"))
    }

    pub(super) fn dependency(&mut self, name: String) {
        self.dependencies.insert(name);
    }
}

fn unexpected(token: Token<'_>) -> DslError {
    DslError::new(
        "invalid_syntax",
        token.start,
        format!("Unexpected {:?}", token.text),
    )
}

fn order_side(token: Token<'_>) -> Option<OrderSide> {
    if token.is("buy") {
        Some(OrderSide::Buy)
    } else if token.is("sell") {
        Some(OrderSide::Sell)
    } else {
        None
    }
}

fn margin_mode(token: Token<'_>) -> Option<MarginMode> {
    if token.is("cross") {
        Some(MarginMode::Cross)
    } else if token.is("isolated") {
        Some(MarginMode::Isolated)
    } else {
        None
    }
}

fn supports_reduce(action: &Action) -> bool {
    matches!(
        action,
        Action::Limit { .. }
            | Action::Market { .. }
            | Action::Stop { .. }
            | Action::Take { .. }
            | Action::Chase { .. }
            | Action::Scale { .. }
            | Action::Swarm { .. }
            | Action::Twap { .. }
            | Action::NativeTwap { .. }
            | Action::TrailingStop { .. }
    )
}

fn validate_native_amount(amount: &Expr, offset: usize) -> Result<(), DslError> {
    require_positive_literal(
        amount,
        offset,
        "Expected a positive base-asset quantity, quote notional, or percentage",
    )
}

fn validate_order_percentage(amount: &Expr, offset: usize) -> Result<(), DslError> {
    let invalid = match &amount.value {
        Expression::Number { decimal } => !Decimal::from_str_exact(decimal)
            .is_ok_and(|percent| percent > Decimal::ZERO && percent <= Decimal::ONE_HUNDRED),
        Expression::Unary {
            op: UnaryOp::Negate,
            operand,
        } => operand.literal().is_some(),
        _ => false,
    };
    if invalid {
        return Err(DslError::new(
            "invalid_argument",
            offset,
            "Enter a positive order percentage up to 100%",
        ));
    }
    Ok(())
}

fn require_positive_literal(expr: &Expr, offset: usize, message: &str) -> Result<(), DslError> {
    if expr
        .literal()
        .and_then(|literal| Decimal::from_str_exact(literal).ok())
        .is_some_and(|decimal| decimal > Decimal::ZERO)
    {
        Ok(())
    } else {
        Err(DslError::new("invalid_argument", offset, message))
    }
}

fn parse_slippage_bps(token: Token<'_>) -> Option<u32> {
    let (whole, fraction) = token.text.split_once('.').unwrap_or((token.text, ""));
    let whole = if whole.is_empty() {
        0
    } else {
        whole.parse::<u32>().ok()?
    };
    let fraction = fraction.trim_end_matches('0');
    let bps = match token.kind {
        Kind::Number(Unit::Percent) => {
            let hundredths = match fraction.as_bytes() {
                [] => 0,
                [first] => u32::from(*first - b'0') * 10,
                [first, second] => u32::from(*first - b'0') * 10 + u32::from(*second - b'0'),
                _ => return None,
            };
            whole.checked_mul(100)?.checked_add(hundredths)?
        }
        Kind::Number(Unit::BasisPoints) if fraction.is_empty() => whole,
        _ => return None,
    };
    (bps <= 10_000).then_some(bps)
}
