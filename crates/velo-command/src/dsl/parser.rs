use std::collections::BTreeSet;

use nautilus_model::{enums::OrderSide, identifiers::ClientOrderId, types::Quantity};

use super::{
    Action, ActionKind, BUILTIN_ACTIONS, CompiledCommand, DslError, Expr, Expression,
    RequiredCapability, StrategyCommand, StrategyParameter, Unit,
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
        let action = if let Some(side) = order_side(token) {
            self.market(side)?
        } else {
            let kind = BUILTIN_ACTIONS
                .iter()
                .copied()
                .find(|kind| token.is(kind.as_str()));
            self.action(kind.ok_or_else(|| {
                DslError::new(
                    "unknown_action",
                    token.start,
                    format!("Unknown action {:?}", token.text),
                )
            })?)?
        };

        let mut edge = false;
        let mut reduce_only = false;
        let mut condition = None;
        while let Some(token) = self.peek() {
            if token.is("--edge") && !edge {
                self.advance();
                edge = true;
            } else if token.is("reduce") && !reduce_only && supports_reduce(&action) {
                self.advance();
                reduce_only = true;
            } else if token.is("if") && condition.is_none() {
                self.advance();
                condition = Some(self.condition()?);
            } else {
                return Err(DslError::new(
                    "invalid_syntax",
                    token.start,
                    format!("Unexpected {:?}", token.text),
                ));
            }
        }
        reduce_only |= matches!(
            &action,
            Action::Close { .. } | Action::Stop { amount: None, .. }
        );
        let mut required_capabilities = action.kind().required_capabilities().to_vec();
        if edge {
            required_capabilities.push(RequiredCapability::Edge);
        }

        Ok(CompiledCommand {
            action,
            condition,
            dependencies: self.dependencies.into_iter().collect(),
            required_capabilities,
            edge,
            reduce_only,
        })
    }

    fn action(&mut self, kind: ActionKind) -> Result<Action, DslError> {
        Ok(match kind {
            ActionKind::Limit => {
                let side = self.side()?;
                let amount = self.amount(false)?;
                self.expect("at")?;
                Action::Limit {
                    side,
                    amount,
                    price: self.price(false)?,
                }
            }
            ActionKind::Cancel => {
                let offset = self.offset();
                let id = self.identifier("a venue order ID or client order ID")?;
                let order_id = ClientOrderId::new_checked(id).map_err(|error| {
                    DslError::new("invalid_argument", offset, error.to_string())
                })?;
                Action::Cancel { order_id }
            }
            ActionKind::Close => self.close()?,
            ActionKind::Query => self.query()?,
            ActionKind::Market => {
                let side = self.side()?;
                self.market(side)?
            }
            ActionKind::Stop => {
                let side = self.side()?;
                let amount = (!self.at("at")).then(|| self.amount(false)).transpose()?;
                self.expect("at")?;
                Action::Stop {
                    side,
                    amount,
                    price: self.price(false)?,
                }
            }
            ActionKind::Chase => {
                let side = self.side()?;
                let (amount, risk, stop) = self.sized_order()?;
                self.expect("to")?;
                Action::Chase {
                    side,
                    amount,
                    risk,
                    stop,
                    target: self.price(true)?,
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
                Action::Swarm {
                    side,
                    amount,
                    slices,
                    irregular: self.accept("irregular"),
                }
            }
            ActionKind::Twap => {
                let (side, amount, slices) = self.sliced()?;
                let duration = self
                    .accept("over")
                    .then(|| self.typed(Unit::Scalar))
                    .transpose()?;
                Action::Twap {
                    side,
                    amount,
                    slices,
                    duration,
                }
            }
            ActionKind::Strategy => Action::Strategy {
                command: self.strategy()?,
            },
            ActionKind::Handover => {
                let instrument = self.identifier("an instrument")?.to_owned();
                self.expect("to")?;
                let strategy = self.identifier("a strategy")?.to_owned();
                Action::Handover {
                    instrument,
                    strategy,
                }
            }
            ActionKind::Nuke => Action::Nuke {
                all: self.accept("--all"),
            },
        })
    }

    fn query(&mut self) -> Result<Action, DslError> {
        let target = self.identifier("a query target")?.to_owned();
        let order_id = if target == "order" {
            let offset = self.offset();
            let id = self.identifier("a venue order ID or 0x client order ID")?;
            let numeric = id.bytes().all(|byte| byte.is_ascii_digit()) && id.parse::<u64>().is_ok();
            let hexadecimal = id.strip_prefix("0x").is_some_and(|hex| {
                hex.len() == 32 && hex.bytes().all(|byte| byte.is_ascii_hexdigit())
            });
            if !numeric && !hexadecimal {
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

        Ok(Action::Query { target, order_id })
    }

    fn strategy(&mut self) -> Result<StrategyCommand, DslError> {
        let operation = self.next("a strategy operation (start, pause, status, or set)")?;
        if operation.is("status") {
            let target = if self
                .peek()
                .is_some_and(|token| !token.is("if") && token.kind != Kind::Flag)
            {
                Some(self.identifier("a strategy")?.to_owned())
            } else {
                None
            };
            return Ok(StrategyCommand::Status { target });
        }
        if !matches!(operation.text, "start" | "pause" | "set") || operation.kind != Kind::Word {
            return Err(DslError::new(
                "invalid_argument",
                operation.start,
                "Unknown strategy operation",
            ));
        }
        let target = self.identifier("a strategy")?.to_owned();
        Ok(match operation.text {
            "start" => StrategyCommand::Start { target },
            "pause" => StrategyCommand::Pause { target },
            _ => StrategyCommand::Set {
                target,
                parameters: self.strategy_parameters()?,
            },
        })
    }

    fn strategy_parameters(&mut self) -> Result<Vec<StrategyParameter>, DslError> {
        let mut parameters = Vec::new();
        let mut names = BTreeSet::new();
        loop {
            let parameter = self.next("a parameter assignment such as @skew=0.35")?;
            if parameter.kind != Kind::Variable {
                return Err(DslError::new(
                    "invalid_syntax",
                    parameter.start,
                    "Expected a strategy parameter name",
                ));
            }
            if !names.insert(parameter.text) {
                return Err(DslError::new(
                    "invalid_argument",
                    parameter.start,
                    "Duplicate strategy parameter",
                ));
            }
            self.expect("=")?;
            parameters.push(StrategyParameter {
                name: parameter.text.to_owned(),
                value: self.expression()?,
            });
            if !self
                .peek()
                .is_some_and(|token| token.kind == Kind::Variable)
            {
                return Ok(parameters);
            }
        }
    }

    fn market(&mut self, side: OrderSide) -> Result<Action, DslError> {
        let (amount, risk, stop) = self.sized_order()?;
        Ok(Action::Market {
            side,
            amount,
            risk,
            stop,
        })
    }

    fn close(&mut self) -> Result<Action, DslError> {
        let Some(token) = self.peek() else {
            return Ok(Action::Close { amount: None });
        };
        self.advance();
        if token.kind != Kind::Number(Unit::Scalar)
            || !token
                .text
                .parse::<Quantity>()
                .is_ok_and(|qty| !qty.is_zero())
        {
            return Err(DslError::new(
                "invalid_argument",
                token.start,
                "Expected a positive BTC quantity",
            ));
        }
        if let Some(token) = self.peek() {
            return Err(DslError::new(
                "invalid_syntax",
                token.start,
                format!("Unexpected {:?}", token.text),
            ));
        }
        Ok(Action::Close {
            amount: Some(Expr {
                unit: Unit::Quantity,
                value: Expression::Number {
                    decimal: token.text.to_owned(),
                },
            }),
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

fn order_side(token: Token<'_>) -> Option<OrderSide> {
    if token.is("buy") {
        Some(OrderSide::Buy)
    } else if token.is("sell") {
        Some(OrderSide::Sell)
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
            | Action::Chase { .. }
            | Action::Scale { .. }
            | Action::Swarm { .. }
            | Action::Twap { .. }
    )
}
