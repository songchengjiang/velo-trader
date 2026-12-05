use super::{
    BinaryOp, DslError, Expr, Expression, UnaryOp, Unit,
    lex::{Kind, Token},
    parser::Parser,
};

const MAX_DEPTH: u8 = 32;

impl Parser<'_> {
    pub(super) fn expression(&mut self) -> Result<Expr, DslError> {
        let offset = self.offset();
        let value = self.infix(1, 0)?;
        if depth(&value) > MAX_DEPTH {
            return Err(depth_error(offset));
        }
        Ok(value)
    }

    fn infix(&mut self, minimum: u8, level: u8) -> Result<Expr, DslError> {
        if level >= MAX_DEPTH {
            return Err(depth_error(self.offset()));
        }
        let mut left = self.atom(level)?;
        while let Some((token, (op, precedence))) = self.peek().and_then(|token| {
            let operator = binary(token)?;
            (operator.1 >= minimum).then_some((token, operator))
        }) {
            self.advance();
            let right = self.infix(precedence + 1, level + 1)?;
            left = combine(op, left, right, token.start)?;
        }
        Ok(left)
    }

    fn atom(&mut self, level: u8) -> Result<Expr, DslError> {
        let token = self.next("an expression")?;
        match token.kind {
            Kind::Number(unit) => Ok(Expr {
                unit,
                value: Expression::Number {
                    decimal: token.text.to_owned(),
                },
            }),
            Kind::Context => self.context(token),
            Kind::Variable => {
                self.dependency(format!("@{}", token.text));
                Ok(Expr {
                    unit: Unit::Unspecified,
                    value: Expression::Variable {
                        name: token.text.to_owned(),
                    },
                })
            }
            Kind::Word if matches!(token.text, "true" | "false") => Ok(Expr {
                unit: Unit::Boolean,
                value: Expression::Boolean {
                    value: token.text == "true",
                },
            }),
            Kind::Symbol if token.text == "(" => {
                let nested = self.infix(1, level + 1)?;
                self.expect(")")?;
                Ok(nested)
            }
            Kind::Word | Kind::Symbol => {
                let op = match token.text {
                    "+" => UnaryOp::Positive,
                    "-" => UnaryOp::Negate,
                    "not" | "!" => UnaryOp::Not,
                    _ => {
                        return Err(DslError::new(
                            "invalid_syntax",
                            token.start,
                            "Expected an expression",
                        ));
                    }
                };
                let mut operand = self.infix(7, level + 1)?;
                if op == UnaryOp::Not {
                    require(&mut operand, Unit::Boolean, token.start)?;
                } else if operand.unit == Unit::Boolean {
                    return Err(unit_error(
                        token.start,
                        "Unary signs require a numeric value",
                    ));
                }
                Ok(Expr {
                    unit: operand.unit,
                    value: Expression::Unary {
                        op,
                        operand: Box::new(operand),
                    },
                })
            }
            _ => Err(DslError::new(
                "invalid_syntax",
                token.start,
                "Expected an expression",
            )),
        }
    }

    fn context(&mut self, token: Token<'_>) -> Result<Expr, DslError> {
        let (unit, takes_period) = match token.text {
            "size" => (Unit::Quantity, false),
            "entry" | "click" | "mid" | "vwap" | "spread" => (Unit::Price, false),
            "atr" | "ema" => (Unit::Price, true),
            "funding" => (Unit::Percent, false),
            "imb" => (Unit::Percent, true),
            "spread_bps" => (Unit::BasisPoints, false),
            _ => {
                return Err(DslError::new(
                    "unknown_input",
                    token.start,
                    format!("Unknown market or account input ${}", token.text),
                ));
            }
        };

        let period = if takes_period {
            self.expect("(")?;
            let parameter = self.next("a positive integer period")?;
            let value = parameter
                .text
                .parse::<u32>()
                .ok()
                .filter(|&value| value > 0);
            let value = match (parameter.kind, value) {
                (Kind::Number(Unit::Scalar), Some(value)) => value,
                _ => {
                    return Err(DslError::new(
                        "invalid_argument",
                        parameter.start,
                        "Indicator period must be a positive integer",
                    ));
                }
            };
            self.expect(")")?;
            self.dependency(format!("${}({value})", token.text));
            Some(value)
        } else {
            self.dependency(format!("${}", token.text));
            None
        };

        Ok(Expr {
            unit,
            value: Expression::Context {
                name: token.text.to_owned(),
                period,
            },
        })
    }
}

pub(super) fn require(value: &mut Expr, expected: Unit, offset: usize) -> Result<(), DslError> {
    if compatible(value.unit, expected) || coerce(value, expected) {
        Ok(())
    } else {
        Err(unit_error(
            offset,
            format!("Expected {expected:?}, found {:?}", value.unit),
        ))
    }
}

fn binary(token: Token<'_>) -> Option<(BinaryOp, u8)> {
    use BinaryOp::*;

    if !matches!(token.kind, Kind::Word | Kind::Symbol) {
        return None;
    }
    Some(match token.text {
        "or" => (Or, 1),
        "and" => (And, 2),
        "==" => (Equal, 3),
        "!=" => (NotEqual, 3),
        "<" => (Less, 4),
        "<=" => (LessEqual, 4),
        ">" => (Greater, 4),
        ">=" => (GreaterEqual, 4),
        "+" => (Add, 5),
        "-" => (Subtract, 5),
        "*" => (Multiply, 6),
        "/" => (Divide, 6),
        _ => return None,
    })
}

fn combine(op: BinaryOp, mut left: Expr, mut right: Expr, offset: usize) -> Result<Expr, DslError> {
    use BinaryOp::*;

    let unit = match op {
        Or | And => {
            require(&mut left, Unit::Boolean, offset)?;
            require(&mut right, Unit::Boolean, offset)?;
            Some(Unit::Boolean)
        }
        Equal | NotEqual => align(&mut left, &mut right).map(|_| Unit::Boolean),
        Less | LessEqual | Greater | GreaterEqual => align(&mut left, &mut right)
            .filter(|&unit| unit != Unit::Boolean)
            .map(|_| Unit::Boolean),
        Add | Subtract => align(&mut left, &mut right).filter(|&unit| unit != Unit::Boolean),
        Multiply => product(left.unit, right.unit),
        Divide => quotient(left.unit, right.unit),
    };
    let unit = unit.ok_or_else(|| {
        unit_error(
            offset,
            format!(
                "Cannot apply {op:?} to {:?} and {:?}",
                left.unit, right.unit
            ),
        )
    })?;
    Ok(Expr {
        unit,
        value: Expression::Binary {
            op,
            left: Box::new(left),
            right: Box::new(right),
        },
    })
}

fn align(left: &mut Expr, right: &mut Expr) -> Option<Unit> {
    if compatible(left.unit, right.unit) || coerce(right, left.unit) {
        Some(left.unit)
    } else if coerce(left, right.unit) {
        Some(right.unit)
    } else {
        None
    }
}

fn compatible(left: Unit, right: Unit) -> bool {
    left == right || (ratio(left) && ratio(right))
}

fn ratio(unit: Unit) -> bool {
    matches!(unit, Unit::Percent | Unit::BasisPoints)
}

fn coerce(value: &mut Expr, target: Unit) -> bool {
    // Bare numeric input may get a unit from its context. A calculated ratio
    // such as price / price already has meaning and cannot become a price.
    if value.unit == Unit::Unspecified
        || (matches!(target, Unit::Price | Unit::Quantity) && scalar_input(value))
    {
        value.unit = target;
        true
    } else {
        false
    }
}

fn scalar_input(value: &Expr) -> bool {
    value.unit == Unit::Scalar
        && match &value.value {
            Expression::Number { .. } => true,
            Expression::Unary { operand, .. } => scalar_input(operand),
            Expression::Binary { left, right, .. } => scalar_input(left) && scalar_input(right),
            _ => false,
        }
}

fn product(left: Unit, right: Unit) -> Option<Unit> {
    use Unit::*;

    match (left, right) {
        (Boolean, _) | (_, Boolean) => None,
        (Price, Quantity) | (Quantity, Price) => Some(QuoteAmount),
        (Scalar, other) | (other, Scalar) => Some(other),
        (Unspecified, _) | (_, Unspecified) => Some(Unspecified),
        (other, factor) if ratio(factor) => Some(other),
        (factor, other) if ratio(factor) => Some(other),
        _ => None,
    }
}

fn quotient(left: Unit, right: Unit) -> Option<Unit> {
    use Unit::*;

    match (left, right) {
        (Boolean, _) | (_, Boolean) => None,
        (value, Scalar) => Some(value),
        (QuoteAmount, Price) => Some(Quantity),
        (QuoteAmount, Quantity) => Some(Price),
        (Unspecified, _) | (_, Unspecified) => Some(Unspecified),
        (lhs, rhs) if compatible(lhs, rhs) => Some(Scalar),
        (value, factor) if ratio(factor) => Some(value),
        _ => None,
    }
}

fn depth(expr: &Expr) -> u8 {
    1 + match &expr.value {
        Expression::Unary { operand, .. } | Expression::RelativePrice { offset: operand } => {
            depth(operand)
        }
        Expression::Binary { left, right, .. } => depth(left).max(depth(right)),
        _ => 0,
    }
}

fn depth_error(offset: usize) -> DslError {
    DslError::new("input_limit", offset, "Expression is nested too deeply")
}

fn unit_error(offset: usize, message: impl Into<String>) -> DslError {
    DslError::new("unit_mismatch", offset, message)
}
