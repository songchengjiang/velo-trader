use super::{DslError, Unit};

const MAX_INPUT_BYTES: usize = 4_096;
const MAX_TOKENS: usize = 128;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Kind {
    Word,
    Number(Unit),
    Context,
    Variable,
    Flag,
    Quoted,
    Symbol,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Token<'a> {
    pub kind: Kind,
    pub text: &'a str,
    pub start: usize,
    pub end: usize,
}

impl Token<'_> {
    pub fn is(self, text: &str) -> bool {
        matches!(self.kind, Kind::Word | Kind::Flag | Kind::Symbol) && self.text == text
    }
}

pub(super) fn lex(input: &str) -> Result<Vec<Token<'_>>, DslError> {
    if input.len() > MAX_INPUT_BYTES {
        return Err(DslError::new(
            "input_limit",
            0,
            "Command exceeds 4096 bytes",
        ));
    }

    let mut tokens = Vec::new();
    let mut lexer = Lexer { input, offset: 0 };
    while let Some(token) = lexer.next()? {
        if tokens.len() == MAX_TOKENS {
            return Err(DslError::new(
                "input_limit",
                token.start,
                "Command exceeds 128 tokens",
            ));
        }
        tokens.push(token);
    }
    Ok(tokens)
}

pub(super) fn first_token(input: &str) -> Result<Option<Token<'_>>, DslError> {
    Lexer { input, offset: 0 }.next()
}

struct Lexer<'a> {
    input: &'a str,
    offset: usize,
}

impl<'a> Lexer<'a> {
    fn next(&mut self) -> Result<Option<Token<'a>>, DslError> {
        self.consume(|byte| byte.is_ascii_whitespace());
        let start = self.offset;
        let suffix = &self.input[start..];
        let Some(&first) = suffix.as_bytes().first() else {
            return Ok(None);
        };

        let (kind, text) = match first {
            b'0'..=b'9' => self.number(),
            b'.' if suffix.as_bytes().get(1).is_some_and(u8::is_ascii_digit) => self.number(),
            b'\'' | b'"' => self.quoted(first)?,
            b'$' | b'@' => self.reference(first)?,
            b'#' => {
                self.offset += 1;
                self.consume(identifier_byte);
                if self.offset == start + 1 {
                    return Err(self.missing_name("Expected an outcome symbol after #"));
                }
                (Kind::Symbol, &self.input[start..self.offset])
            }
            b'-' if suffix.starts_with("--") => self.flag()?,
            b'a'..=b'z' | b'A'..=b'Z' | b'_' => {
                self.consume(identifier_byte);
                (Kind::Word, &self.input[start..self.offset])
            }
            b'=' | b'<' | b'>' | b'!' | b'+' | b'-' | b'*' | b'/' | b'(' | b')' | b',' => {
                let paired = matches!(first, b'=' | b'<' | b'>' | b'!')
                    && suffix.as_bytes().get(1) == Some(&b'=');
                self.offset += if paired { 2 } else { 1 };
                (Kind::Symbol, &self.input[start..self.offset])
            }
            _ => {
                return Err(DslError::new(
                    "invalid_syntax",
                    start,
                    "Unexpected character",
                ));
            }
        };

        Ok(Some(Token {
            kind,
            text,
            start,
            end: self.offset,
        }))
    }

    fn consume(&mut self, predicate: impl Fn(u8) -> bool) {
        self.offset += self.input.as_bytes()[self.offset..]
            .iter()
            .take_while(|&&byte| predicate(byte))
            .count();
    }

    fn number(&mut self) -> (Kind, &'a str) {
        let start = self.offset;
        self.consume(|byte| byte.is_ascii_digit());
        if self.input[self.offset..].starts_with('.') {
            self.offset += 1;
            self.consume(|byte| byte.is_ascii_digit());
        }

        let text = &self.input[start..self.offset];
        let tail = &self.input[self.offset..];
        let (unit, consumed) = if tail.starts_with('$') {
            (Unit::QuoteAmount, 1)
        } else if tail.starts_with('%') {
            (Unit::Percent, 1)
        } else if tail.strip_prefix("bps").is_some_and(|suffix| {
            suffix
                .as_bytes()
                .first()
                .is_none_or(|&byte| !reference_byte(byte))
        }) {
            (Unit::BasisPoints, 3)
        } else {
            (Unit::Scalar, 0)
        };
        self.offset += consumed;
        (Kind::Number(unit), text)
    }

    fn quoted(&mut self, quote: u8) -> Result<(Kind, &'a str), DslError> {
        let start = self.offset + 1;
        let Some(length) = self.input[start..].find(char::from(quote)) else {
            return Err(DslError::new(
                "incomplete_input",
                self.input.len(),
                "Expected closing quote",
            ));
        };
        self.offset = start + length + 1;
        Ok((Kind::Quoted, &self.input[start..start + length]))
    }

    fn reference(&mut self, prefix: u8) -> Result<(Kind, &'a str), DslError> {
        self.offset += 1;
        let start = self.offset;
        self.consume(reference_byte);
        if start == self.offset {
            return Err(self.missing_name("Expected a name after the reference prefix"));
        }
        let kind = if prefix == b'$' {
            Kind::Context
        } else {
            Kind::Variable
        };
        Ok((kind, &self.input[start..self.offset]))
    }

    fn flag(&mut self) -> Result<(Kind, &'a str), DslError> {
        let start = self.offset;
        self.offset += 2;
        self.consume(identifier_byte);
        if self.offset == start + 2 {
            return Err(self.missing_name("Expected a flag name after --"));
        }
        Ok((Kind::Flag, &self.input[start..self.offset]))
    }

    fn missing_name(&self, message: &str) -> DslError {
        let code = if self.offset == self.input.len() {
            "incomplete_input"
        } else {
            "invalid_syntax"
        };
        DslError::new(code, self.offset, message)
    }
}

fn reference_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn identifier_byte(byte: u8) -> bool {
    reference_byte(byte) || matches!(byte, b'-' | b':' | b'.')
}
