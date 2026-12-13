//! Spec-compliant (RFC 8259) recursive-descent JSON parser, compact/pretty
//! serializer, and streaming NDJSON reader/writer using only `std`.

use std::collections::BTreeMap;
use std::io::{BufRead, Write};

use crate::types::{EngineError, EngineResult, Record, Value};

/// Default maximum nesting depth for JSON parsing to prevent stack overflow.
pub const DEFAULT_MAX_DEPTH: usize = 128;

/// Configuration options for JSON serialization and parsing.
#[derive(Debug, Clone)]
pub struct JsonOptions {
    /// Emit indented multi-line JSON when `true`, compact single-line otherwise.
    pub pretty: bool,
    /// Number of spaces per indentation level when `pretty` is `true`.
    pub indent: usize,
    /// Maximum allowed nesting depth during parsing.
    pub max_depth: usize,
    /// Emit object keys in sorted order (always `true` for `BTreeMap`, kept for API clarity).
    pub sort_keys: bool,
}

impl Default for JsonOptions {
    fn default() -> Self {
        Self {
            pretty: false,
            indent: 2,
            max_depth: DEFAULT_MAX_DEPTH,
            sort_keys: true,
        }
    }
}

impl JsonOptions {
    /// Returns pretty-printing options with 2-space indentation.
    pub fn pretty() -> Self {
        Self {
            pretty: true,
            ..Self::default()
        }
    }
}

/// Recursive-descent RFC 8259 JSON parser.
pub struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
    line: usize,
    column: usize,
    depth: usize,
    max_depth: usize,
}

impl<'a> JsonParser<'a> {
    /// Creates a new parser over the UTF-8 input string.
    pub fn new(input: &'a str, max_depth: usize) -> Self {
        Self {
            bytes: input.as_bytes(),
            pos: 0,
            line: 1,
            column: 1,
            depth: 0,
            max_depth,
        }
    }

    /// Parses a complete JSON document, rejecting trailing non-whitespace tokens.
    pub fn parse_document(&mut self) -> EngineResult<Value> {
        self.skip_whitespace();
        if self.is_eof() {
            return Err(self.error("empty JSON input"));
        }
        let val = self.parse_value()?;
        self.skip_whitespace();
        if !self.is_eof() {
            return Err(self.error("unexpected trailing characters after JSON value"));
        }
        Ok(val)
    }

    fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn advance(&mut self) -> Option<u8> {
        let b = self.bytes.get(self.pos).copied()?;
        self.pos += 1;
        if b == b'\n' {
            self.line += 1;
            self.column = 1;
        } else {
            self.column += 1;
        }
        Some(b)
    }

    fn error(&self, msg: impl Into<String>) -> EngineError {
        EngineError::parse(self.line, self.column, msg)
    }

    fn skip_whitespace(&mut self) {
        while let Some(b) = self.peek() {
            match b {
                b' ' | b'\t' | b'\n' | b'\r' => {
                    self.advance();
                }
                _ => break,
            }
        }
    }

    fn parse_value(&mut self) -> EngineResult<Value> {
        self.skip_whitespace();
        let b = self
            .peek()
            .ok_or_else(|| self.error("unexpected end of input while expecting JSON value"))?;
        match b {
            b'n' => self.parse_null(),
            b't' | b'f' => self.parse_bool(),
            b'"' => self.parse_string().map(Value::Str),
            b'[' => self.parse_array(),
            b'{' => self.parse_object(),
            b'-' | b'0'..=b'9' => self.parse_number(),
            _ => Err(self.error(format!("unexpected byte '{}'", b as char))),
        }
    }

    fn expect_literal(&mut self, lit: &[u8]) -> EngineResult<()> {
        for &expected in lit {
            match self.advance() {
                Some(actual) if actual == expected => {}
                Some(actual) => {
                    return Err(self.error(format!(
                        "expected '{}', found '{}'",
                        expected as char, actual as char
                    )));
                }
                None => {
                    return Err(self.error("unexpected end of input in literal"));
                }
            }
        }
        Ok(())
    }

    fn parse_null(&mut self) -> EngineResult<Value> {
        self.expect_literal(b"null")?;
        Ok(Value::Null)
    }

    fn parse_bool(&mut self) -> EngineResult<Value> {
        match self.peek() {
            Some(b't') => {
                self.expect_literal(b"true")?;
                Ok(Value::Bool(true))
            }
            Some(b'f') => {
                self.expect_literal(b"false")?;
                Ok(Value::Bool(false))
            }
            _ => Err(self.error("invalid boolean literal")),
        }
    }

    fn parse_number(&mut self) -> EngineResult<Value> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.advance();
        }
        match self.peek() {
            Some(b'0') => {
                self.advance();
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(self.error("leading zeros are not allowed in JSON numbers"));
                }
            }
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.advance();
                }
            }
            _ => return Err(self.error("invalid number: expected digit")),
        }

        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.advance();
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.error("invalid number: expected digit after decimal point"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.advance();
            }
        }

        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.advance();
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.advance();
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.error("invalid number: expected exponent digits"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.advance();
            }
        }

        let slice = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| self.error("invalid UTF-8 in number"))?;

        if !is_float {
            if let Ok(i) = slice.parse::<i64>() {
                return Ok(Value::Int(i));
            }
        }

        let f = slice
            .parse::<f64>()
            .map_err(|_| self.error(format!("invalid float literal '{slice}'")))?;
        if !f.is_finite() {
            return Err(self.error(format!("non-finite number '{slice}'")));
        }
        Ok(Value::Float(f))
    }

    fn parse_string(&mut self) -> EngineResult<String> {
        if self.advance() != Some(b'"') {
            return Err(self.error("expected opening '\"'"));
        }
        let mut out = String::new();
        loop {
            let b = self
                .peek()
                .ok_or_else(|| self.error("unterminated string literal"))?;
            if b == b'"' {
                self.advance();
                return Ok(out);
            }
            if b == b'\\' {
                self.advance();
                let esc = self
                    .advance()
                    .ok_or_else(|| self.error("unterminated escape sequence"))?;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\x08'),
                    b'f' => out.push('\x0c'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            if self.advance() != Some(b'\\') || self.advance() != Some(b'u') {
                                return Err(self.error("expected low surrogate after high surrogate"));
                            }
                            let low = self.parse_hex4()?;
                            if !(0xDC00..=0xDFFF).contains(&low) {
                                return Err(self.error("invalid UTF-16 low surrogate"));
                            }
                            let combined =
                                0x10000 + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                            let ch = char::from_u32(combined)
                                .ok_or_else(|| self.error("invalid Unicode scalar value"))?;
                            out.push(ch);
                        } else if (0xDC00..=0xDFFF).contains(&code) {
                            return Err(self.error("unpaired UTF-16 low surrogate"));
                        } else {
                            let ch = char::from_u32(code as u32)
                                .ok_or_else(|| self.error("invalid Unicode code point"))?;
                            out.push(ch);
                        }
                    }
                    other => {
                        return Err(
                            self.error(format!("invalid escape sequence '\\{}'", other as char))
                        );
                    }
                }
            } else if b < 0x20 {
                return Err(self.error("unescaped control character in JSON string"));
            } else if b < 0x80 {
                self.advance();
                out.push(b as char);
            } else {
                // Decode multi-byte UTF-8 character starting at self.pos
                let rest = std::str::from_utf8(&self.bytes[self.pos..])
                    .map_err(|_| self.error("invalid UTF-8 sequence in string"))?;
                let ch = rest
                    .chars()
                    .next()
                    .ok_or_else(|| self.error("unexpected EOF in UTF-8 string"))?;
                for _ in 0..ch.len_utf8() {
                    self.advance();
                }
                out.push(ch);
            }
        }
    }

    fn parse_hex4(&mut self) -> EngineResult<u16> {
        let mut val: u16 = 0;
        for _ in 0..4 {
            let b = self
                .advance()
                .ok_or_else(|| self.error("unexpected EOF in \\uXXXX escape"))?;
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => return Err(self.error(format!("invalid hex digit '{}'", b as char))),
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }

    fn parse_array(&mut self) -> EngineResult<Value> {
        self.depth += 1;
        if self.depth > self.max_depth {
            return Err(self.error("maximum JSON nesting depth exceeded"));
        }
        self.advance(); // '['
        self.skip_whitespace();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.advance();
            self.depth -= 1;
            return Ok(Value::Array(items));
        }
        loop {
            items.push(self.parse_value()?);
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => {
                    self.advance();
                }
                Some(b']') => {
                    self.advance();
                    break;
                }
                _ => return Err(self.error("expected ',' or ']' in JSON array")),
            }
        }
        self.depth -= 1;
        Ok(Value::Array(items))
    }

    fn parse_object(&mut self) -> EngineResult<Value> {
        self.depth += 1;
        if self.depth > self.max_depth {
            return Err(self.error("maximum JSON nesting depth exceeded"));
        }
        self.advance(); // '{'
        self.skip_whitespace();
        let mut map = BTreeMap::new();
        if self.peek() == Some(b'}') {
            self.advance();
            self.depth -= 1;
            return Ok(Value::Object(map));
        }
        loop {
            self.skip_whitespace();
            if self.peek() != Some(b'"') {
                return Err(self.error("expected string key in JSON object"));
            }
            let key = self.parse_string()?;
            self.skip_whitespace();
            if self.advance() != Some(b':') {
                return Err(self.error("expected ':' after JSON object key"));
            }
            let val = self.parse_value()?;
            map.insert(key, val);
            self.skip_whitespace();
            match self.peek() {
                Some(b',') => {
                    self.advance();
                }
                Some(b'}') => {
                    self.advance();
                    break;
                }
                _ => return Err(self.error("expected ',' or '}' in JSON object")),
            }
        }
        self.depth -= 1;
        Ok(Value::Object(map))
    }
}

/// Parses a JSON string into a [`Value`] using default options.
pub fn parse_json(input: &str) -> EngineResult<Value> {
    parse_json_with_depth(input, DEFAULT_MAX_DEPTH)
}

/// Parses a JSON string into a [`Value`] with a custom maximum nesting depth.
pub fn parse_json_with_depth(input: &str, max_depth: usize) -> EngineResult<Value> {
    let mut parser = JsonParser::new(input, max_depth);
    parser.parse_document()
}

/// Parses a JSON object string directly into a [`Record`].
pub fn parse_record(input: &str) -> EngineResult<Record> {
    let val = parse_json(input)?;
    Record::from_value(&val)
}

/// Serializes a [`Value`] into a compact JSON string.
pub fn to_json(value: &Value) -> String {
    to_json_with_options(value, &JsonOptions::default())
}

/// Serializes a [`Value`] into a pretty-printed JSON string.
pub fn to_json_pretty(value: &Value) -> String {
    to_json_with_options(value, &JsonOptions::pretty())
}

/// Serializes a [`Value`] using explicit [`JsonOptions`].
pub fn to_json_with_options(value: &Value, opts: &JsonOptions) -> String {
    let mut out = String::new();
    write_json_value(value, opts, 0, &mut out);
    out
}

/// Serializes a [`Record`] as a JSON object string.
pub fn record_to_json(record: &Record, pretty: bool) -> String {
    let opts = if pretty {
        JsonOptions::pretty()
    } else {
        JsonOptions::default()
    };
    to_json_with_options(&record.to_value(), &opts)
}

fn write_json_value(value: &Value, opts: &JsonOptions, level: usize, out: &mut String) {
    match value {
        Value::Null => out.push_str("null"),
        Value::Bool(true) => out.push_str("true"),
        Value::Bool(false) => out.push_str("false"),
        Value::Int(i) => out.push_str(&i.to_string()),
        Value::Float(f) => {
            if f.is_finite() {
                let s = f.to_string();
                out.push_str(&s);
                if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                    out.push_str(".0");
                }
            } else {
                out.push_str("null");
            }
        }
        Value::Str(s) => write_escaped_string(s, out),
        Value::Array(items) => {
            if items.is_empty() {
                out.push_str("[]");
                return;
            }
            out.push('[');
            for (idx, item) in items.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if opts.pretty {
                    out.push('\n');
                    push_indent(out, opts.indent * (level + 1));
                }
                write_json_value(item, opts, level + 1, out);
            }
            if opts.pretty {
                out.push('\n');
                push_indent(out, opts.indent * level);
            }
            out.push(']');
        }
        Value::Object(map) => {
            if map.is_empty() {
                out.push_str("{}");
                return;
            }
            out.push('{');
            for (idx, (k, v)) in map.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                if opts.pretty {
                    out.push('\n');
                    push_indent(out, opts.indent * (level + 1));
                }
                write_escaped_string(k, out);
                if opts.pretty {
                    out.push_str(": ");
                } else {
                    out.push(':');
                }
                write_json_value(v, opts, level + 1, out);
            }
            if opts.pretty {
                out.push('\n');
                push_indent(out, opts.indent * level);
            }
            out.push('}');
        }
    }
}

fn push_indent(out: &mut String, spaces: usize) {
    for _ in 0..spaces {
        out.push(' ');
    }
}

fn write_escaped_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\x08' => out.push_str("\\b"),
            '\x0c' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", c as u32));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Parses newline-delimited JSON (NDJSON), skipping blank lines.
pub fn parse_ndjson(input: &str) -> EngineResult<Vec<Value>> {
    let mut values = Vec::new();
    for (idx, line) in input.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let val = parse_json(trimmed).map_err(|err| match err {
            EngineError::ParseError {
                column, message, ..
            } => EngineError::parse(idx + 1, column, message),
            other => other,
        })?;
        values.push(val);
    }
    Ok(values)
}

/// Parses NDJSON lines into [`Record`] values (each line must be a JSON object).
pub fn parse_ndjson_records(input: &str) -> EngineResult<Vec<Record>> {
    let values = parse_ndjson(input)?;
    let mut records = Vec::with_capacity(values.len());
    for val in values {
        records.push(Record::from_value(&val)?);
    }
    Ok(records)
}

/// Serializes a slice of [`Value`] items as newline-delimited JSON.
pub fn to_ndjson(values: &[Value]) -> String {
    let mut out = String::new();
    for val in values {
        out.push_str(&to_json(val));
        out.push('\n');
    }
    out
}

/// Serializes a slice of [`Record`] items as newline-delimited JSON.
pub fn records_to_ndjson(records: &[Record]) -> String {
    let mut out = String::new();
    for rec in records {
        out.push_str(&record_to_json(rec, false));
        out.push('\n');
    }
    out
}

/// Streaming NDJSON reader wrapping any [`BufRead`].
pub struct NdjsonReader<R: BufRead> {
    reader: R,
    line_num: usize,
    buf: String,
}

impl<R: BufRead> NdjsonReader<R> {
    /// Creates a new streaming NDJSON reader.
    pub fn new(reader: R) -> Self {
        Self {
            reader,
            line_num: 0,
            buf: String::new(),
        }
    }
}

impl<R: BufRead> Iterator for NdjsonReader<R> {
    type Item = EngineResult<Value>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            self.buf.clear();
            match self.reader.read_line(&mut self.buf) {
                Ok(0) => return None,
                Ok(_) => {
                    self.line_num += 1;
                    let trimmed = self.buf.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let res = parse_json(trimmed).map_err(|err| match err {
                        EngineError::ParseError {
                            column, message, ..
                        } => EngineError::parse(self.line_num, column, message),
                        other => other,
                    });
                    return Some(res);
                }
                Err(e) => return Some(Err(EngineError::from(e))),
            }
        }
    }
}

/// Streaming NDJSON writer wrapping any [`Write`].
pub struct NdjsonWriter<W: Write> {
    writer: W,
}

impl<W: Write> NdjsonWriter<W> {
    /// Creates a new streaming NDJSON writer.
    pub fn new(writer: W) -> Self {
        Self { writer }
    }

    /// Writes a single [`Value`] as a compact JSON line.
    pub fn write_value(&mut self, value: &Value) -> EngineResult<()> {
        let line = to_json(value);
        self.writer.write_all(line.as_bytes())?;
        self.writer.write_all(b"\n")?;
        Ok(())
    }

    /// Writes a single [`Record`] as a compact JSON object line.
    pub fn write_record(&mut self, record: &Record) -> EngineResult<()> {
        self.write_value(&record.to_value())
    }

    /// Flushes the underlying writer.
    pub fn flush(&mut self) -> EngineResult<()> {
        self.writer.flush()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_complex_json() {
        let input = r#"{
            "name": "NexusFlow",
            "version": 2,
            "ratio": 0.75,
            "active": true,
            "nothing": null,
            "tags": ["rust", "zero-deps", "\u0041\uD83D\uDE80"],
            "nested": {"k": "v\n\"quoted\""}
        }"#;
        let val = parse_json(input).expect("valid JSON");
        let compact = to_json(&val);
        let reparsed = parse_json(&compact).expect("reparse compact");
        assert_eq!(val, reparsed);

        let pretty = to_json_pretty(&val);
        let reparsed_pretty = parse_json(&pretty).expect("reparse pretty");
        assert_eq!(val, reparsed_pretty);
    }

    #[test]
    fn rejects_invalid_json() {
        assert!(parse_json("").is_err());
        assert!(parse_json("01").is_err());
        assert!(parse_json("[1, 2,]").is_err());
        assert!(parse_json("{\"a\": 1} extra").is_err());
        assert!(parse_json("\"unterminated").is_err());
    }

    #[test]
    fn ndjson_streaming() {
        let input = "{\"id\":1,\"ok\":true}\n\n{\"id\":2,\"ok\":false}\n";
        let reader = NdjsonReader::new(std::io::Cursor::new(input.as_bytes()));
        let items: Vec<Value> = reader.collect::<EngineResult<Vec<_>>>().unwrap();
        assert_eq!(items.len(), 2);

        let mut out = Vec::new();
        {
            let mut writer = NdjsonWriter::new(&mut out);
            for item in &items {
                writer.write_value(item).unwrap();
            }
            writer.flush().unwrap();
        }
        let written = String::from_utf8(out).unwrap();
        assert_eq!(parse_ndjson(&written).unwrap(), items);
    }
}
