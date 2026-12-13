//! RFC-4180 compliant CSV parser and writer with header inference,
//! automatic type coercion, and streaming batch reader.

use std::collections::BTreeMap;
use std::io::BufRead;

use crate::types::{EngineError, EngineResult, FieldDef, FieldType, Record, Schema, Value};

/// Configuration options for CSV parsing and serialization.
#[derive(Debug, Clone)]
pub struct CsvOptions {
    /// Field separator character (defaults to `','`).
    pub delimiter: char,
    /// Quote character (defaults to `'"'`).
    pub quote: char,
    /// Whether the first row contains column headers (defaults to `true`).
    pub has_header: bool,
    /// Whether to infer `Null`, `Bool`, `Int`, and `Float` from unquoted/text cells.
    pub infer_types: bool,
    /// Trim leading and trailing whitespace on unquoted fields.
    pub trim_whitespace: bool,
    /// Strings treated as `Value::Null` when `infer_types` is enabled.
    pub null_markers: Vec<String>,
}

impl Default for CsvOptions {
    fn default() -> Self {
        Self {
            delimiter: ',',
            quote: '"',
            has_header: true,
            infer_types: true,
            trim_whitespace: false,
            null_markers: vec![String::new(), "NULL".into(), "null".into(), "NA".into()],
        }
    }
}

/// Parses raw RFC-4180 CSV text into rows of string cells.
pub fn parse_csv_raw(input: &str, opts: &CsvOptions) -> EngineResult<Vec<Vec<String>>> {
    if opts.delimiter == opts.quote {
        return Err(EngineError::InvalidInput(
            "CSV delimiter and quote character cannot be identical".into(),
        ));
    }

    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut current_row: Vec<String> = Vec::new();
    let mut current_field = String::new();
    let mut in_quotes = false;
    let mut at_field_start = true;
    let mut just_closed_quote = false;
    let mut line = 1usize;
    let mut col = 1usize;

    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if in_quotes {
            if ch == opts.quote {
                if chars.peek() == Some(&opts.quote) {
                    chars.next();
                    col += 1;
                    current_field.push(opts.quote);
                } else {
                    in_quotes = false;
                    just_closed_quote = true;
                }
            } else {
                if ch == '\n' {
                    line += 1;
                    col = 0;
                }
                current_field.push(ch);
            }
            col += 1;
            continue;
        }

        if just_closed_quote {
            if ch == opts.delimiter {
                current_row.push(std::mem::take(&mut current_field));
                at_field_start = true;
                just_closed_quote = false;
                col += 1;
                continue;
            } else if ch == '\r' {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                current_row.push(std::mem::take(&mut current_field));
                rows.push(std::mem::take(&mut current_row));
                at_field_start = true;
                just_closed_quote = false;
                line += 1;
                col = 1;
                continue;
            } else if ch == '\n' {
                current_row.push(std::mem::take(&mut current_field));
                rows.push(std::mem::take(&mut current_row));
                at_field_start = true;
                just_closed_quote = false;
                line += 1;
                col = 1;
                continue;
            } else if ch == ' ' || ch == '\t' {
                col += 1;
                continue;
            } else {
                return Err(EngineError::parse(
                    line,
                    col,
                    format!("unexpected character '{ch}' after closing quote"),
                ));
            }
        }

        if at_field_start && ch == opts.quote {
            in_quotes = true;
            at_field_start = false;
            col += 1;
            continue;
        }

        if ch == opts.delimiter {
            let field = finalize_unquoted(std::mem::take(&mut current_field), opts);
            current_row.push(field);
            at_field_start = true;
            col += 1;
        } else if ch == '\r' {
            if chars.peek() == Some(&'\n') {
                chars.next();
            }
            let field = finalize_unquoted(std::mem::take(&mut current_field), opts);
            current_row.push(field);
            rows.push(std::mem::take(&mut current_row));
            at_field_start = true;
            line += 1;
            col = 1;
        } else if ch == '\n' {
            let field = finalize_unquoted(std::mem::take(&mut current_field), opts);
            current_row.push(field);
            rows.push(std::mem::take(&mut current_row));
            at_field_start = true;
            line += 1;
            col = 1;
        } else if ch == opts.quote {
            return Err(EngineError::parse(
                line,
                col,
                "unexpected quote character inside unquoted CSV field",
            ));
        } else {
            at_field_start = false;
            current_field.push(ch);
            col += 1;
        }
    }

    if in_quotes {
        return Err(EngineError::parse(
            line,
            col,
            "unterminated quoted field in CSV input",
        ));
    }

    if !at_field_start || !current_row.is_empty() || !current_field.is_empty() {
        let field = if just_closed_quote {
            current_field
        } else {
            finalize_unquoted(current_field, opts)
        };
        current_row.push(field);
        rows.push(current_row);
    }

    Ok(rows)
}

fn finalize_unquoted(field: String, opts: &CsvOptions) -> String {
    if opts.trim_whitespace {
        field.trim().to_string()
    } else {
        field
    }
}

/// Infers a typed [`Value`] from a raw CSV cell string.
pub fn infer_value(raw: &str, opts: &CsvOptions) -> Value {
    if !opts.infer_types {
        return Value::Str(raw.to_string());
    }
    let trimmed = raw.trim();
    if opts.null_markers.iter().any(|m| m == trimmed) {
        return Value::Null;
    }
    if trimmed.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if trimmed.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if let Ok(i) = trimmed.parse::<i64>() {
        return Value::Int(i);
    }
    if let Ok(f) = trimmed.parse::<f64>() {
        if f.is_finite() {
            return Value::Float(f);
        }
    }
    Value::Str(raw.to_string())
}

/// Parses CSV text into `(headers, records)` using the provided [`CsvOptions`].
pub fn parse_csv(input: &str, opts: &CsvOptions) -> EngineResult<(Vec<String>, Vec<Record>)> {
    let mut rows = parse_csv_raw(input, opts)?;
    if rows.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    let headers: Vec<String> = if opts.has_header {
        let raw_headers = rows.remove(0);
        raw_headers
            .into_iter()
            .enumerate()
            .map(|(i, h)| {
                let name = h.trim().to_string();
                if name.is_empty() {
                    format!("col_{i}")
                } else {
                    name
                }
            })
            .collect()
    } else {
        let width = rows.iter().map(|r| r.len()).max().unwrap_or(0);
        (0..width).map(|i| format!("col_{i}")).collect()
    };

    let mut records = Vec::with_capacity(rows.len());
    for row in rows {
        if row.len() == 1 && row[0].is_empty() && headers.len() > 1 {
            continue;
        }
        let mut fields = BTreeMap::new();
        for (idx, header) in headers.iter().enumerate() {
            let val = match row.get(idx) {
                Some(cell) => infer_value(cell, opts),
                None => Value::Null,
            };
            fields.insert(header.clone(), val);
        }
        for (idx, cell) in row.iter().enumerate().skip(headers.len()) {
            fields.insert(format!("col_{idx}"), infer_value(cell, opts));
        }
        records.push(Record::with_fields(fields));
    }

    Ok((headers, records))
}

/// Parses CSV text with default RFC-4180 options.
pub fn parse_csv_default(input: &str) -> EngineResult<(Vec<String>, Vec<Record>)> {
    parse_csv(input, &CsvOptions::default())
}

/// Infers a [`Schema`] from parsed CSV headers and records.
pub fn infer_schema_from_csv(name: &str, headers: &[String], records: &[Record]) -> Schema {
    let inferred = Schema::infer_from_records(name, records);
    let mut ordered = Schema::new(name);
    for h in headers {
        if let Some(def) = inferred.field(h) {
            ordered.add_field(def.clone());
        } else {
            ordered.add_field(FieldDef::optional(h.clone(), FieldType::Any));
        }
    }
    ordered
}

/// Serializes `(headers, records)` to RFC-4180 CSV text.
pub fn write_csv(headers: &[String], records: &[Record], opts: &CsvOptions) -> String {
    let mut out = String::new();
    let newline = "\n";

    if opts.has_header && !headers.is_empty() {
        for (idx, h) in headers.iter().enumerate() {
            if idx > 0 {
                out.push(opts.delimiter);
            }
            push_csv_cell(h, opts, &mut out);
        }
        out.push_str(newline);
    }

    for rec in records {
        for (idx, h) in headers.iter().enumerate() {
            if idx > 0 {
                out.push(opts.delimiter);
            }
            let cell = match rec.get(h) {
                None | Some(Value::Null) => String::new(),
                Some(Value::Str(s)) => s.clone(),
                Some(v) => v.to_string(),
            };
            push_csv_cell(&cell, opts, &mut out);
        }
        out.push_str(newline);
    }

    out
}

/// Serializes records to CSV by deriving sorted headers from all present keys.
pub fn write_csv_default(records: &[Record]) -> String {
    let mut header_set = std::collections::BTreeSet::new();
    for rec in records {
        for k in rec.fields.keys() {
            header_set.insert(k.clone());
        }
    }
    let headers: Vec<String> = header_set.into_iter().collect();
    write_csv(&headers, records, &CsvOptions::default())
}

fn push_csv_cell(cell: &str, opts: &CsvOptions, out: &mut String) {
    let needs_quote = cell.contains(opts.delimiter)
        || cell.contains(opts.quote)
        || cell.contains('\n')
        || cell.contains('\r');
    if !needs_quote {
        out.push_str(cell);
        return;
    }
    out.push(opts.quote);
    for ch in cell.chars() {
        if ch == opts.quote {
            out.push(opts.quote);
            out.push(opts.quote);
        } else {
            out.push(ch);
        }
    }
    out.push(opts.quote);
}

/// Streaming batch CSV reader supporting multi-line quoted fields.
pub struct CsvBatchReader<R: BufRead> {
    reader: R,
    opts: CsvOptions,
    headers: Vec<String>,
    initialized: bool,
    eof: bool,
    pending_buf: String,
}

impl<R: BufRead> CsvBatchReader<R> {
    /// Creates a new streaming batch reader with the given [`CsvOptions`].
    pub fn new(reader: R, opts: CsvOptions) -> Self {
        Self {
            reader,
            opts,
            headers: Vec::new(),
            initialized: false,
            eof: false,
            pending_buf: String::new(),
        }
    }

    /// Returns the discovered or synthesized column headers.
    pub fn headers(&self) -> &[String] {
        &self.headers
    }

    /// Reads up to `batch_size` records, returning `Ok(None)` when exhausted.
    pub fn next_batch(&mut self, batch_size: usize) -> EngineResult<Option<Vec<Record>>> {
        if batch_size == 0 {
            return Err(EngineError::InvalidInput(
                "batch_size must be greater than 0".into(),
            ));
        }
        if self.eof && self.pending_buf.is_empty() {
            return Ok(None);
        }

        let mut records = Vec::with_capacity(batch_size);
        while records.len() < batch_size {
            let raw_row = match self.read_next_logical_row()? {
                Some(r) => r,
                None => break,
            };
            if !self.initialized {
                self.initialized = true;
                if self.opts.has_header {
                    self.headers = raw_row
                        .into_iter()
                        .enumerate()
                        .map(|(i, h)| {
                            let t = h.trim().to_string();
                            if t.is_empty() {
                                format!("col_{i}")
                            } else {
                                t
                            }
                        })
                        .collect();
                    continue;
                } else {
                    self.headers = (0..raw_row.len()).map(|i| format!("col_{i}")).collect();
                }
            }

            if raw_row.len() == 1 && raw_row[0].is_empty() && self.headers.len() > 1 {
                continue;
            }
            let mut fields = BTreeMap::new();
            for (idx, h) in self.headers.iter().enumerate() {
                let val = match raw_row.get(idx) {
                    Some(c) => infer_value(c, &self.opts),
                    None => Value::Null,
                };
                fields.insert(h.clone(), val);
            }
            records.push(Record::with_fields(fields));
        }

        if records.is_empty() && self.eof {
            Ok(None)
        } else {
            Ok(Some(records))
        }
    }

    fn read_next_logical_row(&mut self) -> EngineResult<Option<Vec<String>>> {
        loop {
            if !self.pending_buf.is_empty() && has_balanced_quotes(&self.pending_buf, self.opts.quote)
            {
                let chunk = std::mem::take(&mut self.pending_buf);
                let mut rows = parse_csv_raw(&chunk, &self.opts)?;
                if let Some(first) = rows.drain(..).next() {
                    return Ok(Some(first));
                }
            }
            if self.eof {
                if self.pending_buf.is_empty() {
                    return Ok(None);
                }
                let chunk = std::mem::take(&mut self.pending_buf);
                let mut rows = parse_csv_raw(&chunk, &self.opts)?;
                return Ok(rows.drain(..).next());
            }

            let mut line = String::new();
            let bytes = self.reader.read_line(&mut line)?;
            if bytes == 0 {
                self.eof = true;
                continue;
            }
            self.pending_buf.push_str(&line);
        }
    }
}

fn has_balanced_quotes(s: &str, quote: char) -> bool {
    let mut in_quotes = false;
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == quote {
            if in_quotes && chars.peek() == Some(&quote) {
                chars.next();
            } else {
                in_quotes = !in_quotes;
            }
        }
    }
    !in_quotes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc4180_quoted_multiline_and_escaped_quotes() {
        let csv = "id,name,bio,score,active\r\n1,\"Alice, A.\",\"Line 1\nLine \"\"2\"\"\",98.5,true\r\n2,Bob,,42,false\r\n";
        let (headers, records) = parse_csv_default(csv).unwrap();
        assert_eq!(headers, vec!["id", "name", "bio", "score", "active"]);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].get("id"), Some(&Value::Int(1)));
        assert_eq!(records[0].get("name"), Some(&Value::Str("Alice, A.".into())));
        assert_eq!(
            records[0].get("bio"),
            Some(&Value::Str("Line 1\nLine \"2\"".into()))
        );
        assert_eq!(records[0].get("score"), Some(&Value::Float(98.5)));
        assert_eq!(records[0].get("active"), Some(&Value::Bool(true)));
        assert_eq!(records[1].get("bio"), Some(&Value::Null));

        let serialized = write_csv(&headers, &records, &CsvOptions::default());
        let (_, reparsed) = parse_csv_default(&serialized).unwrap();
        assert_eq!(reparsed.len(), 2);
        assert_eq!(reparsed[0].get("bio"), records[0].get("bio"));
    }

    #[test]
    fn batch_reader_streams_rows() {
        let csv = "k,v\n1,\"a\nb\"\n2,c\n3,d\n";
        let mut reader =
            CsvBatchReader::new(std::io::Cursor::new(csv.as_bytes()), CsvOptions::default());
        let b1 = reader.next_batch(2).unwrap().unwrap();
        assert_eq!(b1.len(), 2);
        assert_eq!(b1[0].get("v"), Some(&Value::Str("a\nb".into())));
        let b2 = reader.next_batch(2).unwrap().unwrap();
        assert_eq!(b2.len(), 1);
        assert!(reader.next_batch(2).unwrap().is_none());
    }
}
