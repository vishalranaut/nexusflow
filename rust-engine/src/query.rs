//! Query AST, predicate evaluator (with built-in regex engine), aggregations,
//! hash joins, and pipeline executor for NexusFlow.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;

use crate::types::{EngineError, EngineResult, Record, Value};

/// Boolean predicate tree evaluated against a [`Record`].
#[derive(Debug, Clone, PartialEq)]
pub enum Predicate {
    /// Logical conjunction of all child predicates (short-circuiting).
    And(Vec<Predicate>),
    /// Logical disjunction of child predicates (short-circuiting).
    Or(Vec<Predicate>),
    /// Logical negation of a child predicate.
    Not(Box<Predicate>),
    /// Field equals value (`field == value`).
    Eq(String, Value),
    /// Field does not equal value (`field != value`).
    Ne(String, Value),
    /// Field strictly greater than value (`field > value`).
    Gt(String, Value),
    /// Field greater than or equal to value (`field >= value`).
    Gte(String, Value),
    /// Field strictly less than value (`field < value`).
    Lt(String, Value),
    /// Field less than or equal to value (`field <= value`).
    Lte(String, Value),
    /// Field value is contained in a set of candidate values.
    In(String, Vec<Value>),
    /// Field is absent or `Value::Null`.
    IsNull(String),
    /// Field is present and non-null.
    IsNotNull(String),
    /// String field contains substring.
    Contains(String, String),
    /// String field starts with prefix.
    StartsWith(String, String),
    /// String field ends with suffix.
    EndsWith(String, String),
    /// String field matches regular expression pattern.
    RegexLike(String, String),
}

impl Predicate {
    /// Evaluates this predicate against a single [`Record`].
    pub fn evaluate(&self, record: &Record) -> EngineResult<bool> {
        match self {
            Self::And(preds) => {
                for p in preds {
                    if !p.evaluate(record)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            Self::Or(preds) => {
                for p in preds {
                    if p.evaluate(record)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Self::Not(inner) => Ok(!inner.evaluate(record)?),
            Self::Eq(field, target) => {
                let actual = record.get_path(field).unwrap_or(&Value::Null);
                Ok(values_equal(actual, target))
            }
            Self::Ne(field, target) => {
                let actual = record.get_path(field).unwrap_or(&Value::Null);
                Ok(!values_equal(actual, target))
            }
            Self::Gt(field, target) => Ok(compare_field(record, field, target) == Some(Ordering::Greater)),
            Self::Gte(field, target) => Ok(matches!(
                compare_field(record, field, target),
                Some(Ordering::Greater | Ordering::Equal)
            )),
            Self::Lt(field, target) => Ok(compare_field(record, field, target) == Some(Ordering::Less)),
            Self::Lte(field, target) => Ok(matches!(
                compare_field(record, field, target),
                Some(Ordering::Less | Ordering::Equal)
            )),
            Self::In(field, candidates) => {
                let actual = record.get_path(field).unwrap_or(&Value::Null);
                Ok(candidates.iter().any(|c| values_equal(actual, c)))
            }
            Self::IsNull(field) => Ok(matches!(record.get_path(field), None | Some(Value::Null))),
            Self::IsNotNull(field) => {
                Ok(!matches!(record.get_path(field), None | Some(Value::Null)))
            }
            Self::Contains(field, needle) => match record.get_path(field) {
                Some(Value::Str(s)) => Ok(s.contains(needle.as_str())),
                Some(Value::Array(items)) => {
                    Ok(items.iter().any(|v| v.as_str() == Some(needle.as_str())))
                }
                _ => Ok(false),
            },
            Self::StartsWith(field, prefix) => match record.get_path(field) {
                Some(Value::Str(s)) => Ok(s.starts_with(prefix.as_str())),
                _ => Ok(false),
            },
            Self::EndsWith(field, suffix) => match record.get_path(field) {
                Some(Value::Str(s)) => Ok(s.ends_with(suffix.as_str())),
                _ => Ok(false),
            },
            Self::RegexLike(field, pattern) => {
                let compiled = Regex::compile(pattern)?;
                match record.get_path(field) {
                    Some(Value::Str(s)) => Ok(compiled.is_match(s)),
                    _ => Ok(false),
                }
            }
        }
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Int(i), Value::Float(f)) | (Value::Float(f), Value::Int(i)) => {
            (*i as f64) == *f
        }
        _ => a == b,
    }
}

fn compare_field(record: &Record, field: &str, target: &Value) -> Option<Ordering> {
    let actual = record.get_path(field)?;
    if matches!(actual, Value::Null) || matches!(target, Value::Null) {
        return None;
    }
    if let Some(ord) = actual.compare_numeric(target) {
        return Some(ord);
    }
    match (actual, target) {
        (Value::Str(a), Value::Str(b)) => Some(a.cmp(b)),
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    }
}

/// Sort ordering direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

/// Single sort key specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortKey {
    /// Field path to sort by.
    pub field: String,
    /// Ascending or descending order.
    pub direction: SortDirection,
}

impl SortKey {
    /// Ascending sort key.
    pub fn asc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            direction: SortDirection::Asc,
        }
    }

    /// Descending sort key.
    pub fn desc(field: impl Into<String>) -> Self {
        Self {
            field: field.into(),
            direction: SortDirection::Desc,
        }
    }
}

/// Supported aggregation functions for `GroupBy`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AggFunc {
    /// Total number of rows in the group.
    Count,
    /// Number of rows where the target field is non-null.
    CountNonNull(String),
    /// Sum of numeric values in the target field.
    Sum(String),
    /// Arithmetic mean of numeric values in the target field.
    Avg(String),
    /// Minimum value in the target field.
    Min(String),
    /// Maximum value in the target field.
    Max(String),
    /// 50th percentile (median) of numeric values in the target field.
    Median(String),
    /// 95th percentile of numeric values in the target field.
    P95(String),
}

/// Named aggregation output column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggSpec {
    /// Output field name in the aggregated record.
    pub alias: String,
    /// Aggregation function to compute.
    pub func: AggFunc,
}

impl AggSpec {
    /// Creates a new [`AggSpec`].
    pub fn new(alias: impl Into<String>, func: AggFunc) -> Self {
        Self {
            alias: alias.into(),
            func,
        }
    }
}

/// Join strategy for [`QueryOp::HashJoin`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// Emit rows matching on both left and right.
    Inner,
    /// Emit all left rows, filling unmatched right fields with null/omitted.
    Left,
    /// Emit all right rows, filling unmatched left fields with null/omitted.
    Right,
}

/// Specification for a hash join operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinSpec {
    /// Inner, Left, or Right join.
    pub join_type: JoinType,
    /// Join key field on the left (pipeline) stream.
    pub left_key: String,
    /// Join key field on the right table.
    pub right_key: String,
    /// Optional prefix applied to right-hand fields on collision or unconditionally.
    pub right_prefix: Option<String>,
}

/// Single relational/dataflow operator in a [`QueryPlan`].
#[derive(Debug, Clone, PartialEq)]
pub enum QueryOp {
    /// Retain only records satisfying the predicate.
    Filter(Predicate),
    /// Keep only the specified fields.
    Project(Vec<String>),
    /// Drop the specified fields.
    Exclude(Vec<String>),
    /// Sort records by one or more keys.
    Sort(Vec<SortKey>),
    /// Retain at most `n` records.
    Limit(usize),
    /// Skip the first `n` records.
    Offset(usize),
    /// Deduplicate records by all fields or by specified key fields.
    Distinct(Option<Vec<String>>),
    /// Group records by `keys` and compute `aggregations`.
    GroupBy {
        keys: Vec<String>,
        aggregations: Vec<AggSpec>,
    },
    /// Equi-join the current stream with `right` using a hash table.
    HashJoin {
        right: Vec<Record>,
        spec: JoinSpec,
    },
}

/// Ordered sequence of [`QueryOp`] stages forming an executable query plan.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryPlan {
    /// Pipeline stages executed in order.
    pub ops: Vec<QueryOp>,
}

impl QueryPlan {
    /// Creates an empty [`QueryPlan`].
    pub fn new() -> Self {
        Self { ops: Vec::new() }
    }

    /// Appends a [`QueryOp::Filter`] stage.
    pub fn filter(mut self, predicate: Predicate) -> Self {
        self.ops.push(QueryOp::Filter(predicate));
        self
    }

    /// Appends a [`QueryOp::Project`] stage.
    pub fn project(mut self, fields: Vec<String>) -> Self {
        self.ops.push(QueryOp::Project(fields));
        self
    }

    /// Appends a [`QueryOp::Exclude`] stage.
    pub fn exclude(mut self, fields: Vec<String>) -> Self {
        self.ops.push(QueryOp::Exclude(fields));
        self
    }

    /// Appends a [`QueryOp::Sort`] stage.
    pub fn sort(mut self, keys: Vec<SortKey>) -> Self {
        self.ops.push(QueryOp::Sort(keys));
        self
    }

    /// Appends a [`QueryOp::Limit`] stage.
    pub fn limit(mut self, n: usize) -> Self {
        self.ops.push(QueryOp::Limit(n));
        self
    }

    /// Appends a [`QueryOp::Offset`] stage.
    pub fn offset(mut self, n: usize) -> Self {
        self.ops.push(QueryOp::Offset(n));
        self
    }

    /// Appends a [`QueryOp::Distinct`] stage.
    pub fn distinct(mut self, keys: Option<Vec<String>>) -> Self {
        self.ops.push(QueryOp::Distinct(keys));
        self
    }

    /// Appends a [`QueryOp::GroupBy`] stage.
    pub fn group_by(mut self, keys: Vec<String>, aggregations: Vec<AggSpec>) -> Self {
        self.ops.push(QueryOp::GroupBy { keys, aggregations });
        self
    }

    /// Appends a [`QueryOp::HashJoin`] stage.
    pub fn hash_join(mut self, right: Vec<Record>, spec: JoinSpec) -> Self {
        self.ops.push(QueryOp::HashJoin { right, spec });
        self
    }
}

/// Output and execution statistics of a query run.
#[derive(Debug, Clone)]
pub struct QueryResult {
    /// Resulting records after all pipeline stages.
    pub records: Vec<Record>,
    /// Number of input records fed into the plan.
    pub rows_scanned: usize,
    /// Number of records emitted by the plan.
    pub rows_returned: usize,
    /// Total execution wall time in microseconds.
    pub execution_time_us: u64,
}

/// Stateless query plan executor.
pub struct QueryExecutor;

impl QueryExecutor {
    /// Executes `plan` over `input` records and returns a [`QueryResult`].
    pub fn execute(plan: &QueryPlan, input: &[Record]) -> EngineResult<QueryResult> {
        let start = Instant::now();
        let rows_scanned = input.len();
        let mut current: Vec<Record> = input.to_vec();

        for op in &plan.ops {
            current = match op {
                QueryOp::Filter(pred) => {
                    let mut filtered = Vec::with_capacity(current.len());
                    for rec in current {
                        if pred.evaluate(&rec)? {
                            filtered.push(rec);
                        }
                    }
                    filtered
                }
                QueryOp::Project(fields) => current
                    .into_iter()
                    .map(|rec| {
                        let mut out = Record {
                            id: rec.id,
                            fields: BTreeMap::new(),
                            timestamp_ms: rec.timestamp_ms,
                        };
                        for f in fields {
                            let val = rec.get_path(f).cloned().unwrap_or(Value::Null);
                            out.fields.insert(f.clone(), val);
                        }
                        out
                    })
                    .collect(),
                QueryOp::Exclude(fields) => {
                    let drop_set: HashSet<&str> = fields.iter().map(String::as_str).collect();
                    current
                        .into_iter()
                        .map(|mut rec| {
                            rec.fields.retain(|k, _| !drop_set.contains(k.as_str()));
                            rec
                        })
                        .collect()
                }
                QueryOp::Sort(keys) => {
                    current.sort_by(|a, b| {
                        for key in keys {
                            let va = a.get_path(&key.field).unwrap_or(&Value::Null);
                            let vb = b.get_path(&key.field).unwrap_or(&Value::Null);
                            let ord = va.cmp(vb);
                            if ord != Ordering::Equal {
                                return match key.direction {
                                    SortDirection::Asc => ord,
                                    SortDirection::Desc => ord.reverse(),
                                };
                            }
                        }
                        Ordering::Equal
                    });
                    current
                }
                QueryOp::Offset(n) => {
                    if *n >= current.len() {
                        Vec::new()
                    } else {
                        current.into_iter().skip(*n).collect()
                    }
                }
                QueryOp::Limit(n) => {
                    current.truncate(*n);
                    current
                }
                QueryOp::Distinct(opt_keys) => {
                    let mut seen: HashSet<Vec<Value>> = HashSet::new();
                    let mut deduped = Vec::new();
                    for rec in current {
                        let key: Vec<Value> = match opt_keys {
                            Some(keys) => keys
                                .iter()
                                .map(|k| rec.get_path(k).cloned().unwrap_or(Value::Null))
                                .collect(),
                            None => vec![rec.to_value()],
                        };
                        if seen.insert(key) {
                            deduped.push(rec);
                        }
                    }
                    deduped
                }
                QueryOp::GroupBy { keys, aggregations } => {
                    execute_group_by(&current, keys, aggregations)?
                }
                QueryOp::HashJoin { right, spec } => execute_hash_join(&current, right, spec)?,
            };
        }

        let rows_returned = current.len();
        Ok(QueryResult {
            records: current,
            rows_scanned,
            rows_returned,
            execution_time_us: start.elapsed().as_micros() as u64,
        })
    }
}

fn execute_group_by(
    rows: &[Record],
    keys: &[String],
    aggregations: &[AggSpec],
) -> EngineResult<Vec<Record>> {
    // Preserve first-seen group key ordering deterministically.
    let mut group_order: Vec<Vec<Value>> = Vec::new();
    let mut groups: HashMap<Vec<Value>, Vec<&Record>> = HashMap::new();

    for rec in rows {
        let key: Vec<Value> = keys
            .iter()
            .map(|k| rec.get_path(k).cloned().unwrap_or(Value::Null))
            .collect();
        if !groups.contains_key(&key) {
            group_order.push(key.clone());
        }
        groups.entry(key).or_default().push(rec);
    }

    if rows.is_empty() && keys.is_empty() {
        // SQL-style ungrouped aggregation over empty input yields 1 row.
        group_order.push(Vec::new());
        groups.insert(Vec::new(), Vec::new());
    }

    let mut out = Vec::with_capacity(group_order.len());
    for key in group_order {
        let group_rows = &groups[&key];
        let mut rec = Record::new();
        for (idx, k) in keys.iter().enumerate() {
            rec.insert(k.clone(), key[idx].clone());
        }
        for spec in aggregations {
            let val = compute_agg(&spec.func, group_rows)?;
            rec.insert(spec.alias.clone(), val);
        }
        out.push(rec);
    }
    Ok(out)
}

fn compute_agg(func: &AggFunc, rows: &[&Record]) -> EngineResult<Value> {
    match func {
        AggFunc::Count => Ok(Value::Int(rows.len() as i64)),
        AggFunc::CountNonNull(field) => {
            let count = rows
                .iter()
                .filter(|r| !matches!(r.get_path(field), None | Some(Value::Null)))
                .count();
            Ok(Value::Int(count as i64))
        }
        AggFunc::Sum(field) => {
            let mut int_sum: i64 = 0;
            let mut float_sum: f64 = 0.0;
            let mut has_float = false;
            let mut count = 0usize;
            for r in rows {
                match r.get_path(field) {
                    None | Some(Value::Null) => {}
                    Some(Value::Int(i)) => {
                        int_sum = int_sum.saturating_add(*i);
                        float_sum += *i as f64;
                        count += 1;
                    }
                    Some(Value::Float(f)) => {
                        has_float = true;
                        float_sum += *f;
                        count += 1;
                    }
                    Some(other) => {
                        return Err(EngineError::QueryError(format!(
                            "SUM requires numeric field '{field}', got {}",
                            other.field_type()
                        )));
                    }
                }
            }
            if count == 0 {
                Ok(Value::Null)
            } else if has_float {
                Ok(Value::Float(float_sum))
            } else {
                Ok(Value::Int(int_sum))
            }
        }
        AggFunc::Avg(field) => {
            let nums = extract_numbers(field, rows)?;
            if nums.is_empty() {
                Ok(Value::Null)
            } else {
                let sum: f64 = nums.iter().sum();
                Ok(Value::Float(sum / nums.len() as f64))
            }
        }
        AggFunc::Min(field) => {
            let mut min_val: Option<Value> = None;
            for r in rows {
                if let Some(v) = r.get_path(field) {
                    if v.is_null() {
                        continue;
                    }
                    min_val = Some(match min_val {
                        None => v.clone(),
                        Some(curr) => {
                            if v < &curr {
                                v.clone()
                            } else {
                                curr
                            }
                        }
                    });
                }
            }
            Ok(min_val.unwrap_or(Value::Null))
        }
        AggFunc::Max(field) => {
            let mut max_val: Option<Value> = None;
            for r in rows {
                if let Some(v) = r.get_path(field) {
                    if v.is_null() {
                        continue;
                    }
                    max_val = Some(match max_val {
                        None => v.clone(),
                        Some(curr) => {
                            if v > &curr {
                                v.clone()
                            } else {
                                curr
                            }
                        }
                    });
                }
            }
            Ok(max_val.unwrap_or(Value::Null))
        }
        AggFunc::Median(field) => {
            let mut nums = extract_numbers(field, rows)?;
            if nums.is_empty() {
                return Ok(Value::Null);
            }
            nums.sort_by(|a, b| a.total_cmp(b));
            Ok(Value::Float(percentile_sorted(&nums, 0.50)))
        }
        AggFunc::P95(field) => {
            let mut nums = extract_numbers(field, rows)?;
            if nums.is_empty() {
                return Ok(Value::Null);
            }
            nums.sort_by(|a, b| a.total_cmp(b));
            Ok(Value::Float(percentile_sorted(&nums, 0.95)))
        }
    }
}

fn extract_numbers(field: &str, rows: &[&Record]) -> EngineResult<Vec<f64>> {
    let mut nums = Vec::new();
    for r in rows {
        match r.get_path(field) {
            None | Some(Value::Null) => {}
            Some(v) => match v.as_f64() {
                Some(f) => nums.push(f),
                None => {
                    return Err(EngineError::QueryError(format!(
                        "numeric aggregation requires numeric field '{field}', got {}",
                        v.field_type()
                    )));
                }
            },
        }
    }
    Ok(nums)
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    if sorted.len() == 1 {
        return sorted[0];
    }
    let rank = p * (sorted.len() - 1) as f64;
    let lower = rank.floor() as usize;
    let upper = rank.ceil() as usize;
    if lower == upper {
        sorted[lower]
    } else {
        let weight = rank - lower as f64;
        sorted[lower] * (1.0 - weight) + sorted[upper] * weight
    }
}

fn execute_hash_join(
    left: &[Record],
    right: &[Record],
    spec: &JoinSpec,
) -> EngineResult<Vec<Record>> {
    let mut hash_table: HashMap<Value, Vec<(usize, &Record)>> = HashMap::new();
    for (idx, r) in right.iter().enumerate() {
        let key = r.get_path(&spec.right_key).cloned().unwrap_or(Value::Null);
        if !key.is_null() {
            hash_table.entry(key).or_default().push((idx, r));
        }
    }

    let mut matched_right = vec![false; right.len()];
    let mut out = Vec::new();

    for l in left {
        let key = l.get_path(&spec.left_key).cloned().unwrap_or(Value::Null);
        if !key.is_null() {
            if let Some(matches) = hash_table.get(&key) {
                for &(r_idx, r) in matches {
                    matched_right[r_idx] = true;
                    out.push(merge_records(Some(l), Some(r), spec));
                }
                continue;
            }
        }
        if spec.join_type == JoinType::Left {
            out.push(merge_records(Some(l), None, spec));
        }
    }

    if spec.join_type == JoinType::Right {
        for (idx, r) in right.iter().enumerate() {
            if !matched_right[idx] {
                out.push(merge_records(None, Some(r), spec));
            }
        }
    }

    Ok(out)
}

fn merge_records(left: Option<&Record>, right: Option<&Record>, spec: &JoinSpec) -> Record {
    let mut merged = Record::new();
    if let Some(l) = left {
        for (k, v) in &l.fields {
            merged.insert(k.clone(), v.clone());
        }
    }
    if let Some(r) = right {
        for (k, v) in &r.fields {
            if k == &spec.right_key && left.is_some() && spec.left_key == spec.right_key {
                continue;
            }
            let target_key = match &spec.right_prefix {
                Some(prefix) => format!("{prefix}{k}"),
                None if merged.contains_key(k) => format!("right_{k}"),
                None => k.clone(),
            };
            merged.insert(target_key, v.clone());
        }
    }
    merged
}

/// Parses a simple filter expression string such as `"age >= 30 AND status == 'active'"`
/// for CLI and HTTP query convenience.
pub fn parse_filter_expr(expr: &str) -> EngineResult<Predicate> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err(EngineError::QueryError("empty filter expression".into()));
    }
    // Split on top-level OR, then AND.
    if let Some(parts) = split_top_level_keyword(trimmed, "OR") {
        let mut preds = Vec::with_capacity(parts.len());
        for p in parts {
            preds.push(parse_filter_expr(p)?);
        }
        return Ok(Predicate::Or(preds));
    }
    if let Some(parts) = split_top_level_keyword(trimmed, "AND") {
        let mut preds = Vec::with_capacity(parts.len());
        for p in parts {
            preds.push(parse_filter_expr(p)?);
        }
        return Ok(Predicate::And(preds));
    }

    let ops = [
        ("==", "eq"),
        ("!=", "ne"),
        (">=", "gte"),
        ("<=", "lte"),
        (">", "gt"),
        ("<", "lt"),
        ("~=", "regex"),
    ];
    for (sym, kind) in ops {
        if let Some(pos) = find_top_level_op(trimmed, sym) {
            let field = trimmed[..pos].trim().to_string();
            let raw_val = trimmed[pos + sym.len()..].trim();
            let val = parse_literal(raw_val);
            return match kind {
                "eq" => Ok(Predicate::Eq(field, val)),
                "ne" => Ok(Predicate::Ne(field, val)),
                "gte" => Ok(Predicate::Gte(field, val)),
                "lte" => Ok(Predicate::Lte(field, val)),
                "gt" => Ok(Predicate::Gt(field, val)),
                "lt" => Ok(Predicate::Lt(field, val)),
                "regex" => Ok(Predicate::RegexLike(
                    field,
                    val.as_str().unwrap_or(raw_val).to_string(),
                )),
                _ => unreachable!(),
            };
        }
    }

    Err(EngineError::QueryError(format!(
        "unsupported filter expression: '{trimmed}'"
    )))
}

fn split_top_level_keyword<'a>(input: &'a str, kw: &str) -> Option<Vec<&'a str>> {
    let mut parts = Vec::new();
    let mut start = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let bytes = input.as_bytes();
    let kw_bytes = kw.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            _ if !in_single && !in_double => {
                if i + kw_bytes.len() <= bytes.len()
                    && bytes[i..i + kw_bytes.len()].eq_ignore_ascii_case(kw_bytes)
                {
                    let prev_ws = i > 0 && bytes[i - 1].is_ascii_whitespace();
                    let next_ws = i + kw_bytes.len() < bytes.len()
                        && bytes[i + kw_bytes.len()].is_ascii_whitespace();
                    if prev_ws && next_ws {
                        parts.push(input[start..i].trim());
                        start = i + kw_bytes.len();
                        i = start;
                        continue;
                    }
                }
            }
            _ => {}
        }
        i += 1;
    }
    if parts.is_empty() {
        None
    } else {
        parts.push(input[start..].trim());
        Some(parts)
    }
}

fn find_top_level_op(input: &str, op: &str) -> Option<usize> {
    let mut in_single = false;
    let mut in_double = false;
    let bytes = input.as_bytes();
    let op_bytes = op.as_bytes();
    let mut i = 0usize;
    while i + op_bytes.len() <= bytes.len() {
        match bytes[i] {
            b'\'' if !in_double => in_single = !in_single,
            b'"' if !in_single => in_double = !in_double,
            _ if !in_single && !in_double => {
                if &bytes[i..i + op_bytes.len()] == op_bytes {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn parse_literal(raw: &str) -> Value {
    if (raw.starts_with('\'') && raw.ends_with('\'') && raw.len() >= 2)
        || (raw.starts_with('"') && raw.ends_with('"') && raw.len() >= 2)
    {
        return Value::Str(raw[1..raw.len() - 1].to_string());
    }
    if raw.eq_ignore_ascii_case("null") {
        return Value::Null;
    }
    if raw.eq_ignore_ascii_case("true") {
        return Value::Bool(true);
    }
    if raw.eq_ignore_ascii_case("false") {
        return Value::Bool(false);
    }
    if let Ok(i) = raw.parse::<i64>() {
        return Value::Int(i);
    }
    if let Ok(f) = raw.parse::<f64>() {
        return Value::Float(f);
    }
    Value::Str(raw.to_string())
}

// ============================================================================
// Self-contained lightweight regular expression engine (zero dependencies)
// ============================================================================

#[derive(Debug, Clone)]
enum RegexNode {
    Seq(Vec<RegexNode>),
    Alt(Vec<RegexNode>),
    Repeat {
        inner: Box<RegexNode>,
        min: usize,
        max: Option<usize>,
    },
    AnchorStart,
    AnchorEnd,
    AnyChar,
    Literal(char),
    CharClass {
        negated: bool,
        ranges: Vec<(char, char)>,
        shorthands: Vec<Shorthand>,
    },
    Shorthand(Shorthand),
}

#[derive(Debug, Clone, Copy)]
enum Shorthand {
    Digit,
    NonDigit,
    Word,
    NonWord,
    Space,
    NonSpace,
}

impl Shorthand {
    fn matches(self, c: char) -> bool {
        match self {
            Self::Digit => c.is_ascii_digit(),
            Self::NonDigit => !c.is_ascii_digit(),
            Self::Word => c.is_ascii_alphanumeric() || c == '_',
            Self::NonWord => !(c.is_ascii_alphanumeric() || c == '_'),
            Self::Space => c.is_whitespace(),
            Self::NonSpace => !c.is_whitespace(),
        }
    }
}

struct Regex {
    root: RegexNode,
}

impl Regex {
    fn compile(pattern: &str) -> EngineResult<Self> {
        let chars: Vec<char> = pattern.chars().collect();
        let mut pos = 0usize;
        let root = Self::parse_alt(&chars, &mut pos, false)?;
        if pos != chars.len() {
            return Err(EngineError::QueryError(format!(
                "unexpected ')' in regex '{pattern}'"
            )));
        }
        Ok(Self { root })
    }

    fn parse_alt(chars: &[char], pos: &mut usize, in_group: bool) -> EngineResult<RegexNode> {
        let mut branches = Vec::new();
        branches.push(Self::parse_seq(chars, pos, in_group)?);
        while *pos < chars.len() && chars[*pos] == '|' {
            *pos += 1;
            branches.push(Self::parse_seq(chars, pos, in_group)?);
        }
        if branches.len() == 1 {
            Ok(branches.pop().unwrap())
        } else {
            Ok(RegexNode::Alt(branches))
        }
    }

    fn parse_seq(chars: &[char], pos: &mut usize, in_group: bool) -> EngineResult<RegexNode> {
        let mut items = Vec::new();
        while *pos < chars.len() {
            let c = chars[*pos];
            if c == '|' || (in_group && c == ')') {
                break;
            }
            let atom = match c {
                '^' => {
                    *pos += 1;
                    RegexNode::AnchorStart
                }
                '$' => {
                    *pos += 1;
                    RegexNode::AnchorEnd
                }
                '.' => {
                    *pos += 1;
                    RegexNode::AnyChar
                }
                '(' => {
                    *pos += 1;
                    let inner = Self::parse_alt(chars, pos, true)?;
                    if *pos >= chars.len() || chars[*pos] != ')' {
                        return Err(EngineError::QueryError("unclosed '(' in regex".into()));
                    }
                    *pos += 1;
                    inner
                }
                '[' => Self::parse_char_class(chars, pos)?,
                '\\' => Self::parse_escape(chars, pos)?,
                '*' | '+' | '?' => {
                    return Err(EngineError::QueryError(format!(
                        "quantifier '{c}' with nothing to repeat"
                    )));
                }
                other => {
                    *pos += 1;
                    RegexNode::Literal(other)
                }
            };

            let node = if *pos < chars.len() {
                match chars[*pos] {
                    '*' => {
                        *pos += 1;
                        RegexNode::Repeat {
                            inner: Box::new(atom),
                            min: 0,
                            max: None,
                        }
                    }
                    '+' => {
                        *pos += 1;
                        RegexNode::Repeat {
                            inner: Box::new(atom),
                            min: 1,
                            max: None,
                        }
                    }
                    '?' => {
                        *pos += 1;
                        RegexNode::Repeat {
                            inner: Box::new(atom),
                            min: 0,
                            max: Some(1),
                        }
                    }
                    _ => atom,
                }
            } else {
                atom
            };
            items.push(node);
        }
        Ok(RegexNode::Seq(items))
    }

    fn parse_escape(chars: &[char], pos: &mut usize) -> EngineResult<RegexNode> {
        *pos += 1; // skip '\'
        if *pos >= chars.len() {
            return Err(EngineError::QueryError("trailing '\\' in regex".into()));
        }
        let esc = chars[*pos];
        *pos += 1;
        Ok(match esc {
            'd' => RegexNode::Shorthand(Shorthand::Digit),
            'D' => RegexNode::Shorthand(Shorthand::NonDigit),
            'w' => RegexNode::Shorthand(Shorthand::Word),
            'W' => RegexNode::Shorthand(Shorthand::NonWord),
            's' => RegexNode::Shorthand(Shorthand::Space),
            'S' => RegexNode::Shorthand(Shorthand::NonSpace),
            'n' => RegexNode::Literal('\n'),
            'r' => RegexNode::Literal('\r'),
            't' => RegexNode::Literal('\t'),
            other => RegexNode::Literal(other),
        })
    }

    fn parse_char_class(chars: &[char], pos: &mut usize) -> EngineResult<RegexNode> {
        *pos += 1; // skip '['
        let mut negated = false;
        if *pos < chars.len() && chars[*pos] == '^' {
            negated = true;
            *pos += 1;
        }
        let mut ranges = Vec::new();
        let mut shorthands = Vec::new();
        let mut first = true;
        while *pos < chars.len() {
            let c = chars[*pos];
            if c == ']' && !first {
                *pos += 1;
                return Ok(RegexNode::CharClass {
                    negated,
                    ranges,
                    shorthands,
                });
            }
            first = false;
            if c == '\\' {
                match Self::parse_escape(chars, pos)? {
                    RegexNode::Shorthand(sh) => shorthands.push(sh),
                    RegexNode::Literal(ch) => ranges.push((ch, ch)),
                    _ => {}
                }
                continue;
            }
            *pos += 1;
            if *pos + 1 < chars.len() && chars[*pos] == '-' && chars[*pos + 1] != ']' {
                *pos += 1; // skip '-'
                let end = chars[*pos];
                *pos += 1;
                ranges.push((c, end));
            } else {
                ranges.push((c, c));
            }
        }
        Err(EngineError::QueryError("unclosed '[' in regex".into()))
    }

    fn is_match(&self, text: &str) -> bool {
        let chars: Vec<char> = text.chars().collect();
        for start in 0..=chars.len() {
            if !self.match_node(&self.root, &chars, start).is_empty() {
                return true;
            }
        }
        false
    }

    fn match_node(&self, node: &RegexNode, chars: &[char], pos: usize) -> Vec<usize> {
        match node {
            RegexNode::AnchorStart => {
                if pos == 0 {
                    vec![pos]
                } else {
                    Vec::new()
                }
            }
            RegexNode::AnchorEnd => {
                if pos == chars.len() {
                    vec![pos]
                } else {
                    Vec::new()
                }
            }
            RegexNode::AnyChar => {
                if pos < chars.len() && chars[pos] != '\n' {
                    vec![pos + 1]
                } else {
                    Vec::new()
                }
            }
            RegexNode::Literal(expected) => {
                if pos < chars.len() && chars[pos] == *expected {
                    vec![pos + 1]
                } else {
                    Vec::new()
                }
            }
            RegexNode::Shorthand(sh) => {
                if pos < chars.len() && sh.matches(chars[pos]) {
                    vec![pos + 1]
                } else {
                    Vec::new()
                }
            }
            RegexNode::CharClass {
                negated,
                ranges,
                shorthands,
            } => {
                if pos >= chars.len() {
                    return Vec::new();
                }
                let ch = chars[pos];
                let matched = ranges.iter().any(|&(lo, hi)| ch >= lo && ch <= hi)
                    || shorthands.iter().any(|sh| sh.matches(ch));
                if matched != *negated {
                    vec![pos + 1]
                } else {
                    Vec::new()
                }
            }
            RegexNode::Alt(branches) => {
                let mut out = Vec::new();
                for b in branches {
                    out.extend(self.match_node(b, chars, pos));
                }
                out
            }
            RegexNode::Seq(items) => {
                let mut positions = vec![pos];
                for item in items {
                    let mut next_positions = Vec::new();
                    for p in positions {
                        next_positions.extend(self.match_node(item, chars, p));
                    }
                    next_positions.sort_unstable();
                    next_positions.dedup();
                    positions = next_positions;
                    if positions.is_empty() {
                        break;
                    }
                }
                positions
            }
            RegexNode::Repeat { inner, min, max } => {
                let mut results = Vec::new();
                let mut frontier = vec![pos];
                if *min == 0 {
                    results.push(pos);
                }
                let mut count = 0usize;
                loop {
                    if let Some(m) = max {
                        if count >= *m {
                            break;
                        }
                    }
                    let mut next_frontier = Vec::new();
                    for p in &frontier {
                        for np in self.match_node(inner, chars, *p) {
                            if np > *p {
                                next_frontier.push(np);
                            }
                        }
                    }
                    next_frontier.sort_unstable();
                    next_frontier.dedup();
                    if next_frontier.is_empty() {
                        break;
                    }
                    count += 1;
                    if count >= *min {
                        results.extend(&next_frontier);
                    }
                    frontier = next_frontier;
                }
                // Greedy ordering: try longer matches first.
                results.sort_unstable();
                results.dedup();
                results.reverse();
                results
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_records() -> Vec<Record> {
        vec![
            Record::new()
                .with_field("id", 1)
                .with_field("dept", "eng")
                .with_field("salary", 120)
                .with_field("email", "alice@nexus.io"),
            Record::new()
                .with_field("id", 2)
                .with_field("dept", "eng")
                .with_field("salary", 140)
                .with_field("email", "bob@nexus.io"),
            Record::new()
                .with_field("id", 3)
                .with_field("dept", "sales")
                .with_field("salary", 90)
                .with_field("email", "carol@other.com"),
        ]
    }

    #[test]
    fn filter_regex_and_sort_limit() {
        let plan = QueryPlan::new()
            .filter(Predicate::And(vec![
                Predicate::RegexLike("email".into(), r"^[a-z]+@nexus\.io$".into()),
                Predicate::Gt("salary".into(), Value::Int(100)),
            ]))
            .sort(vec![SortKey::desc("salary")])
            .limit(1);

        let res = QueryExecutor::execute(&plan, &sample_records()).unwrap();
        assert_eq!(res.rows_returned, 1);
        assert_eq!(res.records[0].get("id"), Some(&Value::Int(2)));
    }

    #[test]
    fn group_by_and_hash_join() {
        let plan = QueryPlan::new()
            .group_by(
                vec!["dept".into()],
                vec![
                    AggSpec::new("cnt", AggFunc::Count),
                    AggSpec::new("avg_sal", AggFunc::Avg("salary".into())),
                    AggSpec::new("p95_sal", AggFunc::P95("salary".into())),
                ],
            )
            .sort(vec![SortKey::asc("dept")]);
        let res = QueryExecutor::execute(&plan, &sample_records()).unwrap();
        assert_eq!(res.rows_returned, 2);
        assert_eq!(res.records[0].get("dept"), Some(&Value::Str("eng".into())));
        assert_eq!(res.records[0].get("cnt"), Some(&Value::Int(2)));
        assert_eq!(res.records[0].get("avg_sal"), Some(&Value::Float(130.0)));

        let depts = vec![Record::new()
            .with_field("dept", "eng")
            .with_field("floor", 4)];
        let join_plan = QueryPlan::new().hash_join(
            depts,
            JoinSpec {
                join_type: JoinType::Left,
                left_key: "dept".into(),
                right_key: "dept".into(),
                right_prefix: None,
            },
        );
        let joined = QueryExecutor::execute(&join_plan, &sample_records()).unwrap();
        assert_eq!(joined.rows_returned, 3);
        assert_eq!(joined.records[0].get("floor"), Some(&Value::Int(4)));
        assert_eq!(joined.records[2].get("floor"), None);
    }
}
