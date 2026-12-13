//! Core data types, schema definitions, task identifiers, and error types
//! for the NexusFlow Rust engine.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::time::{SystemTime, UNIX_EPOCH};

/// Convenience result alias used across the NexusFlow engine.
pub type EngineResult<T> = Result<T, EngineError>;

/// Returns the current wall-clock time in milliseconds since the Unix epoch.
pub fn current_timestamp_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Unified error type for all NexusFlow engine subsystems.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EngineError {
    /// Caller supplied invalid or malformed arguments.
    InvalidInput(String),
    /// Parsing failure with 1-based line and column coordinates.
    ParseError {
        line: usize,
        column: usize,
        message: String,
    },
    /// Record or value failed validation against a [`Schema`].
    SchemaMismatch {
        field: String,
        expected: String,
        actual: String,
    },
    /// Requested table, record, task, or resource was not found.
    NotFound(String),
    /// Resource with the same identifier already exists.
    AlreadyExists(String),
    /// Cycle detected in a DAG; contains the ordered node IDs forming the cycle.
    CycleDetected(Vec<String>),
    /// A DAG task or query stage failed during execution.
    ExecutionFailed { task_id: String, message: String },
    /// Storage or WAL subsystem failure.
    StorageError(String),
    /// CRC32 checksum mismatch detected while reading WAL or snapshot data.
    ChecksumMismatch { expected: u32, actual: u32 },
    /// Filesystem or socket I/O error.
    IoError(String),
    /// HTTP/1.1 protocol framing or routing error.
    ProtocolError(String),
    /// Query planning or execution error.
    QueryError(String),
    /// Operation exceeded its configured timeout.
    Timeout(String),
    /// Unexpected internal invariant violation.
    Internal(String),
}

impl EngineError {
    /// Creates a [`EngineError::ParseError`] at the given 1-based position.
    pub fn parse(line: usize, column: usize, message: impl Into<String>) -> Self {
        Self::ParseError {
            line,
            column,
            message: message.into(),
        }
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInput(msg) => write!(f, "invalid input: {msg}"),
            Self::ParseError {
                line,
                column,
                message,
            } => write!(f, "parse error at {line}:{column}: {message}"),
            Self::SchemaMismatch {
                field,
                expected,
                actual,
            } => write!(
                f,
                "schema mismatch for field '{field}': expected {expected}, got {actual}"
            ),
            Self::NotFound(msg) => write!(f, "not found: {msg}"),
            Self::AlreadyExists(msg) => write!(f, "already exists: {msg}"),
            Self::CycleDetected(cycle) => {
                write!(f, "cycle detected in DAG: {}", cycle.join(" -> "))
            }
            Self::ExecutionFailed { task_id, message } => {
                write!(f, "execution failed for task '{task_id}': {message}")
            }
            Self::StorageError(msg) => write!(f, "storage error: {msg}"),
            Self::ChecksumMismatch { expected, actual } => write!(
                f,
                "checksum mismatch: expected 0x{expected:08x}, got 0x{actual:08x}"
            ),
            Self::IoError(msg) => write!(f, "I/O error: {msg}"),
            Self::ProtocolError(msg) => write!(f, "protocol error: {msg}"),
            Self::QueryError(msg) => write!(f, "query error: {msg}"),
            Self::Timeout(msg) => write!(f, "timeout: {msg}"),
            Self::Internal(msg) => write!(f, "internal error: {msg}"),
        }
    }
}

impl std::error::Error for EngineError {}

impl From<std::io::Error> for EngineError {
    fn from(err: std::io::Error) -> Self {
        Self::IoError(err.to_string())
    }
}

/// Logical type descriptor for fields in a [`Schema`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum FieldType {
    /// Represents an explicit null type.
    Null,
    /// Boolean value (`true` / `false`).
    Bool,
    /// Signed 64-bit integer.
    Int,
    /// 64-bit IEEE-754 floating-point number.
    Float,
    /// UTF-8 string.
    Str,
    /// Homogeneous array with an element type.
    Array(Box<FieldType>),
    /// Nested key-value object.
    Object,
    /// Dynamic / untyped field accepting any [`Value`].
    Any,
}

impl fmt::Display for FieldType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool => write!(f, "bool"),
            Self::Int => write!(f, "int"),
            Self::Float => write!(f, "float"),
            Self::Str => write!(f, "string"),
            Self::Array(inner) => write!(f, "array<{inner}>"),
            Self::Object => write!(f, "object"),
            Self::Any => write!(f, "any"),
        }
    }
}

/// Dynamically typed value used across records, queries, codecs, and DAG outputs.
#[derive(Debug, Clone)]
pub enum Value {
    /// Missing or null value.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed 64-bit integer.
    Int(i64),
    /// 64-bit floating-point value.
    Float(f64),
    /// UTF-8 string.
    Str(String),
    /// Ordered sequence of values.
    Array(Vec<Value>),
    /// Deterministic key-ordered map of field names to values.
    Object(BTreeMap<String, Value>),
}

impl PartialEq for Value {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float(a), Self::Float(b)) => {
                if a.is_nan() && b.is_nan() {
                    true
                } else {
                    a == b
                }
            }
            (Self::Str(a), Self::Str(b)) => a == b,
            (Self::Array(a), Self::Array(b)) => a == b,
            (Self::Object(a), Self::Object(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for Value {}

impl Hash for Value {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Null => {}
            Self::Bool(b) => b.hash(state),
            Self::Int(i) => i.hash(state),
            Self::Float(f) => {
                if f.is_nan() {
                    u64::MAX.hash(state);
                } else if *f == 0.0 {
                    0.0_f64.to_bits().hash(state);
                } else {
                    f.to_bits().hash(state);
                }
            }
            Self::Str(s) => s.hash(state),
            Self::Array(arr) => arr.hash(state),
            Self::Object(obj) => obj.hash(state),
        }
    }
}

impl PartialOrd for Value {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Value {
    fn cmp(&self, other: &Self) -> Ordering {
        fn rank(v: &Value) -> u8 {
            match v {
                Value::Null => 0,
                Value::Bool(_) => 1,
                Value::Int(_) | Value::Float(_) => 2,
                Value::Str(_) => 3,
                Value::Array(_) => 4,
                Value::Object(_) => 5,
            }
        }
        let r_self = rank(self);
        let r_other = rank(other);
        if r_self != r_other {
            return r_self.cmp(&r_other);
        }
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => a.total_cmp(b),
            (Self::Int(a), Self::Float(b)) => (*a as f64).total_cmp(b),
            (Self::Float(a), Self::Int(b)) => a.total_cmp(&(*b as f64)),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => a.cmp(b),
            (Self::Object(a), Self::Object(b)) => a.cmp(b),
            _ => Ordering::Equal,
        }
    }
}

impl Value {
    /// Returns `true` if the value is [`Value::Null`].
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    /// Infers the [`FieldType`] corresponding to this runtime value.
    pub fn field_type(&self) -> FieldType {
        match self {
            Self::Null => FieldType::Null,
            Self::Bool(_) => FieldType::Bool,
            Self::Int(_) => FieldType::Int,
            Self::Float(_) => FieldType::Float,
            Self::Str(_) => FieldType::Str,
            Self::Array(items) => {
                if let Some(first) = items.first() {
                    let first_ty = first.field_type();
                    if items.iter().all(|v| v.field_type() == first_ty) {
                        FieldType::Array(Box::new(first_ty))
                    } else {
                        FieldType::Array(Box::new(FieldType::Any))
                    }
                } else {
                    FieldType::Array(Box::new(FieldType::Any))
                }
            }
            Self::Object(_) => FieldType::Object,
        }
    }

    /// Returns the inner `bool` if this is [`Value::Bool`].
    pub fn as_bool(&self) -> Option<bool> {
        match self {
            Self::Bool(b) => Some(*b),
            _ => None,
        }
    }

    /// Returns the value as `i64` if this is [`Value::Int`].
    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Self::Int(i) => Some(*i),
            _ => None,
        }
    }

    /// Returns the value as `f64` for both [`Value::Float`] and [`Value::Int`].
    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(i) => Some(*i as f64),
            _ => None,
        }
    }

    /// Returns the inner `&str` if this is [`Value::Str`].
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::Str(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Returns the inner slice if this is [`Value::Array`].
    pub fn as_array(&self) -> Option<&[Value]> {
        match self {
            Self::Array(arr) => Some(arr.as_slice()),
            _ => None,
        }
    }

    /// Returns the inner map if this is [`Value::Object`].
    pub fn as_object(&self) -> Option<&BTreeMap<String, Value>> {
        match self {
            Self::Object(obj) => Some(obj),
            _ => None,
        }
    }

    /// Traverses nested objects using dot-separated paths (e.g. `"user.profile.age"`).
    pub fn get_path(&self, path: &str) -> Option<&Value> {
        if path.is_empty() {
            return Some(self);
        }
        let mut current = self;
        for segment in path.split('.') {
            match current {
                Value::Object(map) => {
                    current = map.get(segment)?;
                }
                Value::Array(arr) => {
                    let idx: usize = segment.parse().ok()?;
                    current = arr.get(idx)?;
                }
                _ => return None,
            }
        }
        Some(current)
    }

    /// Compares two numeric values (`Int` or `Float`), returning `None` if either is non-numeric.
    pub fn compare_numeric(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Self::Int(a), Self::Int(b)) => Some(a.cmp(b)),
            (Self::Float(a), Self::Float(b)) => a.partial_cmp(b),
            (Self::Int(a), Self::Float(b)) => (*a as f64).partial_cmp(b),
            (Self::Float(a), Self::Int(b)) => a.partial_cmp(&(*b as f64)),
            _ => None,
        }
    }

    /// Attempts to coerce this value into the requested [`FieldType`].
    pub fn coerce_to(&self, target: &FieldType) -> EngineResult<Value> {
        if matches!(target, FieldType::Any) {
            return Ok(self.clone());
        }
        match (self, target) {
            (Value::Null, FieldType::Null) => Ok(Value::Null),
            (Value::Bool(_), FieldType::Bool) => Ok(self.clone()),
            (Value::Int(i), FieldType::Bool) => Ok(Value::Bool(*i != 0)),
            (Value::Str(s), FieldType::Bool) => match s.trim().to_ascii_lowercase().as_str() {
                "true" | "1" | "yes" | "y" => Ok(Value::Bool(true)),
                "false" | "0" | "no" | "n" => Ok(Value::Bool(false)),
                _ => Err(EngineError::SchemaMismatch {
                    field: String::new(),
                    expected: "bool".to_string(),
                    actual: format!("string('{s}')"),
                }),
            },
            (Value::Int(_), FieldType::Int) => Ok(self.clone()),
            (Value::Float(f), FieldType::Int) => Ok(Value::Int(*f as i64)),
            (Value::Bool(b), FieldType::Int) => Ok(Value::Int(if *b { 1 } else { 0 })),
            (Value::Str(s), FieldType::Int) => {
                s.trim().parse::<i64>().map(Value::Int).map_err(|_| {
                    EngineError::SchemaMismatch {
                        field: String::new(),
                        expected: "int".to_string(),
                        actual: format!("string('{s}')"),
                    }
                })
            }
            (Value::Float(_), FieldType::Float) => Ok(self.clone()),
            (Value::Int(i), FieldType::Float) => Ok(Value::Float(*i as f64)),
            (Value::Str(s), FieldType::Float) => {
                s.trim().parse::<f64>().map(Value::Float).map_err(|_| {
                    EngineError::SchemaMismatch {
                        field: String::new(),
                        expected: "float".to_string(),
                        actual: format!("string('{s}')"),
                    }
                })
            }
            (Value::Str(_), FieldType::Str) => Ok(self.clone()),
            (Value::Bool(b), FieldType::Str) => Ok(Value::Str(b.to_string())),
            (Value::Int(i), FieldType::Str) => Ok(Value::Str(i.to_string())),
            (Value::Float(f), FieldType::Str) => Ok(Value::Str(f.to_string())),
            (Value::Array(items), FieldType::Array(inner)) => {
                let mut out = Vec::with_capacity(items.len());
                for item in items {
                    out.push(item.coerce_to(inner)?);
                }
                Ok(Value::Array(out))
            }
            (Value::Object(_), FieldType::Object) => Ok(self.clone()),
            _ => Err(EngineError::SchemaMismatch {
                field: String::new(),
                expected: target.to_string(),
                actual: self.field_type().to_string(),
            }),
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => write!(f, "null"),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Int(i) => write!(f, "{i}"),
            Self::Float(v) => {
                if v.fract() == 0.0 && v.is_finite() {
                    write!(f, "{v:.1}")
                } else {
                    write!(f, "{v}")
                }
            }
            Self::Str(s) => write!(f, "{s}"),
            Self::Array(items) => {
                write!(f, "[")?;
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{item}")?;
                }
                write!(f, "]")
            }
            Self::Object(map) => {
                write!(f, "{{")?;
                for (idx, (k, v)) in map.iter().enumerate() {
                    if idx > 0 {
                        write!(f, ", ")?;
                    }
                    write!(f, "{k}: {v}")?;
                }
                write!(f, "}}")
            }
        }
    }
}

impl From<bool> for Value {
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for Value {
    fn from(v: i32) -> Self {
        Self::Int(i64::from(v))
    }
}

impl From<usize> for Value {
    fn from(v: usize) -> Self {
        Self::Int(v as i64)
    }
}

impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Self::Str(v.to_string())
    }
}

impl From<String> for Value {
    fn from(v: String) -> Self {
        Self::Str(v)
    }
}

impl From<Vec<Value>> for Value {
    fn from(v: Vec<Value>) -> Self {
        Self::Array(v)
    }
}

impl From<BTreeMap<String, Value>> for Value {
    fn from(v: BTreeMap<String, Value>) -> Self {
        Self::Object(v)
    }
}

impl<T: Into<Value>> From<Option<T>> for Value {
    fn from(opt: Option<T>) -> Self {
        match opt {
            Some(v) => v.into(),
            None => Self::Null,
        }
    }
}

/// A structured data record stored and processed by NexusFlow.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Optional storage-assigned primary identifier.
    pub id: Option<u64>,
    /// Named fields of the record in deterministic key order.
    pub fields: BTreeMap<String, Value>,
    /// Creation or ingestion timestamp in milliseconds since Unix epoch.
    pub timestamp_ms: u64,
}

impl Record {
    /// Creates an empty record stamped with the current time.
    pub fn new() -> Self {
        Self {
            id: None,
            fields: BTreeMap::new(),
            timestamp_ms: current_timestamp_ms(),
        }
    }

    /// Creates a record with an explicit primary ID.
    pub fn with_id(id: u64) -> Self {
        Self {
            id: Some(id),
            fields: BTreeMap::new(),
            timestamp_ms: current_timestamp_ms(),
        }
    }

    /// Creates a record from an existing field map.
    pub fn with_fields(fields: BTreeMap<String, Value>) -> Self {
        Self {
            id: None,
            fields,
            timestamp_ms: current_timestamp_ms(),
        }
    }

    /// Builder-style helper to insert a field and return `self`.
    pub fn with_field(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.fields.insert(key.into(), value.into());
        self
    }

    /// Inserts or updates a field in the record.
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<Value>) -> Option<Value> {
        self.fields.insert(key.into(), value.into())
    }

    /// Looks up a top-level field by exact name.
    pub fn get(&self, key: &str) -> Option<&Value> {
        self.fields.get(key)
    }

    /// Looks up a field using dot-separated path notation (e.g. `"meta.source"`).
    pub fn get_path(&self, path: &str) -> Option<&Value> {
        if let Some(direct) = self.fields.get(path) {
            return Some(direct);
        }
        let mut parts = path.splitn(2, '.');
        let head = parts.next()?;
        let rest = parts.next()?;
        self.fields.get(head)?.get_path(rest)
    }

    /// Removes a top-level field from the record.
    pub fn remove(&mut self, key: &str) -> Option<Value> {
        self.fields.remove(key)
    }

    /// Returns `true` if the record contains the given top-level field.
    pub fn contains_key(&self, key: &str) -> bool {
        self.fields.contains_key(key)
    }

    /// Converts the record's fields into a [`Value::Object`].
    pub fn to_value(&self) -> Value {
        Value::Object(self.fields.clone())
    }

    /// Constructs a [`Record`] from a [`Value::Object`].
    pub fn from_value(value: &Value) -> EngineResult<Self> {
        match value {
            Value::Object(map) => Ok(Self::with_fields(map.clone())),
            other => Err(EngineError::InvalidInput(format!(
                "expected JSON object for Record, got {}",
                other.field_type()
            ))),
        }
    }
}

impl Default for Record {
    fn default() -> Self {
        Self::new()
    }
}

/// Definition of a single field in a [`Schema`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FieldDef {
    /// Column / field name.
    pub name: String,
    /// Expected logical type.
    pub field_type: FieldType,
    /// Whether `Value::Null` or missing values are permitted.
    pub nullable: bool,
    /// Optional default value applied when the field is absent during coercion.
    pub default_value: Option<Value>,
}

impl FieldDef {
    /// Creates a non-nullable field definition.
    pub fn required(name: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            name: name.into(),
            field_type,
            nullable: false,
            default_value: None,
        }
    }

    /// Creates a nullable field definition.
    pub fn optional(name: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            name: name.into(),
            field_type,
            nullable: true,
            default_value: None,
        }
    }

    /// Attaches a default value to this field definition.
    pub fn with_default(mut self, value: impl Into<Value>) -> Self {
        self.default_value = Some(value.into());
        self
    }
}

/// Tabular schema describing expected fields, types, and nullability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Schema {
    /// Logical schema or table name.
    pub name: String,
    /// Ordered list of field definitions.
    pub fields: Vec<FieldDef>,
}

impl Schema {
    /// Creates an empty schema with the given name.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            fields: Vec::new(),
        }
    }

    /// Appends a field definition and returns `self` for chaining.
    pub fn with_field(mut self, field: FieldDef) -> Self {
        self.fields.push(field);
        self
    }

    /// Appends a field definition in place.
    pub fn add_field(&mut self, field: FieldDef) {
        self.fields.push(field);
    }

    /// Looks up a field definition by name.
    pub fn field(&self, name: &str) -> Option<&FieldDef> {
        self.fields.iter().find(|f| f.name == name)
    }

    /// Validates that `record` conforms to all field types and nullability rules.
    pub fn validate(&self, record: &Record) -> EngineResult<()> {
        for def in &self.fields {
            match record.get(&def.name) {
                None | Some(Value::Null) => {
                    if !def.nullable && def.default_value.is_none() {
                        return Err(EngineError::SchemaMismatch {
                            field: def.name.clone(),
                            expected: def.field_type.to_string(),
                            actual: "null/missing".to_string(),
                        });
                    }
                }
                Some(val) => {
                    if !Self::matches_type(val, &def.field_type) {
                        return Err(EngineError::SchemaMismatch {
                            field: def.name.clone(),
                            expected: def.field_type.to_string(),
                            actual: val.field_type().to_string(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// Coerces a record's fields to match this schema, applying defaults where missing.
    pub fn coerce(&self, record: &Record) -> EngineResult<Record> {
        let mut out = record.clone();
        for def in &self.fields {
            match out.fields.get(&def.name).cloned() {
                None | Some(Value::Null) => {
                    if let Some(default_val) = &def.default_value {
                        out.fields.insert(def.name.clone(), default_val.clone());
                    } else if !def.nullable {
                        return Err(EngineError::SchemaMismatch {
                            field: def.name.clone(),
                            expected: def.field_type.to_string(),
                            actual: "null/missing".to_string(),
                        });
                    }
                }
                Some(val) => {
                    let coerced = val.coerce_to(&def.field_type).map_err(|err| match err {
                        EngineError::SchemaMismatch {
                            expected, actual, ..
                        } => EngineError::SchemaMismatch {
                            field: def.name.clone(),
                            expected,
                            actual,
                        },
                        other => other,
                    })?;
                    out.fields.insert(def.name.clone(), coerced);
                }
            }
        }
        Ok(out)
    }

    /// Infers a schema from a slice of sample records.
    pub fn infer_from_records(name: impl Into<String>, records: &[Record]) -> Self {
        let mut field_types: BTreeMap<String, (Option<FieldType>, bool)> = BTreeMap::new();
        for rec in records {
            for (k, v) in &rec.fields {
                let entry = field_types.entry(k.clone()).or_insert((None, false));
                if v.is_null() {
                    entry.1 = true;
                } else {
                    let v_ty = v.field_type();
                    entry.0 = Some(match &entry.0 {
                        None => v_ty,
                        Some(existing) if existing == &v_ty => existing.clone(),
                        Some(FieldType::Int) if v_ty == FieldType::Float => FieldType::Float,
                        Some(FieldType::Float) if v_ty == FieldType::Int => FieldType::Float,
                        _ => FieldType::Any,
                    });
                }
            }
        }
        for (k, entry) in &mut field_types {
            if records.iter().any(|r| !r.contains_key(k)) {
                entry.1 = true;
            }
        }
        let mut schema = Schema::new(name);
        for (field_name, (ty, nullable)) in field_types {
            schema.add_field(FieldDef {
                name: field_name,
                field_type: ty.unwrap_or(FieldType::Any),
                nullable,
                default_value: None,
            });
        }
        schema
    }

    fn matches_type(val: &Value, expected: &FieldType) -> bool {
        match (val, expected) {
            (_, FieldType::Any) => true,
            (Value::Null, FieldType::Null) => true,
            (Value::Bool(_), FieldType::Bool) => true,
            (Value::Int(_), FieldType::Int) => true,
            (Value::Float(_), FieldType::Float) => true,
            (Value::Int(_), FieldType::Float) => true,
            (Value::Str(_), FieldType::Str) => true,
            (Value::Array(items), FieldType::Array(inner)) => {
                items.iter().all(|item| Self::matches_type(item, inner))
            }
            (Value::Object(_), FieldType::Object) => true,
            _ => false,
        }
    }
}

/// Unique identifier for a task within a DAG.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(pub String);

impl TaskId {
    /// Creates a new [`TaskId`].
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// Returns the underlying string slice.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for TaskId {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

impl From<String> for TaskId {
    fn from(s: String) -> Self {
        Self(s)
    }
}

/// Lifecycle state of a scheduled DAG task.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExecutionStatus {
    /// Waiting for upstream dependencies.
    Pending,
    /// Currently executing on a worker thread.
    Running,
    /// Completed successfully.
    Succeeded,
    /// Failed with an error message after exhausting retries.
    Failed(String),
    /// Skipped because an upstream conditional edge was not satisfied.
    Skipped,
    /// Scheduled for retry after a transient failure.
    Retrying { attempt: u32, max_attempts: u32 },
}

impl ExecutionStatus {
    /// Returns `true` if the task is in a terminal state (`Succeeded`, `Failed`, or `Skipped`).
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed(_) | Self::Skipped
        )
    }
}

impl fmt::Display for ExecutionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pending => write!(f, "pending"),
            Self::Running => write!(f, "running"),
            Self::Succeeded => write!(f, "succeeded"),
            Self::Failed(err) => write!(f, "failed({err})"),
            Self::Skipped => write!(f, "skipped"),
            Self::Retrying {
                attempt,
                max_attempts,
            } => write!(f, "retrying({attempt}/{max_attempts})"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn value_equality_and_hashing() {
        use std::collections::HashSet;
        let mut set = HashSet::new();
        set.insert(Value::Int(42));
        set.insert(Value::Float(3.14));
        set.insert(Value::Str("nexus".into()));
        set.insert(Value::Float(f64::NAN));
        assert!(set.contains(&Value::Int(42)));
        assert!(set.contains(&Value::Float(f64::NAN)));
        assert_eq!(Value::Float(0.0), Value::Float(-0.0));
    }

    #[test]
    fn value_path_lookup() {
        let mut inner = BTreeMap::new();
        inner.insert("city".to_string(), Value::Str("Bengaluru".into()));
        let mut outer = BTreeMap::new();
        outer.insert("address".to_string(), Value::Object(inner));
        let rec = Record::new().with_field("user", Value::Object(outer));
        assert_eq!(
            rec.get_path("user.address.city"),
            Some(&Value::Str("Bengaluru".into()))
        );
        assert_eq!(rec.get_path("user.address.zip"), None);
    }

    #[test]
    fn schema_validation_and_coercion() {
        let schema = Schema::new("events")
            .with_field(FieldDef::required("id", FieldType::Int))
            .with_field(FieldDef::required("score", FieldType::Float))
            .with_field(FieldDef::optional("active", FieldType::Bool).with_default(true));

        let rec = Record::new()
            .with_field("id", "101")
            .with_field("score", 95);

        assert!(schema.validate(&rec).is_err());
        let coerced = schema.coerce(&rec).expect("coercion should succeed");
        assert_eq!(coerced.get("id"), Some(&Value::Int(101)));
        assert_eq!(coerced.get("score"), Some(&Value::Float(95.0)));
        assert_eq!(coerced.get("active"), Some(&Value::Bool(true)));
        assert!(schema.validate(&coerced).is_ok());
    }
}
