//! NexusFlow Rust Engine (`nexusflow-engine`)
//!
//! A zero-dependency, pure-`std` data processing engine providing:
//! - Dynamic typed records and schema validation/coercion (`types`)
//! - Spec-compliant JSON/NDJSON codec (`json_codec`)
//! - RFC-4180 CSV codec with type inference (`csv_codec`)
//! - Relational/pipeline query engine with regex & hash joins (`query`)
//! - Parallel DAG task scheduler with retries & cycle detection (`dag`)
//! - CRC32-checksummed WAL storage with secondary indexes (`storage`)
//! - HDR-style histograms, sliding-window rates, EWMA & Z-score anomaly detection (`metrics`)
//! - Lightweight HTTP/1.1 REST server (`protocol`)

pub mod csv_codec;
pub mod dag;
pub mod json_codec;
pub mod metrics;
pub mod protocol;
pub mod query;
pub mod storage;
pub mod types;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use csv_codec::{parse_csv, CsvOptions};
use dag::{DagExecutionReport, DagGraph, DagScheduler};
use json_codec::{parse_json, parse_ndjson_records};
use metrics::MetricsRegistry;
use query::{QueryExecutor, QueryPlan, QueryResult};
use storage::TableStore;
use types::{current_timestamp_ms, EngineError, EngineResult, Record, Schema, Value};

/// High-level facade uniting storage, query execution, DAG scheduling, and metrics.
pub struct Engine {
    store: Arc<Mutex<TableStore>>,
    metrics: Arc<MetricsRegistry>,
    scheduler: DagScheduler,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    /// Creates an in-memory [`Engine`] instance.
    pub fn new() -> Self {
        Self {
            store: Arc::new(Mutex::new(TableStore::in_memory())),
            metrics: Arc::new(MetricsRegistry::new()),
            scheduler: DagScheduler::default(),
        }
    }

    /// Opens a durable [`Engine`] backed by a WAL & snapshot directory on disk.
    pub fn with_storage_dir(dir: impl AsRef<Path>) -> EngineResult<Self> {
        let store = TableStore::open(dir)?;
        Ok(Self {
            store: Arc::new(Mutex::new(store)),
            metrics: Arc::new(MetricsRegistry::new()),
            scheduler: DagScheduler::default(),
        })
    }

    /// Configures the worker thread pool size for DAG execution.
    pub fn with_workers(mut self, max_workers: usize) -> Self {
        self.scheduler = DagScheduler::new(max_workers);
        self
    }

    /// Creates a table with an optional [`Schema`].
    pub fn create_table(&self, name: &str, schema: Option<Schema>) -> EngineResult<()> {
        let mut store = self.store.lock().unwrap();
        store.create_table(name, schema)
    }

    /// Inserts a batch of [`Record`] values into `table`, creating it if absent.
    pub fn ingest_records(&self, table: &str, records: Vec<Record>) -> EngineResult<Vec<u64>> {
        let start = Instant::now();
        let mut store = self.store.lock().unwrap();
        store.ensure_table(table)?;
        let mut ids = Vec::with_capacity(records.len());
        for rec in records {
            ids.push(store.insert(table, rec)?);
        }
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        self.metrics
            .inc_counter("records_ingested_total", ids.len() as u64);
        self.metrics.record_rate("ingest_rate", ids.len() as u64);
        self.metrics
            .observe_histogram("ingest_batch_duration_ms", elapsed_ms);
        Ok(ids)
    }

    /// Ingests a JSON object, JSON array of objects, or NDJSON string into `table`.
    pub fn ingest_json(&self, table: &str, input: &str) -> EngineResult<usize> {
        let trimmed = input.trim();
        if trimmed.is_empty() {
            return Ok(0);
        }
        let records = match parse_json(trimmed) {
            Ok(Value::Object(map)) => vec![Record::with_fields(map)],
            Ok(Value::Array(items)) => {
                let mut recs = Vec::with_capacity(items.len());
                for item in items {
                    recs.push(Record::from_value(&item)?);
                }
                recs
            }
            Ok(other) => {
                return Err(EngineError::InvalidInput(format!(
                    "expected JSON object or array, got {}",
                    other.field_type()
                )));
            }
            Err(_) => parse_ndjson_records(trimmed)?,
        };
        let ids = self.ingest_records(table, records)?;
        Ok(ids.len())
    }

    /// Ingests RFC-4180 CSV text into `table`, returning the number of ingested records.
    pub fn ingest_csv(&self, table: &str, input: &str, opts: &CsvOptions) -> EngineResult<usize> {
        let (_, records) = parse_csv(input, opts)?;
        let ids = self.ingest_records(table, records)?;
        Ok(ids.len())
    }

    /// Executes a [`QueryPlan`] against all records in `table`.
    pub fn query(&self, table: &str, plan: &QueryPlan) -> EngineResult<QueryResult> {
        let records = {
            let store = self.store.lock().unwrap();
            store.scan(table)?
        };
        let res = QueryExecutor::execute(plan, &records)?;
        self.metrics.inc_counter("queries_executed_total", 1);
        self.metrics.observe_histogram(
            "query_duration_ms",
            res.execution_time_us as f64 / 1000.0,
        );
        Ok(res)
    }

    /// Executes a [`DagGraph`] using the configured [`DagScheduler`].
    pub fn run_dag(&self, graph: &DagGraph) -> EngineResult<DagExecutionReport> {
        let report = self.scheduler.execute(graph)?;
        self.metrics.inc_counter("dags_executed_total", 1);
        self.metrics
            .observe_histogram("dag_duration_ms", report.total_duration_ms as f64);
        Ok(report)
    }

    /// Compacts durable storage (snapshot + WAL truncation).
    pub fn compact_storage(&self) -> EngineResult<usize> {
        let mut store = self.store.lock().unwrap();
        store.compact()
    }

    /// Lists all table names currently registered in storage.
    pub fn table_names(&self) -> Vec<String> {
        let store = self.store.lock().unwrap();
        store.table_names()
    }

    /// Returns the number of rows in `table`.
    pub fn table_len(&self, table: &str) -> EngineResult<usize> {
        let store = self.store.lock().unwrap();
        store.table_len(table)
    }

    /// Returns a reference to the shared [`MetricsRegistry`].
    pub fn metrics(&self) -> &MetricsRegistry {
        &self.metrics
    }

    /// Returns a JSON-compatible health status object.
    pub fn health_status(&self) -> Value {
        let tables = self.table_names();
        let mut map = BTreeMap::new();
        map.insert("status".into(), Value::Str("ok".into()));
        map.insert("engine".into(), Value::Str("nexusflow-engine".into()));
        map.insert("version".into(), Value::Str("0.1.0".into()));
        map.insert("timestamp_ms".into(), Value::Int(current_timestamp_ms() as i64));
        map.insert("tables_count".into(), Value::Int(tables.len() as i64));
        Value::Object(map)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::Predicate;

    #[test]
    fn engine_end_to_end_ingest_and_query() {
        let engine = Engine::new();
        let csv = "id,region,amount\n1,us,100\n2,eu,250\n3,us,300\n";
        let n = engine
            .ingest_csv("orders", csv, &CsvOptions::default())
            .unwrap();
        assert_eq!(n, 3);

        let plan = QueryPlan::new().filter(Predicate::Eq("region".into(), Value::Str("us".into())));
        let res = engine.query("orders", &plan).unwrap();
        assert_eq!(res.rows_returned, 2);
        assert_eq!(engine.table_len("orders").unwrap(), 3);
    }
}
