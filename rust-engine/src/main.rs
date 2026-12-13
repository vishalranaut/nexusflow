//! NexusFlow Rust Engine CLI (`nexusflow-engine`).
//!
//! Supports `--help`, `serve`, `query`, `dag`, `ingest`, and `benchmark`.

use std::fs;
use std::process;
use std::sync::Arc;
use std::time::Instant;

use nexusflow_engine::csv_codec::{write_csv_default, CsvOptions};
use nexusflow_engine::dag::{DagGraph, DagNode, DagScheduler, EdgeCondition};
use nexusflow_engine::json_codec::{parse_json, record_to_json, to_json_pretty};
use nexusflow_engine::protocol::HttpServer;
use nexusflow_engine::query::{parse_filter_expr, QueryPlan, SortDirection, SortKey};
use nexusflow_engine::types::{EngineError, EngineResult, Record, Value};
use nexusflow_engine::Engine;

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(err) = run_cli(&args) {
        eprintln!("error: {err}");
        process::exit(1);
    }
}

fn run_cli(args: &[String]) -> EngineResult<()> {
    if args.is_empty() || matches!(args[0].as_str(), "--help" | "-h" | "help") {
        print_help();
        return Ok(());
    }

    match args[0].as_str() {
        "serve" => cmd_serve(&args[1..]),
        "ingest" => cmd_ingest(&args[1..]),
        "query" => cmd_query(&args[1..]),
        "dag" => cmd_dag(&args[1..]),
        "benchmark" => cmd_benchmark(&args[1..]),
        other => Err(EngineError::InvalidInput(format!(
            "unknown subcommand '{other}'. Run with --help for usage."
        ))),
    }
}

fn print_help() {
    println!(
        "NexusFlow Rust Engine v0.1.0 (zero-dependency std implementation)\n\
         \n\
         USAGE:\n\
         \tnexusflow-engine <COMMAND> [OPTIONS]\n\
         \n\
         COMMANDS:\n\
         \tserve       Start the HTTP/1.1 REST server\n\
         \t            Options: --port <8080> --host <127.0.0.1> --data-dir <path> --workers <n>\n\
         \tingest      Ingest JSON, NDJSON, or CSV into a table\n\
         \t            Options: --table <name> --input <file> [--format json|ndjson|csv] [--data-dir <path>]\n\
         \tquery       Query a table or input file\n\
         \t            Options: --table <name> [--input <file>] [--data-dir <path>] [--filter <expr>]\n\
         \t                     [--project <f1,f2>] [--sort <field:asc|desc>] [--limit <n>] [--format json|csv]\n\
         \tdag         Execute a DAG workflow from a JSON definition file\n\
         \t            Options: --file <dag.json> [--workers <n>]\n\
         \tbenchmark   Run an in-process ingestion, query, and DAG throughput benchmark\n\
         \t            Options: --rows <10000> --iterations <5>\n\
         \thelp        Show this help message (--help, -h)"
    );
}

fn find_flag_value<'a>(args: &'a [String], flag: &str) -> Option<&'a str> {
    let mut i = 0usize;
    while i < args.len() {
        if args[i] == flag && i + 1 < args.len() {
            return Some(args[i + 1].as_str());
        }
        if let Some(rest) = args[i].strip_prefix(&format!("{flag}=")) {
            return Some(rest);
        }
        i += 1;
    }
    None
}

fn open_engine(data_dir: Option<&str>, workers: Option<usize>) -> EngineResult<Engine> {
    let mut engine = match data_dir {
        Some(dir) => Engine::with_storage_dir(dir)?,
        None => Engine::new(),
    };
    if let Some(w) = workers {
        engine = engine.with_workers(w);
    }
    Ok(engine)
}

fn cmd_serve(args: &[String]) -> EngineResult<()> {
    let host = find_flag_value(args, "--host").unwrap_or("127.0.0.1");
    let port: u16 = find_flag_value(args, "--port")
        .unwrap_or("8080")
        .parse()
        .map_err(|_| EngineError::InvalidInput("invalid --port value".into()))?;
    let data_dir = find_flag_value(args, "--data-dir");
    let workers = find_flag_value(args, "--workers")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| EngineError::InvalidInput("invalid --workers value".into()))?;

    let engine = Arc::new(open_engine(data_dir, workers)?);
    let addr = format!("{host}:{port}");
    let server = HttpServer::bind(&addr, Arc::clone(&engine))?;
    println!("NexusFlow HTTP/1.1 server listening on http://{addr}");
    server.serve_forever()
}

fn cmd_ingest(args: &[String]) -> EngineResult<()> {
    let table = find_flag_value(args, "--table")
        .ok_or_else(|| EngineError::InvalidInput("ingest requires --table <name>".into()))?;
    let input_path = find_flag_value(args, "--input")
        .ok_or_else(|| EngineError::InvalidInput("ingest requires --input <file>".into()))?;
    let data_dir = find_flag_value(args, "--data-dir");
    let format = find_flag_value(args, "--format").unwrap_or_else(|| {
        if input_path.ends_with(".csv") {
            "csv"
        } else {
            "json"
        }
    });

    let content = fs::read_to_string(input_path)?;
    let engine = open_engine(data_dir, None)?;
    let count = match format {
        "csv" => engine.ingest_csv(table, &content, &CsvOptions::default())?,
        "json" | "ndjson" => engine.ingest_json(table, &content)?,
        other => {
            return Err(EngineError::InvalidInput(format!(
                "unsupported format '{other}'"
            )));
        }
    };
    println!("Ingested {count} records into table '{table}'.");
    Ok(())
}

fn cmd_query(args: &[String]) -> EngineResult<()> {
    let table = find_flag_value(args, "--table").unwrap_or("default");
    let data_dir = find_flag_value(args, "--data-dir");
    let engine = open_engine(data_dir, None)?;

    if let Some(input_path) = find_flag_value(args, "--input") {
        let content = fs::read_to_string(input_path)?;
        if input_path.ends_with(".csv") {
            engine.ingest_csv(table, &content, &CsvOptions::default())?;
        } else {
            engine.ingest_json(table, &content)?;
        }
    }

    let mut plan = QueryPlan::new();
    if let Some(filter) = find_flag_value(args, "--filter") {
        plan = plan.filter(parse_filter_expr(filter)?);
    }
    if let Some(proj) = find_flag_value(args, "--project") {
        let fields: Vec<String> = proj
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !fields.is_empty() {
            plan = plan.project(fields);
        }
    }
    if let Some(sort_spec) = find_flag_value(args, "--sort") {
        let mut keys = Vec::new();
        for part in sort_spec.split(',') {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            if let Some((field, dir)) = trimmed.split_once(':') {
                let direction = if dir.eq_ignore_ascii_case("desc") {
                    SortDirection::Desc
                } else {
                    SortDirection::Asc
                };
                keys.push(SortKey {
                    field: field.trim().to_string(),
                    direction,
                });
            } else {
                keys.push(SortKey::asc(trimmed));
            }
        }
        if !keys.is_empty() {
            plan = plan.sort(keys);
        }
    }
    if let Some(offset_s) = find_flag_value(args, "--offset") {
        let offset = offset_s
            .parse::<usize>()
            .map_err(|_| EngineError::InvalidInput("invalid --offset".into()))?;
        plan = plan.offset(offset);
    }
    if let Some(limit_s) = find_flag_value(args, "--limit") {
        let limit = limit_s
            .parse::<usize>()
            .map_err(|_| EngineError::InvalidInput("invalid --limit".into()))?;
        plan = plan.limit(limit);
    }

    let result = engine.query(table, &plan)?;
    let out_fmt = find_flag_value(args, "--format").unwrap_or("json");
    if out_fmt.eq_ignore_ascii_case("csv") {
        print!("{}", write_csv_default(&result.records));
    } else {
        for rec in &result.records {
            println!("{}", record_to_json(rec, false));
        }
    }
    eprintln!(
        "# scanned={} returned={} elapsed_us={}",
        result.rows_scanned, result.rows_returned, result.execution_time_us
    );
    Ok(())
}

fn cmd_dag(args: &[String]) -> EngineResult<()> {
    let file_path = find_flag_value(args, "--file")
        .ok_or_else(|| EngineError::InvalidInput("dag requires --file <dag.json>".into()))?;
    let workers = find_flag_value(args, "--workers")
        .map(|s| s.parse::<usize>())
        .transpose()
        .map_err(|_| EngineError::InvalidInput("invalid --workers value".into()))?
        .unwrap_or(4);

    let raw = fs::read_to_string(file_path)?;
    let val = parse_json(&raw)?;
    let obj = val
        .as_object()
        .ok_or_else(|| EngineError::InvalidInput("DAG JSON root must be an object".into()))?;

    let mut graph = DagGraph::new();
    if let Some(nodes) = obj.get("nodes").and_then(|v| v.as_array()) {
        for n in nodes {
            let no = n
                .as_object()
                .ok_or_else(|| EngineError::InvalidInput("DAG node must be an object".into()))?;
            let id = no
                .get("id")
                .and_then(|v| v.as_str())
                .ok_or_else(|| EngineError::InvalidInput("DAG node missing 'id'".into()))?;
            let name = no.get("name").and_then(|v| v.as_str()).unwrap_or(id);
            let mut node = DagNode::new(id, name);
            if let Some(params) = no.get("params").and_then(|v| v.as_object()) {
                node.params = params.clone();
            }
            graph.add_node(node)?;
        }
    }

    if let Some(edges) = obj.get("edges").and_then(|v| v.as_array()) {
        for e in edges {
            let eo = e
                .as_object()
                .ok_or_else(|| EngineError::InvalidInput("DAG edge must be an object".into()))?;
            let from = eo
                .get("from")
                .and_then(|v| v.as_str())
                .ok_or_else(|| EngineError::InvalidInput("DAG edge missing 'from'".into()))?;
            let to = eo
                .get("to")
                .and_then(|v| v.as_str())
                .ok_or_else(|| EngineError::InvalidInput("DAG edge missing 'to'".into()))?;
            let cond = match eo.get("condition").and_then(|v| v.as_str()) {
                Some("always") => EdgeCondition::Always,
                Some("on_failure") => EdgeCondition::OnFailure,
                _ => EdgeCondition::OnSuccess,
            };
            graph.add_conditional_edge(from, to, cond)?;
        }
    }

    let scheduler = DagScheduler::new(workers);
    let report = scheduler.execute(&graph)?;
    println!(
        "DAG completed: succeeded={}, duration_ms={}, tasks={}",
        report.succeeded,
        report.total_duration_ms,
        report.statuses.len()
    );
    println!("{}", to_json_pretty(&Value::Object(report.outputs)));
    Ok(())
}

fn cmd_benchmark(args: &[String]) -> EngineResult<()> {
    let rows: usize = find_flag_value(args, "--rows")
        .unwrap_or("10000")
        .parse()
        .map_err(|_| EngineError::InvalidInput("invalid --rows".into()))?;
    let iterations: usize = find_flag_value(args, "--iterations")
        .unwrap_or("5")
        .parse()
        .map_err(|_| EngineError::InvalidInput("invalid --iterations".into()))?;

    let engine = Engine::new();
    let mut records = Vec::with_capacity(rows);
    for i in 0..rows {
        let region = match i % 4 {
            0 => "us-east",
            1 => "us-west",
            2 => "eu-central",
            _ => "ap-south",
        };
        records.push(
            Record::new()
                .with_field("seq", i as i64)
                .with_field("region", region)
                .with_field("latency_ms", ((i * 37) % 500) as f64 + 1.5),
        );
    }

    let ingest_start = Instant::now();
    engine.ingest_records("bench", records)?;
    let ingest_ms = ingest_start.elapsed().as_secs_f64() * 1000.0;

    let plan = QueryPlan::new()
        .filter(parse_filter_expr("region == 'ap-south' AND latency_ms > 100")?)
        .sort(vec![SortKey::desc("latency_ms")])
        .limit(50);

    let mut total_query_us = 0u64;
    for _ in 0..iterations {
        let res = engine.query("bench", &plan)?;
        total_query_us += res.execution_time_us;
    }

    println!("NexusFlow Benchmark Results:");
    println!(
        "  Ingest: {} rows in {:.2} ms ({:.0} rows/sec)",
        rows,
        ingest_ms,
        (rows as f64) / (ingest_ms / 1000.0).max(1e-6)
    );
    println!(
        "  Query:  {} iterations avg {:.2} ms/query",
        iterations,
        (total_query_us as f64 / iterations.max(1) as f64) / 1000.0
    );
    Ok(())
}
