# NexusFlow — Polyglot Data & Task Processing Engine

NexusFlow is a modular, zero-external-dependency polyglot data processing and task orchestration platform combining **Rust**, **Java**, and **Python**:

- **`rust-engine/`** (Rust): High-performance stream & query engine, custom JSON/CSV codecs, DAG task scheduler, write-ahead log (WAL) storage, sliding-window metrics, and an HTTP/TCP JSON-RPC server.
- **`java-worker/`** (Java): Distributed worker pool, priority task queue, consistent-hash router, circuit breaker, token-bucket rate limiter, multi-stage data pipeline, and REST API gateway.
- **`python-analytics/`** (Python): Statistical & time-series analytics, data quality profiling, K-Means++ clustering, DAG workflow planner, SQLite/NDJSON/HTTP connectors, and CLI/reporting suite.

## Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                     Python Analytics & CLI                         │
│  (CLI, Data Profiler, Anomaly Detection, K-Means++, DAG Planner)   │
└───────────────┬──────────────────────────────────┬─────────────────┘
                │ HTTP / NDJSON / Subprocess       │ HTTP / JSON
                ▼                                  ▼
┌───────────────────────────────┐  ┌─────────────────────────────────┐
│       Java Worker & API       │  │        Rust Core Engine         │
│  (REST Gateway, WorkerPool,   ├─▶│  (Query Engine, WAL Storage,    │
│   CircuitBreaker, RateLimiter)│  │   JSON/CSV Codecs, DAG Runner)  │
└───────────────────────────────┘  └─────────────────────────────────┘
```

## Quick Start

### 1. Rust Core Engine
```bash
cd rust-engine
cargo test
cargo run -- --help
```

### 2. Java Worker & API Gateway
```bash
cd java-worker
./scripts/build.ps1   # or javac into build/
java -cp build dev.nexusflow.TestRunner
java -cp build dev.nexusflow.Main --port 8081
```

### 3. Python Analytics & CLI
```bash
cd python-analytics
python -m unittest discover -s tests -v
python -m nexusflow --help
```
