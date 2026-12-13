"""Data connectors for CSV, NDJSON, SQLite, and bridges to rust-engine & java-worker."""

from __future__ import annotations

import csv
import json
import sqlite3
import subprocess
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Iterator

from nexusflow.analytics.profiler import infer_schema
from nexusflow.models import Dataset, PipelineRunResult


class ConnectorError(Exception):
    """Raised when reading, writing, or communicating with an external store fails."""


def _coerce_scalar(raw: str) -> Any:
    """Best-effort scalar coercion for CSV string cells."""
    stripped = raw.strip()
    if stripped == "":
        return None
    lower = stripped.lower()
    if lower == "true":
        return True
    if lower == "false":
        return False
    try:
        return int(stripped)
    except ValueError:
        pass
    try:
        return float(stripped)
    except ValueError:
        pass
    return raw


class CSVConnector:
    """Read and write Datasets using Python's csv module."""

    @staticmethod
    def read(
        path: str | Path,
        name: str | None = None,
        delimiter: str = ",",
        infer_types: bool = True,
        encoding: str = "utf-8",
    ) -> Dataset:
        """Load a CSV file into a Dataset."""
        file_path = Path(path)
        if not file_path.exists():
            raise ConnectorError(f"CSV file not found: {file_path}")

        with file_path.open("r", encoding=encoding, newline="") as fh:
            reader = csv.DictReader(fh, delimiter=delimiter)
            columns = list(reader.fieldnames or [])
            rows: list[dict[str, Any]] = []
            for raw_row in reader:
                if infer_types:
                    row = {k: _coerce_scalar(v) if v is not None else None for k, v in raw_row.items()}
                else:
                    row = {k: (v if v != "" else None) for k, v in raw_row.items()}
                rows.append(row)

        ds = Dataset(
            name=name or file_path.stem,
            columns=columns,
            rows=rows,
            metadata={"source": str(file_path), "format": "csv"},
        )
        ds.schema = infer_schema(ds)
        return ds

    @staticmethod
    def iter_chunks(
        path: str | Path,
        chunk_size: int = 1000,
        delimiter: str = ",",
        infer_types: bool = True,
        encoding: str = "utf-8",
    ) -> Iterator[Dataset]:
        """Yield Dataset chunks from a large CSV file."""
        file_path = Path(path)
        if not file_path.exists():
            raise ConnectorError(f"CSV file not found: {file_path}")
        if chunk_size < 1:
            raise ValueError("chunk_size must be >= 1")

        with file_path.open("r", encoding=encoding, newline="") as fh:
            reader = csv.DictReader(fh, delimiter=delimiter)
            columns = list(reader.fieldnames or [])
            buffer: list[dict[str, Any]] = []
            chunk_idx = 0
            for raw_row in reader:
                row = (
                    {k: _coerce_scalar(v) if v is not None else None for k, v in raw_row.items()}
                    if infer_types
                    else dict(raw_row)
                )
                buffer.append(row)
                if len(buffer) >= chunk_size:
                    yield Dataset(
                        name=f"{file_path.stem}_chunk_{chunk_idx}",
                        columns=columns,
                        rows=buffer,
                    )
                    buffer = []
                    chunk_idx += 1
            if buffer:
                yield Dataset(
                    name=f"{file_path.stem}_chunk_{chunk_idx}",
                    columns=columns,
                    rows=buffer,
                )

    @staticmethod
    def write(
        dataset: Dataset,
        path: str | Path,
        delimiter: str = ",",
        encoding: str = "utf-8",
    ) -> Path:
        """Write a Dataset to a CSV file."""
        out_path = Path(path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("w", encoding=encoding, newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=dataset.columns, delimiter=delimiter)
            writer.writeheader()
            for row in dataset.rows:
                writer.writerow({col: ("" if row.get(col) is None else row.get(col)) for col in dataset.columns})
        return out_path


class NDJSONConnector:
    """Read and write Datasets in Newline-Delimited JSON (NDJSON / JSONL) format."""

    @staticmethod
    def read(
        path: str | Path,
        name: str | None = None,
        strict: bool = True,
        encoding: str = "utf-8",
    ) -> Dataset:
        """Load an NDJSON file into a Dataset."""
        file_path = Path(path)
        if not file_path.exists():
            raise ConnectorError(f"NDJSON file not found: {file_path}")

        records: list[dict[str, Any]] = []
        with file_path.open("r", encoding=encoding) as fh:
            for line_no, raw_line in enumerate(fh, start=1):
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError as exc:
                    if strict:
                        raise ConnectorError(f"Invalid JSON at line {line_no} in {file_path}: {exc}") from exc
                    continue
                if not isinstance(obj, dict):
                    if strict:
                        raise ConnectorError(f"Expected JSON object at line {line_no}, got {type(obj).__name__}")
                    continue
                records.append(obj)

        ds = Dataset.from_records(
            records,
            name=name or file_path.stem,
            metadata={"source": str(file_path), "format": "ndjson"},
        )
        ds.schema = infer_schema(ds)
        return ds

    @staticmethod
    def write(
        dataset: Dataset,
        path: str | Path,
        encoding: str = "utf-8",
    ) -> Path:
        """Write a Dataset to an NDJSON file."""
        out_path = Path(path)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        with out_path.open("w", encoding=encoding) as fh:
            for row in dataset.rows:
                ordered = {col: row.get(col) for col in dataset.columns}
                fh.write(json.dumps(ordered, default=str) + "\n")
        return out_path


def _sqlite_type(dtype: str) -> str:
    """Map NexusFlow semantic type to SQLite column affinity."""
    if dtype in {"int", "bool"}:
        return "INTEGER"
    if dtype == "float":
        return "REAL"
    return "TEXT"


def _safe_ident(name: str) -> str:
    """Quote a SQLite identifier safely."""
    escaped = name.replace('"', '""')
    return f'"{escaped}"'


class SQLiteStore:
    """SQLite persistence store for Datasets and DAG run history."""

    def __init__(self, db_path: str | Path = ":memory:") -> None:
        self.db_path = str(db_path)
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row

    def __enter__(self) -> SQLiteStore:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    def list_tables(self) -> list[str]:
        """Return user table names in the database."""
        cur = self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
        )
        return [row[0] for row in cur.fetchall()]

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        """Execute a parameterized SQL statement and commit."""
        cur = self._conn.execute(sql, params)
        self._conn.commit()
        return cur

    def create_table_from_dataset(
        self,
        dataset: Dataset,
        table_name: str,
        if_exists: str = "replace",
    ) -> None:
        """Create a SQLite table matching the Dataset schema."""
        if if_exists not in {"replace", "append", "fail"}:
            raise ValueError(f"Unsupported if_exists mode: {if_exists!r}")
        schema = dataset.schema or infer_schema(dataset)
        if if_exists == "replace":
            self._conn.execute(f"DROP TABLE IF EXISTS {_safe_ident(table_name)}")
        elif if_exists == "fail" and table_name in self.list_tables():
            raise ConnectorError(f"Table {table_name!r} already exists")

        col_defs = [
            f"{_safe_ident(col)} {_sqlite_type(schema.get(col, 'string'))}"
            for col in dataset.columns
        ]
        if not col_defs:
            raise ConnectorError("Cannot create SQLite table for dataset with no columns")
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS {_safe_ident(table_name)} ({', '.join(col_defs)})"
        )
        self._conn.commit()

    def insert_dataset(
        self,
        dataset: Dataset,
        table_name: str,
        if_exists: str = "replace",
    ) -> int:
        """Create table if needed and insert all rows from dataset."""
        self.create_table_from_dataset(dataset, table_name, if_exists=if_exists)
        if not dataset.rows:
            return 0
        cols_sql = ", ".join(_safe_ident(c) for c in dataset.columns)
        placeholders = ", ".join("?" for _ in dataset.columns)
        sql = f"INSERT INTO {_safe_ident(table_name)} ({cols_sql}) VALUES ({placeholders})"
        values = [
            tuple(row.get(c) for c in dataset.columns)
            for row in dataset.rows
        ]
        self._conn.executemany(sql, values)
        self._conn.commit()
        return len(values)

    def query_dataset(
        self,
        sql: str,
        params: tuple[Any, ...] = (),
        name: str = "sqlite_query",
    ) -> Dataset:
        """Execute a SELECT query and return the results as a Dataset."""
        cur = self._conn.execute(sql, params)
        columns = [desc[0] for desc in (cur.description or [])]
        rows = [dict(row) for row in cur.fetchall()]
        ds = Dataset(name=name, columns=columns, rows=rows, metadata={"source": self.db_path, "format": "sqlite"})
        ds.schema = infer_schema(ds)
        return ds

    def load_table(self, table_name: str) -> Dataset:
        """Load an entire SQLite table into a Dataset."""
        return self.query_dataset(f"SELECT * FROM {_safe_ident(table_name)}", name=table_name)

    def save_run_result(self, run_result: PipelineRunResult) -> None:
        """Persist a PipelineRunResult into the `_nexusflow_runs` table."""
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS "_nexusflow_runs" (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pipeline_name TEXT NOT NULL,
                status TEXT NOT NULL,
                started_at TEXT NOT NULL,
                finished_at TEXT NOT NULL,
                total_duration_ms REAL NOT NULL,
                payload_json TEXT NOT NULL
            )
            """
        )
        self._conn.execute(
            """
            INSERT INTO "_nexusflow_runs"
                (pipeline_name, status, started_at, finished_at, total_duration_ms, payload_json)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                run_result.pipeline_name,
                run_result.status,
                run_result.started_at,
                run_result.finished_at,
                run_result.total_duration_ms,
                json.dumps(run_result.to_dict(), default=str),
            ),
        )
        self._conn.commit()

    def get_run_history(self, limit: int = 20) -> list[dict[str, Any]]:
        """Retrieve recent pipeline run summaries."""
        if "_nexusflow_runs" not in self.list_tables():
            return []
        cur = self._conn.execute(
            """
            SELECT id, pipeline_name, status, started_at, finished_at, total_duration_ms, payload_json
            FROM "_nexusflow_runs"
            ORDER BY id DESC
            LIMIT ?
            """,
            (limit,),
        )
        return [
            {
                "id": row["id"],
                "pipeline_name": row["pipeline_name"],
                "status": row["status"],
                "started_at": row["started_at"],
                "finished_at": row["finished_at"],
                "total_duration_ms": row["total_duration_ms"],
                "payload": json.loads(row["payload_json"]),
            }
            for row in cur.fetchall()
        ]


def _http_json_request(
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    timeout_sec: float = 10.0,
) -> dict[str, Any]:
    """Perform an HTTP JSON request using urllib.request."""
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url=url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            raw = resp.read().decode("utf-8")
            return json.loads(raw) if raw.strip() else {"status": resp.status}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise ConnectorError(f"HTTP {exc.code} from {url}: {body}") from exc
    except urllib.error.URLError as exc:
        raise ConnectorError(f"Connection failed for {url}: {exc.reason}") from exc
    except json.JSONDecodeError as exc:
        raise ConnectorError(f"Invalid JSON response from {url}: {exc}") from exc


class RustEngineBridge:
    """Bridge to the NexusFlow `rust-engine` service over HTTP or subprocess CLI."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8080",
        binary_path: str | Path | None = None,
        timeout_sec: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.binary_path = str(binary_path) if binary_path else None
        self.timeout_sec = timeout_sec

    def health(self) -> dict[str, Any]:
        """Check rust-engine HTTP health endpoint."""
        return _http_json_request(f"{self.base_url}/health", method="GET", timeout_sec=self.timeout_sec)

    def ingest(self, source_path: str | Path, table_name: str = "events") -> dict[str, Any]:
        """Request rust-engine to ingest a data file."""
        return _http_json_request(
            f"{self.base_url}/ingest",
            method="POST",
            payload={"source": str(source_path), "table": table_name},
            timeout_sec=self.timeout_sec,
        )

    def query(self, expr: str, limit: int = 1000) -> Dataset:
        """Execute a query on rust-engine and return a Dataset."""
        resp = _http_json_request(
            f"{self.base_url}/query",
            method="POST",
            payload={"query": expr, "limit": limit},
            timeout_sec=self.timeout_sec,
        )
        rows = resp.get("rows", [])
        return Dataset.from_records(rows, name="rust_query", metadata={"engine": "rust-engine"})

    def run_cli(self, args: list[str]) -> dict[str, Any]:
        """Invoke the rust-engine CLI binary directly as a subprocess."""
        if not self.binary_path:
            raise ConnectorError("binary_path is not configured for RustEngineBridge")
        proc = subprocess.run(
            [self.binary_path, *args],
            capture_output=True,
            text=True,
            timeout=self.timeout_sec,
            check=False,
        )
        if proc.returncode != 0:
            raise ConnectorError(
                f"rust-engine CLI failed (exit {proc.returncode}): {proc.stderr.strip()}"
            )
        stdout = proc.stdout.strip()
        try:
            return json.loads(stdout) if stdout else {"returncode": 0}
        except json.JSONDecodeError:
            return {"returncode": 0, "stdout": stdout}


class JavaWorkerBridge:
    """Bridge to the NexusFlow `java-worker` service over HTTP or `java -jar` subprocess."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8081",
        jar_path: str | Path | None = None,
        java_bin: str = "java",
        timeout_sec: float = 10.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.jar_path = str(jar_path) if jar_path else None
        self.java_bin = java_bin
        self.timeout_sec = timeout_sec

    def health(self) -> dict[str, Any]:
        """Check java-worker HTTP health endpoint."""
        return _http_json_request(f"{self.base_url}/health", method="GET", timeout_sec=self.timeout_sec)

    def submit_job(self, job_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        """Submit a batch/ETL job to java-worker over HTTP."""
        return _http_json_request(
            f"{self.base_url}/jobs",
            method="POST",
            payload={"jobType": job_type, "payload": payload},
            timeout_sec=self.timeout_sec,
        )

    def job_status(self, job_id: str) -> dict[str, Any]:
        """Poll java-worker for job status."""
        return _http_json_request(
            f"{self.base_url}/jobs/{job_id}",
            method="GET",
            timeout_sec=self.timeout_sec,
        )

    def run_jar(self, args: list[str]) -> dict[str, Any]:
        """Execute java-worker JAR via subprocess."""
        if not self.jar_path:
            raise ConnectorError("jar_path is not configured for JavaWorkerBridge")
        proc = subprocess.run(
            [self.java_bin, "-jar", self.jar_path, *args],
            capture_output=True,
            text=True,
            timeout=self.timeout_sec,
            check=False,
        )
        if proc.returncode != 0:
            raise ConnectorError(
                f"java-worker failed (exit {proc.returncode}): {proc.stderr.strip()}"
            )
        stdout = proc.stdout.strip()
        try:
            return json.loads(stdout) if stdout else {"returncode": 0}
        except json.JSONDecodeError:
            return {"returncode": 0, "stdout": stdout}


def _parse_sqlite_uri(uri: str) -> tuple[str, str]:
    """Parse 'sqlite:///path/to/db.sqlite#table' or 'sqlite://path::table'."""
    body = uri[len("sqlite://"):]
    if "#" in body:
        db_part, table = body.split("#", 1)
    elif "::" in body:
        db_part, table = body.split("::", 1)
    else:
        raise ConnectorError(
            f"SQLite URI must specify table via '#table' or '::table': {uri!r}"
        )
    if db_part.startswith("/") and len(db_part) > 2 and db_part[2] == ":":
        # Windows drive path like /C:/...
        db_part = db_part[1:]
    return db_part, table


def load_dataset(source: str | Path, name: str | None = None) -> Dataset:
    """Load a Dataset from CSV, NDJSON, or SQLite URI."""
    src_str = str(source)
    if src_str.startswith("sqlite://"):
        db_path, table = _parse_sqlite_uri(src_str)
        with SQLiteStore(db_path) as store:
            return store.load_table(table)

    path = Path(src_str)
    suffix = path.suffix.lower()
    if suffix == ".csv":
        return CSVConnector.read(path, name=name)
    if suffix in {".ndjson", ".jsonl"}:
        return NDJSONConnector.read(path, name=name)
    raise ConnectorError(f"Unsupported dataset format for {src_str!r}")


def save_dataset(dataset: Dataset, destination: str | Path) -> str:
    """Save a Dataset to CSV, NDJSON, or SQLite URI."""
    dst_str = str(destination)
    if dst_str.startswith("sqlite://"):
        db_path, table = _parse_sqlite_uri(dst_str)
        with SQLiteStore(db_path) as store:
            store.insert_dataset(dataset, table_name=table, if_exists="replace")
        return dst_str

    path = Path(dst_str)
    suffix = path.suffix.lower()
    if suffix == ".csv":
        CSVConnector.write(dataset, path)
        return str(path)
    if suffix in {".ndjson", ".jsonl"}:
        NDJSONConnector.write(dataset, path)
        return str(path)
    raise ConnectorError(f"Unsupported destination format for {dst_str!r}")
