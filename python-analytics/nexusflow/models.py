"""Core data models for NexusFlow Python Analytics."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from typing import Any, Callable, Iterable


@dataclass
class Dataset:
    """In-memory tabular dataset with column-oriented metadata and row records."""

    name: str
    columns: list[str]
    rows: list[dict[str, Any]] = field(default_factory=list)
    schema: dict[str, str] = field(default_factory=dict)
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def row_count(self) -> int:
        """Return total number of rows in the dataset."""
        return len(self.rows)

    @property
    def col_count(self) -> int:
        """Return total number of columns in the dataset."""
        return len(self.columns)

    def column_values(self, column: str, drop_nulls: bool = False) -> list[Any]:
        """Extract values for a single column, optionally excluding None/empty values."""
        if column not in self.columns:
            raise KeyError(f"Column {column!r} not found in dataset {self.name!r}")
        values = [row.get(column) for row in self.rows]
        if drop_nulls:
            return [v for v in values if v is not None and v != ""]
        return values

    def numeric_values(self, column: str) -> list[float]:
        """Extract finite float values for a column, skipping nulls and non-numeric values."""
        result: list[float] = []
        for val in self.column_values(column, drop_nulls=True):
            if isinstance(val, bool):
                continue
            try:
                num = float(val)
            except (TypeError, ValueError):
                continue
            if num == num and abs(num) != float("inf"):
                result.append(num)
        return result

    def numeric_columns(self) -> list[str]:
        """Return columns inferred as numeric or containing numeric values."""
        if self.schema:
            inferred = [
                col for col in self.columns
                if self.schema.get(col) in {"int", "float", "numeric"}
            ]
            if inferred:
                return inferred
        numeric_cols: list[str] = []
        for col in self.columns:
            vals = self.column_values(col, drop_nulls=True)
            if vals and len(self.numeric_values(col)) == len(vals):
                numeric_cols.append(col)
        return numeric_cols

    def select(self, columns: Iterable[str]) -> Dataset:
        """Return a new Dataset containing only the specified columns."""
        selected = list(columns)
        missing = [c for c in selected if c not in self.columns]
        if missing:
            raise KeyError(f"Columns not found: {missing}")
        new_rows = [{c: row.get(c) for c in selected} for row in self.rows]
        new_schema = {c: self.schema[c] for c in selected if c in self.schema}
        return Dataset(
            name=self.name,
            columns=selected,
            rows=new_rows,
            schema=new_schema,
            metadata=dict(self.metadata),
        )

    def filter_rows(self, predicate: Callable[[dict[str, Any]], bool]) -> Dataset:
        """Return a new Dataset containing rows that satisfy predicate."""
        return Dataset(
            name=self.name,
            columns=list(self.columns),
            rows=[dict(r) for r in self.rows if predicate(r)],
            schema=dict(self.schema),
            metadata=dict(self.metadata),
        )

    def to_matrix(self, columns: list[str] | None = None) -> tuple[list[str], list[list[float]]]:
        """Convert selected numeric columns into a dense row-major float matrix.

        Rows with missing or non-numeric values in any selected column are skipped.
        """
        target_cols = columns if columns is not None else self.numeric_columns()
        if not target_cols:
            raise ValueError("No numeric columns available to build matrix")
        for col in target_cols:
            if col not in self.columns:
                raise KeyError(f"Column {col!r} not found in dataset")

        matrix: list[list[float]] = []
        for row in self.rows:
            vec: list[float] = []
            valid = True
            for col in target_cols:
                raw = row.get(col)
                if raw is None or raw == "" or isinstance(raw, bool):
                    valid = False
                    break
                try:
                    num = float(raw)
                except (TypeError, ValueError):
                    valid = False
                    break
                if num != num or abs(num) == float("inf"):
                    valid = False
                    break
                vec.append(num)
            if valid:
                matrix.append(vec)
        return target_cols, matrix

    def to_dict(self) -> dict[str, Any]:
        """Serialize dataset to a JSON-compatible dictionary."""
        return {
            "name": self.name,
            "columns": list(self.columns),
            "rows": [dict(r) for r in self.rows],
            "schema": dict(self.schema),
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_records(
        cls,
        records: list[dict[str, Any]],
        name: str = "dataset",
        schema: dict[str, str] | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> Dataset:
        """Construct a Dataset from a list of row dictionaries."""
        seen: list[str] = []
        seen_set: set[str] = set()
        for rec in records:
            for key in rec.keys():
                if key not in seen_set:
                    seen_set.add(key)
                    seen.append(key)
        return cls(
            name=name,
            columns=seen,
            rows=[dict(r) for r in records],
            schema=dict(schema) if schema else {},
            metadata=dict(metadata) if metadata else {},
        )

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Dataset:
        """Deserialize a Dataset from a dictionary."""
        return cls(
            name=str(data.get("name", "dataset")),
            columns=list(data.get("columns", [])),
            rows=[dict(r) for r in data.get("rows", [])],
            schema=dict(data.get("schema", {})),
            metadata=dict(data.get("metadata", {})),
        )


@dataclass
class ColumnStats:
    """Comprehensive statistical and profiling summary for a single column."""

    name: str
    dtype: str
    count: int
    null_count: int
    distinct_count: int
    cardinality: str = "unknown"
    min_val: float | str | None = None
    max_val: float | str | None = None
    mean: float | None = None
    median: float | None = None
    std_dev: float | None = None
    variance: float | None = None
    q25: float | None = None
    q75: float | None = None
    iqr: float | None = None
    skewness: float | None = None
    kurtosis: float | None = None
    sum_val: float | None = None
    mode: Any = None
    top_values: list[tuple[Any, int]] = field(default_factory=list)
    histogram: dict[str, Any] | None = None
    percentiles: dict[str, float] = field(default_factory=dict)

    @property
    def null_ratio(self) -> float:
        """Return fraction of null values in the column."""
        total = self.count + self.null_count
        return (self.null_count / total) if total > 0 else 0.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize ColumnStats to a dictionary."""
        data = asdict(self)
        data["null_ratio"] = round(self.null_ratio, 6)
        data["top_values"] = [[k, v] for k, v in self.top_values]
        return data


@dataclass
class AnomalyPoint:
    """Represents a single detected anomaly in a series or column."""

    index: int
    value: float
    score: float
    method: str
    threshold: float
    label: str = "anomaly"
    context: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize AnomalyPoint to a dictionary."""
        return asdict(self)


@dataclass
class ForecastResult:
    """Output of a time-series smoothing or forecasting model."""

    method: str
    horizon: int
    fitted: list[float]
    forecast: list[float]
    residuals: list[float]
    mae: float
    rmse: float
    mape: float | None = None
    params: dict[str, Any] = field(default_factory=dict)
    lower_bound: list[float] = field(default_factory=list)
    upper_bound: list[float] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize ForecastResult to a dictionary."""
        return asdict(self)


@dataclass
class ClusterResult:
    """Output of a K-Means++ clustering run."""

    k: int
    metric: str
    assignments: list[int]
    centroids: list[list[float]]
    inertia: float
    silhouette_score: float
    iterations: int
    converged: bool
    cluster_sizes: dict[int, int] = field(default_factory=dict)
    feature_names: list[str] = field(default_factory=list)
    elbow_scores: list[dict[str, float]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize ClusterResult to a dictionary."""
        return {
            "k": self.k,
            "metric": self.metric,
            "assignments": list(self.assignments),
            "centroids": [list(c) for c in self.centroids],
            "inertia": self.inertia,
            "silhouette_score": self.silhouette_score,
            "iterations": self.iterations,
            "converged": self.converged,
            "cluster_sizes": {str(k): v for k, v in self.cluster_sizes.items()},
            "feature_names": list(self.feature_names),
            "elbow_scores": list(self.elbow_scores),
        }


@dataclass
class TaskSpec:
    """Specification for a single node in a NexusFlow DAG pipeline."""

    task_id: str
    name: str
    op: str
    params: dict[str, Any] = field(default_factory=dict)
    deps: list[str] = field(default_factory=list)
    retries: int = 0
    retry_delay_sec: float = 0.05
    timeout_sec: float | None = None
    enabled: bool = True
    tags: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize TaskSpec to a dictionary."""
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TaskSpec:
        """Create TaskSpec from a dictionary."""
        return cls(
            task_id=str(data["task_id"]),
            name=str(data.get("name", data["task_id"])),
            op=str(data["op"]),
            params=dict(data.get("params", {})),
            deps=list(data.get("deps", [])),
            retries=int(data.get("retries", 0)),
            retry_delay_sec=float(data.get("retry_delay_sec", 0.05)),
            timeout_sec=(
                float(data["timeout_sec"])
                if data.get("timeout_sec") is not None
                else None
            ),
            enabled=bool(data.get("enabled", True)),
            tags=list(data.get("tags", [])),
        )


@dataclass
class TaskResult:
    """Execution outcome of a single DAG task."""

    task_id: str
    status: str  # "SUCCESS", "FAILED", "SKIPPED"
    started_at: str
    finished_at: str
    duration_ms: float
    attempts: int
    output: Any = None
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        """Serialize TaskResult to a JSON-safe dictionary."""
        safe_output = self.output
        if hasattr(safe_output, "to_dict"):
            safe_output = safe_output.to_dict()
        return {
            "task_id": self.task_id,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "duration_ms": round(self.duration_ms, 3),
            "attempts": self.attempts,
            "output": safe_output,
            "error": self.error,
        }


@dataclass
class PipelineConfig:
    """Configuration for a NexusFlow DAG pipeline."""

    name: str
    tasks: list[TaskSpec] = field(default_factory=list)
    description: str = ""
    max_workers: int = 4
    fail_fast: bool = True
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize PipelineConfig to a dictionary."""
        return {
            "name": self.name,
            "description": self.description,
            "max_workers": self.max_workers,
            "fail_fast": self.fail_fast,
            "metadata": dict(self.metadata),
            "tasks": [t.to_dict() for t in self.tasks],
        }

    def to_json(self, indent: int = 2) -> str:
        """Serialize PipelineConfig to a JSON string."""
        return json.dumps(self.to_dict(), indent=indent)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PipelineConfig:
        """Deserialize PipelineConfig from a dictionary."""
        tasks = [TaskSpec.from_dict(t) for t in data.get("tasks", [])]
        return cls(
            name=str(data.get("name", "pipeline")),
            description=str(data.get("description", "")),
            max_workers=max(1, int(data.get("max_workers", 4))),
            fail_fast=bool(data.get("fail_fast", True)),
            metadata=dict(data.get("metadata", {})),
            tasks=tasks,
        )

    @classmethod
    def from_json(cls, raw: str) -> PipelineConfig:
        """Deserialize PipelineConfig from a JSON string."""
        return cls.from_dict(json.loads(raw))


@dataclass
class PipelineRunResult:
    """Summary of a complete DAG execution."""

    pipeline_name: str
    status: str  # "SUCCESS", "PARTIAL_FAILURE", "FAILED"
    started_at: str
    finished_at: str
    total_duration_ms: float
    task_results: dict[str, TaskResult] = field(default_factory=dict)
    execution_order: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize PipelineRunResult to a dictionary."""
        return {
            "pipeline_name": self.pipeline_name,
            "status": self.status,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "total_duration_ms": round(self.total_duration_ms, 3),
            "execution_order": list(self.execution_order),
            "task_results": {k: v.to_dict() for k, v in self.task_results.items()},
        }


@dataclass
class DriftReport:
    """Distribution drift comparison for a single column."""

    column: str
    psi: float
    chi_square: float
    p_value_approx: float
    degrees_of_freedom: int
    is_drifted: bool
    severity: str  # "none", "moderate", "significant"
    bin_details: list[dict[str, Any]] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize DriftReport to a dictionary."""
        return asdict(self)


@dataclass
class BenchmarkMetric:
    """Timing and throughput result for a single benchmarked workload."""

    name: str
    iterations: int
    total_ms: float
    min_ms: float
    max_ms: float
    mean_ms: float
    p95_ms: float
    throughput_ops_sec: float
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize BenchmarkMetric to a dictionary."""
        return asdict(self)


@dataclass
class BenchmarkReport:
    """Aggregated report across multiple benchmark workloads."""

    suite_name: str
    python_version: str
    timestamp: str
    metrics: list[BenchmarkMetric] = field(default_factory=list)
    total_duration_ms: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        """Serialize BenchmarkReport to a dictionary."""
        return {
            "suite_name": self.suite_name,
            "python_version": self.python_version,
            "timestamp": self.timestamp,
            "total_duration_ms": round(self.total_duration_ms, 3),
            "metrics": [m.to_dict() for m in self.metrics],
        }
