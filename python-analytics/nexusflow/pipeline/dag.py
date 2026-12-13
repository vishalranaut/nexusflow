"""DAG builder, JSON config loader, topological sort, cycle detection, and parallel runner."""

from __future__ import annotations

import concurrent.futures
import threading
import time
from collections import deque
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from nexusflow.analytics.clustering import kmeans_fit
from nexusflow.analytics.profiler import profile_dataset
from nexusflow.analytics.stats import (
    compute_descriptive_stats,
    detect_anomalies_iqr,
    detect_anomalies_mad,
    detect_anomalies_zscore,
    holt_winters_double,
)
from nexusflow.models import (
    Dataset,
    PipelineConfig,
    PipelineRunResult,
    TaskResult,
    TaskSpec,
)
from nexusflow.pipeline.connectors import load_dataset, save_dataset


class DAGError(Exception):
    """Base exception for DAG validation and execution errors."""


class CycleError(DAGError):
    """Raised when a cycle is detected in the task dependency graph."""


class TaskNotFoundError(DAGError):
    """Raised when a task references an unknown dependency."""


class UnknownOperationError(DAGError):
    """Raised when a task specifies an unregistered operation."""


def _utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).isoformat()


class ExecutionContext:
    """Thread-safe shared state passed to DAG task operations."""

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._lock = threading.RLock()
        self._data: dict[str, Any] = dict(initial) if initial else {}

    def set(self, key: str, value: Any) -> None:
        """Store a value under key."""
        with self._lock:
            self._data[key] = value

    def get(self, key: str, default: Any = None) -> Any:
        """Retrieve a value by key or return default."""
        with self._lock:
            return self._data.get(key, default)

    def has(self, key: str) -> bool:
        """Return True if key exists in context."""
        with self._lock:
            return key in self._data

    def snapshot(self) -> dict[str, Any]:
        """Return a shallow copy of the context dictionary."""
        with self._lock:
            return dict(self._data)


OperationFn = Callable[[TaskSpec, ExecutionContext], Any]


class OperationRegistry:
    """Registry mapping task operation names to Python callables."""

    def __init__(self, include_defaults: bool = True) -> None:
        self._ops: dict[str, OperationFn] = {}
        if include_defaults:
            self._register_defaults()

    def register(self, name: str, fn: OperationFn) -> None:
        """Register a named operation handler."""
        self._ops[name] = fn

    def get(self, name: str) -> OperationFn:
        """Retrieve an operation handler or raise UnknownOperationError."""
        if name not in self._ops:
            raise UnknownOperationError(f"Unknown DAG operation: {name!r}")
        return self._ops[name]

    def list_ops(self) -> list[str]:
        """Return sorted list of registered operation names."""
        return sorted(self._ops.keys())

    def _register_defaults(self) -> None:
        self.register("noop", _op_noop)
        self.register("ingest", _op_ingest)
        self.register("profile", _op_profile)
        self.register("analyze", _op_analyze)
        self.register("cluster", _op_cluster)
        self.register("forecast", _op_forecast)
        self.register("filter", _op_filter)
        self.register("export", _op_export)


def _resolve_input_dataset(task: TaskSpec, ctx: ExecutionContext) -> Dataset:
    """Resolve input Dataset from params['input_key'], params['source'], or latest."""
    input_key = task.params.get("input_key")
    if input_key and ctx.has(input_key):
        ds = ctx.get(input_key)
        if isinstance(ds, Dataset):
            return ds
    source = task.params.get("source")
    if source:
        return load_dataset(str(source), name=str(task.params.get("name", "dataset")))
    for dep in reversed(task.deps):
        candidate = ctx.get(dep)
        if isinstance(candidate, Dataset):
            return candidate
    raise DAGError(f"Task {task.task_id!r} could not resolve an input Dataset")


def _op_noop(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    return {"message": task.params.get("message", "ok"), "params": dict(task.params)}


def _op_ingest(task: TaskSpec, ctx: ExecutionContext) -> Dataset:
    source = task.params["source"]
    name = str(task.params.get("name", Path(str(source)).stem))
    ds = load_dataset(str(source), name=name)
    output_key = str(task.params.get("output_key", task.task_id))
    ctx.set(output_key, ds)
    return ds


def _op_profile(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    ds = _resolve_input_dataset(task, ctx)
    bins = task.params.get("bins", "auto")
    prof = profile_dataset(ds, bins=bins)
    output_key = str(task.params.get("output_key", task.task_id))
    ctx.set(output_key, prof)
    return {
        "dataset_name": prof["dataset_name"],
        "row_count": prof["row_count"],
        "column_count": prof["column_count"],
        "completeness": prof["completeness"],
        "schema": prof["schema"],
    }


def _op_analyze(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    ds = _resolve_input_dataset(task, ctx)
    col = str(task.params.get("column") or ds.numeric_columns()[0])
    vals = ds.numeric_values(col)
    stats = compute_descriptive_stats(vals)
    method = str(task.params.get("anomaly_method", "zscore"))
    threshold = float(task.params.get("threshold", 3.0 if method == "zscore" else 1.5))
    if method == "iqr":
        anomalies = detect_anomalies_iqr(vals, factor=threshold)
    elif method == "mad":
        anomalies = detect_anomalies_mad(vals, threshold=threshold)
    else:
        anomalies = detect_anomalies_zscore(vals, threshold=threshold)
    result = {
        "column": col,
        "stats": stats,
        "anomaly_count": len(anomalies),
        "anomalies": [a.to_dict() for a in anomalies],
    }
    ctx.set(str(task.params.get("output_key", task.task_id)), result)
    return result


def _op_cluster(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    ds = _resolve_input_dataset(task, ctx)
    cols = task.params.get("columns")
    feature_names, matrix = ds.to_matrix(columns=cols)
    k = int(task.params.get("k", 3))
    metric = str(task.params.get("metric", "euclidean"))
    scale = bool(task.params.get("scale", True))
    seed = int(task.params.get("seed", 42))
    res = kmeans_fit(matrix, k=k, metric=metric, scale=scale, seed=seed, feature_names=feature_names)
    ctx.set(str(task.params.get("output_key", task.task_id)), res)
    return res.to_dict()


def _op_forecast(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    ds = _resolve_input_dataset(task, ctx)
    col = str(task.params.get("column") or ds.numeric_columns()[0])
    vals = ds.numeric_values(col)
    horizon = int(task.params.get("horizon", 5))
    alpha = float(task.params.get("alpha", 0.4))
    beta = float(task.params.get("beta", 0.2))
    res = holt_winters_double(vals, horizon=horizon, alpha=alpha, beta=beta)
    ctx.set(str(task.params.get("output_key", task.task_id)), res)
    return res.to_dict()


def _op_filter(task: TaskSpec, ctx: ExecutionContext) -> Dataset:
    ds = _resolve_input_dataset(task, ctx)
    col = str(task.params["column"])
    op = str(task.params.get("operator", "eq"))
    target = task.params["value"]

    def _pred(row: dict[str, Any]) -> bool:
        val = row.get(col)
        if val is None:
            return False
        if op == "eq":
            return val == target
        if op == "neq":
            return val != target
        if op == "gt":
            return float(val) > float(target)
        if op == "gte":
            return float(val) >= float(target)
        if op == "lt":
            return float(val) < float(target)
        if op == "lte":
            return float(val) <= float(target)
        raise ValueError(f"Unsupported filter operator: {op!r}")

    filtered = ds.filter_rows(_pred)
    ctx.set(str(task.params.get("output_key", task.task_id)), filtered)
    return filtered


def _op_export(task: TaskSpec, ctx: ExecutionContext) -> dict[str, Any]:
    ds = _resolve_input_dataset(task, ctx)
    destination = str(task.params["destination"])
    save_dataset(ds, destination)
    return {"destination": destination, "rows_exported": ds.row_count}


class DAGBuilder:
    """Fluent builder for constructing a validated PipelineConfig."""

    def __init__(self, name: str, description: str = "", max_workers: int = 4, fail_fast: bool = True) -> None:
        self.name = name
        self.description = description
        self.max_workers = max(1, max_workers)
        self.fail_fast = fail_fast
        self._tasks: dict[str, TaskSpec] = {}

    def add_task(
        self,
        task_id: str,
        op: str,
        name: str | None = None,
        params: dict[str, Any] | None = None,
        deps: Sequence[str] | None = None,
        retries: int = 0,
        retry_delay_sec: float = 0.05,
        timeout_sec: float | None = None,
        enabled: bool = True,
        tags: Sequence[str] | None = None,
    ) -> DAGBuilder:
        """Add a task node to the DAG."""
        if task_id in self._tasks:
            raise DAGError(f"Duplicate task_id: {task_id!r}")
        self._tasks[task_id] = TaskSpec(
            task_id=task_id,
            name=name or task_id,
            op=op,
            params=dict(params) if params else {},
            deps=list(deps) if deps else [],
            retries=retries,
            retry_delay_sec=retry_delay_sec,
            timeout_sec=timeout_sec,
            enabled=enabled,
            tags=list(tags) if tags else [],
        )
        return self

    def add_edge(self, upstream_id: str, downstream_id: str) -> DAGBuilder:
        """Declare that downstream_id depends on upstream_id."""
        if upstream_id not in self._tasks:
            raise TaskNotFoundError(f"Upstream task {upstream_id!r} not found")
        if downstream_id not in self._tasks:
            raise TaskNotFoundError(f"Downstream task {downstream_id!r} not found")
        if upstream_id not in self._tasks[downstream_id].deps:
            self._tasks[downstream_id].deps.append(upstream_id)
        return self

    def build(self, validate: bool = True) -> PipelineConfig:
        """Build and optionally validate the PipelineConfig."""
        config = PipelineConfig(
            name=self.name,
            description=self.description,
            max_workers=self.max_workers,
            fail_fast=self.fail_fast,
            tasks=list(self._tasks.values()),
        )
        if validate:
            validate_dag(config)
        return config


def load_pipeline_config(path: str | Path) -> PipelineConfig:
    """Load a PipelineConfig from a JSON file on disk."""
    raw = Path(path).read_text(encoding="utf-8")
    return PipelineConfig.from_json(raw)


def save_pipeline_config(config: PipelineConfig, path: str | Path) -> Path:
    """Write a PipelineConfig to a JSON file on disk."""
    out = Path(path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(config.to_json(indent=2), encoding="utf-8")
    return out


def validate_dag(config: PipelineConfig) -> list[str]:
    """Validate task uniqueness, dependency existence, and acyclicity.

    Returns the topological execution order of all task IDs.
    """
    seen: set[str] = set()
    for task in config.tasks:
        if task.task_id in seen:
            raise DAGError(f"Duplicate task_id in pipeline {config.name!r}: {task.task_id!r}")
        seen.add(task.task_id)

    for task in config.tasks:
        for dep in task.deps:
            if dep not in seen:
                raise TaskNotFoundError(
                    f"Task {task.task_id!r} depends on unknown task {dep!r}"
                )
            if dep == task.task_id:
                raise CycleError(f"Self-dependency detected on task {task.task_id!r}")

    return topological_sort(config.tasks)


def topological_sort(tasks: Sequence[TaskSpec]) -> list[str]:
    """Return a topological ordering of task IDs using Kahn's algorithm."""
    task_map = {t.task_id: t for t in tasks}
    in_degree: dict[str, int] = {t.task_id: 0 for t in tasks}
    dependents: dict[str, list[str]] = {t.task_id: [] for t in tasks}

    for task in tasks:
        for dep in task.deps:
            if dep not in task_map:
                raise TaskNotFoundError(f"Task {task.task_id!r} references missing dep {dep!r}")
            in_degree[task.task_id] += 1
            dependents[dep].append(task.task_id)

    ready = deque(sorted(tid for tid, deg in in_degree.items() if deg == 0))
    order: list[str] = []

    while ready:
        current = ready.popleft()
        order.append(current)
        newly_ready: list[str] = []
        for child in dependents[current]:
            in_degree[child] -= 1
            if in_degree[child] == 0:
                newly_ready.append(child)
        for tid in sorted(newly_ready):
            ready.append(tid)

    if len(order) != len(tasks):
        cycle_nodes = sorted(tid for tid, deg in in_degree.items() if deg > 0)
        raise CycleError(f"Cycle detected involving tasks: {cycle_nodes}")

    return order


def get_execution_levels(tasks: Sequence[TaskSpec]) -> list[list[str]]:
    """Group tasks into parallel execution waves based on longest dependency depth."""
    order = topological_sort(tasks)
    task_map = {t.task_id: t for t in tasks}
    depth: dict[str, int] = {}
    for tid in order:
        deps = task_map[tid].deps
        depth[tid] = (max(depth[d] for d in deps) + 1) if deps else 0

    max_depth = max(depth.values(), default=-1)
    levels: list[list[str]] = [[] for _ in range(max_depth + 1)]
    for tid in order:
        levels[depth[tid]].append(tid)
    return levels


class DAGRunner:
    """Executes a NexusFlow PipelineConfig in parallel using ThreadPoolExecutor."""

    def __init__(self, registry: OperationRegistry | None = None) -> None:
        self.registry = registry or OperationRegistry()

    def _execute_single(self, task: TaskSpec, ctx: ExecutionContext) -> TaskResult:
        """Run a single task with configured retries."""
        if not task.enabled:
            now = _utc_now_iso()
            return TaskResult(
                task_id=task.task_id,
                status="SKIPPED",
                started_at=now,
                finished_at=now,
                duration_ms=0.0,
                attempts=0,
                output={"reason": "disabled"},
            )

        op_fn = self.registry.get(task.op)
        started_at = _utc_now_iso()
        t0 = time.perf_counter()
        attempts = 0
        last_error: str | None = None

        max_attempts = max(1, task.retries + 1)
        for attempt in range(1, max_attempts + 1):
            attempts = attempt
            try:
                output = op_fn(task, ctx)
                ctx.set(task.task_id, output)
                elapsed_ms = (time.perf_counter() - t0) * 1000.0
                return TaskResult(
                    task_id=task.task_id,
                    status="SUCCESS",
                    started_at=started_at,
                    finished_at=_utc_now_iso(),
                    duration_ms=elapsed_ms,
                    attempts=attempts,
                    output=output,
                )
            except Exception as exc:  # noqa: BLE001
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < max_attempts and task.retry_delay_sec > 0:
                    time.sleep(task.retry_delay_sec)

        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return TaskResult(
            task_id=task.task_id,
            status="FAILED",
            started_at=started_at,
            finished_at=_utc_now_iso(),
            duration_ms=elapsed_ms,
            attempts=attempts,
            error=last_error,
        )

    def run(
        self,
        config: PipelineConfig,
        context: ExecutionContext | None = None,
    ) -> PipelineRunResult:
        """Execute all tasks in config respecting dependencies and max_workers."""
        topo_order = validate_dag(config)
        ctx = context or ExecutionContext()
        pipeline_start = _utc_now_iso()
        t0 = time.perf_counter()

        task_map = {t.task_id: t for t in config.tasks}
        dependents: dict[str, list[str]] = {t.task_id: [] for t in config.tasks}
        remaining_deps: dict[str, int] = {}
        for task in config.tasks:
            remaining_deps[task.task_id] = len(task.deps)
            for dep in task.deps:
                dependents[dep].append(task.task_id)

        results: dict[str, TaskResult] = {}
        execution_order: list[str] = []
        aborted = False

        if not config.tasks:
            return PipelineRunResult(
                pipeline_name=config.name,
                status="SUCCESS",
                started_at=pipeline_start,
                finished_at=_utc_now_iso(),
                total_duration_ms=0.0,
                task_results={},
                execution_order=[],
            )

        with concurrent.futures.ThreadPoolExecutor(max_workers=config.max_workers) as pool:
            in_flight: dict[concurrent.futures.Future[TaskResult], str] = {}

            def _submit_ready() -> None:
                for tid in topo_order:
                    if tid in results or tid in in_flight.values():
                        continue
                    if remaining_deps[tid] != 0:
                        continue
                    task = task_map[tid]
                    # Check if any upstream failed/skipped or fail_fast aborted
                    upstream_failed = any(
                        results[d].status in {"FAILED", "SKIPPED"}
                        for d in task.deps
                    )
                    if aborted or upstream_failed:
                        now = _utc_now_iso()
                        reason = "fail_fast_abort" if aborted else "upstream_failed"
                        results[tid] = TaskResult(
                            task_id=tid,
                            status="SKIPPED",
                            started_at=now,
                            finished_at=now,
                            duration_ms=0.0,
                            attempts=0,
                            output={"reason": reason},
                        )
                        execution_order.append(tid)
                        for child in dependents[tid]:
                            remaining_deps[child] -= 1
                    else:
                        fut = pool.submit(self._execute_single, task, ctx)
                        in_flight[fut] = tid

            _submit_ready()
            while in_flight or len(results) < len(config.tasks):
                if not in_flight:
                    _submit_ready()
                    if not in_flight:
                        break
                done, _ = concurrent.futures.wait(
                    in_flight.keys(),
                    return_when=concurrent.futures.FIRST_COMPLETED,
                )
                for fut in done:
                    tid = in_flight.pop(fut)
                    res = fut.result()
                    results[tid] = res
                    execution_order.append(tid)
                    if res.status == "FAILED" and config.fail_fast:
                        aborted = True
                    for child in dependents[tid]:
                        remaining_deps[child] -= 1
                _submit_ready()

        total_ms = (time.perf_counter() - t0) * 1000.0
        statuses = {r.status for r in results.values()}
        if "FAILED" in statuses:
            overall = "FAILED" if statuses == {"FAILED"} or config.fail_fast else "PARTIAL_FAILURE"
        else:
            overall = "SUCCESS"

        return PipelineRunResult(
            pipeline_name=config.name,
            status=overall,
            started_at=pipeline_start,
            finished_at=_utc_now_iso(),
            total_duration_ms=total_ms,
            task_results=results,
            execution_order=execution_order,
        )
