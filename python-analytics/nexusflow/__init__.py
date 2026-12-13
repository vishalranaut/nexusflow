"""NexusFlow Python Analytics Engine.

A zero-dependency Python 3.12+ library and CLI for statistical analysis,
data profiling, drift detection, K-Means++ clustering, DAG pipeline
orchestration, polyglot connectors, and Markdown/HTML reporting.
"""

from __future__ import annotations

from nexusflow.models import (
    AnomalyPoint,
    BenchmarkMetric,
    BenchmarkReport,
    ClusterResult,
    ColumnStats,
    Dataset,
    DriftReport,
    ForecastResult,
    PipelineConfig,
    PipelineRunResult,
    TaskResult,
    TaskSpec,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "AnomalyPoint",
    "BenchmarkMetric",
    "BenchmarkReport",
    "ClusterResult",
    "ColumnStats",
    "Dataset",
    "DriftReport",
    "ForecastResult",
    "PipelineConfig",
    "PipelineRunResult",
    "TaskResult",
    "TaskSpec",
]
