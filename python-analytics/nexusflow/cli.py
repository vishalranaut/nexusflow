"""Command-line interface for NexusFlow Python Analytics."""

from __future__ import annotations

import argparse
import json
import platform
import random
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Sequence

from nexusflow import __version__
from nexusflow.analytics.clustering import elbow_method, kmeans_fit
from nexusflow.analytics.profiler import profile_dataset
from nexusflow.analytics.stats import (
    compute_descriptive_stats,
    correlation_matrix,
    detect_anomalies_iqr,
    detect_anomalies_mad,
    detect_anomalies_zscore,
    exponential_moving_average,
    holt_winters_double,
    linear_trend_forecast,
    ols_linear_regression,
    polynomial_regression,
    quantile,
    simple_moving_average,
)
from nexusflow.models import BenchmarkMetric, BenchmarkReport, Dataset
from nexusflow.pipeline.connectors import load_dataset, save_dataset
from nexusflow.pipeline.dag import DAGBuilder, DAGRunner, load_pipeline_config
from nexusflow.reporting.markdown_report import (
    ReportData,
    generate_html_report,
    generate_markdown_report,
    save_report,
)


def _emit_output(payload: Any, output_path: str | None = None) -> None:
    """Write JSON or text payload to file or stdout."""
    text = payload if isinstance(payload, str) else json.dumps(payload, indent=2, default=str)
    if output_path:
        out = Path(output_path)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8")
    else:
        print(text)


def _cmd_profile(args: argparse.Namespace) -> int:
    ds = load_dataset(args.input)
    prof = profile_dataset(ds, bins=args.bins)
    serializable = {
        **prof,
        "columns": {k: v.to_dict() for k, v in prof["columns"].items()},
    }
    if args.format == "markdown":
        md = generate_markdown_report(ReportData(title=f"Profile: {ds.name}", profile=prof))
        _emit_output(md, args.output)
    elif args.format == "html":
        html_doc = generate_html_report(ReportData(title=f"Profile: {ds.name}", profile=prof))
        _emit_output(html_doc, args.output)
    else:
        _emit_output(serializable, args.output)
    return 0


def _cmd_analyze(args: argparse.Namespace) -> int:
    ds = load_dataset(args.input)
    num_cols = ds.numeric_columns()
    if not num_cols:
        raise ValueError("Dataset has no numeric columns to analyze")
    target_col = args.column or num_cols[0]
    vals = ds.numeric_values(target_col)

    result: dict[str, Any] = {
        "dataset": ds.name,
        "column": target_col,
        "descriptive_stats": compute_descriptive_stats(vals),
    }

    if args.anomaly_method == "iqr":
        anoms = detect_anomalies_iqr(vals, factor=args.threshold)
    elif args.anomaly_method == "mad":
        anoms = detect_anomalies_mad(vals, threshold=args.threshold)
    else:
        anoms = detect_anomalies_zscore(vals, threshold=args.threshold)
    result["anomalies"] = [a.to_dict() for a in anoms]

    if args.x_column and args.y_column:
        xs = ds.numeric_values(args.x_column)
        ys = ds.numeric_values(args.y_column)
        n = min(len(xs), len(ys))
        if args.poly_degree > 1:
            result["regression"] = polynomial_regression(xs[:n], ys[:n], degree=args.poly_degree)
        else:
            result["regression"] = ols_linear_regression(xs[:n], ys[:n])

    if len(num_cols) >= 2 and args.corr:
        min_len = min(len(ds.numeric_values(c)) for c in num_cols)
        col_map = {c: ds.numeric_values(c)[:min_len] for c in num_cols}
        result["correlation_matrix"] = correlation_matrix(col_map, method=args.corr)

    _emit_output(result, args.output)
    return 0


def _cmd_cluster(args: argparse.Namespace) -> int:
    ds = load_dataset(args.input)
    cols = [c.strip() for c in args.columns.split(",")] if args.columns else None
    feature_names, matrix = ds.to_matrix(columns=cols)

    if args.elbow:
        max_k = min(args.max_k, len(matrix))
        elbow = elbow_method(
            matrix,
            k_range=range(1, max_k + 1),
            metric=args.metric,
            scale=args.scale,
            seed=args.seed,
        )
        best = elbow["best_result"]
        best.feature_names = feature_names
        payload = {
            "suggested_k": elbow["suggested_k"],
            "scores": elbow["scores"],
            "best_result": best.to_dict(),
        }
    else:
        res = kmeans_fit(
            matrix,
            k=args.k,
            metric=args.metric,
            scale=args.scale,
            seed=args.seed,
            feature_names=feature_names,
        )
        payload = res.to_dict()

    _emit_output(payload, args.output)
    return 0


def _cmd_forecast(args: argparse.Namespace) -> int:
    ds = load_dataset(args.input)
    col = args.column or ds.numeric_columns()[0]
    vals = ds.numeric_values(col)

    if args.method == "linear":
        res = linear_trend_forecast(vals, horizon=args.horizon)
        payload = res.to_dict()
    elif args.method == "sma":
        sma = simple_moving_average(vals, window=args.window)
        payload = {"method": "sma", "window": args.window, "values": sma}
    elif args.method == "ema":
        ema = exponential_moving_average(vals, alpha=args.alpha)
        payload = {"method": "ema", "alpha": args.alpha, "values": ema}
    else:
        res = holt_winters_double(vals, horizon=args.horizon, alpha=args.alpha, beta=args.beta)
        payload = res.to_dict()

    _emit_output(payload, args.output)
    return 0


def _cmd_run_dag(args: argparse.Namespace) -> int:
    cfg = load_pipeline_config(args.config)
    if args.workers is not None:
        cfg.max_workers = max(1, args.workers)
    if args.no_fail_fast:
        cfg.fail_fast = False
    runner = DAGRunner()
    run_res = runner.run(cfg)
    _emit_output(run_res.to_dict(), args.output)
    return 0 if run_res.status == "SUCCESS" else 1


def _cmd_ingest(args: argparse.Namespace) -> int:
    ds = load_dataset(args.source, name=args.name)
    saved_to = save_dataset(ds, args.destination)
    payload = {
        "status": "ok",
        "dataset": ds.name,
        "rows": ds.row_count,
        "columns": ds.col_count,
        "destination": saved_to,
    }
    _emit_output(payload, args.output)
    return 0


def _cmd_report(args: argparse.Namespace) -> int:
    ds = load_dataset(args.input)
    prof = profile_dataset(ds)
    num_cols = ds.numeric_columns()
    anoms = []
    anom_col = None
    cluster_res = None
    forecast_res = None

    if num_cols:
        anom_col = args.column or num_cols[0]
        vals = ds.numeric_values(anom_col)
        if len(vals) >= 4:
            anoms = detect_anomalies_zscore(vals, threshold=2.5)
        if len(vals) >= 3:
            forecast_res = holt_winters_double(vals, horizon=5)
        if len(num_cols) >= 2 and ds.row_count >= 3:
            names, matrix = ds.to_matrix(columns=num_cols[:4])
            if len(matrix) >= 3:
                cluster_res = kmeans_fit(matrix, k=min(3, len(matrix)), scale=True, feature_names=names)

    report_data = ReportData(
        title=args.title or f"NexusFlow Report: {ds.name}",
        subtitle=f"Source: {args.input}",
        profile=prof,
        anomalies=anoms,
        anomaly_column=anom_col,
        cluster_result=cluster_res,
        forecast_result=forecast_res,
    )
    if args.format == "html":
        content = generate_html_report(report_data)
    else:
        content = generate_markdown_report(report_data)

    if args.output:
        save_report(content, args.output)
    else:
        print(content)
    return 0


def _measure_workload(name: str, iterations: int, fn: Callable[[], Any]) -> BenchmarkMetric:
    """Measure timing and throughput for a callable across N iterations."""
    timings_ms: list[float] = []
    t_suite = time.perf_counter()
    for _ in range(iterations):
        t0 = time.perf_counter()
        fn()
        timings_ms.append((time.perf_counter() - t0) * 1000.0)
    total_ms = (time.perf_counter() - t_suite) * 1000.0
    mean_ms = sum(timings_ms) / len(timings_ms)
    p95_ms = quantile(timings_ms, 0.95)
    ops_sec = (iterations / (total_ms / 1000.0)) if total_ms > 0 else 0.0
    return BenchmarkMetric(
        name=name,
        iterations=iterations,
        total_ms=round(total_ms, 3),
        min_ms=round(min(timings_ms), 3),
        max_ms=round(max(timings_ms), 3),
        mean_ms=round(mean_ms, 3),
        p95_ms=round(p95_ms, 3),
        throughput_ops_sec=round(ops_sec, 2),
    )


def _cmd_benchmark(args: argparse.Namespace) -> int:
    rng = random.Random(42)
    rows_n = args.rows
    iters = args.iterations

    ds = Dataset.from_records(
        [
            {
                "id": i,
                "x": rng.gauss(50.0, 12.0),
                "y": rng.gauss(100.0, 25.0),
                "category": f"cat_{i % 5}",
            }
            for i in range(rows_n)
        ],
        name="bench_dataset",
    )
    _, matrix = ds.to_matrix(["x", "y"])
    xs = ds.numeric_values("x")
    ys = ds.numeric_values("y")

    dag_cfg = (
        DAGBuilder("bench_dag", max_workers=2)
        .add_task("t1", "noop")
        .add_task("t2", "noop", deps=["t1"])
        .add_task("t3", "noop", deps=["t1"])
        .add_task("t4", "noop", deps=["t2", "t3"])
        .build()
    )
    runner = DAGRunner()

    t_start = time.perf_counter()
    metrics = [
        _measure_workload("profile_dataset", iters, lambda: profile_dataset(ds)),
        _measure_workload("ols_regression", iters, lambda: ols_linear_regression(xs, ys)),
        _measure_workload("kmeans_pp_k3", max(1, iters // 2), lambda: kmeans_fit(matrix, k=3, max_iter=25)),
        _measure_workload("dag_4node_exec", iters, lambda: runner.run(dag_cfg)),
    ]
    total_ms = (time.perf_counter() - t_start) * 1000.0

    report = BenchmarkReport(
        suite_name="nexusflow-python-analytics",
        python_version=platform.python_version(),
        timestamp=datetime.now(timezone.utc).isoformat(),
        metrics=metrics,
        total_duration_ms=total_ms,
    )
    _emit_output(report.to_dict(), args.output)
    return 0


def build_parser() -> argparse.ArgumentParser:
    """Construct the NexusFlow CLI argument parser."""
    parser = argparse.ArgumentParser(
        prog="nexusflow",
        description="NexusFlow Python Analytics Engine CLI",
    )
    parser.add_argument("--version", action="version", version=f"nexusflow-analytics {__version__}")
    sub = parser.add_subparsers(dest="command", required=True)

    # profile
    p_prof = sub.add_parser("profile", help="Infer schema and profile dataset columns")
    p_prof.add_argument("input", help="Input CSV, NDJSON, or sqlite:// URI")
    p_prof.add_argument("--bins", default="auto", help="Histogram bins ('auto' or integer)")
    p_prof.add_argument("--format", choices=["json", "markdown", "html"], default="json")
    p_prof.add_argument("-o", "--output", help="Output file path")

    # analyze
    p_ana = sub.add_parser("analyze", help="Descriptive stats, regression, and anomaly detection")
    p_ana.add_argument("input", help="Input CSV, NDJSON, or sqlite:// URI")
    p_ana.add_argument("-c", "--column", help="Target numeric column")
    p_ana.add_argument("--anomaly-method", choices=["zscore", "iqr", "mad"], default="zscore")
    p_ana.add_argument("--threshold", type=float, default=2.5, help="Anomaly detection threshold")
    p_ana.add_argument("--x-column", help="Predictor column for regression")
    p_ana.add_argument("--y-column", help="Target column for regression")
    p_ana.add_argument("--poly-degree", type=int, default=1, help="Polynomial regression degree")
    p_ana.add_argument("--corr", choices=["pearson", "spearman"], help="Compute correlation matrix")
    p_ana.add_argument("-o", "--output", help="Output file path")

    # cluster
    p_clu = sub.add_parser("cluster", help="Run K-Means++ clustering")
    p_clu.add_argument("input", help="Input CSV, NDJSON, or sqlite:// URI")
    p_clu.add_argument("--columns", help="Comma-separated numeric feature columns")
    p_clu.add_argument("-k", type=int, default=3, help="Number of clusters")
    p_clu.add_argument("--metric", choices=["euclidean", "manhattan", "cosine"], default="euclidean")
    p_clu.add_argument("--scale", action="store_true", help="Z-score standardize features")
    p_clu.add_argument("--elbow", action="store_true", help="Run elbow method across k=1..max-k")
    p_clu.add_argument("--max-k", type=int, default=6, help="Max k for elbow method")
    p_clu.add_argument("--seed", type=int, default=42, help="Random seed")
    p_clu.add_argument("-o", "--output", help="Output file path")

    # forecast
    p_for = sub.add_parser("forecast", help="Run time-series smoothing or forecasting")
    p_for.add_argument("input", help="Input CSV, NDJSON, or sqlite:// URI")
    p_for.add_argument("-c", "--column", help="Target numeric column")
    p_for.add_argument("--method", choices=["holt", "linear", "sma", "ema"], default="holt")
    p_for.add_argument("--horizon", type=int, default=5, help="Forecast steps")
    p_for.add_argument("--window", type=int, default=3, help="Window size for SMA")
    p_for.add_argument("--alpha", type=float, default=0.4, help="Level smoothing factor")
    p_for.add_argument("--beta", type=float, default=0.2, help="Trend smoothing factor")
    p_for.add_argument("-o", "--output", help="Output file path")

    # run-dag
    p_dag = sub.add_parser("run-dag", help="Execute a JSON DAG pipeline")
    p_dag.add_argument("config", help="Path to pipeline JSON config")
    p_dag.add_argument("--workers", type=int, help="Override max_workers")
    p_dag.add_argument("--no-fail-fast", action="store_true", help="Continue independent branches on failure")
    p_dag.add_argument("-o", "--output", help="Output file path")

    # ingest
    p_ing = sub.add_parser("ingest", help="Transfer dataset between CSV, NDJSON, and SQLite")
    p_ing.add_argument("source", help="Source CSV, NDJSON, or sqlite:// URI")
    p_ing.add_argument("destination", help="Destination CSV, NDJSON, or sqlite:// URI")
    p_ing.add_argument("--name", help="Dataset name override")
    p_ing.add_argument("-o", "--output", help="Output summary JSON path")

    # report
    p_rep = sub.add_parser("report", help="Generate Markdown or standalone HTML analytics report")
    p_rep.add_argument("input", help="Input CSV, NDJSON, or sqlite:// URI")
    p_rep.add_argument("-c", "--column", help="Primary numeric column")
    p_rep.add_argument("--title", help="Report title")
    p_rep.add_argument("--format", choices=["markdown", "html"], default="markdown")
    p_rep.add_argument("-o", "--output", help="Output report path")

    # benchmark
    p_bm = sub.add_parser("benchmark", help="Run built-in Python analytics micro-benchmarks")
    p_bm.add_argument("--rows", type=int, default=500, help="Synthetic dataset rows")
    p_bm.add_argument("--iterations", type=int, default=10, help="Iterations per workload")
    p_bm.add_argument("-o", "--output", help="Output JSON path")

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)

    if args.command == "profile" and args.bins != "auto":
        args.bins = int(args.bins)

    handlers: dict[str, Callable[[argparse.Namespace], int]] = {
        "profile": _cmd_profile,
        "analyze": _cmd_analyze,
        "cluster": _cmd_cluster,
        "forecast": _cmd_forecast,
        "run-dag": _cmd_run_dag,
        "ingest": _cmd_ingest,
        "report": _cmd_report,
        "benchmark": _cmd_benchmark,
    }
    try:
        return handlers[args.command](args)
    except Exception as exc:  # noqa: BLE001
        print(f"Error: {exc}", file=sys.stderr)
        return 1
