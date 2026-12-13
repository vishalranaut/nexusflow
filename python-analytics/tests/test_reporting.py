"""Unit tests for nexusflow.reporting.markdown_report."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from nexusflow.analytics.clustering import kmeans_fit
from nexusflow.analytics.profiler import detect_drift, profile_dataset
from nexusflow.analytics.stats import detect_anomalies_zscore, holt_winters_double
from nexusflow.models import (
    BenchmarkMetric,
    BenchmarkReport,
    Dataset,
    PipelineRunResult,
    TaskResult,
)
from nexusflow.reporting.markdown_report import (
    ReportData,
    generate_html_report,
    generate_markdown_report,
    save_report,
)


class TestReporting(unittest.TestCase):
    def _build_report_data(self) -> ReportData:
        ds = Dataset.from_records(
            [
                {"x": 10.0, "y": 1.0, "cat": "a"},
                {"x": 11.0, "y": 1.1, "cat": "a"},
                {"x": 12.0, "y": 1.2, "cat": "b"},
                {"x": 50.0, "y": 9.0, "cat": "b"},
                {"x": 51.0, "y": 9.1, "cat": "a"},
            ],
            name="report_ds",
        )
        prof = profile_dataset(ds, bins=3)
        anoms = detect_anomalies_zscore([10.0, 10.1, 9.9, 10.2, 40.0], threshold=1.5)
        _, mat = ds.to_matrix(["x", "y"])
        cluster_res = kmeans_fit(mat, k=2, seed=42)
        forecast_res = holt_winters_double([10.0, 12.0, 14.0, 16.0], horizon=3)
        drift = detect_drift(ds, ds)
        dag_run = PipelineRunResult(
            pipeline_name="demo_dag",
            status="SUCCESS",
            started_at="2026-01-01T00:00:00Z",
            finished_at="2026-01-01T00:00:01Z",
            total_duration_ms=25.0,
            task_results={
                "t1": TaskResult("t1", "SUCCESS", "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", 15.0, 1),
            },
            execution_order=["t1"],
        )
        bm = BenchmarkReport(
            suite_name="suite",
            python_version="3.12.6",
            timestamp="2026-01-01T00:00:00Z",
            metrics=[BenchmarkMetric("op1", 10, 50.0, 4.0, 6.0, 5.0, 5.8, 200.0)],
            total_duration_ms=50.0,
        )
        return ReportData(
            title="Test Analytics Report",
            subtitle="Unit Test Suite",
            profile=prof,
            anomalies=anoms,
            anomaly_column="x",
            cluster_result=cluster_res,
            forecast_result=forecast_res,
            drift_reports=drift,
            dag_run=dag_run,
            benchmark=bm,
            notes=["All checks completed."],
        )

    def test_generate_markdown_and_html_reports(self) -> None:
        data = self._build_report_data()
        md = generate_markdown_report(data)
        self.assertIn("# Test Analytics Report", md)
        self.assertIn("## Dataset Profile", md)
        self.assertIn("## Anomaly Detection", md)
        self.assertIn("## Clustering Summary", md)
        self.assertIn("## Time-Series Forecast", md)
        self.assertIn("## Distribution Drift", md)
        self.assertIn("## DAG Pipeline Execution", md)
        self.assertIn("## Benchmark Report", md)

        html_doc = generate_html_report(data)
        self.assertIn("<!DOCTYPE html>", html_doc)
        self.assertIn("<svg", html_doc)
        self.assertIn("Test Analytics Report", html_doc)

        with tempfile.TemporaryDirectory() as tmp:
            out_md = save_report(md, Path(tmp) / "report.md")
            out_html = save_report(html_doc, Path(tmp) / "report.html")
            self.assertTrue(out_md.exists())
            self.assertTrue(out_html.exists())


if __name__ == "__main__":
    unittest.main()
