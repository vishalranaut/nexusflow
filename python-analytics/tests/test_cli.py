"""Unit tests for nexusflow.cli."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from nexusflow.cli import main
from nexusflow.models import Dataset
from nexusflow.pipeline.connectors import CSVConnector
from nexusflow.pipeline.dag import DAGBuilder, save_pipeline_config


class TestCLI(unittest.TestCase):
    def _create_sample_csv(self, directory: Path) -> Path:
        ds = Dataset.from_records(
            [
                {"x": 1.0, "y": 2.0, "label": "a"},
                {"x": 2.0, "y": 4.0, "label": "a"},
                {"x": 3.0, "y": 6.0, "label": "b"},
                {"x": 10.0, "y": 20.0, "label": "b"},
                {"x": 11.0, "y": 22.0, "label": "a"},
                {"x": 12.0, "y": 24.0, "label": "b"},
            ],
            name="cli_sample",
        )
        csv_path = directory / "sample.csv"
        CSVConnector.write(ds, csv_path)
        return csv_path

    def test_profile_analyze_cluster_forecast_report(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = self._create_sample_csv(tmp_dir)

            prof_out = tmp_dir / "profile.json"
            self.assertEqual(main(["profile", str(csv_path), "-o", str(prof_out)]), 0)
            prof_json = json.loads(prof_out.read_text(encoding="utf-8"))
            self.assertEqual(prof_json["row_count"], 6)

            ana_out = tmp_dir / "analyze.json"
            self.assertEqual(
                main([
                    "analyze", str(csv_path), "-c", "x",
                    "--x-column", "x", "--y-column", "y",
                    "--corr", "pearson", "-o", str(ana_out),
                ]),
                0,
            )
            ana_json = json.loads(ana_out.read_text(encoding="utf-8"))
            self.assertAlmostEqual(ana_json["regression"]["slope"], 2.0, places=5)

            clu_out = tmp_dir / "cluster.json"
            self.assertEqual(
                main(["cluster", str(csv_path), "--columns", "x,y", "-k", "2", "-o", str(clu_out)]),
                0,
            )
            clu_json = json.loads(clu_out.read_text(encoding="utf-8"))
            self.assertEqual(clu_json["k"], 2)

            for_out = tmp_dir / "forecast.json"
            self.assertEqual(
                main(["forecast", str(csv_path), "-c", "x", "--method", "holt", "--horizon", "3", "-o", str(for_out)]),
                0,
            )
            for_json = json.loads(for_out.read_text(encoding="utf-8"))
            self.assertEqual(len(for_json["forecast"]), 3)

            rep_out = tmp_dir / "report.html"
            self.assertEqual(
                main(["report", str(csv_path), "--format", "html", "-o", str(rep_out)]),
                0,
            )
            self.assertIn("<!DOCTYPE html>", rep_out.read_text(encoding="utf-8"))

    def test_ingest_run_dag_and_benchmark(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = self._create_sample_csv(tmp_dir)
            ndjson_path = tmp_dir / "sample.ndjson"

            ing_out = tmp_dir / "ingest.json"
            self.assertEqual(main(["ingest", str(csv_path), str(ndjson_path), "-o", str(ing_out)]), 0)
            self.assertTrue(ndjson_path.exists())

            cfg_path = tmp_dir / "dag.json"
            cfg = (
                DAGBuilder("cli_dag")
                .add_task("ingest", "ingest", params={"source": str(csv_path)})
                .add_task("profile", "profile", deps=["ingest"])
                .build()
            )
            save_pipeline_config(cfg, cfg_path)
            dag_out = tmp_dir / "dag_run.json"
            self.assertEqual(main(["run-dag", str(cfg_path), "-o", str(dag_out)]), 0)
            dag_json = json.loads(dag_out.read_text(encoding="utf-8"))
            self.assertEqual(dag_json["status"], "SUCCESS")

            bm_out = tmp_dir / "bench.json"
            self.assertEqual(main(["benchmark", "--rows", "50", "--iterations", "2", "-o", str(bm_out)]), 0)
            bm_json = json.loads(bm_out.read_text(encoding="utf-8"))
            self.assertEqual(len(bm_json["metrics"]), 4)

    def test_elbow_cluster_and_error_exit_code(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            csv_path = self._create_sample_csv(tmp_dir)
            elbow_out = tmp_dir / "elbow.json"
            rc = main(["cluster", str(csv_path), "--columns", "x,y", "--elbow", "--max-k", "4", "--scale", "-o", str(elbow_out)])
            self.assertEqual(rc, 0)
            payload = json.loads(elbow_out.read_text(encoding="utf-8"))
            self.assertIn("suggested_k", payload)
            self.assertEqual(len(payload["scores"]), 4)

            # Missing input file should return exit code 1 cleanly
            self.assertEqual(main(["profile", str(tmp_dir / "missing.csv")]), 1)


if __name__ == "__main__":
    unittest.main()
