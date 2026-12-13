"""Unit tests for nexusflow.pipeline.connectors."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from nexusflow.models import Dataset, PipelineRunResult, TaskResult
from nexusflow.pipeline.connectors import (
    ConnectorError,
    CSVConnector,
    JavaWorkerBridge,
    NDJSONConnector,
    RustEngineBridge,
    SQLiteStore,
    load_dataset,
    save_dataset,
)


class _FakeHTTPResponse:
    def __init__(self, status: int, payload: dict) -> None:
        self.status = status
        self._buf = io.BytesIO(json.dumps(payload).encode("utf-8"))

    def read(self) -> bytes:
        return self._buf.getvalue()

    def __enter__(self) -> _FakeHTTPResponse:
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        return None


def _fake_urlopen(req, timeout: float = 10.0):
    url = req.full_url
    method = req.get_method()
    body = json.loads(req.data.decode("utf-8")) if req.data else {}
    if method == "GET" and url.endswith("/health"):
        return _FakeHTTPResponse(200, {"status": "healthy"})
    if method == "GET" and "/jobs/" in url:
        job_id = url.rsplit("/", 1)[-1]
        return _FakeHTTPResponse(200, {"jobId": job_id, "status": "COMPLETED"})
    if method == "POST" and url.endswith("/ingest"):
        return _FakeHTTPResponse(200, {"ingested": True, "table": body.get("table")})
    if method == "POST" and url.endswith("/query"):
        return _FakeHTTPResponse(200, {"rows": [{"id": 1, "val": 99.5}]})
    if method == "POST" and url.endswith("/jobs"):
        return _FakeHTTPResponse(202, {"jobId": "job-42", "jobType": body.get("jobType")})
    raise AssertionError(f"Unexpected request: {method} {url}")


class TestFileAndSQLiteConnectors(unittest.TestCase):
    def _sample_dataset(self) -> Dataset:
        return Dataset.from_records(
            [
                {"id": 1, "name": "alpha", "score": 91.5, "active": True},
                {"id": 2, "name": "beta", "score": 82.0, "active": False},
                {"id": 3, "name": "gamma", "score": 77.25, "active": True},
            ],
            name="samples",
        )

    def test_csv_roundtrip_and_chunks(self) -> None:
        ds = self._sample_dataset()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "data.csv"
            CSVConnector.write(ds, path)
            loaded = CSVConnector.read(path)
            self.assertEqual(loaded.row_count, 3)
            self.assertEqual(loaded.rows[0]["id"], 1)
            self.assertAlmostEqual(loaded.rows[0]["score"], 91.5)
            self.assertIs(loaded.rows[1]["active"], False)

            chunks = list(CSVConnector.iter_chunks(path, chunk_size=2))
            self.assertEqual([c.row_count for c in chunks], [2, 1])

    def test_ndjson_roundtrip(self) -> None:
        ds = self._sample_dataset()
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "data.ndjson"
            NDJSONConnector.write(ds, path)
            loaded = NDJSONConnector.read(path)
            self.assertEqual(loaded.row_count, 3)
            self.assertEqual(loaded.columns, ["id", "name", "score", "active"])

    def test_sqlite_store_and_uri_helpers(self) -> None:
        ds = self._sample_dataset()
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "nexus.db"
            with SQLiteStore(db_path) as store:
                inserted = store.insert_dataset(ds, "events")
                self.assertEqual(inserted, 3)
                self.assertIn("events", store.list_tables())
                queried = store.query_dataset("SELECT id, name FROM events WHERE score > ?", (80.0,))
                self.assertEqual(queried.row_count, 2)

                run = PipelineRunResult(
                    pipeline_name="p1",
                    status="SUCCESS",
                    started_at="2026-01-01T00:00:00Z",
                    finished_at="2026-01-01T00:00:01Z",
                    total_duration_ms=12.5,
                    task_results={
                        "t1": TaskResult("t1", "SUCCESS", "2026-01-01T00:00:00Z", "2026-01-01T00:00:01Z", 12.5, 1)
                    },
                    execution_order=["t1"],
                )
                store.save_run_result(run)
                history = store.get_run_history()
                self.assertEqual(len(history), 1)
                self.assertEqual(history[0]["pipeline_name"], "p1")

            uri = f"sqlite://{db_path}#events_copy"
            save_dataset(ds, uri)
            loaded = load_dataset(uri)
            self.assertEqual(loaded.row_count, 3)

    def test_missing_file_raises_connector_error(self) -> None:
        with self.assertRaises(ConnectorError):
            CSVConnector.read("does_not_exist_12345.csv")


class TestPolyglotBridges(unittest.TestCase):
    def test_rust_and_java_http_bridges(self) -> None:
        base = "http://127.0.0.1:8080"
        with mock.patch("urllib.request.urlopen", side_effect=_fake_urlopen):
            rust = RustEngineBridge(base_url=base)
            self.assertEqual(rust.health()["status"], "healthy")
            self.assertTrue(rust.ingest("events.csv", table_name="ev")["ingested"])
            ds = rust.query("SELECT * FROM ev")
            self.assertEqual(ds.row_count, 1)
            self.assertAlmostEqual(ds.rows[0]["val"], 99.5)

            java = JavaWorkerBridge(base_url=base)
            self.assertEqual(java.health()["status"], "healthy")
            submitted = java.submit_job("ETL", {"source": "events.csv"})
            self.assertEqual(submitted["jobId"], "job-42")
            self.assertEqual(java.job_status("job-42")["status"], "COMPLETED")

    def test_subprocess_bridges_and_errors(self) -> None:
        rust_no_bin = RustEngineBridge()
        with self.assertRaises(ConnectorError):
            rust_no_bin.run_cli(["--version"])

        java_no_jar = JavaWorkerBridge()
        with self.assertRaises(ConnectorError):
            java_no_jar.run_jar(["--help"])

        fake_proc = mock.Mock(returncode=0, stdout='{"ok": true, "rows": 10}', stderr="")
        with mock.patch("subprocess.run", return_value=fake_proc):
            rust = RustEngineBridge(binary_path="rust-engine.exe")
            self.assertEqual(rust.run_cli(["status"]), {"ok": True, "rows": 10})

            java = JavaWorkerBridge(jar_path="worker.jar")
            self.assertEqual(java.run_jar(["run"]), {"ok": True, "rows": 10})

        fail_proc = mock.Mock(returncode=2, stdout="", stderr="fatal error")
        with mock.patch("subprocess.run", return_value=fail_proc):
            with self.assertRaises(ConnectorError):
                RustEngineBridge(binary_path="rust-engine.exe").run_cli(["fail"])
            with self.assertRaises(ConnectorError):
                JavaWorkerBridge(jar_path="worker.jar").run_jar(["fail"])

    def test_ndjson_strict_and_lenient_modes(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bad_path = Path(tmp) / "bad.ndjson"
            bad_path.write_text('{"a": 1}\nnot-json\n{"a": 2}\n', encoding="utf-8")
            with self.assertRaises(ConnectorError):
                NDJSONConnector.read(bad_path, strict=True)
            ds = NDJSONConnector.read(bad_path, strict=False)
            self.assertEqual(ds.row_count, 2)


if __name__ == "__main__":
    unittest.main()
