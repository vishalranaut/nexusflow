"""Unit tests for nexusflow.pipeline.dag."""

from __future__ import annotations

import tempfile
import threading
import unittest
from pathlib import Path

from nexusflow.pipeline.connectors import CSVConnector
from nexusflow.pipeline.dag import (
    CycleError,
    DAGBuilder,
    DAGRunner,
    ExecutionContext,
    OperationRegistry,
    TaskNotFoundError,
    get_execution_levels,
    load_pipeline_config,
    save_pipeline_config,
    topological_sort,
)


class TestDAGValidationAndSort(unittest.TestCase):
    def test_topological_sort_and_levels(self) -> None:
        cfg = (
            DAGBuilder("diamond", max_workers=2)
            .add_task("extract", "noop")
            .add_task("branch_a", "noop", deps=["extract"])
            .add_task("branch_b", "noop", deps=["extract"])
            .add_task("join", "noop", deps=["branch_a", "branch_b"])
            .build()
        )
        order = topological_sort(cfg.tasks)
        self.assertEqual(order[0], "extract")
        self.assertEqual(order[-1], "join")
        self.assertEqual(set(order[1:3]), {"branch_a", "branch_b"})

        levels = get_execution_levels(cfg.tasks)
        self.assertEqual(levels, [["extract"], ["branch_a", "branch_b"], ["join"]])

    def test_cycle_detection(self) -> None:
        builder = (
            DAGBuilder("cyclic")
            .add_task("a", "noop", deps=["c"])
            .add_task("b", "noop", deps=["a"])
            .add_task("c", "noop", deps=["b"])
        )
        with self.assertRaises(CycleError):
            builder.build(validate=True)

    def test_missing_dependency_raises(self) -> None:
        builder = DAGBuilder("missing_dep").add_task("a", "noop", deps=["ghost"])
        with self.assertRaises(TaskNotFoundError):
            builder.build(validate=True)

    def test_json_roundtrip(self) -> None:
        cfg = (
            DAGBuilder("roundtrip", description="test config", max_workers=3)
            .add_task("t1", "noop", params={"message": "hi"}, retries=2)
            .add_task("t2", "noop", deps=["t1"])
            .build()
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "pipeline.json"
            save_pipeline_config(cfg, path)
            loaded = load_pipeline_config(path)
            self.assertEqual(loaded.name, "roundtrip")
            self.assertEqual(loaded.max_workers, 3)
            self.assertEqual(len(loaded.tasks), 2)
            self.assertEqual(loaded.tasks[0].retries, 2)


class TestDAGRunner(unittest.TestCase):
    def test_parallel_execution_and_shared_context(self) -> None:
        reg = OperationRegistry()
        active_threads: set[str] = set()
        lock = threading.Lock()

        def _work(task, ctx: ExecutionContext):
            with lock:
                active_threads.add(threading.current_thread().name)
            return {"val": task.params["v"]}

        def _combine(task, ctx: ExecutionContext):
            return sum(ctx.get(d)["val"] for d in task.deps)

        reg.register("work", _work)
        reg.register("combine", _combine)

        cfg = (
            DAGBuilder("parallel_sum", max_workers=3)
            .add_task("w1", "work", params={"v": 10})
            .add_task("w2", "work", params={"v": 20})
            .add_task("w3", "work", params={"v": 30})
            .add_task("sum", "combine", deps=["w1", "w2", "w3"])
            .build()
        )
        res = DAGRunner(registry=reg).run(cfg)
        self.assertEqual(res.status, "SUCCESS")
        self.assertEqual(res.task_results["sum"].output, 60)
        self.assertEqual(len(res.execution_order), 4)

    def test_retries_succeed_on_second_attempt(self) -> None:
        reg = OperationRegistry()
        attempts = {"count": 0}

        def _flaky(task, ctx: ExecutionContext):
            attempts["count"] += 1
            if attempts["count"] < 2:
                raise RuntimeError("transient glitch")
            return "recovered"

        reg.register("flaky", _flaky)
        cfg = (
            DAGBuilder("retry_dag")
            .add_task("flaky_task", "flaky", retries=2, retry_delay_sec=0.01)
            .build()
        )
        res = DAGRunner(registry=reg).run(cfg)
        self.assertEqual(res.status, "SUCCESS")
        self.assertEqual(res.task_results["flaky_task"].attempts, 2)
        self.assertEqual(res.task_results["flaky_task"].output, "recovered")

    def test_upstream_failure_skips_downstream(self) -> None:
        reg = OperationRegistry()

        def _boom(task, ctx: ExecutionContext):
            raise ValueError("boom")

        reg.register("boom", _boom)
        cfg = (
            DAGBuilder("fail_dag", fail_fast=False)
            .add_task("bad", "boom")
            .add_task("downstream", "noop", deps=["bad"])
            .add_task("independent", "noop")
            .build()
        )
        res = DAGRunner(registry=reg).run(cfg)
        self.assertEqual(res.status, "PARTIAL_FAILURE")
        self.assertEqual(res.task_results["bad"].status, "FAILED")
        self.assertEqual(res.task_results["downstream"].status, "SKIPPED")
        self.assertEqual(res.task_results["independent"].status, "SUCCESS")

    def test_end_to_end_analytics_dag(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "metrics.csv"
            out_path = Path(tmp) / "filtered.ndjson"
            from nexusflow.models import Dataset

            ds = Dataset.from_records(
                [
                    {"id": 1, "x": 10.0, "y": 20.0},
                    {"id": 2, "x": 12.0, "y": 22.0},
                    {"id": 3, "x": 50.0, "y": 80.0},
                    {"id": 4, "x": 52.0, "y": 82.0},
                ],
                name="metrics",
            )
            CSVConnector.write(ds, csv_path)

            cfg = (
                DAGBuilder("analytics_e2e", max_workers=2)
                .add_task("ingest", "ingest", params={"source": str(csv_path)})
                .add_task("profile", "profile", deps=["ingest"])
                .add_task("analyze", "analyze", deps=["ingest"], params={"column": "x"})
                .add_task("cluster", "cluster", deps=["ingest"], params={"columns": ["x", "y"], "k": 2})
                .add_task("filter", "filter", deps=["ingest"], params={"column": "x", "operator": "gt", "value": 15})
                .add_task("export", "export", deps=["filter"], params={"destination": str(out_path)})
                .build()
            )
            res = DAGRunner().run(cfg)
            self.assertEqual(res.status, "SUCCESS")
            self.assertTrue(out_path.exists())
            self.assertEqual(res.task_results["export"].output["rows_exported"], 2)

    def test_disabled_task_and_fail_fast_abort(self) -> None:
        reg = OperationRegistry()
        reg.register("fail_op", lambda t, c: (_ for _ in ()).throw(RuntimeError("crash")))

        cfg = (
            DAGBuilder("fail_fast_dag", max_workers=1, fail_fast=True)
            .add_task("t_disabled", "noop", enabled=False)
            .add_task("t_fail", "fail_op")
            .add_task("t_after", "noop", deps=["t_fail"])
            .build()
        )
        res = DAGRunner(registry=reg).run(cfg)
        self.assertEqual(res.status, "FAILED")
        self.assertEqual(res.task_results["t_disabled"].status, "SKIPPED")
        self.assertEqual(res.task_results["t_fail"].status, "FAILED")
        self.assertEqual(res.task_results["t_after"].status, "SKIPPED")

    def test_empty_pipeline(self) -> None:
        cfg = DAGBuilder("empty").build()
        res = DAGRunner().run(cfg)
        self.assertEqual(res.status, "SUCCESS")
        self.assertEqual(res.execution_order, [])


if __name__ == "__main__":
    unittest.main()
