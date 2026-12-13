"""Unit tests for nexusflow.analytics.profiler."""

from __future__ import annotations

import random
import unittest

from nexusflow.analytics.profiler import (
    classify_cardinality,
    compute_binned_chi_square,
    compute_histogram,
    compute_psi,
    detect_drift,
    infer_column_type,
    infer_schema,
    profile_dataset,
)
from nexusflow.models import Dataset


class TestSchemaAndProfiling(unittest.TestCase):
    def test_infer_column_type(self) -> None:
        self.assertEqual(infer_column_type(["1", "2", "3", ""]), "int")
        self.assertEqual(infer_column_type(["1.5", "2.0", "3.25"]), "float")
        self.assertEqual(infer_column_type(["true", "false", "True"]), "bool")
        self.assertEqual(infer_column_type(["2026-01-01", "2026-01-02T12:00:00Z"]), "datetime")
        self.assertEqual(infer_column_type(["alpha", "beta", "gamma"]), "string")
        self.assertEqual(infer_column_type([None, "", None]), "null")

    def test_cardinality_classification(self) -> None:
        self.assertEqual(classify_cardinality(0, 0), "empty")
        self.assertEqual(classify_cardinality(1, 10), "constant")
        self.assertEqual(classify_cardinality(2, 10), "binary")
        self.assertEqual(classify_cardinality(10, 10), "unique")
        self.assertEqual(classify_cardinality(3, 50), "low")

    def test_histogram(self) -> None:
        vals = [1.0, 2.0, 2.5, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0]
        hist = compute_histogram(vals, bins=4)
        self.assertEqual(hist["bin_count"], 4)
        self.assertEqual(sum(hist["counts"]), len(vals))
        self.assertEqual(len(hist["edges"]), 5)

        const_hist = compute_histogram([5.0, 5.0, 5.0])
        self.assertEqual(const_hist["counts"], [3])

    def test_profile_dataset(self) -> None:
        ds = Dataset.from_records(
            [
                {"id": 1, "score": 10.0, "region": "us", "active": True},
                {"id": 2, "score": 20.0, "region": "eu", "active": False},
                {"id": 3, "score": None, "region": "us", "active": True},
                {"id": 4, "score": 40.0, "region": "apac", "active": True},
            ],
            name="users",
        )
        schema = infer_schema(ds)
        self.assertEqual(schema["id"], "int")
        self.assertEqual(schema["score"], "float")
        self.assertEqual(schema["region"], "string")
        self.assertEqual(schema["active"], "bool")

        prof = profile_dataset(ds)
        self.assertEqual(prof["row_count"], 4)
        self.assertEqual(prof["total_nulls"], 1)
        self.assertAlmostEqual(prof["completeness"], 15 / 16, places=4)
        self.assertEqual(prof["columns"]["score"].null_count, 1)
        self.assertAlmostEqual(prof["columns"]["score"].mean or 0.0, 70.0 / 3.0, places=4)


class TestDriftDetection(unittest.TestCase):
    def test_psi_no_drift_vs_significant_drift(self) -> None:
        rng = random.Random(101)
        base = [rng.gauss(100.0, 10.0) for _ in range(400)]
        same = [rng.gauss(100.0, 10.0) for _ in range(400)]
        shifted = [rng.gauss(130.0, 10.0) for _ in range(400)]

        psi_same, _ = compute_psi(base, same, bins=10)
        psi_shift, details = compute_psi(base, shifted, bins=10)
        self.assertLess(psi_same, 0.1)
        self.assertGreater(psi_shift, 0.25)
        self.assertEqual(len(details), 10)

    def test_binned_chi_square(self) -> None:
        chi2, df, p_val = compute_binned_chi_square([50, 50, 50], [50, 50, 50])
        self.assertAlmostEqual(chi2, 0.0)
        self.assertEqual(df, 2)
        self.assertAlmostEqual(p_val, 1.0)

        chi2_diff, _, p_diff = compute_binned_chi_square([90, 5, 5], [10, 45, 45])
        self.assertGreater(chi2_diff, 50.0)
        self.assertLess(p_diff, 0.01)

    def test_detect_drift_dataset(self) -> None:
        rng = random.Random(7)
        base_rows = [
            {"val": rng.gauss(0.0, 1.0), "cat": "a" if i % 2 == 0 else "b"}
            for i in range(200)
        ]
        curr_rows = [
            {"val": rng.gauss(3.5, 1.0), "cat": "c" if i % 2 == 0 else "b"}
            for i in range(200)
        ]
        base_ds = Dataset.from_records(base_rows, name="baseline")
        curr_ds = Dataset.from_records(curr_rows, name="current")
        reports = detect_drift(base_ds, curr_ds, psi_threshold=0.2)

        self.assertIn("val", reports)
        self.assertIn("cat", reports)
        self.assertTrue(reports["val"].is_drifted)
        self.assertEqual(reports["val"].severity, "significant")
        self.assertTrue(reports["cat"].is_drifted)


if __name__ == "__main__":
    unittest.main()
