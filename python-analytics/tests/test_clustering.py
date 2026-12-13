"""Unit tests for nexusflow.analytics.clustering."""

from __future__ import annotations

import random
import unittest

from nexusflow.analytics.clustering import (
    cosine_distance,
    elbow_method,
    euclidean_distance,
    kmeans_fit,
    manhattan_distance,
    minmax_scale_features,
    silhouette_score,
    standardize_features,
)


class TestDistancesAndScaling(unittest.TestCase):
    def test_distance_metrics(self) -> None:
        a = [0.0, 0.0]
        b = [3.0, 4.0]
        self.assertAlmostEqual(euclidean_distance(a, b), 5.0)
        self.assertAlmostEqual(manhattan_distance(a, b), 7.0)
        self.assertAlmostEqual(cosine_distance([1.0, 0.0], [0.0, 1.0]), 1.0)
        self.assertAlmostEqual(cosine_distance([2.0, 0.0], [4.0, 0.0]), 0.0)

    def test_scaling(self) -> None:
        pts = [[10.0, 1.0], [20.0, 2.0], [30.0, 3.0]]
        std = standardize_features(pts)
        self.assertAlmostEqual(sum(p[0] for p in std), 0.0)
        mm = minmax_scale_features(pts)
        self.assertAlmostEqual(mm[0][0], 0.0)
        self.assertAlmostEqual(mm[2][0], 1.0)


class TestKMeansAndEvaluation(unittest.TestCase):
    def _make_blobs(self) -> list[list[float]]:
        rng = random.Random(123)
        centers = [(0.0, 0.0), (20.0, 20.0), (0.0, 20.0)]
        pts: list[list[float]] = []
        for cx, cy in centers:
            for _ in range(25):
                pts.append([cx + rng.gauss(0.0, 0.6), cy + rng.gauss(0.0, 0.6)])
        return pts

    def test_kmeans_pp_well_separated_clusters(self) -> None:
        pts = self._make_blobs()
        res = kmeans_fit(pts, k=3, metric="euclidean", seed=42)
        self.assertEqual(res.k, 3)
        self.assertTrue(res.converged)
        self.assertEqual(sum(res.cluster_sizes.values()), 75)
        self.assertGreater(res.silhouette_score, 0.85)
        self.assertLess(res.inertia, 120.0)

    def test_kmeans_manhattan_and_cosine(self) -> None:
        pts = self._make_blobs()
        res_man = kmeans_fit(pts, k=3, metric="manhattan", seed=7)
        self.assertEqual(len(res_man.assignments), 75)
        self.assertGreater(res_man.silhouette_score, 0.8)

        cos_pts = [[1.0, 0.1], [1.0, 0.2], [0.1, 1.0], [0.2, 1.0]]
        res_cos = kmeans_fit(cos_pts, k=2, metric="cosine", seed=7)
        self.assertEqual(len(set(res_cos.assignments)), 2)

    def test_silhouette_single_cluster_returns_zero(self) -> None:
        pts = [[0.0, 0.0], [1.0, 1.0], [2.0, 2.0]]
        self.assertEqual(silhouette_score(pts, [0, 0, 0]), 0.0)

    def test_elbow_method(self) -> None:
        pts = self._make_blobs()
        elbow = elbow_method(pts, k_range=[1, 2, 3, 4, 5], seed=42)
        self.assertEqual(len(elbow["scores"]), 5)
        self.assertIn(elbow["suggested_k"], {2, 3})
        self.assertEqual(elbow["best_result"].k, elbow["suggested_k"])


if __name__ == "__main__":
    unittest.main()
