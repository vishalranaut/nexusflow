"""Unit tests for nexusflow.analytics.stats."""

from __future__ import annotations

import math
import unittest

from nexusflow.analytics.stats import (
    compute_descriptive_stats,
    correlation_matrix,
    covariance,
    covariance_matrix,
    detect_anomalies_iqr,
    detect_anomalies_mad,
    detect_anomalies_rolling,
    detect_anomalies_zscore,
    exponential_moving_average,
    holt_winters_double,
    linear_trend_forecast,
    ols_linear_regression,
    pearson_correlation,
    percentiles,
    polynomial_regression,
    quantile,
    simple_moving_average,
    spearman_correlation,
)


class TestDescriptiveStats(unittest.TestCase):
    def test_quantile_and_percentiles(self) -> None:
        data = [10.0, 20.0, 30.0, 40.0, 50.0]
        self.assertAlmostEqual(quantile(data, 0.0), 10.0)
        self.assertAlmostEqual(quantile(data, 0.5), 30.0)
        self.assertAlmostEqual(quantile(data, 1.0), 50.0)
        self.assertAlmostEqual(quantile(data, 0.25), 20.0)
        pct = percentiles(data, probs=(25, 50, 75))
        self.assertEqual(pct, {"p25": 20.0, "p50": 30.0, "p75": 40.0})

    def test_quantile_validation(self) -> None:
        with self.assertRaises(ValueError):
            quantile([1.0, 2.0], 1.5)
        with self.assertRaises(ValueError):
            quantile([], 0.5)
        with self.assertRaises(ValueError):
            quantile([1.0, float("nan")], 0.5)

    def test_compute_descriptive_stats(self) -> None:
        data = [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]
        stats = compute_descriptive_stats(data, sample=False)
        self.assertEqual(stats["count"], 8)
        self.assertAlmostEqual(stats["mean"], 5.0)
        self.assertAlmostEqual(stats["median"], 4.5)
        self.assertAlmostEqual(stats["variance"], 4.0)
        self.assertAlmostEqual(stats["std_dev"], 2.0)
        self.assertEqual(stats["mode"], 4.0)
        self.assertIsNotNone(stats["skewness"])
        self.assertIsNotNone(stats["kurtosis"])

    def test_single_element_stats(self) -> None:
        stats = compute_descriptive_stats([42.0])
        self.assertEqual(stats["count"], 1)
        self.assertEqual(stats["std_dev"], 0.0)
        self.assertIsNone(stats["skewness"])


class TestCorrelationAndCovariance(unittest.TestCase):
    def test_pearson_and_covariance(self) -> None:
        x = [1.0, 2.0, 3.0, 4.0, 5.0]
        y = [2.0, 4.0, 6.0, 8.0, 10.0]
        self.assertAlmostEqual(pearson_correlation(x, y), 1.0)
        self.assertAlmostEqual(pearson_correlation(x, [-v for v in y]), -1.0)
        self.assertAlmostEqual(covariance(x, y), 5.0)

    def test_spearman_with_ties(self) -> None:
        x = [1.0, 2.0, 2.0, 4.0, 5.0]
        y = [10.0, 20.0, 20.0, 40.0, 50.0]
        self.assertAlmostEqual(spearman_correlation(x, y), 1.0)

        # Monotonic non-linear relationship
        xs = [1.0, 2.0, 3.0, 4.0, 5.0]
        ys = [math.exp(v) for v in xs]
        self.assertAlmostEqual(spearman_correlation(xs, ys), 1.0)

    def test_matrices(self) -> None:
        cols = {"a": [1.0, 2.0, 3.0], "b": [2.0, 4.0, 6.0], "c": [3.0, 2.0, 1.0]}
        c_mat = correlation_matrix(cols, method="pearson")
        self.assertAlmostEqual(c_mat["a"]["b"], 1.0)
        self.assertAlmostEqual(c_mat["a"]["c"], -1.0)
        cov_mat = covariance_matrix(cols)
        self.assertAlmostEqual(cov_mat["a"]["a"], 1.0)
        with self.assertRaises(ValueError):
            correlation_matrix(cols, method="kendall")


class TestRegressionAndForecasting(unittest.TestCase):
    def test_ols_linear_regression(self) -> None:
        xs = [0.0, 1.0, 2.0, 3.0, 4.0]
        ys = [1.0, 3.0, 5.0, 7.0, 9.0]
        res = ols_linear_regression(xs, ys)
        self.assertAlmostEqual(res["slope"], 2.0)
        self.assertAlmostEqual(res["intercept"], 1.0)
        self.assertAlmostEqual(res["r_squared"], 1.0)
        self.assertAlmostEqual(res["rmse"], 0.0)

    def test_polynomial_regression(self) -> None:
        xs = [-2.0, -1.0, 0.0, 1.0, 2.0, 3.0]
        ys = [1.0 + 2.0 * x + 3.0 * (x ** 2) for x in xs]
        res = polynomial_regression(xs, ys, degree=2)
        c0, c1, c2 = res["coefficients"]
        self.assertAlmostEqual(c0, 1.0, places=5)
        self.assertAlmostEqual(c1, 2.0, places=5)
        self.assertAlmostEqual(c2, 3.0, places=5)
        self.assertAlmostEqual(res["r_squared"], 1.0, places=6)

    def test_sma_and_ema(self) -> None:
        vals = [1.0, 2.0, 3.0, 4.0, 5.0]
        sma = simple_moving_average(vals, window=3)
        self.assertEqual(sma[:2], [None, None])
        self.assertAlmostEqual(sma[2], 2.0)
        self.assertAlmostEqual(sma[4], 4.0)

        ema = exponential_moving_average(vals, alpha=0.5)
        self.assertEqual(len(ema), 5)
        self.assertAlmostEqual(ema[0], 1.0)
        self.assertAlmostEqual(ema[1], 1.5)

    def test_holt_winters_double_and_linear_forecast(self) -> None:
        series = [10.0, 12.0, 14.0, 16.0, 18.0, 20.0]
        hw = holt_winters_double(series, horizon=3, alpha=0.8, beta=0.5)
        self.assertEqual(hw.horizon, 3)
        self.assertEqual(len(hw.forecast), 3)
        self.assertGreater(hw.forecast[0], 20.0)
        self.assertLess(hw.rmse, 1.0)

        lf = linear_trend_forecast(series, horizon=2)
        self.assertAlmostEqual(lf.forecast[0], 22.0, places=5)
        self.assertAlmostEqual(lf.forecast[1], 24.0, places=5)


class TestAnomalyDetection(unittest.TestCase):
    def test_zscore_iqr_mad(self) -> None:
        series = [10.0, 10.2, 9.8, 10.1, 9.9, 10.0, 10.3, 9.7, 10.0, 45.0]
        z_anoms = detect_anomalies_zscore(series, threshold=2.0)
        self.assertEqual(len(z_anoms), 1)
        self.assertEqual(z_anoms[0].index, 9)
        self.assertEqual(z_anoms[0].label, "high")

        iqr_anoms = detect_anomalies_iqr(series, factor=1.5)
        self.assertTrue(any(a.index == 9 for a in iqr_anoms))

        mad_anoms = detect_anomalies_mad(series, threshold=3.5)
        self.assertTrue(any(a.index == 9 for a in mad_anoms))

    def test_rolling_anomaly_detection(self) -> None:
        series = [10.0, 10.1, 9.9, 10.0, 10.2, 9.8, 50.0, 10.1, 10.0, 9.9]
        anoms = detect_anomalies_rolling(series, window=5, threshold=3.0)
        self.assertTrue(any(a.index == 6 for a in anoms))

    def test_constant_series_no_anomalies(self) -> None:
        const = [5.0] * 10
        self.assertEqual(detect_anomalies_zscore(const), [])
        self.assertEqual(detect_anomalies_iqr(const), [])
        self.assertEqual(detect_anomalies_mad(const), [])
        self.assertEqual(detect_anomalies_rolling(const, window=4), [])

    def test_error_handling_on_invalid_inputs(self) -> None:
        with self.assertRaises(ValueError):
            ols_linear_regression([1.0, 1.0, 1.0], [2.0, 3.0, 4.0])
        with self.assertRaises(ValueError):
            polynomial_regression([1.0, 2.0], [3.0, 4.0], degree=0)
        with self.assertRaises(ValueError):
            holt_winters_double([1.0, 2.0, 3.0], horizon=0)
        with self.assertRaises(ValueError):
            holt_winters_double([1.0, 2.0, 3.0], alpha=1.5)
        with self.assertRaises(ValueError):
            simple_moving_average([1.0, 2.0], window=0)
        with self.assertRaises(ValueError):
            exponential_moving_average([1.0, 2.0], alpha=0.0)
        with self.assertRaises(ValueError):
            pearson_correlation([1.0, 2.0], [1.0, 2.0, 3.0])


if __name__ == "__main__":
    unittest.main()
