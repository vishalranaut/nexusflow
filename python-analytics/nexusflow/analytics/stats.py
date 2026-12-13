"""Statistical analysis, regression, time-series smoothing, and anomaly detection."""

from __future__ import annotations

import math
import statistics
from typing import Any, Sequence

from nexusflow.models import AnomalyPoint, ForecastResult


def _validate_finite_series(values: Sequence[float], min_len: int = 1, name: str = "values") -> list[float]:
    """Convert sequence to list of finite floats and validate minimum length."""
    cleaned: list[float] = []
    for v in values:
        f = float(v)
        if not math.isfinite(f):
            raise ValueError(f"{name} contains non-finite value: {v!r}")
        cleaned.append(f)
    if len(cleaned) < min_len:
        raise ValueError(f"{name} requires at least {min_len} finite values, got {len(cleaned)}")
    return cleaned


def quantile(values: Sequence[float], q: float) -> float:
    """Compute the q-th quantile (0 <= q <= 1) using linear interpolation."""
    if not 0.0 <= q <= 1.0:
        raise ValueError(f"Quantile q must be in [0, 1], got {q}")
    data = sorted(_validate_finite_series(values, min_len=1))
    n = len(data)
    if n == 1:
        return data[0]
    pos = q * (n - 1)
    lo = int(math.floor(pos))
    hi = int(math.ceil(pos))
    if lo == hi:
        return data[lo]
    frac = pos - lo
    return data[lo] * (1.0 - frac) + data[hi] * frac


def percentiles(values: Sequence[float], probs: Sequence[float] = (5, 25, 50, 75, 95, 99)) -> dict[str, float]:
    """Compute named percentiles (0-100 scale) for a numeric sequence."""
    data = sorted(_validate_finite_series(values, min_len=1))
    result: dict[str, float] = {}
    for p in probs:
        if not 0.0 <= p <= 100.0:
            raise ValueError(f"Percentile must be in [0, 100], got {p}")
        label = f"p{int(p)}" if float(p).is_integer() else f"p{p}"
        result[label] = quantile(data, p / 100.0)
    return result


def compute_descriptive_stats(values: Sequence[float], sample: bool = True) -> dict[str, Any]:
    """Compute descriptive statistics including moments, quantiles, and spread."""
    data = _validate_finite_series(values, min_len=1)
    n = len(data)
    mean_val = sum(data) / n
    sorted_data = sorted(data)
    median_val = quantile(sorted_data, 0.5)
    q25 = quantile(sorted_data, 0.25)
    q75 = quantile(sorted_data, 0.75)
    iqr = q75 - q25

    if n > 1:
        sq_diffs = [(x - mean_val) ** 2 for x in data]
        denom = (n - 1) if sample else n
        variance_val = sum(sq_diffs) / denom
        std_dev_val = math.sqrt(variance_val)
    else:
        variance_val = 0.0
        std_dev_val = 0.0

    # Sample skewness (adjusted Fisher-Pearson) and excess kurtosis
    skewness: float | None = None
    kurtosis: float | None = None
    if n >= 3 and std_dev_val > 0.0:
        pop_std = math.sqrt(sum((x - mean_val) ** 2 for x in data) / n)
        if pop_std > 0.0:
            m3 = sum(((x - mean_val) / pop_std) ** 3 for x in data) / n
            skewness = (math.sqrt(n * (n - 1)) / (n - 2)) * m3
            if n >= 4:
                m4 = sum(((x - mean_val) / pop_std) ** 4 for x in data) / n
                kurtosis = ((n - 1) / ((n - 2) * (n - 3))) * ((n + 1) * m4 - 3 * (n - 1))

    try:
        mode_val: float | None = statistics.mode(data)
    except statistics.StatisticsError:
        mode_val = None

    return {
        "count": n,
        "sum": sum(data),
        "min": sorted_data[0],
        "max": sorted_data[-1],
        "range": sorted_data[-1] - sorted_data[0],
        "mean": mean_val,
        "median": median_val,
        "mode": mode_val,
        "variance": variance_val,
        "std_dev": std_dev_val,
        "q25": q25,
        "q75": q75,
        "iqr": iqr,
        "skewness": skewness,
        "kurtosis": kurtosis,
        "percentiles": percentiles(sorted_data),
    }


def covariance(x: Sequence[float], y: Sequence[float], sample: bool = True) -> float:
    """Compute sample (or population) covariance between two equal-length series."""
    xs = _validate_finite_series(x, min_len=2, name="x")
    ys = _validate_finite_series(y, min_len=2, name="y")
    if len(xs) != len(ys):
        raise ValueError(f"Series lengths must match: {len(xs)} != {len(ys)}")
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    denom = (n - 1) if sample else n
    return sum((a - mx) * (b - my) for a, b in zip(xs, ys)) / denom


def pearson_correlation(x: Sequence[float], y: Sequence[float]) -> float:
    """Compute Pearson product-moment correlation coefficient r in [-1, 1]."""
    xs = _validate_finite_series(x, min_len=2, name="x")
    ys = _validate_finite_series(y, min_len=2, name="y")
    if len(xs) != len(ys):
        raise ValueError(f"Series lengths must match: {len(xs)} != {len(ys)}")
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    num = sum((a - mx) * (b - my) for a, b in zip(xs, ys))
    dx = math.sqrt(sum((a - mx) ** 2 for a in xs))
    dy = math.sqrt(sum((b - my) ** 2 for b in ys))
    if dx == 0.0 or dy == 0.0:
        return 0.0
    r = num / (dx * dy)
    return max(-1.0, min(1.0, r))


def _average_ranks(values: Sequence[float]) -> list[float]:
    """Assign 1-based average ranks with proper tie handling."""
    indexed = sorted(enumerate(values), key=lambda item: item[1])
    ranks = [0.0] * len(values)
    i = 0
    n = len(indexed)
    while i < n:
        j = i + 1
        while j < n and indexed[j][1] == indexed[i][1]:
            j += 1
        avg_rank = (i + 1 + j) / 2.0
        for k in range(i, j):
            ranks[indexed[k][0]] = avg_rank
        i = j
    return ranks


def spearman_correlation(x: Sequence[float], y: Sequence[float]) -> float:
    """Compute Spearman rank correlation coefficient rho in [-1, 1]."""
    xs = _validate_finite_series(x, min_len=2, name="x")
    ys = _validate_finite_series(y, min_len=2, name="y")
    if len(xs) != len(ys):
        raise ValueError(f"Series lengths must match: {len(xs)} != {len(ys)}")
    return pearson_correlation(_average_ranks(xs), _average_ranks(ys))


def correlation_matrix(
    columns: dict[str, Sequence[float]],
    method: str = "pearson",
) -> dict[str, dict[str, float]]:
    """Compute pairwise correlation matrix ('pearson' or 'spearman') across named columns."""
    if method not in {"pearson", "spearman"}:
        raise ValueError(f"Unsupported correlation method: {method!r}")
    fn = pearson_correlation if method == "pearson" else spearman_correlation
    names = list(columns.keys())
    matrix: dict[str, dict[str, float]] = {name: {} for name in names}
    for i, c1 in enumerate(names):
        for j in range(i, len(names)):
            c2 = names[j]
            if i == j:
                val = 1.0
            else:
                val = fn(columns[c1], columns[c2])
            matrix[c1][c2] = val
            matrix[c2][c1] = val
    return matrix


def covariance_matrix(columns: dict[str, Sequence[float]], sample: bool = True) -> dict[str, dict[str, float]]:
    """Compute pairwise covariance matrix across equal-length named columns."""
    names = list(columns.keys())
    matrix: dict[str, dict[str, float]] = {name: {} for name in names}
    for i, c1 in enumerate(names):
        for j in range(i, len(names)):
            c2 = names[j]
            val = covariance(columns[c1], columns[c2], sample=sample)
            matrix[c1][c2] = val
            matrix[c2][c1] = val
    return matrix


def ols_linear_regression(x: Sequence[float], y: Sequence[float]) -> dict[str, Any]:
    """Fit ordinary least squares simple linear regression: y = slope * x + intercept."""
    xs = _validate_finite_series(x, min_len=2, name="x")
    ys = _validate_finite_series(y, min_len=2, name="y")
    if len(xs) != len(ys):
        raise ValueError(f"Series lengths must match: {len(xs)} != {len(ys)}")
    n = len(xs)
    mx = sum(xs) / n
    my = sum(ys) / n
    sxx = sum((a - mx) ** 2 for a in xs)
    if sxx == 0.0:
        raise ValueError("Cannot fit OLS regression when x has zero variance")
    sxy = sum((a - mx) * (b - my) for a, b in zip(xs, ys))
    slope = sxy / sxx
    intercept = my - slope * mx

    fitted = [slope * a + intercept for a in xs]
    residuals = [b - f for b, f in zip(ys, fitted)]
    ss_res = sum(r ** 2 for r in residuals)
    ss_tot = sum((b - my) ** 2 for b in ys)
    r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 0.0 else 1.0
    adj_r_squared = (
        1.0 - (1.0 - r_squared) * (n - 1) / (n - 2)
        if n > 2
        else r_squared
    )
    rmse = math.sqrt(ss_res / n)
    std_err = math.sqrt(ss_res / (n - 2)) if n > 2 else 0.0

    return {
        "slope": slope,
        "intercept": intercept,
        "r_squared": r_squared,
        "adj_r_squared": adj_r_squared,
        "rmse": rmse,
        "std_err": std_err,
        "fitted": fitted,
        "residuals": residuals,
    }


def _solve_linear_system(a: list[list[float]], b: list[float]) -> list[float]:
    """Solve Ax = b using Gaussian elimination with partial pivoting."""
    n = len(b)
    aug = [list(a[i]) + [b[i]] for i in range(n)]

    for col in range(n):
        pivot_row = max(range(col, n), key=lambda r: abs(aug[r][col]))
        if abs(aug[pivot_row][col]) < 1e-12:
            raise ValueError("Singular or ill-conditioned design matrix in polynomial regression")
        if pivot_row != col:
            aug[col], aug[pivot_row] = aug[pivot_row], aug[col]

        pivot = aug[col][col]
        for j in range(col, n + 1):
            aug[col][j] /= pivot

        for row in range(n):
            if row == col:
                continue
            factor = aug[row][col]
            if factor != 0.0:
                for j in range(col, n + 1):
                    aug[row][j] -= factor * aug[col][j]

    return [aug[i][n] for i in range(n)]


def polynomial_regression(x: Sequence[float], y: Sequence[float], degree: int = 2) -> dict[str, Any]:
    """Fit polynomial regression y = c0 + c1*x + ... + cd*x^d via normal equations."""
    if degree < 1:
        raise ValueError(f"Polynomial degree must be >= 1, got {degree}")
    xs = _validate_finite_series(x, min_len=degree + 1, name="x")
    ys = _validate_finite_series(y, min_len=degree + 1, name="y")
    if len(xs) != len(ys):
        raise ValueError(f"Series lengths must match: {len(xs)} != {len(ys)}")

    n = len(xs)
    m = degree + 1
    # Precompute power sums for normal equations
    power_sums = [sum(xi ** p for xi in xs) for p in range(2 * degree + 1)]
    xtx = [[power_sums[i + j] for j in range(m)] for i in range(m)]
    xty = [sum((xi ** i) * yi for xi, yi in zip(xs, ys)) for i in range(m)]

    coeffs = _solve_linear_system(xtx, xty)

    def _eval(val: float) -> float:
        return sum(c * (val ** p) for p, c in enumerate(coeffs))

    fitted = [_eval(xi) for xi in xs]
    residuals = [yi - fi for yi, fi in zip(ys, fitted)]
    ss_res = sum(r ** 2 for r in residuals)
    my = sum(ys) / n
    ss_tot = sum((yi - my) ** 2 for yi in ys)
    r_squared = 1.0 - (ss_res / ss_tot) if ss_tot > 0.0 else 1.0
    rmse = math.sqrt(ss_res / n)

    return {
        "degree": degree,
        "coefficients": coeffs,  # [c0, c1, ..., cd]
        "r_squared": r_squared,
        "rmse": rmse,
        "fitted": fitted,
        "residuals": residuals,
    }


def simple_moving_average(values: Sequence[float], window: int = 3) -> list[float | None]:
    """Compute trailing Simple Moving Average (SMA); positions before window-1 are None."""
    if window < 1:
        raise ValueError(f"Window must be >= 1, got {window}")
    data = _validate_finite_series(values, min_len=1)
    result: list[float | None] = []
    running_sum = 0.0
    for i, val in enumerate(data):
        running_sum += val
        if i >= window:
            running_sum -= data[i - window]
        if i + 1 >= window:
            result.append(running_sum / window)
        else:
            result.append(None)
    return result


def exponential_moving_average(values: Sequence[float], alpha: float = 0.3) -> list[float]:
    """Compute Exponential Moving Average (EMA) with smoothing factor alpha in (0, 1]."""
    if not 0.0 < alpha <= 1.0:
        raise ValueError(f"Alpha must be in (0, 1], got {alpha}")
    data = _validate_finite_series(values, min_len=1)
    ema = [data[0]]
    for val in data[1:]:
        ema.append(alpha * val + (1.0 - alpha) * ema[-1])
    return ema


def _error_metrics(actual: Sequence[float], fitted: Sequence[float]) -> tuple[list[float], float, float, float | None]:
    """Compute residuals, MAE, RMSE, and optional MAPE."""
    residuals = [a - f for a, f in zip(actual, fitted)]
    n = len(residuals)
    mae = sum(abs(r) for r in residuals) / n
    rmse = math.sqrt(sum(r ** 2 for r in residuals) / n)
    non_zero = [(a, r) for a, r in zip(actual, residuals) if abs(a) > 1e-12]
    mape = (
        (sum(abs(r / a) for a, r in non_zero) / len(non_zero)) * 100.0
        if non_zero
        else None
    )
    return residuals, mae, rmse, mape


def holt_winters_double(
    values: Sequence[float],
    horizon: int = 5,
    alpha: float = 0.4,
    beta: float = 0.2,
    confidence_z: float = 1.96,
) -> ForecastResult:
    """Forecast using Holt's double exponential smoothing (level + linear trend)."""
    if horizon < 1:
        raise ValueError(f"Horizon must be >= 1, got {horizon}")
    if not 0.0 < alpha <= 1.0:
        raise ValueError(f"Alpha must be in (0, 1], got {alpha}")
    if not 0.0 <= beta <= 1.0:
        raise ValueError(f"Beta must be in [0, 1], got {beta}")

    data = _validate_finite_series(values, min_len=2)
    level = data[0]
    trend = data[1] - data[0]
    fitted = [data[0]]

    for val in data[1:]:
        forecast_step = level + trend
        fitted.append(forecast_step)
        new_level = alpha * val + (1.0 - alpha) * (level + trend)
        new_trend = beta * (new_level - level) + (1.0 - beta) * trend
        level, trend = new_level, new_trend

    residuals, mae, rmse, mape = _error_metrics(data, fitted)
    forecast = [level + h * trend for h in range(1, horizon + 1)]
    lower = [f - confidence_z * rmse * math.sqrt(h) for h, f in enumerate(forecast, start=1)]
    upper = [f + confidence_z * rmse * math.sqrt(h) for h, f in enumerate(forecast, start=1)]

    return ForecastResult(
        method="holt_double",
        horizon=horizon,
        fitted=fitted,
        forecast=forecast,
        residuals=residuals,
        mae=mae,
        rmse=rmse,
        mape=mape,
        params={"alpha": alpha, "beta": beta, "final_level": level, "final_trend": trend},
        lower_bound=lower,
        upper_bound=upper,
    )


def linear_trend_forecast(
    values: Sequence[float],
    horizon: int = 5,
    confidence_z: float = 1.96,
) -> ForecastResult:
    """Forecast future steps using OLS linear trend over time index 0..n-1."""
    if horizon < 1:
        raise ValueError(f"Horizon must be >= 1, got {horizon}")
    data = _validate_finite_series(values, min_len=2)
    n = len(data)
    xs = list(range(n))
    reg = ols_linear_regression(xs, data)
    slope = reg["slope"]
    intercept = reg["intercept"]
    fitted = reg["fitted"]
    residuals, mae, rmse, mape = _error_metrics(data, fitted)
    forecast = [slope * (n + h - 1) + intercept for h in range(1, horizon + 1)]
    lower = [f - confidence_z * rmse for f in forecast]
    upper = [f + confidence_z * rmse for f in forecast]

    return ForecastResult(
        method="linear_trend",
        horizon=horizon,
        fitted=fitted,
        forecast=forecast,
        residuals=residuals,
        mae=mae,
        rmse=rmse,
        mape=mape,
        params={"slope": slope, "intercept": intercept, "r_squared": reg["r_squared"]},
        lower_bound=lower,
        upper_bound=upper,
    )


def detect_anomalies_zscore(
    values: Sequence[float],
    threshold: float = 3.0,
) -> list[AnomalyPoint]:
    """Detect anomalies where |z-score| > threshold."""
    if threshold <= 0:
        raise ValueError(f"Threshold must be > 0, got {threshold}")
    data = _validate_finite_series(values, min_len=2)
    mean_val = sum(data) / len(data)
    std_val = math.sqrt(sum((x - mean_val) ** 2 for x in data) / (len(data) - 1))
    if std_val == 0.0:
        return []
    anomalies: list[AnomalyPoint] = []
    for idx, val in enumerate(data):
        z = abs(val - mean_val) / std_val
        if z > threshold:
            anomalies.append(
                AnomalyPoint(
                    index=idx,
                    value=val,
                    score=z,
                    method="zscore",
                    threshold=threshold,
                    label="high" if val > mean_val else "low",
                    context={"mean": mean_val, "std_dev": std_val},
                )
            )
    return anomalies


def detect_anomalies_iqr(
    values: Sequence[float],
    factor: float = 1.5,
) -> list[AnomalyPoint]:
    """Detect anomalies outside [Q1 - factor*IQR, Q3 + factor*IQR]."""
    if factor <= 0:
        raise ValueError(f"IQR factor must be > 0, got {factor}")
    data = _validate_finite_series(values, min_len=4)
    q1 = quantile(data, 0.25)
    q3 = quantile(data, 0.75)
    iqr = q3 - q1
    lower = q1 - factor * iqr
    upper = q3 + factor * iqr
    anomalies: list[AnomalyPoint] = []
    for idx, val in enumerate(data):
        if val < lower or val > upper:
            dist = (lower - val) if val < lower else (val - upper)
            score = (dist / iqr) if iqr > 0 else dist
            anomalies.append(
                AnomalyPoint(
                    index=idx,
                    value=val,
                    score=score,
                    method="iqr",
                    threshold=factor,
                    label="high" if val > upper else "low",
                    context={"q1": q1, "q3": q3, "iqr": iqr, "lower": lower, "upper": upper},
                )
            )
    return anomalies


def detect_anomalies_mad(
    values: Sequence[float],
    threshold: float = 3.5,
) -> list[AnomalyPoint]:
    """Detect anomalies using Modified Z-Score based on Median Absolute Deviation (MAD)."""
    if threshold <= 0:
        raise ValueError(f"MAD threshold must be > 0, got {threshold}")
    data = _validate_finite_series(values, min_len=3)
    med = quantile(data, 0.5)
    abs_devs = [abs(x - med) for x in data]
    mad = quantile(abs_devs, 0.5)
    if mad == 0.0:
        return []
    # 0.6745 is the 0.75th quantile of standard normal distribution
    scale = 0.6745
    anomalies: list[AnomalyPoint] = []
    for idx, val in enumerate(data):
        mod_z = scale * abs(val - med) / mad
        if mod_z > threshold:
            anomalies.append(
                AnomalyPoint(
                    index=idx,
                    value=val,
                    score=mod_z,
                    method="mad",
                    threshold=threshold,
                    label="high" if val > med else "low",
                    context={"median": med, "mad": mad},
                )
            )
    return anomalies


def detect_anomalies_rolling(
    values: Sequence[float],
    window: int = 10,
    threshold: float = 2.5,
) -> list[AnomalyPoint]:
    """Detect local anomalies using trailing rolling window mean and standard deviation."""
    if window < 3:
        raise ValueError(f"Rolling window must be >= 3, got {window}")
    if threshold <= 0:
        raise ValueError(f"Threshold must be > 0, got {threshold}")
    data = _validate_finite_series(values, min_len=window + 1)
    anomalies: list[AnomalyPoint] = []
    for idx in range(window, len(data)):
        win_slice = data[idx - window : idx]
        w_mean = sum(win_slice) / window
        w_std = math.sqrt(sum((x - w_mean) ** 2 for x in win_slice) / (window - 1))
        if w_std == 0.0:
            continue
        val = data[idx]
        z = abs(val - w_mean) / w_std
        if z > threshold:
            anomalies.append(
                AnomalyPoint(
                    index=idx,
                    value=val,
                    score=z,
                    method="rolling_zscore",
                    threshold=threshold,
                    label="high" if val > w_mean else "low",
                    context={"window": window, "rolling_mean": w_mean, "rolling_std": w_std},
                )
            )
    return anomalies
