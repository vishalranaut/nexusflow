"""Dataset schema inference, column profiling, histograms, and drift detection."""

from __future__ import annotations

import math
import re
from collections import Counter
from typing import Any, Sequence

from nexusflow.analytics.stats import compute_descriptive_stats, quantile
from nexusflow.models import ColumnStats, Dataset, DriftReport

_BOOL_TRUE = {"true", "yes", "1", "t", "y"}
_BOOL_FALSE = {"false", "no", "0", "f", "n"}
_DATE_RE = re.compile(
    r"^\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:?\d{2})?)?$"
)


def _is_null(value: Any) -> bool:
    """Return True if value should be treated as missing/null."""
    return value is None or (isinstance(value, str) and value.strip() == "")


def infer_column_type(values: Sequence[Any]) -> str:
    """Infer semantic data type ('int', 'float', 'bool', 'datetime', 'string', 'null')."""
    non_null = [v for v in values if not _is_null(v)]
    if not non_null:
        return "null"

    # Check native Python types or string representations
    all_bool = True
    all_int = True
    all_float = True
    all_date = True

    for v in non_null:
        if isinstance(v, bool):
            all_int = False
            all_float = False
            all_date = False
            continue
        if isinstance(v, int):
            all_bool = False
            all_date = False
            continue
        if isinstance(v, float):
            if not math.isfinite(v):
                all_float = False
            all_int = False
            all_bool = False
            all_date = False
            continue

        s = str(v).strip()
        s_lower = s.lower()

        if s_lower not in _BOOL_TRUE and s_lower not in _BOOL_FALSE:
            all_bool = False

        if not _DATE_RE.match(s):
            all_date = False

        # Integer check
        try:
            int(s)
        except ValueError:
            all_int = False

        # Float check
        try:
            f = float(s)
            if not math.isfinite(f):
                all_float = False
        except ValueError:
            all_float = False

    if all_bool and not all_int:
        return "bool"
    if all_int:
        return "int"
    if all_float:
        return "float"
    if all_bool:
        return "bool"
    if all_date:
        return "datetime"
    return "string"


def infer_schema(dataset: Dataset) -> dict[str, str]:
    """Infer column types for every column in a Dataset."""
    return {
        col: infer_column_type(dataset.column_values(col, drop_nulls=False))
        for col in dataset.columns
    }


def classify_cardinality(distinct_count: int, total_non_null: int) -> str:
    """Classify column cardinality into semantic buckets."""
    if total_non_null == 0 or distinct_count == 0:
        return "empty"
    if distinct_count == 1:
        return "constant"
    if distinct_count == 2:
        return "binary"
    ratio = distinct_count / total_non_null
    if distinct_count == total_non_null and total_non_null > 2:
        return "unique"
    if distinct_count <= 20 and ratio < 0.2:
        return "low"
    if ratio >= 0.7:
        return "high"
    return "medium"


def compute_histogram(
    values: Sequence[float],
    bins: int | str = "auto",
) -> dict[str, Any]:
    """Compute equal-width histogram with 'auto' (Freedman-Diaconis/Sturges) or fixed bins."""
    data = [float(v) for v in values if v is not None and math.isfinite(float(v))]
    if not data:
        return {"edges": [], "counts": [], "percentages": [], "bin_count": 0}

    min_v = min(data)
    max_v = max(data)
    n = len(data)

    if min_v == max_v:
        return {
            "edges": [min_v, max_v],
            "counts": [n],
            "percentages": [100.0],
            "bin_count": 1,
        }

    if isinstance(bins, int):
        num_bins = max(1, bins)
    else:
        # Freedman-Diaconis rule with Sturges fallback
        iqr = quantile(data, 0.75) - quantile(data, 0.25)
        if iqr > 0.0:
            width = 2.0 * iqr / (n ** (1.0 / 3.0))
            num_bins = max(1, min(50, int(math.ceil((max_v - min_v) / width))))
        else:
            num_bins = max(1, min(50, int(math.ceil(math.log2(n) + 1))))

    width = (max_v - min_v) / num_bins
    edges = [min_v + i * width for i in range(num_bins)] + [max_v]
    counts = [0] * num_bins

    for val in data:
        if val == max_v:
            idx = num_bins - 1
        else:
            idx = int((val - min_v) / width)
            idx = max(0, min(num_bins - 1, idx))
        counts[idx] += 1

    percentages = [round((c / n) * 100.0, 2) for c in counts]
    return {
        "edges": edges,
        "counts": counts,
        "percentages": percentages,
        "bin_count": num_bins,
    }


def profile_column(
    name: str,
    values: Sequence[Any],
    dtype: str | None = None,
    bins: int | str = "auto",
    top_n: int = 5,
) -> ColumnStats:
    """Profile a single column with type inference, counts, stats, and histogram."""
    inferred_type = dtype or infer_column_type(values)
    non_null = [v for v in values if not _is_null(v)]
    null_count = len(values) - len(non_null)
    count = len(non_null)

    # Normalize hashable keys for distinct/top counts
    freq_counter: Counter[Any] = Counter()
    for v in non_null:
        freq_counter[v if isinstance(v, (int, float, str, bool)) else str(v)] += 1

    distinct_count = len(freq_counter)
    cardinality = classify_cardinality(distinct_count, count)
    top_values = freq_counter.most_common(top_n)
    mode_val = top_values[0][0] if top_values else None

    if inferred_type in {"int", "float"} and count > 0:
        num_vals = []
        for v in non_null:
            try:
                f = float(v)
                if math.isfinite(f):
                    num_vals.append(f)
            except (TypeError, ValueError):
                continue
        if num_vals:
            desc = compute_descriptive_stats(num_vals)
            hist = compute_histogram(num_vals, bins=bins)
            return ColumnStats(
                name=name,
                dtype=inferred_type,
                count=count,
                null_count=null_count,
                distinct_count=distinct_count,
                cardinality=cardinality,
                min_val=desc["min"],
                max_val=desc["max"],
                mean=desc["mean"],
                median=desc["median"],
                std_dev=desc["std_dev"],
                variance=desc["variance"],
                q25=desc["q25"],
                q75=desc["q75"],
                iqr=desc["iqr"],
                skewness=desc["skewness"],
                kurtosis=desc["kurtosis"],
                sum_val=desc["sum"],
                mode=mode_val,
                top_values=top_values,
                histogram=hist,
                percentiles=desc["percentiles"],
            )

    str_vals = [str(v) for v in non_null]
    return ColumnStats(
        name=name,
        dtype=inferred_type,
        count=count,
        null_count=null_count,
        distinct_count=distinct_count,
        cardinality=cardinality,
        min_val=min(str_vals) if str_vals else None,
        max_val=max(str_vals) if str_vals else None,
        mode=mode_val,
        top_values=top_values,
    )


def profile_dataset(
    dataset: Dataset,
    bins: int | str = "auto",
    top_n: int = 5,
) -> dict[str, Any]:
    """Profile all columns in a Dataset and compute dataset-level quality summary."""
    schema = dict(dataset.schema) if dataset.schema else infer_schema(dataset)
    column_profiles: dict[str, ColumnStats] = {}
    total_cells = dataset.row_count * dataset.col_count
    total_nulls = 0

    for col in dataset.columns:
        vals = dataset.column_values(col, drop_nulls=False)
        col_stats = profile_column(
            name=col,
            values=vals,
            dtype=schema.get(col),
            bins=bins,
            top_n=top_n,
        )
        column_profiles[col] = col_stats
        total_nulls += col_stats.null_count

    completeness = (1.0 - (total_nulls / total_cells)) if total_cells > 0 else 1.0
    return {
        "dataset_name": dataset.name,
        "row_count": dataset.row_count,
        "column_count": dataset.col_count,
        "schema": schema,
        "total_nulls": total_nulls,
        "completeness": round(completeness, 6),
        "columns": column_profiles,
    }


def _chi_square_p_value_approx(chi2: float, df: int) -> float:
    """Approximate upper-tail p-value for chi-square(df) via Wilson-Hilferty transform."""
    if df <= 0 or chi2 <= 0.0:
        return 1.0
    # Wilson-Hilferty cube-root normal approximation
    z = ((chi2 / df) ** (1.0 / 3.0) - (1.0 - 2.0 / (9.0 * df))) / math.sqrt(2.0 / (9.0 * df))
    # Standard normal survival function: 0.5 * erfc(z / sqrt(2))
    p = 0.5 * math.erfc(z / math.sqrt(2.0))
    return max(0.0, min(1.0, p))


def compute_psi(
    expected: Sequence[float],
    actual: Sequence[float],
    bins: int = 10,
    eps: float = 1e-4,
) -> tuple[float, list[dict[str, Any]]]:
    """Compute Population Stability Index (PSI) for two numeric distributions."""
    exp_clean = [float(x) for x in expected if math.isfinite(float(x))]
    act_clean = [float(x) for x in actual if math.isfinite(float(x))]
    if not exp_clean or not act_clean:
        raise ValueError("Both expected and actual series must contain finite values")

    # Build quantile-based bin edges from expected distribution
    n_bins = max(2, bins)
    edges = [quantile(exp_clean, i / n_bins) for i in range(n_bins + 1)]
    # Deduplicate non-increasing edges while preserving bounds
    unique_edges = [edges[0]]
    for e in edges[1:]:
        if e > unique_edges[-1]:
            unique_edges.append(e)
    if len(unique_edges) < 2:
        return 0.0, []

    k = len(unique_edges) - 1
    exp_counts = [0] * k
    act_counts = [0] * k

    def _assign_bin(val: float) -> int:
        if val <= unique_edges[0]:
            return 0
        if val >= unique_edges[-1]:
            return k - 1
        for idx in range(k):
            if unique_edges[idx] <= val < unique_edges[idx + 1]:
                return idx
        return k - 1

    for v in exp_clean:
        exp_counts[_assign_bin(v)] += 1
    for v in act_clean:
        act_counts[_assign_bin(v)] += 1

    n_exp = len(exp_clean)
    n_act = len(act_clean)
    psi_total = 0.0
    details: list[dict[str, Any]] = []

    for idx in range(k):
        p_exp = max(eps, exp_counts[idx] / n_exp)
        p_act = max(eps, act_counts[idx] / n_act)
        contrib = (p_act - p_exp) * math.log(p_act / p_exp)
        psi_total += contrib
        details.append(
            {
                "bin": idx,
                "lower": unique_edges[idx],
                "upper": unique_edges[idx + 1],
                "expected_pct": round(p_exp * 100.0, 3),
                "actual_pct": round(p_act * 100.0, 3),
                "psi_contribution": round(contrib, 6),
            }
        )

    return psi_total, details


def compute_binned_chi_square(
    expected_counts: Sequence[int | float],
    actual_counts: Sequence[int | float],
) -> tuple[float, int, float]:
    """Compute chi-square test statistic, degrees of freedom, and approximate p-value."""
    if len(expected_counts) != len(actual_counts):
        raise ValueError("Bin count lengths must match")
    total_exp = float(sum(expected_counts))
    total_act = float(sum(actual_counts))
    if total_exp <= 0 or total_act <= 0:
        return 0.0, 0, 1.0

    chi2 = 0.0
    valid_bins = 0
    for e_raw, a_raw in zip(expected_counts, actual_counts):
        scaled_e = (float(e_raw) / total_exp) * total_act
        if scaled_e > 0.0:
            chi2 += ((float(a_raw) - scaled_e) ** 2) / scaled_e
            valid_bins += 1

    df = max(1, valid_bins - 1)
    p_val = _chi_square_p_value_approx(chi2, df)
    return chi2, df, p_val


def detect_drift(
    baseline: Dataset,
    current: Dataset,
    columns: Sequence[str] | None = None,
    bins: int = 10,
    psi_threshold: float = 0.2,
) -> dict[str, DriftReport]:
    """Detect distribution drift between baseline and current Datasets per column."""
    target_cols = list(columns) if columns is not None else [
        c for c in baseline.columns if c in current.columns
    ]
    reports: dict[str, DriftReport] = {}
    base_schema = baseline.schema or infer_schema(baseline)

    for col in target_cols:
        if col not in baseline.columns or col not in current.columns:
            continue
        col_type = base_schema.get(col, "string")

        if col_type in {"int", "float"}:
            exp_vals = baseline.numeric_values(col)
            act_vals = current.numeric_values(col)
            if not exp_vals or not act_vals:
                continue
            psi_val, details = compute_psi(exp_vals, act_vals, bins=bins)
            exp_counts = [round(d["expected_pct"] * len(exp_vals) / 100.0, 4) for d in details]
            act_counts = [round(d["actual_pct"] * len(act_vals) / 100.0, 4) for d in details]
            chi2, df, p_val = compute_binned_chi_square(exp_counts, act_counts)
        else:
            exp_cat = Counter(str(v) for v in baseline.column_values(col, drop_nulls=True))
            act_cat = Counter(str(v) for v in current.column_values(col, drop_nulls=True))
            categories = sorted(set(exp_cat.keys()) | set(act_cat.keys()))
            if not categories:
                continue
            n_exp = sum(exp_cat.values()) or 1
            n_act = sum(act_cat.values()) or 1
            eps = 1e-4
            psi_val = 0.0
            details = []
            exp_list = []
            act_list = []
            for cat in categories:
                p_exp = max(eps, exp_cat[cat] / n_exp)
                p_act = max(eps, act_cat[cat] / n_act)
                contrib = (p_act - p_exp) * math.log(p_act / p_exp)
                psi_val += contrib
                exp_list.append(exp_cat[cat] + eps)
                act_list.append(act_cat[cat] + eps)
                details.append(
                    {
                        "category": cat,
                        "expected_pct": round(p_exp * 100.0, 3),
                        "actual_pct": round(p_act * 100.0, 3),
                        "psi_contribution": round(contrib, 6),
                    }
                )
            chi2, df, p_val = compute_binned_chi_square(exp_list, act_list)

        if psi_val >= 0.25:
            severity = "significant"
        elif psi_val >= 0.1:
            severity = "moderate"
        else:
            severity = "none"

        reports[col] = DriftReport(
            column=col,
            psi=round(psi_val, 6),
            chi_square=round(chi2, 6),
            p_value_approx=round(p_val, 6),
            degrees_of_freedom=df,
            is_drifted=psi_val >= psi_threshold,
            severity=severity,
            bin_details=details,
        )

    return reports
