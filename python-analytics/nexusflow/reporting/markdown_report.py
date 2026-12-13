"""Markdown and standalone HTML report generation for NexusFlow analytics."""

from __future__ import annotations

import html
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from nexusflow.models import (
    AnomalyPoint,
    BenchmarkReport,
    ClusterResult,
    ColumnStats,
    DriftReport,
    ForecastResult,
    PipelineRunResult,
)


@dataclass
class ReportData:
    """Container aggregating any combination of NexusFlow analytics outputs."""

    title: str = "NexusFlow Analytics Report"
    subtitle: str = ""
    generated_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    )
    profile: dict[str, Any] | None = None
    anomalies: list[AnomalyPoint] = field(default_factory=list)
    anomaly_column: str | None = None
    cluster_result: ClusterResult | None = None
    forecast_result: ForecastResult | None = None
    drift_reports: dict[str, DriftReport] = field(default_factory=dict)
    dag_run: PipelineRunResult | None = None
    benchmark: BenchmarkReport | None = None
    notes: list[str] = field(default_factory=list)


def _fmt_num(val: Any, decimals: int = 4) -> str:
    """Format numeric or optional values cleanly for display."""
    if val is None:
        return "-"
    if isinstance(val, bool):
        return str(val)
    if isinstance(val, int):
        return f"{val:,}"
    if isinstance(val, float):
        if abs(val) >= 1e6 or (0 < abs(val) < 1e-4):
            return f"{val:.4e}"
        return f"{val:.{decimals}f}"
    return str(val)


def _ascii_bar(ratio: float, width: int = 16) -> str:
    """Render a compact ASCII bar for Markdown tables/sections."""
    clamped = max(0.0, min(1.0, ratio))
    filled = int(round(clamped * width))
    return "█" * filled + "░" * (width - filled)


def generate_markdown_report(data: ReportData) -> str:
    """Render a comprehensive GitHub-flavored Markdown report from ReportData."""
    lines: list[str] = [f"# {data.title}", ""]
    if data.subtitle:
        lines.extend([f"*{data.subtitle}*", ""])
    lines.extend([f"**Generated:** {data.generated_at}", ""])

    # Executive Summary
    lines.extend(["## Executive Summary", ""])
    if data.profile:
        lines.append(
            f"- **Dataset:** `{data.profile.get('dataset_name', 'unknown')}` "
            f"({data.profile.get('row_count', 0):,} rows × "
            f"{data.profile.get('column_count', 0)} columns, "
            f"completeness `{_fmt_num(data.profile.get('completeness', 1.0) * 100, 2)}%`)"
        )
    if data.anomalies:
        col_label = f" on `{data.anomaly_column}`" if data.anomaly_column else ""
        lines.append(f"- **Anomalies Detected{col_label}:** {len(data.anomalies)}")
    if data.cluster_result:
        lines.append(
            f"- **Clustering:** `k={data.cluster_result.k}` ({data.cluster_result.metric}), "
            f"silhouette `{_fmt_num(data.cluster_result.silhouette_score)}`, "
            f"inertia `{_fmt_num(data.cluster_result.inertia, 2)}`"
        )
    if data.forecast_result:
        lines.append(
            f"- **Forecast (`{data.forecast_result.method}`):** "
            f"horizon `{data.forecast_result.horizon}`, RMSE `{_fmt_num(data.forecast_result.rmse)}`"
        )
    if data.drift_reports:
        drifted = sum(1 for r in data.drift_reports.values() if r.is_drifted)
        lines.append(f"- **Drift Check:** {drifted}/{len(data.drift_reports)} columns drifted")
    if data.dag_run:
        lines.append(
            f"- **Pipeline `{data.dag_run.pipeline_name}`:** `{data.dag_run.status}` "
            f"in `{_fmt_num(data.dag_run.total_duration_ms, 2)} ms`"
        )
    if data.benchmark:
        lines.append(
            f"- **Benchmark `{data.benchmark.suite_name}`:** "
            f"{len(data.benchmark.metrics)} workloads in `{_fmt_num(data.benchmark.total_duration_ms, 2)} ms`"
        )
    lines.append("")

    # Dataset Profile
    if data.profile and data.profile.get("columns"):
        lines.extend(["## Dataset Profile", ""])
        lines.append("| Column | Type | Count | Nulls | Distinct | Cardinality | Mean | Std Dev | Min | Max |")
        lines.append("| --- | --- | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |")
        cols: dict[str, ColumnStats | dict[str, Any]] = data.profile["columns"]
        for col_name, col_obj in cols.items():
            c = col_obj.to_dict() if isinstance(col_obj, ColumnStats) else col_obj
            lines.append(
                f"| `{col_name}` | {c.get('dtype', '')} | {c.get('count', 0)} | "
                f"{c.get('null_count', 0)} | {c.get('distinct_count', 0)} | "
                f"{c.get('cardinality', '')} | {_fmt_num(c.get('mean'), 3)} | "
                f"{_fmt_num(c.get('std_dev'), 3)} | {_fmt_num(c.get('min_val'), 3)} | "
                f"{_fmt_num(c.get('max_val'), 3)} |"
            )
        lines.append("")

        # Histograms for numeric columns
        for col_name, col_obj in cols.items():
            hist = col_obj.histogram if isinstance(col_obj, ColumnStats) else col_obj.get("histogram")
            if hist and hist.get("counts"):
                lines.extend([f"### Histogram: `{col_name}`", ""])
                counts = hist["counts"]
                edges = hist["edges"]
                max_c = max(counts) or 1
                for idx, cnt in enumerate(counts):
                    lo = _fmt_num(edges[idx], 2)
                    hi = _fmt_num(edges[idx + 1], 2)
                    bar = _ascii_bar(cnt / max_c)
                    lines.append(f"- `[{lo}, {hi}]`: {bar} `{cnt}` ({hist['percentages'][idx]}%)")
                lines.append("")

    # Anomalies
    if data.anomalies:
        lines.extend(["## Anomaly Detection", ""])
        lines.append("| Index | Value | Score | Method | Threshold | Label |")
        lines.append("| ---: | ---: | ---: | --- | ---: | --- |")
        for pt in data.anomalies[:50]:
            lines.append(
                f"| {pt.index} | {_fmt_num(pt.value)} | {_fmt_num(pt.score, 3)} | "
                f"{pt.method} | {_fmt_num(pt.threshold, 2)} | {pt.label} |"
            )
        lines.append("")

    # Clustering
    if data.cluster_result:
        cr = data.cluster_result
        lines.extend(["## Clustering Summary", ""])
        lines.append(
            f"- **k:** {cr.k} | **Metric:** {cr.metric} | **Converged:** {cr.converged} "
            f"({cr.iterations} iterations)"
        )
        lines.append(f"- **Inertia:** {_fmt_num(cr.inertia, 4)} | **Silhouette Score:** {_fmt_num(cr.silhouette_score, 4)}")
        lines.append("")
        lines.append("| Cluster | Size | Centroid |")
        lines.append("| ---: | ---: | --- |")
        for cid, size in sorted(cr.cluster_sizes.items()):
            centroid_str = ", ".join(_fmt_num(x, 3) for x in cr.centroids[cid])
            lines.append(f"| {cid} | {size} | `[{centroid_str}]` |")
        lines.append("")

    # Forecast
    if data.forecast_result:
        fr = data.forecast_result
        lines.extend(["## Time-Series Forecast", ""])
        lines.append(
            f"- **Method:** `{fr.method}` | **MAE:** {_fmt_num(fr.mae)} | "
            f"**RMSE:** {_fmt_num(fr.rmse)} | **MAPE:** {_fmt_num(fr.mape, 2)}%"
        )
        lines.append("")
        lines.append("| Step | Forecast | Lower Bound | Upper Bound |")
        lines.append("| ---: | ---: | ---: | ---: |")
        for step, val in enumerate(fr.forecast, start=1):
            lo = fr.lower_bound[step - 1] if step - 1 < len(fr.lower_bound) else None
            hi = fr.upper_bound[step - 1] if step - 1 < len(fr.upper_bound) else None
            lines.append(f"| +{step} | {_fmt_num(val)} | {_fmt_num(lo)} | {_fmt_num(hi)} |")
        lines.append("")

    # Drift
    if data.drift_reports:
        lines.extend(["## Distribution Drift", ""])
        lines.append("| Column | PSI | Chi-Square | p-value (approx) | Severity | Drifted |")
        lines.append("| --- | ---: | ---: | ---: | --- | --- |")
        for col_name, dr in data.drift_reports.items():
            lines.append(
                f"| `{col_name}` | {_fmt_num(dr.psi)} | {_fmt_num(dr.chi_square, 3)} | "
                f"{_fmt_num(dr.p_value_approx)} | {dr.severity} | {dr.is_drifted} |"
            )
        lines.append("")

    # DAG Run
    if data.dag_run:
        run = data.dag_run
        lines.extend(["## DAG Pipeline Execution", ""])
        lines.append(
            f"- **Pipeline:** `{run.pipeline_name}` | **Status:** `{run.status}` | "
            f"**Duration:** {_fmt_num(run.total_duration_ms, 2)} ms"
        )
        lines.append("")
        lines.append("| Task ID | Status | Attempts | Duration (ms) | Error |")
        lines.append("| --- | --- | ---: | ---: | --- |")
        max_dur = max((r.duration_ms for r in run.task_results.values()), default=1.0) or 1.0
        for tid in run.execution_order or list(run.task_results.keys()):
            tr = run.task_results[tid]
            bar = _ascii_bar(tr.duration_ms / max_dur, width=10)
            err = tr.error or "-"
            lines.append(
                f"| `{tr.task_id}` | {tr.status} | {tr.attempts} | "
                f"{_fmt_num(tr.duration_ms, 2)} `{bar}` | {err} |"
            )
        lines.append("")

    # Benchmarks
    if data.benchmark:
        bm = data.benchmark
        lines.extend(["## Benchmark Report", ""])
        lines.append("| Workload | Iterations | Mean (ms) | P95 (ms) | Min (ms) | Max (ms) | Throughput (ops/s) |")
        lines.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for m in bm.metrics:
            lines.append(
                f"| `{m.name}` | {m.iterations} | {_fmt_num(m.mean_ms, 3)} | "
                f"{_fmt_num(m.p95_ms, 3)} | {_fmt_num(m.min_ms, 3)} | "
                f"{_fmt_num(m.max_ms, 3)} | {_fmt_num(m.throughput_ops_sec, 1)} |"
            )
        lines.append("")

    if data.notes:
        lines.extend(["## Notes", ""])
        for note in data.notes:
            lines.append(f"- {note}")
        lines.append("")

    return "\n".join(lines)


def _svg_bar_chart(labels: list[str], values: list[float], title: str, color: str = "#3b82f6") -> str:
    """Render a compact inline SVG horizontal bar chart."""
    if not values:
        return ""
    max_v = max(values) or 1.0
    row_h = 24
    width = 540
    height = len(values) * row_h + 36
    bars: list[str] = [
        f'<svg viewBox="0 0 {width} {height}" class="chart" role="img" aria-label="{html.escape(title)}">',
        f'<text x="0" y="18" font-size="13" font-weight="600" fill="#1e293b">{html.escape(title)}</text>',
    ]
    for i, (lbl, val) in enumerate(zip(labels, values)):
        y = 28 + i * row_h
        bar_w = max(2.0, (val / max_v) * 280.0)
        bars.append(
            f'<text x="0" y="{y + 15}" font-size="11" fill="#475569">{html.escape(lbl[:22])}</text>'
        )
        bars.append(
            f'<rect x="160" y="{y + 3}" width="{bar_w:.1f}" height="15" rx="3" fill="{color}"/>'
        )
        bars.append(
            f'<text x="{166 + bar_w:.1f}" y="{y + 15}" font-size="11" fill="#0f172a">{_fmt_num(val, 2)}</text>'
        )
    bars.append("</svg>")
    return "\n".join(bars)


def generate_html_report(data: ReportData) -> str:
    """Render a standalone, self-contained HTML report with embedded CSS and SVG charts."""
    sections: list[str] = []

    # KPI cards
    cards: list[str] = []
    if data.profile:
        cards.append(
            f'<div class="card"><div class="label">Rows × Cols</div>'
            f'<div class="value">{data.profile.get("row_count", 0):,} × {data.profile.get("column_count", 0)}</div></div>'
        )
        cards.append(
            f'<div class="card"><div class="label">Completeness</div>'
            f'<div class="value">{_fmt_num(data.profile.get("completeness", 1.0) * 100, 2)}%</div></div>'
        )
    if data.anomalies:
        cards.append(
            f'<div class="card"><div class="label">Anomalies</div>'
            f'<div class="value">{len(data.anomalies)}</div></div>'
        )
    if data.cluster_result:
        cards.append(
            f'<div class="card"><div class="label">Silhouette (k={data.cluster_result.k})</div>'
            f'<div class="value">{_fmt_num(data.cluster_result.silhouette_score, 3)}</div></div>'
        )
    if data.dag_run:
        cards.append(
            f'<div class="card"><div class="label">DAG Status</div>'
            f'<div class="value">{html.escape(data.dag_run.status)}</div></div>'
        )
    if cards:
        sections.append(f'<div class="cards">{"".join(cards)}</div>')

    # Profile Table
    if data.profile and data.profile.get("columns"):
        rows_html: list[str] = []
        for col_name, col_obj in data.profile["columns"].items():
            c = col_obj.to_dict() if isinstance(col_obj, ColumnStats) else col_obj
            rows_html.append(
                "<tr>"
                f"<td><code>{html.escape(str(col_name))}</code></td>"
                f"<td>{html.escape(str(c.get('dtype', '')))}</td>"
                f"<td>{c.get('count', 0)}</td>"
                f"<td>{c.get('null_count', 0)}</td>"
                f"<td>{c.get('distinct_count', 0)}</td>"
                f"<td>{_fmt_num(c.get('mean'), 3)}</td>"
                f"<td>{_fmt_num(c.get('std_dev'), 3)}</td>"
                f"<td>{_fmt_num(c.get('min_val'), 3)}</td>"
                f"<td>{_fmt_num(c.get('max_val'), 3)}</td>"
                "</tr>"
            )
        sections.append(
            "<section><h2>Dataset Profile</h2><table><thead>"
            "<tr><th>Column</th><th>Type</th><th>Count</th><th>Nulls</th>"
            "<th>Distinct</th><th>Mean</th><th>Std Dev</th><th>Min</th><th>Max</th></tr>"
            f"</thead><tbody>{''.join(rows_html)}</tbody></table></section>"
        )

    # Anomalies
    if data.anomalies:
        arows = "".join(
            f"<tr><td>{pt.index}</td><td>{_fmt_num(pt.value)}</td>"
            f"<td>{_fmt_num(pt.score, 3)}</td><td>{html.escape(pt.method)}</td>"
            f"<td>{html.escape(pt.label)}</td></tr>"
            for pt in data.anomalies[:50]
        )
        sections.append(
            "<section><h2>Anomaly Detection</h2><table><thead>"
            "<tr><th>Index</th><th>Value</th><th>Score</th><th>Method</th><th>Label</th></tr>"
            f"</thead><tbody>{arows}</tbody></table></section>"
        )

    # Clustering + SVG
    if data.cluster_result:
        cr = data.cluster_result
        labels = [f"Cluster {cid}" for cid in sorted(cr.cluster_sizes)]
        vals = [float(cr.cluster_sizes[cid]) for cid in sorted(cr.cluster_sizes)]
        svg = _svg_bar_chart(labels, vals, "Cluster Sizes", color="#0ea5e9")
        sections.append(
            f"<section><h2>Clustering (k={cr.k}, {html.escape(cr.metric)})</h2>"
            f"<p>Silhouette: <strong>{_fmt_num(cr.silhouette_score)}</strong> | "
            f"Inertia: <strong>{_fmt_num(cr.inertia, 2)}</strong></p>{svg}</section>"
        )

    # Forecast
    if data.forecast_result:
        fr = data.forecast_result
        frows = "".join(
            f"<tr><td>+{i}</td><td>{_fmt_num(v)}</td></tr>"
            for i, v in enumerate(fr.forecast, start=1)
        )
        sections.append(
            f"<section><h2>Forecast ({html.escape(fr.method)})</h2>"
            f"<p>MAE: <strong>{_fmt_num(fr.mae)}</strong> | RMSE: <strong>{_fmt_num(fr.rmse)}</strong></p>"
            f"<table><thead><tr><th>Step</th><th>Forecast</th></tr></thead><tbody>{frows}</tbody></table></section>"
        )

    # DAG Execution + SVG
    if data.dag_run:
        run = data.dag_run
        order = run.execution_order or list(run.task_results.keys())
        t_labels = [tid for tid in order]
        t_vals = [run.task_results[tid].duration_ms for tid in order]
        svg = _svg_bar_chart(t_labels, t_vals, "Task Duration (ms)", color="#10b981")
        trows = "".join(
            f"<tr><td><code>{html.escape(tr.task_id)}</code></td>"
            f"<td>{html.escape(tr.status)}</td><td>{tr.attempts}</td>"
            f"<td>{_fmt_num(tr.duration_ms, 2)}</td></tr>"
            for tr in (run.task_results[tid] for tid in order)
        )
        sections.append(
            f"<section><h2>DAG Execution: {html.escape(run.pipeline_name)}</h2>"
            f"{svg}<table><thead><tr><th>Task</th><th>Status</th><th>Attempts</th><th>Duration (ms)</th></tr></thead>"
            f"<tbody>{trows}</tbody></table></section>"
        )

    # Benchmark
    if data.benchmark:
        brows = "".join(
            f"<tr><td><code>{html.escape(m.name)}</code></td><td>{m.iterations}</td>"
            f"<td>{_fmt_num(m.mean_ms, 3)}</td><td>{_fmt_num(m.p95_ms, 3)}</td>"
            f"<td>{_fmt_num(m.throughput_ops_sec, 1)}</td></tr>"
            for m in data.benchmark.metrics
        )
        sections.append(
            "<section><h2>Benchmarks</h2><table><thead>"
            "<tr><th>Workload</th><th>Iterations</th><th>Mean (ms)</th><th>P95 (ms)</th><th>Ops/sec</th></tr>"
            f"</thead><tbody>{brows}</tbody></table></section>"
        )

    body = "\n".join(sections)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{html.escape(data.title)}</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; background: #f8fafc; color: #0f172a; }}
    main {{ max-width: 1024px; margin: 2rem auto; padding: 0 1.25rem; }}
    header {{ margin-bottom: 1.5rem; border-bottom: 2px solid #e2e8f0; padding-bottom: 0.75rem; }}
    h1 {{ margin: 0 0 0.25rem 0; font-size: 1.75rem; }}
    .meta {{ color: #64748b; font-size: 0.9rem; }}
    .cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr)); gap: 0.75rem; margin-bottom: 1.5rem; }}
    .card {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 0.9rem; }}
    .card .label {{ font-size: 0.78rem; color: #64748b; text-transform: uppercase; }}
    .card .value {{ font-size: 1.3rem; font-weight: 700; margin-top: 0.25rem; }}
    section {{ background: #fff; border: 1px solid #e2e8f0; border-radius: 8px; padding: 1.1rem; margin-bottom: 1.25rem; overflow-x: auto; }}
    h2 {{ margin-top: 0; font-size: 1.15rem; color: #1e293b; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 0.9rem; }}
    th, td {{ text-align: left; padding: 0.5rem 0.65rem; border-bottom: 1px solid #e2e8f0; }}
    th {{ background: #f1f5f9; font-weight: 600; }}
    code {{ background: #f1f5f9; padding: 0.1rem 0.35rem; border-radius: 4px; font-size: 0.85em; }}
    .chart {{ max-width: 100%; height: auto; margin: 0.5rem 0 1rem 0; }}
  </style>
</head>
<body>
  <main>
    <header>
      <h1>{html.escape(data.title)}</h1>
      <div class="meta">{html.escape(data.subtitle)} &bull; Generated {html.escape(data.generated_at)}</div>
    </header>
    {body}
  </main>
</body>
</html>
"""


def save_report(content: str, output_path: str | Path) -> Path:
    """Write rendered Markdown or HTML report content to disk."""
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(content, encoding="utf-8")
    return out
