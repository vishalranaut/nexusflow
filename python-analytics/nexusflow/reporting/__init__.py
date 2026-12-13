"""Reporting subpackage for Markdown and standalone HTML report generation."""

from __future__ import annotations

from nexusflow.reporting.markdown_report import (
    ReportData,
    generate_html_report,
    generate_markdown_report,
    save_report,
)

__all__ = [
    "ReportData",
    "generate_html_report",
    "generate_markdown_report",
    "save_report",
]
