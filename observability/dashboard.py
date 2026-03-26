"""
CLI dashboard — side-by-side pipeline stats and last 5 query comparisons.

Usage:
    python -m observability.dashboard

Uses `rich` library for terminal rendering.
Two-panel layout: left = bad pipeline stats, right = good pipeline stats.
Bottom table: last 5 ComparisonResult rows with score delta highlighted.
"""
from __future__ import annotations

import os

import structlog
from rich.columns import Columns
from rich.console import Console
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from observability.metrics_store import MetricsStore

log = structlog.get_logger()
console = Console()


def render_pipeline_stats(pipeline_name: str, stats: dict | None) -> Panel:
    """Build a rich Panel for a single pipeline's ingest metrics."""
    table = Table(show_header=False, box=None, padding=(0, 1))
    table.add_column("Metric", style="bold cyan")
    table.add_column("Value", justify="right")

    if stats:
        table.add_row("Runs", str(stats.get("runs", 0)))
        table.add_row("Docs Processed", str(stats.get("total_docs", 0)))
        table.add_row("Chunks Created", str(stats.get("total_chunks", 0)))
        table.add_row("Duplicates Skipped", str(stats.get("total_dupes", 0)))
        table.add_row("Validation Failures", str(stats.get("total_failures", 0)))
        avg_ms = stats.get("avg_duration_ms")
        table.add_row("Avg Duration (ms)", f"{avg_ms:.0f}" if avg_ms else "—")
    else:
        table.add_row("No data yet", "")

    label = "Bad Pipeline" if pipeline_name == "bad_pipeline" else "Good Pipeline"
    style = "red" if pipeline_name == "bad_pipeline" else "green"
    return Panel(table, title=f"[bold {style}]{label}[/bold {style}]", border_style=style)


def render_query_comparison(rows: list[dict]) -> Table:
    """Build a rich Table showing last N question comparisons with score delta."""
    table = Table(title="Recent Queries", show_lines=True)
    table.add_column("Question", style="bold", max_width=40)
    table.add_column("Bad Score", justify="right")
    table.add_column("Good Score", justify="right")
    table.add_column("Delta", justify="right")
    table.add_column("Timestamp")

    for row in rows:
        bad = row.get("bad_score")
        good = row.get("good_score")
        if bad is not None and good is not None:
            delta = bad - good
            delta_str = f"[green]+{delta:.4f}[/green]" if delta > 0 else f"[red]{delta:.4f}[/red]"
            bad_str = f"{bad:.4f}"
            good_str = f"{good:.4f}"
        else:
            bad_str = good_str = delta_str = "—"

        table.add_row(
            row.get("question", "")[:40],
            bad_str,
            good_str,
            delta_str,
            row.get("timestamp", "")[:19],
        )

    return table


def show() -> None:
    """Fetch metrics from MetricsStore and render the full dashboard."""
    db_path = os.getenv("SQLITE_DB_PATH", "data/metrics.db")
    metrics_store = MetricsStore(db_path)
    summary = metrics_store.get_summary()
    metrics_store.close()

    pipelines = summary.get("pipelines", {})
    bad_stats = pipelines.get("bad_pipeline")
    good_stats = pipelines.get("good_pipeline")

    console.print()
    console.rule("[bold]Enterprise RAG Reference Platform — Observability Dashboard[/bold]")
    console.print(f"  Indexed docs in doc_index: [bold]{summary.get('indexed_docs', 0)}[/bold]")
    console.print()

    panels = [
        render_pipeline_stats("bad_pipeline", bad_stats),
        render_pipeline_stats("good_pipeline", good_stats),
    ]
    console.print(Columns(panels, equal=True))
    console.print()

    recent = summary.get("recent_queries", [])
    if recent:
        console.print(render_query_comparison(recent))
    else:
        console.print("[dim]No queries recorded yet.[/dim]")

    console.print()


if __name__ == "__main__":
    show()
