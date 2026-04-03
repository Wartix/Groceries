#!/usr/bin/env python3
"""
scripts/manage.py
──────────────────
CLI management tool for the PrixMin ingestion system.

FR-033: Authorized operators can manually trigger any registered scraper
        or flyer task without modifying the scheduled queue.

Usage:
  python manage.py run_task --task run_retailer_scraper --retailer iga
  python manage.py run_task --task process_retailer_flyer --retailer metro
  python manage.py status --retailer iga
  python manage.py mark_stale --retailer superc
  python manage.py list_retailers
  python manage.py check_db
"""

from __future__ import annotations

import sys
import os

# Ensure project root is on path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import click
from datetime import date, datetime, timezone
from tabulate import tabulate   # pip install tabulate

from config.registry import get_enabled_retailers, get_retailer, RETAILER_REGISTRY
from config.settings import get_settings
from pipeline.database import get_db, check_connection
from pipeline.models import JobExecutionLog, NormalizedPrice, JobStatus

settings = get_settings()


@click.group()
def cli():
    """PrixMin ingestion management CLI."""
    pass


# ── FR-033: Manual task trigger ───────────────────────────────────────────────

@cli.command()
@click.option("--task",     required=True,
              type=click.Choice([
                  "run_retailer_scraper",
                  "process_retailer_flyer",
                  "normalize_prices",
                  "archive_price_history",
                  "purge_raw_logs",
                  "sweep_stale_flags",
              ]),
              help="Task name to run.")
@click.option("--retailer", default=None,
              help="Retailer ID (required for scraper/flyer tasks).")
@click.option("--incremental", is_flag=True, default=False,
              help="Use incremental scrape mode (FR-008).")
@click.option("--sync",     is_flag=True, default=False,
              help="Run synchronously (blocks until complete). Default: async.")
def run_task(task: str, retailer: str | None, incremental: bool, sync: bool):
    """
    FR-033: Manually dispatch any registered task without touching the schedule.
    """
    from scheduler.celery_app import app as celery_app

    # Validate retailer for tasks that need it
    scraper_tasks = {"run_retailer_scraper", "process_retailer_flyer"}
    if task in scraper_tasks:
        if not retailer:
            click.echo(click.style(f"ERROR: --retailer is required for {task}", fg="red"))
            sys.exit(1)
        try:
            cfg = get_retailer(retailer)
        except KeyError as e:
            click.echo(click.style(str(e), fg="red"))
            sys.exit(1)

    task_map = {
        "run_retailer_scraper":   "scheduler.tasks.run_retailer_scraper",
        "process_retailer_flyer": "scheduler.tasks.process_retailer_flyer",
        "normalize_prices":       "scheduler.tasks.normalize_prices",
        "archive_price_history":  "scheduler.maintenance_tasks.archive_price_history",
        "purge_raw_logs":         "scheduler.maintenance_tasks.purge_raw_logs",
        "sweep_stale_flags":      "scheduler.maintenance_tasks.sweep_stale_flags",
    }

    celery_task_name = task_map[task]
    kwargs = {}
    if retailer:
        kwargs["retailer_id"] = retailer
    if task == "run_retailer_scraper":
        kwargs["incremental"] = incremental

    click.echo(f"Dispatching: {click.style(celery_task_name, fg='cyan')}")
    if retailer:
        click.echo(f"Retailer:    {click.style(retailer, fg='yellow')}")
    if incremental:
        click.echo(f"Mode:        incremental")
    click.echo(f"Queue:       {'scrape' if task in scraper_tasks else 'normalize'}")
    click.echo("")

    if sync:
        # Run blocking — useful for debugging
        click.echo("Running synchronously...")
        result = celery_app.send_task(
            celery_task_name,
            kwargs=kwargs,
        ).get(timeout=3600)
        click.echo(click.style(f"Result: {result}", fg="green"))
    else:
        async_result = celery_app.send_task(celery_task_name, kwargs=kwargs)
        click.echo(click.style(f"Task dispatched: {async_result.id}", fg="green"))
        click.echo("Check status: python manage.py status --task-id " + async_result.id)


# ── Status report ─────────────────────────────────────────────────────────────

@cli.command()
@click.option("--retailer", default=None, help="Filter by retailer ID.")
@click.option("--date",     "run_date", default=None,
              help="Date to report on (YYYY-MM-DD). Defaults to today.")
@click.option("--task-id",  default=None, help="Look up a specific task ID.")
def status(retailer: str | None, run_date: str | None, task_id: str | None):
    """Show job execution status from the audit log (FR-031)."""
    target_date = (
        date.fromisoformat(run_date) if run_date else date.today()
    )

    with get_db() as db:
        q = db.query(JobExecutionLog)
        if task_id:
            q = q.filter(JobExecutionLog.task_id == task_id)
        else:
            q = q.filter(JobExecutionLog.run_date == target_date)
            if retailer:
                q = q.filter(JobExecutionLog.retailer_id == retailer)
        rows = q.order_by(JobExecutionLog.started_at.desc()).all()

    if not rows:
        click.echo("No jobs found for the given filters.")
        return

    table = []
    for r in rows:
        status_color = {
            "SUCCESS": "green",
            "RUNNING": "cyan",
            "FAILED":  "red",
            "PARTIAL_FAILURE": "yellow",
            "TIMEOUT": "red",
        }.get(r.status.value if r.status else "UNKNOWN", "white")

        duration = ""
        if r.started_at and r.completed_at:
            secs = int((r.completed_at - r.started_at).total_seconds())
            duration = f"{secs}s"

        table.append([
            r.task_id[:12] + "…" if r.task_id and len(r.task_id) > 12 else r.task_id,
            r.task_name.replace("scheduler.tasks.", ""),
            r.retailer_id or "—",
            click.style(r.status.value if r.status else "?", fg=status_color),
            r.records_processed or 0,
            duration,
            r.error_message[:40] + "…" if r.error_message and len(r.error_message) > 40 else (r.error_message or ""),
        ])

    click.echo(f"\nJob execution log — {target_date}\n")
    click.echo(tabulate(
        table,
        headers=["Task ID", "Task", "Retailer", "Status", "Records", "Duration", "Error"],
        tablefmt="rounded_outline",
    ))


# ── Mark retailer stale ───────────────────────────────────────────────────────

@cli.command()
@click.option("--retailer", required=True, help="Retailer ID to mark stale.")
@click.confirmation_option(prompt="Mark all prices for this retailer as stale?")
def mark_stale(retailer: str):
    """FR-021: Manually mark all prices for a retailer as stale."""
    from pipeline.normalizer import PriceNormalizer
    n = PriceNormalizer()
    count = n.mark_retailer_stale(retailer)
    click.echo(click.style(f"Marked {count} records stale for {retailer}.", fg="yellow"))


# ── List retailers ────────────────────────────────────────────────────────────

@cli.command()
def list_retailers():
    """List all registered retailers and their status."""
    retailers = get_enabled_retailers()
    table = [
        [r.retailer_id, r.display_name, r.language,
         "✓" if r.supports_etag else "—",
         r.flyer_format,
         click.style("enabled", fg="green") if r.enabled else click.style("disabled", fg="red")]
        for r in retailers
    ]
    click.echo("\nRegistered retailers:\n")
    click.echo(tabulate(
        table,
        headers=["ID", "Name", "Language", "ETag", "Flyer fmt", "Status"],
        tablefmt="rounded_outline",
    ))


# ── Database health check ─────────────────────────────────────────────────────

@cli.command()
def check_db():
    """Check database connectivity."""
    if check_connection():
        click.echo(click.style("Database: connected", fg="green"))
    else:
        click.echo(click.style("Database: UNREACHABLE", fg="red"))
        sys.exit(1)


# ── Price summary ─────────────────────────────────────────────────────────────

@cli.command()
@click.option("--retailer", default=None, help="Filter by retailer.")
def price_summary(retailer: str | None):
    """Show normalized price counts and freshness per retailer."""
    with get_db() as db:
        from sqlalchemy import func, text
        rows = db.execute(text("""
            SELECT
                retailer_id,
                COUNT(*) AS total,
                SUM(CASE WHEN is_stale THEN 1 ELSE 0 END) AS stale,
                SUM(CASE WHEN is_promotional THEN 1 ELSE 0 END) AS on_promo,
                MAX(scraped_at) AS last_scraped
            FROM normalized_prices
            GROUP BY retailer_id
            ORDER BY retailer_id
        """)).fetchall()

    table = [
        [
            r.retailer_id,
            r.total,
            click.style(str(r.stale), fg="red" if r.stale > 0 else "green"),
            r.on_promo,
            str(r.last_scraped)[:19] if r.last_scraped else "never",
        ]
        for r in rows
        if not retailer or r.retailer_id == retailer
    ]
    click.echo("\nNormalized price summary:\n")
    click.echo(tabulate(
        table,
        headers=["Retailer", "Total", "Stale", "On promo", "Last scraped"],
        tablefmt="rounded_outline",
    ))


if __name__ == "__main__":
    cli()
