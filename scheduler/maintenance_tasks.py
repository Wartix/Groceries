"""
scheduler/maintenance_tasks.py
───────────────────────────────
Nightly maintenance Celery tasks.

FR-022: Archive price_history rows older than 28 days.
BR-005: Purge raw_scrape_log after 30-day retention window.
FR-021: Proactive stale-flag sweep for overdue scrapes.
"""

from __future__ import annotations

from datetime import datetime, timezone, timedelta

from celery.utils.log import get_task_logger
from sqlalchemy import text

from pipeline.database import get_db
from pipeline.normalizer import PriceNormalizer
from scheduler.celery_app import app
from config.settings import get_settings

logger      = get_task_logger(__name__)
settings    = get_settings()
_normalizer = PriceNormalizer()


@app.task(name="scheduler.maintenance_tasks.archive_price_history", queue="normalize")
def archive_price_history() -> dict:
    """FR-022: Archive price_history rows older than PRICE_HISTORY_DAYS."""
    count = _normalizer.archive_old_history()
    logger.info("archive_complete", archived=count)
    return {"archived": count}


@app.task(name="scheduler.maintenance_tasks.purge_raw_logs", queue="normalize")
def purge_raw_logs() -> dict:
    """BR-005: Delete raw_scrape_log entries older than RAW_LOG_RETENTION_DAYS."""
    count = _normalizer.purge_old_raw_logs()
    logger.info("purge_complete", purged=count)
    return {"purged": count}


@app.task(name="scheduler.maintenance_tasks.sweep_stale_flags", queue="normalize")
def sweep_stale_flags() -> dict:
    """
    FR-021: Mark records stale if no successful scrape within STALE_HOURS_THRESHOLD.
    Called hourly as a safety net alongside the per-task stale marking.
    """
    threshold_hours = settings.stale_hours_threshold   # default: 26h
    cutoff = datetime.now(timezone.utc) - timedelta(hours=threshold_hours)

    with get_db() as db:
        result = db.execute(
            text(
                "UPDATE normalized_prices "
                "SET is_stale = TRUE "
                "WHERE scraped_at < :cutoff AND is_stale = FALSE"
            ),
            {"cutoff": cutoff},
        )
        count = result.rowcount

    logger.info("stale_sweep_complete", flagged=count, cutoff=str(cutoff))
    return {"flagged": count}
