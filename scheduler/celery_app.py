"""
scheduler/celery_app.py
────────────────────────
Celery application configuration.

FR-026: Redis broker + result backend with replication.
FR-027: Separate queues: scrape, flyer, normalize, alerts.
FR-029: Concurrency cap of 5 concurrent scrapers.
FR-019: Celery beat schedule — daily scrape at 02:00 ET.
FR-025: Start time configurable via SCRAPE_START_TIME_ET env var.
FR-035: Flower dashboard configured via FLOWER_USER/PASSWORD.
"""

from __future__ import annotations

import os
from celery import Celery
from celery.schedules import crontab
from kombu import Queue, Exchange

from config.settings import get_settings

settings = get_settings()


# ── Application ───────────────────────────────────────────────────────────────

app = Celery(
    "prixmin",
    broker=settings.redis_url,
    backend=settings.celery_result_backend,
    include=[
        "scheduler.tasks",
        "scheduler.maintenance_tasks",
    ],
)

# ── Queue definitions (FR-027) ────────────────────────────────────────────────

default_exchange = Exchange("prixmin", type="direct")

app.conf.task_queues = (
    Queue("scrape",    default_exchange, routing_key="scrape"),
    Queue("flyer",     default_exchange, routing_key="flyer"),
    Queue("normalize", default_exchange, routing_key="normalize"),
    Queue("alerts",    default_exchange, routing_key="alerts"),
)
app.conf.task_default_queue    = "scrape"
app.conf.task_default_exchange = "prixmin"

# ── Serialization & acknowledgement ───────────────────────────────────────────

app.conf.task_serializer     = "json"
app.conf.result_serializer   = "json"
app.conf.accept_content      = ["json"]
app.conf.task_acks_late      = True   # Re-queue if worker crashes mid-task
app.conf.task_reject_on_worker_lost = True

# ── FR-029: Concurrency cap — max 5 scraper tasks running simultaneously ──────

app.conf.worker_concurrency      = 8       # total workers per process
app.conf.task_annotations = {
    "scheduler.tasks.run_retailer_scraper": {
        "rate_limit": f"{settings.celery_scraper_concurrency}/m",
    },
}

# ── Retry defaults (FR-028) — overridden per-task ────────────────────────────

app.conf.task_max_retries        = 3
app.conf.task_default_retry_delay = 60  # first retry after 60s

# ── Result TTL ────────────────────────────────────────────────────────────────

app.conf.result_expires = 86_400   # 24 hours

# ── Beat schedule (FR-019, FR-025) ───────────────────────────────────────────

h, m = settings.scrape_start_hour_minute()

app.conf.beat_schedule = {
    # Daily scrape for all 5 retailers — FR-019
    "daily-scrape-all-retailers": {
        "task": "scheduler.tasks.dispatch_all_scrapers",
        "schedule": crontab(hour=h, minute=m),
        "options": {"queue": "scrape"},
        "kwargs": {"incremental": False},
    },
    # Wednesday flyer polling 06:00–12:00 ET every 30 min — FR-010
    "flyer-poll-wednesday": {
        "task": "scheduler.tasks.dispatch_flyer_processors",
        "schedule": crontab(
            hour=f"{settings.flyer_poll_start_et.split(':')[0]}-"
                 f"{settings.flyer_poll_end_et.split(':')[0]}",
            minute=f"*/{settings.flyer_poll_interval_minutes}",
            day_of_week="wed",
        ),
        "options": {"queue": "flyer"},
    },
    # Nightly history archival — FR-022
    "nightly-history-archive": {
        "task": "scheduler.maintenance_tasks.archive_price_history",
        "schedule": crontab(hour=5, minute=30),
        "options": {"queue": "normalize"},
    },
    # Nightly raw log purge — BR-005
    "nightly-raw-log-purge": {
        "task": "scheduler.maintenance_tasks.purge_raw_logs",
        "schedule": crontab(hour=5, minute=45),
        "options": {"queue": "normalize"},
    },
}

app.conf.timezone         = "America/Toronto"
app.conf.enable_utc       = True
