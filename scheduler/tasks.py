"""
scheduler/tasks.py
───────────────────
All Celery task definitions for the ingestion pipeline.

FR-028: Exponential back-off retry (60s → 300s → 900s).
FR-029: Max 5 concurrent scraper tasks via Redis semaphore.
FR-030: Idempotent tasks via Redis lock keyed on (task_name, retailer_id, run_date).
FR-031: Job execution audit log — start + completion rows.
FR-032: Alert emission on FAILED after all retries exhausted.
FR-033: Manual CLI trigger via manage.py run_task command.
FR-034: Partial vs full failure distinction in alerts.
"""

from __future__ import annotations

import asyncio
import importlib
from datetime import date, datetime, timezone
from typing import Optional

import redis
from celery import Task, shared_task
from celery.utils.log import get_task_logger

from alerts.alert_manager import AlertManager
from config.registry import get_enabled_retailers, get_retailer
from config.settings import get_settings
from pipeline.database import get_db
from pipeline.models import JobExecutionLog, JobStatus
from pipeline.normalizer import PriceNormalizer
from scheduler.celery_app import app

logger      = get_task_logger(__name__)
settings    = get_settings()
_redis      = redis.from_url(settings.redis_url, decode_responses=True)
_alert_mgr  = AlertManager()
_normalizer = PriceNormalizer()

# ── FR-029: Shared semaphore for max concurrent scrapers ─────────────────────

_SCRAPER_SEM_KEY  = "prixmin:scraper:semaphore"
_SCRAPER_MAX      = settings.celery_scraper_concurrency   # default: 5
_SEM_TTL          = 7200   # 2 hour safety TTL on locks


def _acquire_scraper_slot(retailer_id: str) -> bool:
    """FR-029: Acquire one slot from the semaphore. Returns False if at capacity."""
    current = int(_redis.get(_SCRAPER_SEM_KEY) or 0)
    if current >= _SCRAPER_MAX:
        logger.warning(
            "scraper_concurrency_cap_reached",
            extra={"active": current, "max": _SCRAPER_MAX, "retailer": retailer_id},
        )
        return False
    _redis.incr(_SCRAPER_SEM_KEY)
    _redis.expire(_SCRAPER_SEM_KEY, _SEM_TTL)
    return True


def _release_scraper_slot() -> None:
    """FR-029: Release one slot back to the semaphore."""
    val = int(_redis.get(_SCRAPER_SEM_KEY) or 0)
    if val > 0:
        _redis.decr(_SCRAPER_SEM_KEY)


# ── FR-030: Idempotency lock ──────────────────────────────────────────────────

def _acquire_idempotency_lock(task_name: str, retailer_id: str) -> bool:
    """
    FR-030: Redis lock keyed on (task_name, retailer_id, run_date).
    Returns True if lock acquired (safe to run), False if duplicate.
    """
    today = date.today().isoformat()
    lock_key = f"prixmin:lock:{task_name}:{retailer_id}:{today}"
    acquired = _redis.set(lock_key, "1", nx=True, ex=_SEM_TTL)
    if not acquired:
        logger.info(
            "duplicate_lock_skipped",
            task=task_name,
            retailer=retailer_id,
            key=lock_key,
        )
    return bool(acquired)


# ── FR-031: Audit log helpers ────────────────────────────────────────────────

def _log_start(task_id: str, task_name: str, retailer_id: Optional[str]) -> None:
    """FR-031: Write START row to job_execution_log."""
    with get_db() as db:
        db.add(JobExecutionLog(
            task_id=task_id,
            task_name=task_name,
            retailer_id=retailer_id,
            run_date=date.today(),
            started_at=datetime.now(timezone.utc),
            status=JobStatus.RUNNING,
        ))


def _log_complete(
    task_id: str,
    status: JobStatus,
    records: int = 0,
    error_msg: Optional[str] = None,
    retry_count: int = 0,
    failure_scope: Optional[str] = None,
) -> None:
    """FR-031: Write COMPLETION row to job_execution_log."""
    with get_db() as db:
        existing = (
            db.query(JobExecutionLog)
            .filter_by(task_id=task_id, status=JobStatus.RUNNING)
            .first()
        )
        if existing:
            existing.completed_at     = datetime.now(timezone.utc)
            existing.status           = status
            existing.records_processed = records
            existing.error_message    = error_msg
            existing.retry_count      = retry_count
            existing.failure_scope    = failure_scope
        else:
            db.add(JobExecutionLog(
                task_id=task_id,
                task_name="unknown",
                run_date=date.today(),
                completed_at=datetime.now(timezone.utc),
                status=status,
                records_processed=records,
                error_message=error_msg,
                retry_count=retry_count,
                failure_scope=failure_scope,
            ))


# ── Dispatcher: launch all retailer scrapers ──────────────────────────────────

@app.task(name="scheduler.tasks.dispatch_all_scrapers", queue="scrape")
def dispatch_all_scrapers(incremental: bool = False) -> None:
    """
    FR-019: Called by Celery beat at 02:00 ET daily.
    Dispatches one run_retailer_scraper task per enabled retailer.
    FR-029: Each dispatched task enforces the concurrency semaphore.
    """
    retailers = get_enabled_retailers()
    logger.info("dispatching_scrapers", count=len(retailers), incremental=incremental)
    for config in retailers:
        run_retailer_scraper.apply_async(
            kwargs={"retailer_id": config.retailer_id, "incremental": incremental},
            queue="scrape",
        )


# ── Per-retailer scraper task ─────────────────────────────────────────────────

@app.task(
    name="scheduler.tasks.run_retailer_scraper",
    bind=True,
    queue="scrape",
    max_retries=3,
    acks_late=True,
)
def run_retailer_scraper(
    self,
    retailer_id: str,
    incremental: bool = False,
) -> dict:
    """
    FR-028: Exponential back-off retry: 60s, 300s, 900s.
    FR-029: Concurrency semaphore enforced here.
    FR-030: Idempotency lock prevents duplicate daily runs.
    FR-031: Audit log on start and completion.
    FR-032, FR-034: Alert on exhausted retries.
    """
    task_id   = self.request.id
    task_name = "run_retailer_scraper"

    # FR-030: Idempotency check
    if not _acquire_idempotency_lock(task_name, retailer_id):
        _log_complete(task_id, JobStatus.DUPLICATE, failure_scope=None)
        return {"status": "DUPLICATE_LOCK", "retailer": retailer_id}

    # FR-029: Concurrency check
    if not _acquire_scraper_slot(retailer_id):
        # Re-queue with short delay rather than drop
        raise self.retry(countdown=30, max_retries=10)

    _log_start(task_id, task_name, retailer_id)

    try:
        config  = get_retailer(retailer_id)
        # Dynamically load the scraper class (FR-009 extensibility)
        module  = importlib.import_module(config.scraper_module)
        cls     = getattr(module, config.scraper_class)
        scraper = cls()

        result = asyncio.run(scraper.run(incremental=incremental))

        # Normalize and persist
        normalize_result = {}
        if result.products:
            normalize_task = normalize_prices.apply_async(
                kwargs={
                    "retailer_id": retailer_id,
                    "products_json": [
                        {
                            "retailer_id": p.retailer_id,
                            "store_region": p.store_region,
                            "product_name": p.product_name,
                            "brand": p.brand,
                            "sku": p.sku,
                            "unit_size": p.unit_size,
                            "unit_of_measure": p.unit_of_measure,
                            "current_price": p.current_price,
                            "regular_price": p.regular_price,
                            "is_promotional": p.is_promotional,
                            "promo_end_date": p.promo_end_date,
                            "category_raw": p.category_raw,
                            "scraped_at": p.scraped_at,
                        }
                        for p in result.products
                    ],
                },
                queue="normalize",
            )

        # Determine final status
        if result.status == "success":
            final_status = JobStatus.SUCCESS
        elif result.status == "partial":
            final_status = JobStatus.PARTIAL
        else:
            final_status = JobStatus.FAILED

        _log_complete(
            task_id,
            final_status,
            records=result.products_found,
            failure_scope="partial" if result.categories_failed else None,
        )

        # FR-021: Mark stale if failed
        if final_status == JobStatus.FAILED:
            _normalizer.mark_retailer_stale(retailer_id)

        return {
            "status": result.status,
            "retailer": retailer_id,
            "products": result.products_found,
        }

    except Exception as exc:
        retry_count = self.request.retries
        # FR-028: Exponential back-off delays
        backoff_delays = [60, 300, 900]
        countdown = backoff_delays[min(retry_count, len(backoff_delays) - 1)]

        logger.error(
            "scraper_task_failed",
            retailer=retailer_id,
            attempt=retry_count + 1,
            countdown=countdown,
            error=str(exc),
        )

        if retry_count < 3:
            raise self.retry(exc=exc, countdown=countdown)

        # All retries exhausted — FR-032, FR-034: emit alert
        _log_complete(
            task_id,
            JobStatus.FAILED,
            error_msg=str(exc),
            retry_count=retry_count,
            failure_scope="full",
        )
        _normalizer.mark_retailer_stale(retailer_id)

        _alert_mgr.emit_scraper_failure(
            task_name=task_name,
            retailer_id=retailer_id,
            error_message=str(exc),
            retry_count=retry_count,
            failure_scope="full",  # FR-034: [CRITICAL] prefix
        )
        raise   # Let Celery mark as FAILED

    finally:
        _release_scraper_slot()  # FR-029: always release slot


# ── Normalization task ────────────────────────────────────────────────────────

@app.task(
    name="scheduler.tasks.normalize_prices",
    bind=True,
    queue="normalize",
    max_retries=2,
    acks_late=True,
)
def normalize_prices(self, retailer_id: str, products_json: list[dict]) -> dict:
    """Transform raw extracted products into normalized price records."""
    from scrapers.base_scraper import ExtractedProduct
    task_id = self.request.id
    _log_start(task_id, "normalize_prices", retailer_id)
    try:
        products = [ExtractedProduct(**p) for p in products_json]
        result   = _normalizer.normalize_and_persist(products, retailer_id)
        _log_complete(task_id, JobStatus.SUCCESS, records=result["upserted"])
        return result
    except Exception as exc:
        _log_complete(task_id, JobStatus.FAILED, error_msg=str(exc))
        raise self.retry(exc=exc, countdown=120)


# ── Flyer dispatcher ──────────────────────────────────────────────────────────

@app.task(name="scheduler.tasks.dispatch_flyer_processors", queue="flyer")
def dispatch_flyer_processors() -> None:
    """
    FR-010: Called by Celery beat every 30 min, Wed 06:00–12:00 ET.
    Dispatches one process_retailer_flyer task per enabled retailer with a flyer URL.
    """
    retailers = [r for r in get_enabled_retailers() if r.flyer_url]
    logger.info("dispatching_flyers", count=len(retailers))
    for config in retailers:
        process_retailer_flyer.apply_async(
            kwargs={"retailer_id": config.retailer_id},
            queue="flyer",
        )


# ── Per-retailer flyer task ───────────────────────────────────────────────────

@app.task(
    name="scheduler.tasks.process_retailer_flyer",
    bind=True,
    queue="flyer",
    max_retries=3,
    acks_late=True,
)
def process_retailer_flyer(self, retailer_id: str) -> dict:
    """
    FR-010–FR-018: Full flyer pipeline per retailer.
    FR-028: Exponential back-off on failure.
    FR-030: Idempotency lock per (retailer, today).
    """
    task_id   = self.request.id
    task_name = "process_retailer_flyer"

    if not _acquire_idempotency_lock(task_name, retailer_id):
        return {"status": "DUPLICATE_LOCK", "retailer": retailer_id}

    _log_start(task_id, task_name, retailer_id)

    try:
        from flyer.flyer_processor import FlyerProcessor
        config    = get_retailer(retailer_id)
        processor = FlyerProcessor()
        result    = asyncio.run(processor.process_retailer(config))

        status = JobStatus.SUCCESS if result.get("status") == "success" else JobStatus.FAILED
        _log_complete(task_id, status, records=result.get("published", 0))
        return result

    except Exception as exc:
        retry_count = self.request.retries
        backoff_delays = [60, 300, 900]
        countdown = backoff_delays[min(retry_count, len(backoff_delays) - 1)]

        if retry_count < 3:
            raise self.retry(exc=exc, countdown=countdown)

        _log_complete(task_id, JobStatus.FAILED, error_msg=str(exc), retry_count=retry_count)
        _alert_mgr.emit_scraper_failure(
            task_name=task_name,
            retailer_id=retailer_id,
            error_message=str(exc),
            retry_count=retry_count,
            failure_scope="full",
        )
        raise
