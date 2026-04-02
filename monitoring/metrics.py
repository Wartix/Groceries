"""
monitoring/metrics.py
──────────────────────
Prometheus metrics for the ingestion pipeline.
NFR-008: Observability — all key system behaviours tracked and exported.
NFR-001: Performance metrics (scrape duration, completeness rate).
NFR-003: Reliability metrics (failure rates, stale counts).
"""

from __future__ import annotations

from prometheus_client import (
    Counter, Gauge, Histogram, Summary,
    CollectorRegistry, generate_latest, CONTENT_TYPE_LATEST,
)

# ── Registry ──────────────────────────────────────────────────────────────────

registry = CollectorRegistry()

# ── Scraper metrics ───────────────────────────────────────────────────────────

scraper_runs_total = Counter(
    "prixmin_scraper_runs_total",
    "Total scraper task runs by retailer and status.",
    labelnames=["retailer_id", "status"],
    registry=registry,
)

scraper_products_scraped = Counter(
    "prixmin_scraper_products_total",
    "Total products scraped per retailer.",
    labelnames=["retailer_id"],
    registry=registry,
)

scraper_duration_seconds = Histogram(
    "prixmin_scraper_duration_seconds",
    "Time taken to complete a full retailer scrape.",
    labelnames=["retailer_id"],
    buckets=[60, 300, 600, 1200, 2400, 3600, 5400, 7200],
    registry=registry,
)

scraper_categories_failed = Counter(
    "prixmin_scraper_categories_failed_total",
    "Number of category scrape failures per retailer.",
    labelnames=["retailer_id", "category"],
    registry=registry,
)

# ── Flyer metrics ─────────────────────────────────────────────────────────────

flyer_runs_total = Counter(
    "prixmin_flyer_runs_total",
    "Total flyer processing runs by retailer and status.",
    labelnames=["retailer_id", "status"],
    registry=registry,
)

flyer_items_extracted = Counter(
    "prixmin_flyer_items_extracted_total",
    "Total flyer line items extracted per retailer.",
    labelnames=["retailer_id"],
    registry=registry,
)

flyer_items_review_queued = Counter(
    "prixmin_flyer_items_review_queued_total",
    "Flyer items routed to review queue due to low OCR confidence (FR-014).",
    labelnames=["retailer_id"],
    registry=registry,
)

flyer_ocr_confidence_avg = Gauge(
    "prixmin_flyer_ocr_confidence_avg",
    "Average OCR confidence score for the most recent flyer per retailer.",
    labelnames=["retailer_id"],
    registry=registry,
)

flyer_processing_duration_seconds = Histogram(
    "prixmin_flyer_duration_seconds",
    "Time taken to process a flyer end-to-end (download → OCR → persist).",
    labelnames=["retailer_id"],
    buckets=[30, 60, 120, 300, 600, 900, 1800, 3600],
    registry=registry,
)

# ── Normalization metrics ─────────────────────────────────────────────────────

prices_upserted_total = Counter(
    "prixmin_prices_upserted_total",
    "Total price records upserted per retailer.",
    labelnames=["retailer_id"],
    registry=registry,
)

prices_skipped_total = Counter(
    "prixmin_prices_skipped_total",
    "Price records skipped (delta below threshold — FR-024).",
    labelnames=["retailer_id"],
    registry=registry,
)

prices_conflict_total = Counter(
    "prixmin_prices_conflict_total",
    "Same-day price conflicts resolved (FR-023).",
    labelnames=["retailer_id"],
    registry=registry,
)

# ── Data quality gauges ───────────────────────────────────────────────────────

stale_prices_count = Gauge(
    "prixmin_stale_prices_count",
    "Number of price records currently marked is_stale=true (FR-021).",
    labelnames=["retailer_id"],
    registry=registry,
)

total_active_prices = Gauge(
    "prixmin_active_prices_count",
    "Total non-stale price records per retailer.",
    labelnames=["retailer_id"],
    registry=registry,
)

data_completeness_ratio = Gauge(
    "prixmin_data_completeness_ratio",
    "Ratio of successfully scraped products vs expected (NFR-003 target: ≥ 0.95).",
    labelnames=["retailer_id"],
    registry=registry,
)

# ── Alert metrics ─────────────────────────────────────────────────────────────

alerts_emitted_total = Counter(
    "prixmin_alerts_emitted_total",
    "Alerts emitted by scope (FR-032, FR-034).",
    labelnames=["retailer_id", "scope"],  # scope: full | partial
    registry=registry,
)

# ── Celery task metrics ───────────────────────────────────────────────────────

celery_task_retries_total = Counter(
    "prixmin_celery_task_retries_total",
    "Total Celery task retry attempts (FR-028).",
    labelnames=["task_name", "retailer_id"],
    registry=registry,
)

celery_concurrent_scrapers = Gauge(
    "prixmin_celery_concurrent_scrapers",
    "Current number of active scraper tasks (FR-029 cap: 5).",
    registry=registry,
)


# ── Metrics HTTP endpoint ─────────────────────────────────────────────────────

def metrics_response() -> tuple[bytes, str]:
    """Return Prometheus scrape endpoint payload."""
    return generate_latest(registry), CONTENT_TYPE_LATEST


def refresh_db_gauges() -> None:
    """
    Refresh database-derived Gauge metrics.
    Called periodically by a Celery beat task or a sidecar process.
    NFR-008: Keeps Datadog dashboards current.
    """
    from pipeline.database import get_db
    from sqlalchemy import text

    with get_db() as db:
        rows = db.execute(text("""
            SELECT
                retailer_id,
                SUM(CASE WHEN is_stale     THEN 1 ELSE 0 END) AS stale_count,
                SUM(CASE WHEN NOT is_stale THEN 1 ELSE 0 END) AS active_count
            FROM normalized_prices
            GROUP BY retailer_id
        """)).fetchall()

    for row in rows:
        stale_prices_count.labels(retailer_id=row.retailer_id).set(row.stale_count)
        total_active_prices.labels(retailer_id=row.retailer_id).set(row.active_count)
        total = row.stale_count + row.active_count
        if total > 0:
            data_completeness_ratio.labels(
                retailer_id=row.retailer_id
            ).set(row.active_count / total)
