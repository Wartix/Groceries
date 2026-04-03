"""
api/main.py
────────────
FastAPI REST API for PrixMin.ca data ingestion layer.
Exposes endpoints to trigger scrapers, query price data, and monitor jobs.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from sqlalchemy import func, desc, text

from config.registry import get_enabled_retailers, get_retailer, RETAILER_REGISTRY
from config.settings import get_settings
from pipeline.database import get_db, check_connection
from pipeline.models import (
    NormalizedPrice, PriceHistory, JobExecutionLog,
    FlyerReviewQueue, ReviewStatus,
)

settings = get_settings()

app = FastAPI(
    title="PrixMin.ca — Ingestion API",
    description="Trigger scrapers, query prices, and monitor jobs.",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ── Models ────────────────────────────────────────────────────────────────────

class TriggerRequest(BaseModel):
    retailer_id: str
    incremental: bool = False


# ── Health ────────────────────────────────────────────────────────────────────

@app.get("/health", tags=["System"])
def health_check():
    """System health — DB connectivity and basic stats."""
    db_ok = check_connection()
    total = stale = 0
    last_scrape = None
    if db_ok:
        with get_db() as db:
            total = db.query(func.count(NormalizedPrice.id)).scalar() or 0
            stale = db.query(func.count(NormalizedPrice.id)).filter(
                NormalizedPrice.is_stale == True
            ).scalar() or 0
            last_row = db.query(func.max(NormalizedPrice.scraped_at)).scalar()
            if last_row:
                last_scrape = last_row.isoformat()
    return {
        "status": "ok" if db_ok else "degraded",
        "database": "connected" if db_ok else "unreachable",
        "retailers_configured": len(RETAILER_REGISTRY),
        "total_prices": total,
        "stale_prices": stale,
        "last_scrape": last_scrape,
        "environment": settings.environment,
    }


# ── Retailers ─────────────────────────────────────────────────────────────────

@app.get("/retailers", tags=["Retailers"])
def list_retailers():
    """List all registered retailers."""
    return [
        {
            "retailer_id":  r.retailer_id,
            "display_name": r.display_name,
            "language":     r.language,
            "regions":      r.regions,
            "supports_etag": r.supports_etag,
            "enabled":      r.enabled,
        }
        for r in get_enabled_retailers()
    ]


# ── Scraper triggers ──────────────────────────────────────────────────────────

@app.post("/scrape/trigger", tags=["Scraping"])
def trigger_scraper(req: TriggerRequest):
    """Trigger a scraper for one retailer. Returns task_id immediately."""
    try:
        get_retailer(req.retailer_id)
    except KeyError:
        raise HTTPException(404, detail=f"Retailer '{req.retailer_id}' not found.")
    from scheduler.tasks import run_retailer_scraper
    result = run_retailer_scraper.apply_async(
        kwargs={"retailer_id": req.retailer_id, "incremental": req.incremental},
        queue="scrape",
    )
    return {
        "task_id": result.id,
        "retailer_id": req.retailer_id,
        "status": "queued",
        "poll_url": f"/jobs/{result.id}",
    }


@app.post("/scrape/trigger-all", tags=["Scraping"])
def trigger_all(incremental: bool = False):
    """Trigger scrapers for all enabled retailers."""
    from scheduler.tasks import dispatch_all_scrapers
    dispatch_all_scrapers.apply_async(kwargs={"incremental": incremental}, queue="scrape")
    return {"status": "dispatched", "retailers": [r.retailer_id for r in get_enabled_retailers()]}


@app.post("/flyer/trigger", tags=["Flyers"])
def trigger_flyer(req: TriggerRequest):
    """Trigger flyer PDF parsing for one retailer."""
    try:
        get_retailer(req.retailer_id)
    except KeyError:
        raise HTTPException(404, detail=f"Retailer '{req.retailer_id}' not found.")
    from scheduler.tasks import process_retailer_flyer
    result = process_retailer_flyer.apply_async(
        kwargs={"retailer_id": req.retailer_id}, queue="flyer"
    )
    return {"task_id": result.id, "retailer_id": req.retailer_id, "status": "queued"}


# ── Job status ────────────────────────────────────────────────────────────────

@app.get("/jobs", tags=["Jobs"])
def list_jobs(
    retailer_id: Optional[str] = None,
    run_date: Optional[str] = None,
    limit: int = Query(default=50, le=200),
):
    """List job executions from the audit log."""
    target = date.fromisoformat(run_date) if run_date else date.today()
    with get_db() as db:
        q = db.query(JobExecutionLog).filter(JobExecutionLog.run_date == target)
        if retailer_id:
            q = q.filter(JobExecutionLog.retailer_id == retailer_id)
        rows = q.order_by(desc(JobExecutionLog.started_at)).limit(limit).all()

    jobs = []
    for r in rows:
        dur = None
        if r.started_at and r.completed_at:
            dur = round((r.completed_at - r.started_at).total_seconds(), 1)
        jobs.append({
            "task_id":          r.task_id,
            "task_name":        r.task_name.replace("scheduler.tasks.", ""),
            "retailer_id":      r.retailer_id,
            "run_date":         str(r.run_date),
            "status":           r.status.value if r.status else "unknown",
            "records_processed": r.records_processed,
            "error_message":    r.error_message,
            "retry_count":      r.retry_count,
            "duration_seconds": dur,
            "started_at":       r.started_at.isoformat() if r.started_at else None,
            "completed_at":     r.completed_at.isoformat() if r.completed_at else None,
        })
    return {"date": str(target), "count": len(jobs), "jobs": jobs}


@app.get("/jobs/{task_id}", tags=["Jobs"])
def get_job(task_id: str):
    """Get status of a specific job by task ID."""
    with get_db() as db:
        row = db.query(JobExecutionLog).filter(
            JobExecutionLog.task_id == task_id
        ).first()
    if not row:
        raise HTTPException(404, detail=f"Job '{task_id}' not found.")
    dur = None
    if row.started_at and row.completed_at:
        dur = round((row.completed_at - row.started_at).total_seconds(), 1)
    return {
        "task_id":          row.task_id,
        "task_name":        row.task_name,
        "retailer_id":      row.retailer_id,
        "status":           row.status.value if row.status else "unknown",
        "records_processed": row.records_processed,
        "error_message":    row.error_message,
        "retry_count":      row.retry_count,
        "duration_seconds": dur,
        "started_at":       row.started_at.isoformat() if row.started_at else None,
        "completed_at":     row.completed_at.isoformat() if row.completed_at else None,
    }


# ── Prices ────────────────────────────────────────────────────────────────────

@app.get("/prices", tags=["Prices"])
def get_prices(
    q: Optional[str] = Query(None, description="Search product name (French or English)"),
    retailer_id: Optional[str] = None,
    category: Optional[str] = None,
    on_sale_only: bool = False,
    exclude_stale: bool = True,
    limit: int = Query(default=50, le=500),
    offset: int = 0,
):
    """Query normalized grocery prices. Supports search and filtering."""
    retailer_names = {r.retailer_id: r.display_name for r in get_enabled_retailers()}
    with get_db() as db:
        query = db.query(NormalizedPrice)
        if q:
            query = query.filter(NormalizedPrice.product_name.ilike(f"%{q}%"))
        if retailer_id:
            query = query.filter(NormalizedPrice.retailer_id == retailer_id)
        if category:
            query = query.filter(NormalizedPrice.category_raw.ilike(f"%{category}%"))
        if on_sale_only:
            query = query.filter(NormalizedPrice.is_promotional == True)
        if exclude_stale:
            query = query.filter(NormalizedPrice.is_stale == False)
        total = query.count()
        rows = query.order_by(NormalizedPrice.current_price).offset(offset).limit(limit).all()

    results = []
    for r in rows:
        savings = None
        if r.regular_price and float(r.regular_price) > 0:
            savings = round((1 - float(r.current_price) / float(r.regular_price)) * 100, 1)
        results.append({
            "retailer_id":     r.retailer_id,
            "retailer_name":   retailer_names.get(r.retailer_id, r.retailer_id),
            "sku":             r.sku,
            "product_name":    r.product_name,
            "brand":           r.brand,
            "unit_size":       r.unit_size,
            "unit_of_measure": r.unit_of_measure,
            "category":        r.category_raw,
            "current_price":   float(r.current_price),
            "regular_price":   float(r.regular_price) if r.regular_price else None,
            "price_per_100g":  float(r.price_per_100g) if r.price_per_100g else None,
            "is_promotional":  r.is_promotional,
            "promo_end_date":  str(r.promo_end_date) if r.promo_end_date else None,
            "source":          r.source.value if r.source else "web",
            "is_stale":        r.is_stale,
            "scraped_at":      r.scraped_at.isoformat() if r.scraped_at else None,
            "savings_pct":     savings,
        })
    return {"total": total, "offset": offset, "limit": limit, "count": len(results), "prices": results}


@app.get("/prices/deals", tags=["Prices"])
def best_deals(
    limit: int = Query(default=20, le=100),
    retailer_id: Optional[str] = None,
):
    """Best current deals ranked by % savings."""
    retailer_names = {r.retailer_id: r.display_name for r in get_enabled_retailers()}
    with get_db() as db:
        q = db.query(NormalizedPrice).filter(
            NormalizedPrice.is_promotional == True,
            NormalizedPrice.is_stale == False,
            NormalizedPrice.regular_price.isnot(None),
        )
        if retailer_id:
            q = q.filter(NormalizedPrice.retailer_id == retailer_id)
        rows = q.all()

    deals = []
    for r in rows:
        if r.regular_price and float(r.regular_price) > 0:
            savings = round((1 - float(r.current_price) / float(r.regular_price)) * 100, 1)
            deals.append({
                "retailer_name":  retailer_names.get(r.retailer_id, r.retailer_id),
                "retailer_id":    r.retailer_id,
                "product_name":   r.product_name,
                "brand":          r.brand,
                "current_price":  float(r.current_price),
                "regular_price":  float(r.regular_price),
                "savings_pct":    savings,
                "promo_end_date": str(r.promo_end_date) if r.promo_end_date else None,
                "category":       r.category_raw,
            })
    deals.sort(key=lambda x: x["savings_pct"], reverse=True)
    return {"count": min(len(deals), limit), "deals": deals[:limit]}


@app.get("/prices/summary", tags=["Prices"])
def price_summary():
    """Per-retailer stats: count, freshness, promotions."""
    with get_db() as db:
        rows = db.execute(text("""
            SELECT retailer_id,
                   COUNT(*) AS total,
                   SUM(CASE WHEN is_stale THEN 1 ELSE 0 END) AS stale,
                   SUM(CASE WHEN is_promotional THEN 1 ELSE 0 END) AS on_promo,
                   MAX(scraped_at) AS last_scraped,
                   ROUND(AVG(current_price)::numeric, 2) AS avg_price
            FROM normalized_prices
            GROUP BY retailer_id ORDER BY retailer_id
        """)).fetchall()
    retailer_names = {r.retailer_id: r.display_name for r in get_enabled_retailers()}
    return {"retailers": [
        {
            "retailer_id":   r.retailer_id,
            "retailer_name": retailer_names.get(r.retailer_id, r.retailer_id),
            "total_prices":  r.total,
            "stale":         r.stale,
            "on_promo":      r.on_promo,
            "completeness_pct": round((r.total - r.stale) / r.total * 100, 1) if r.total else 0,
            "avg_price":     float(r.avg_price) if r.avg_price else None,
            "last_scraped":  r.last_scraped.isoformat() if r.last_scraped else None,
        }
        for r in rows
    ]}


@app.get("/prices/history/{retailer_id}/{sku}", tags=["Prices"])
def price_history(retailer_id: str, sku: str, days: int = 28):
    """Price history for one product at one retailer."""
    with get_db() as db:
        rows = db.query(PriceHistory).filter(
            PriceHistory.retailer_id == retailer_id,
            PriceHistory.sku == sku,
            PriceHistory.is_archived == False,
        ).order_by(PriceHistory.price_date.desc()).limit(days).all()
    if not rows:
        raise HTTPException(404, detail="No history found.")
    return {
        "retailer_id": retailer_id, "sku": sku,
        "history": [
            {
                "date":           str(r.price_date),
                "current_price":  float(r.current_price),
                "regular_price":  float(r.regular_price) if r.regular_price else None,
                "is_promotional": r.is_promotional,
            }
            for r in rows
        ],
    }


@app.get("/flyer/review-queue", tags=["Flyers"])
def review_queue(retailer_id: Optional[str] = None, limit: int = 50):
    """Items pending manual OCR review (low confidence)."""
    with get_db() as db:
        q = db.query(FlyerReviewQueue).filter(FlyerReviewQueue.status == ReviewStatus.PENDING)
        if retailer_id:
            q = q.filter(FlyerReviewQueue.retailer_id == retailer_id)
        rows = q.order_by(FlyerReviewQueue.created_at.desc()).limit(limit).all()
    return {"count": len(rows), "items": [
        {
            "id":               r.id,
            "retailer_id":      r.retailer_id,
            "product_name_raw": r.product_name_raw,
            "promotional_price": float(r.promotional_price) if r.promotional_price else None,
            "ocr_confidence":   r.ocr_confidence,
            "created_at":       r.created_at.isoformat() if r.created_at else None,
        }
        for r in rows
    ]}
