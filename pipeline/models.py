"""
pipeline/models.py
───────────────────
SQLAlchemy ORM models.
Covers: FR-005 (raw_scrape_log), FR-020 (timestamps), FR-021 (is_stale),
        FR-022 (price_history), FR-023 (price_conflict_log), FR-031 (job_execution_log),
        FR-014 (flyer_review_queue), FR-016 (processed_flyers), BR-005 (raw retention).
NFR-010: designed for AWS ca-central-1 (PostgreSQL 16 on RDS).
"""

from __future__ import annotations

import enum
from datetime import datetime, date
from typing import Optional

from sqlalchemy import (
    BigInteger, Boolean, Column, Date, DateTime, Enum, Float,
    ForeignKey, Index, Integer, Numeric, String, Text, UniqueConstraint,
    func, text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, relationship
import uuid


class Base(DeclarativeBase):
    pass


# ── Enums ─────────────────────────────────────────────────────────────────────

class JobStatus(str, enum.Enum):
    QUEUED    = "QUEUED"
    RUNNING   = "RUNNING"
    SUCCESS   = "SUCCESS"
    FAILED    = "FAILED"
    TIMEOUT   = "TIMEOUT"
    PARTIAL   = "PARTIAL_FAILURE"
    DUPLICATE = "DUPLICATE_LOCK"

class PriceSource(str, enum.Enum):
    WEB   = "web"
    FLYER = "flyer"

class ReviewStatus(str, enum.Enum):
    PENDING  = "PENDING_REVIEW"
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


# ── 1. retailers ─────────────────────────────────────────────────────────────

class Retailer(Base):
    """Master list of covered retailers."""
    __tablename__ = "retailers"

    retailer_id  = Column(String(32),  primary_key=True)   # e.g. 'iga'
    display_name = Column(String(128), nullable=False)
    base_url     = Column(String(512), nullable=False)
    language     = Column(String(8),   nullable=False, default="fr-CA")
    enabled      = Column(Boolean,     nullable=False, default=True)
    created_at   = Column(DateTime(timezone=True), server_default=func.now())
    updated_at   = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

    prices       = relationship("NormalizedPrice", back_populates="retailer")


# ── 2. raw_scrape_log (FR-005, BR-005) ───────────────────────────────────────

class RawScrapeLog(Base):
    """
    FR-005: Raw extracted payload stored BEFORE any transformation.
    BR-005: Retained for ≥ 30 days. Partitioned by scraped_at date.
    """
    __tablename__ = "raw_scrape_log"

    id             = Column(BigInteger, primary_key=True, autoincrement=True)
    retailer_id    = Column(String(32),  nullable=False, index=True)
    run_id         = Column(UUID(as_uuid=True), nullable=False, index=True)
    scraped_at     = Column(DateTime(timezone=True), nullable=False, server_default=func.now())
    http_status    = Column(Integer,     nullable=True)
    product_url    = Column(String(2048), nullable=True)
    raw_payload    = Column(JSONB,       nullable=False)   # Full extracted JSON
    error_code     = Column(String(64),  nullable=True)    # e.g. STRUCTURE_CHANGED, CAPTCHA_BLOCK

    __table_args__ = (
        Index("ix_raw_scrape_retailer_date", "retailer_id", "scraped_at"),
    )


# ── 3. normalized_prices (FR-004, FR-020, FR-021, FR-024) ────────────────────

class NormalizedPrice(Base):
    """
    FR-004: Normalized, deduplicated price per (retailer, SKU).
    FR-020: Timestamps on every record.
    FR-021: is_stale flag set when scraper fails.
    FR-024: Upsert-keyed on (retailer_id, sku).
    """
    __tablename__ = "normalized_prices"

    id                 = Column(BigInteger, primary_key=True, autoincrement=True)
    retailer_id        = Column(String(32), ForeignKey("retailers.retailer_id"), nullable=False)
    sku                = Column(String(128), nullable=False)
    store_region       = Column(String(64),  nullable=True)
    product_name       = Column(String(512), nullable=False)
    product_name_fr    = Column(String(512), nullable=True)
    brand              = Column(String(256), nullable=True)
    unit_size          = Column(Float,       nullable=True)
    unit_of_measure    = Column(String(32),  nullable=True)   # g, kg, ml, L, unit
    category_raw       = Column(String(256), nullable=True)
    current_price      = Column(Numeric(10, 2), nullable=False)
    regular_price      = Column(Numeric(10, 2), nullable=True)
    price_per_100g     = Column(Numeric(10, 4), nullable=True)  # computed
    is_promotional     = Column(Boolean,     nullable=False, default=False)
    promo_end_date     = Column(Date,        nullable=True)
    source             = Column(Enum(PriceSource), nullable=False, default=PriceSource.WEB)
    is_stale           = Column(Boolean,     nullable=False, default=False)  # FR-021
    scraped_at         = Column(DateTime(timezone=True), nullable=False)     # FR-020
    normalized_at      = Column(DateTime(timezone=True), server_default=func.now())  # FR-020
    updated_at         = Column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())

    retailer = relationship("Retailer", back_populates="prices")

    __table_args__ = (
        UniqueConstraint("retailer_id", "sku", name="uq_retailer_sku"),
        Index("ix_np_retailer_id",    "retailer_id"),
        Index("ix_np_product_name",   "product_name"),
        Index("ix_np_is_stale",       "is_stale"),
        Index("ix_np_is_promo",       "is_promotional"),
        Index("ix_np_scraped_at",     "scraped_at"),
    )


# ── 4. price_history (FR-022) ────────────────────────────────────────────────

class PriceHistory(Base):
    """
    FR-022: One row per (retailer, sku, date). Archived after 28 days.
    Enables deal scoring baseline.
    """
    __tablename__ = "price_history"

    id            = Column(BigInteger, primary_key=True, autoincrement=True)
    retailer_id   = Column(String(32),  nullable=False)
    sku           = Column(String(128), nullable=False)
    price_date    = Column(Date,        nullable=False)
    current_price = Column(Numeric(10, 2), nullable=False)
    regular_price = Column(Numeric(10, 2), nullable=True)
    is_promotional = Column(Boolean,   nullable=False, default=False)
    source        = Column(Enum(PriceSource), nullable=False, default=PriceSource.WEB)
    is_archived   = Column(Boolean,    nullable=False, default=False)  # FR-022 cold partition
    created_at    = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        UniqueConstraint("retailer_id", "sku", "price_date", name="uq_history_retailer_sku_date"),
        Index("ix_ph_retailer_date",  "retailer_id", "price_date"),
        Index("ix_ph_archived",       "is_archived"),
    )


# ── 5. price_conflict_log (FR-023) ───────────────────────────────────────────

class PriceConflictLog(Base):
    """
    FR-023: Records superseded price when two scraper runs complete same day.
    """
    __tablename__ = "price_conflict_log"

    id                   = Column(BigInteger, primary_key=True, autoincrement=True)
    retailer_id          = Column(String(32),  nullable=False)
    sku                  = Column(String(128), nullable=False)
    conflict_date        = Column(Date,        nullable=False)
    superseded_price     = Column(Numeric(10, 2), nullable=False)
    superseded_scraped_at = Column(DateTime(timezone=True), nullable=False)
    winning_price        = Column(Numeric(10, 2), nullable=False)
    winning_scraped_at   = Column(DateTime(timezone=True), nullable=False)
    created_at           = Column(DateTime(timezone=True), server_default=func.now())


# ── 6. flyer_sources (FR-010) ────────────────────────────────────────────────

class FlyerSource(Base):
    """
    FR-010: Tracked flyer source URLs per retailer.
    """
    __tablename__ = "flyer_sources"

    id          = Column(Integer,    primary_key=True, autoincrement=True)
    retailer_id = Column(String(32), nullable=False, index=True)
    source_url  = Column(String(2048), nullable=False)
    format      = Column(String(32), nullable=False, default="pdf")   # pdf, image, reebee, flipp
    language    = Column(String(8),  nullable=False, default="fr-CA")
    enabled     = Column(Boolean,    nullable=False, default=True)
    created_at  = Column(DateTime(timezone=True), server_default=func.now())


# ── 7. processed_flyers (FR-016, dedup) ──────────────────────────────────────

class ProcessedFlyer(Base):
    """
    FR-016: SHA-256 hash registry to prevent reprocessing identical flyers.
    """
    __tablename__ = "processed_flyers"

    id            = Column(Integer,   primary_key=True, autoincrement=True)
    retailer_id   = Column(String(32), nullable=False, index=True)
    file_hash     = Column(String(64), nullable=False, unique=True)   # SHA-256 hex
    source_url    = Column(String(2048), nullable=True)
    week_start    = Column(Date,       nullable=True)
    page_count    = Column(Integer,    nullable=True)
    processed_at  = Column(DateTime(timezone=True), server_default=func.now())
    items_extracted = Column(Integer,  nullable=True)
    items_published = Column(Integer,  nullable=True)
    items_queued    = Column(Integer,  nullable=True)   # sent to review queue


# ── 8. flyer_raw_items (FR-013) ──────────────────────────────────────────────

class FlyerRawItem(Base):
    """
    Raw OCR-extracted line item from a flyer before confidence gating.
    FR-013: All extracted fields stored.
    """
    __tablename__ = "flyer_raw_items"

    id                  = Column(BigInteger, primary_key=True, autoincrement=True)
    retailer_id         = Column(String(32),  nullable=False, index=True)
    flyer_hash          = Column(String(64),  nullable=False, index=True)
    product_name_raw    = Column(Text,        nullable=True)
    promotional_price   = Column(Numeric(10, 2), nullable=True)
    regular_price       = Column(Numeric(10, 2), nullable=True)
    promo_start_date    = Column(Date,        nullable=True)
    promo_end_date      = Column(Date,        nullable=True)
    participating_regions = Column(Text,      nullable=True)
    ocr_confidence      = Column(Float,       nullable=False)   # 0.0–1.0
    page_number         = Column(Integer,     nullable=True)
    raw_ocr_response    = Column(JSONB,       nullable=True)
    extracted_at        = Column(DateTime(timezone=True), server_default=func.now())


# ── 9. flyer_review_queue (FR-014) ───────────────────────────────────────────

class FlyerReviewQueue(Base):
    """
    FR-014: Items with OCR confidence < threshold routed here for manual review.
    """
    __tablename__ = "flyer_review_queue"

    id               = Column(BigInteger, primary_key=True, autoincrement=True)
    raw_item_id      = Column(BigInteger, ForeignKey("flyer_raw_items.id"), nullable=False)
    retailer_id      = Column(String(32),  nullable=False, index=True)
    product_name_raw = Column(Text,        nullable=True)
    promotional_price = Column(Numeric(10, 2), nullable=True)
    ocr_confidence   = Column(Float,       nullable=False)
    status           = Column(Enum(ReviewStatus), nullable=False, default=ReviewStatus.PENDING)
    reviewer_notes   = Column(Text,        nullable=True)
    reviewed_at      = Column(DateTime(timezone=True), nullable=True)
    created_at       = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("ix_frq_status",       "status"),
        Index("ix_frq_retailer",     "retailer_id"),
    )


# ── 10. job_execution_log (FR-031) ───────────────────────────────────────────

class JobExecutionLog(Base):
    """
    FR-031: Full audit trail of every Celery task execution.
    One START row + one COMPLETION row per task execution.
    """
    __tablename__ = "job_execution_log"

    id                = Column(BigInteger, primary_key=True, autoincrement=True)
    task_id           = Column(String(255), nullable=False, index=True)
    task_name         = Column(String(255), nullable=False)
    retailer_id       = Column(String(32),  nullable=True,  index=True)
    run_date          = Column(Date,        nullable=False,  index=True)
    started_at        = Column(DateTime(timezone=True), nullable=True)
    completed_at      = Column(DateTime(timezone=True), nullable=True)
    status            = Column(Enum(JobStatus), nullable=False)
    records_processed = Column(Integer,     nullable=True)
    error_message     = Column(Text,        nullable=True)
    retry_count       = Column(Integer,     nullable=False, default=0)
    failure_scope     = Column(String(32),  nullable=True)  # 'full' | 'partial'
    created_at        = Column(DateTime(timezone=True), server_default=func.now())

    __table_args__ = (
        Index("ix_jel_task_id",       "task_id"),
        Index("ix_jel_run_date",      "run_date"),
        Index("ix_jel_status",        "status"),
    )
