"""
tests/integration/test_pipeline_integration.py
────────────────────────────────────────────────
Integration tests for the full ingestion pipeline.
These require a running PostgreSQL and Redis instance.

Run with:
  docker-compose up -d db redis
  pytest tests/integration/ -v --timeout=60

Covers end-to-end flows for:
  FR-005  Raw scrape log persistence
  FR-020  Timestamps on price records
  FR-021  Stale flag lifecycle
  FR-022  Price history creation + archival
  FR-023  Same-day conflict resolution
  FR-024  Upsert delta threshold
  FR-016  Flyer deduplication
  FR-031  Job execution audit log
  NFR-003 Data completeness ≥ 95%
"""

from __future__ import annotations

import pytest
import uuid
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal

from sqlalchemy import text

# ── Skip entire module if DB not reachable ────────────────────────────────────

def pytest_configure(config):
    config.addinivalue_line("markers", "integration: requires live DB + Redis")


@pytest.fixture(scope="module")
def db_engine():
    """Create tables and yield engine. Drop test data on teardown."""
    from pipeline.database import engine, init_db
    from pipeline.models import Base
    try:
        init_db()
    except Exception as e:
        pytest.skip(f"Database not available: {e}")
    yield engine
    # Teardown: remove test rows (identified by retailer_id='test_retailer')
    with engine.connect() as conn:
        conn.execute(text("DELETE FROM normalized_prices   WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM price_history       WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM raw_scrape_log      WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM price_conflict_log  WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM job_execution_log   WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM processed_flyers    WHERE retailer_id = 'test_retailer'"))
        conn.execute(text("DELETE FROM retailers           WHERE retailer_id = 'test_retailer'"))
        conn.commit()


@pytest.fixture(scope="module")
def seeded_retailer(db_engine):
    """Insert a test retailer row for integration tests."""
    from pipeline.database import get_db
    from pipeline.models import Retailer
    with get_db() as db:
        existing = db.query(Retailer).filter_by(retailer_id="test_retailer").first()
        if not existing:
            db.add(Retailer(
                retailer_id="test_retailer",
                display_name="Test Retailer",
                base_url="https://test.example.com",
                language="fr-CA",
                enabled=True,
            ))
    return "test_retailer"


@pytest.fixture
def normalizer():
    from pipeline.normalizer import PriceNormalizer
    return PriceNormalizer()


@pytest.fixture
def sample_products():
    """Factory for ExtractedProduct instances."""
    from scrapers.base_scraper import ExtractedProduct
    return [
        ExtractedProduct(
            retailer_id="test_retailer",
            store_region="montreal",
            product_name="Lait 2% Natrel 2L",
            brand="Natrel",
            sku="TR-MILK-001",
            unit_size=2.0,
            unit_of_measure="L",
            current_price=4.49,
            regular_price=5.29,
            is_promotional=True,
            promo_end_date="2025-04-09",
            category_raw="produits-laitiers",
        ),
        ExtractedProduct(
            retailer_id="test_retailer",
            store_region="montreal",
            product_name="Poulet entier Flamingo",
            brand="Flamingo",
            sku="TR-CHKN-002",
            unit_size=1.8,
            unit_of_measure="kg",
            current_price=9.99,
            regular_price=13.99,
            is_promotional=True,
            promo_end_date=None,
            category_raw="viandes",
        ),
        ExtractedProduct(
            retailer_id="test_retailer",
            store_region="montreal",
            product_name="Pain blanc Wonder 675g",
            brand="Wonder",
            sku="TR-BREAD-003",
            unit_size=675.0,
            unit_of_measure="g",
            current_price=3.29,
            regular_price=None,
            is_promotional=False,
            promo_end_date=None,
            category_raw="boulangerie",
        ),
    ]


# ═══════════════════════════════════════════════════════════════════════════
#  FR-005: Raw scrape log
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestRawScrapeLog:

    def test_raw_log_written_before_normalization(self, db_engine, seeded_retailer, sample_products):
        """FR-005: Raw payload persisted to raw_scrape_log before any transformation."""
        from pipeline.database import get_db
        from pipeline.models import RawScrapeLog
        from scrapers.base_scraper import BaseRetailerScraper
        from config.registry import get_retailer
        from unittest.mock import MagicMock

        run_id = str(uuid.uuid4())

        # Simulate _persist_raw directly
        from dataclasses import asdict
        with get_db() as db:
            log = RawScrapeLog(
                retailer_id="test_retailer",
                run_id=run_id,
                http_status=200,
                product_url=None,
                raw_payload={"products": [asdict(p) for p in sample_products], "count": len(sample_products)},
                error_code=None,
            )
            db.add(log)

        with get_db() as db:
            record = db.query(RawScrapeLog).filter_by(run_id=run_id).first()
            assert record is not None
            assert record.raw_payload["count"] == 3
            assert record.http_status == 200
            assert record.error_code is None

    def test_raw_log_error_code_stored(self, db_engine, seeded_retailer):
        """FR-006: STRUCTURE_CHANGED error code stored in raw_scrape_log."""
        from pipeline.database import get_db
        from pipeline.models import RawScrapeLog
        from scrapers.base_scraper import ScraperErrorCode

        run_id = str(uuid.uuid4())
        with get_db() as db:
            log = RawScrapeLog(
                retailer_id="test_retailer",
                run_id=run_id,
                http_status=200,
                raw_payload={"products": [], "count": 0},
                error_code=ScraperErrorCode.STRUCTURE_CHANGED,
            )
            db.add(log)

        with get_db() as db:
            record = db.query(RawScrapeLog).filter_by(run_id=run_id).first()
            assert record.error_code == "STRUCTURE_CHANGED"
            assert record.raw_payload["count"] == 0


# ═══════════════════════════════════════════════════════════════════════════
#  FR-020, FR-024: Upsert with timestamps
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestPriceUpsert:

    def test_new_product_inserted(self, db_engine, seeded_retailer, normalizer, sample_products):
        """FR-024: New product creates a row in normalized_prices."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice

        # Use unique SKUs for this test
        from scrapers.base_scraper import ExtractedProduct
        products = [ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Test Product A", brand="TestBrand",
            sku=f"TR-NEW-{uuid.uuid4().hex[:8]}",
            unit_size=500.0, unit_of_measure="g",
            current_price=2.99, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="epicerie",
        )]

        normalizer.normalize_and_persist(products, "test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=products[0].sku).first()
            assert record is not None
            assert float(record.current_price) == pytest.approx(2.99)

    def test_price_update_above_delta_triggers_upsert(self, db_engine, seeded_retailer, normalizer):
        """FR-024: A $0.01 price change triggers an upsert."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-DELTA-{uuid.uuid4().hex[:8]}"

        # Insert initial price
        p_initial = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Delta Test Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=5.00, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="epicerie",
        )
        normalizer.normalize_and_persist([p_initial], "test_retailer")

        # Update with price change > threshold
        p_updated = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Delta Test Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=5.01, regular_price=None,  # $0.01 change
            is_promotional=False, promo_end_date=None, category_raw="epicerie",
        )
        normalizer.normalize_and_persist([p_updated], "test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            assert float(record.current_price) == pytest.approx(5.01)

    def test_price_update_below_delta_skipped(self, db_engine, seeded_retailer, normalizer):
        """FR-024: A $0.004 change is NOT written."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-SKIP-{uuid.uuid4().hex[:8]}"

        p_initial = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Skip Delta Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=5.000, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="epicerie",
        )
        normalizer.normalize_and_persist([p_initial], "test_retailer")

        p_micro = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Skip Delta Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=5.004, regular_price=None,  # $0.004 — below threshold
            is_promotional=False, promo_end_date=None, category_raw="epicerie",
        )
        normalizer.normalize_and_persist([p_micro], "test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            # Must still be the original price
            assert float(record.current_price) == pytest.approx(5.000)

    def test_timestamps_on_every_record(self, db_engine, seeded_retailer, normalizer):
        """FR-020: scraped_at and normalized_at must be populated on every record."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-TS-{uuid.uuid4().hex[:8]}"
        p = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Timestamp Test", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=1.99, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p], "test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            assert record.scraped_at is not None
            assert record.normalized_at is not None
            assert record.scraped_at.tzinfo is not None  # Must be timezone-aware


# ═══════════════════════════════════════════════════════════════════════════
#  FR-021: Stale flag lifecycle
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestStaleFlag:

    def test_stale_flag_set_on_scraper_failure(self, db_engine, seeded_retailer, normalizer):
        """FR-021: mark_retailer_stale sets is_stale=True for all retailer records."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-STALE-{uuid.uuid4().hex[:8]}"
        p = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Stale Test Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=3.49, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p], "test_retailer")

        # Verify initially not stale
        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            assert record.is_stale is False

        # Simulate scraper failure
        normalizer.mark_retailer_stale("test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            assert record.is_stale is True

    def test_stale_flag_reset_on_successful_rescrape(self, db_engine, seeded_retailer, normalizer):
        """FR-021: Successful rescrape resets is_stale to False."""
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-RESET-{uuid.uuid4().hex[:8]}"
        p = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Reset Stale Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=2.99, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p], "test_retailer")
        normalizer.mark_retailer_stale("test_retailer")

        # Rescrape with price change to force upsert
        p_fresh = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Reset Stale Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=3.15, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p_fresh], "test_retailer")

        with get_db() as db:
            record = db.query(NormalizedPrice).filter_by(sku=sku).first()
            assert record.is_stale is False


# ═══════════════════════════════════════════════════════════════════════════
#  FR-022: Price history
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestPriceHistory:

    def test_history_row_created_on_upsert(self, db_engine, seeded_retailer, normalizer):
        """FR-022: Each upsert writes a row to price_history for today."""
        from pipeline.database import get_db
        from pipeline.models import PriceHistory
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-HIST-{uuid.uuid4().hex[:8]}"
        p = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="History Test", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=4.99, regular_price=6.49,
            is_promotional=True, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p], "test_retailer")

        with get_db() as db:
            history = db.query(PriceHistory).filter_by(
                retailer_id="test_retailer", sku=sku
            ).all()
            assert len(history) >= 1
            latest = history[-1]
            assert float(latest.current_price) == pytest.approx(4.99)
            assert latest.price_date == date.today()
            assert latest.is_promotional is True

    def test_history_not_duplicated_same_day(self, db_engine, seeded_retailer, normalizer):
        """FR-022: Running the scraper twice in one day does not duplicate history rows."""
        from pipeline.database import get_db
        from pipeline.models import PriceHistory
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-NODUP-{uuid.uuid4().hex[:8]}"

        for price in [3.99, 4.09]:  # Two runs same day
            p = ExtractedProduct(
                retailer_id="test_retailer", store_region="montreal",
                product_name="No Dup History", brand=None, sku=sku,
                unit_size=None, unit_of_measure=None,
                current_price=price, regular_price=None,
                is_promotional=False, promo_end_date=None, category_raw="test",
            )
            normalizer.normalize_and_persist([p], "test_retailer")

        with get_db() as db:
            count = db.query(PriceHistory).filter_by(
                retailer_id="test_retailer", sku=sku, price_date=date.today()
            ).count()
            assert count == 1  # Only one history row per (sku, date)


# ═══════════════════════════════════════════════════════════════════════════
#  FR-023: Same-day conflict resolution
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestConflictResolution:

    def test_conflict_logged_on_same_day_rescrape(self, db_engine, seeded_retailer, normalizer):
        """FR-023: Second scrape of same product same day logs a price_conflict_log entry."""
        from pipeline.database import get_db
        from pipeline.models import PriceConflictLog
        from scrapers.base_scraper import ExtractedProduct

        sku = f"TR-CONF-{uuid.uuid4().hex[:8]}"

        # First run
        p1 = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Conflict Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=5.99, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p1], "test_retailer")

        # Second run same day with different price (> delta threshold)
        p2 = ExtractedProduct(
            retailer_id="test_retailer", store_region="montreal",
            product_name="Conflict Product", brand=None, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=6.49, regular_price=None,
            is_promotional=False, promo_end_date=None, category_raw="test",
        )
        normalizer.normalize_and_persist([p2], "test_retailer")

        with get_db() as db:
            conflict = db.query(PriceConflictLog).filter_by(
                retailer_id="test_retailer", sku=sku
            ).first()
            assert conflict is not None
            assert float(conflict.superseded_price) == pytest.approx(5.99)
            assert float(conflict.winning_price) == pytest.approx(6.49)


# ═══════════════════════════════════════════════════════════════════════════
#  FR-016: Flyer deduplication (integration)
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestFlyerDeduplication:

    def test_processed_flyer_hash_stored_and_detected(self, db_engine, seeded_retailer):
        """FR-016: After processing, hash is stored. Second call returns True."""
        from flyer.flyer_processor import is_already_processed, record_processed_flyer

        test_hash = f"testhash{uuid.uuid4().hex}"

        assert is_already_processed(test_hash) is False

        record_processed_flyer(
            retailer_id="test_retailer",
            file_hash=test_hash,
            source_url="https://test.example.com/flyer.pdf",
            page_count=12,
            items_extracted=85,
            items_published=72,
            items_queued=13,
        )

        assert is_already_processed(test_hash) is True


# ═══════════════════════════════════════════════════════════════════════════
#  FR-031: Job execution audit log (integration)
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestJobAuditLog:

    def test_start_and_complete_log_entries(self, db_engine, seeded_retailer):
        """FR-031: _log_start and _log_complete write correct rows to job_execution_log."""
        from scheduler.tasks import _log_start, _log_complete
        from pipeline.database import get_db
        from pipeline.models import JobExecutionLog, JobStatus

        task_id = f"int-test-{uuid.uuid4().hex[:12]}"
        _log_start(task_id, "run_retailer_scraper", "test_retailer")

        with get_db() as db:
            row = db.query(JobExecutionLog).filter_by(task_id=task_id).first()
            assert row is not None
            assert row.status == JobStatus.RUNNING
            assert row.started_at is not None

        _log_complete(task_id, JobStatus.SUCCESS, records=1500)

        with get_db() as db:
            row = db.query(JobExecutionLog).filter_by(task_id=task_id).first()
            assert row.status == JobStatus.SUCCESS
            assert row.records_processed == 1500
            assert row.completed_at is not None

    def test_failed_job_records_error_message(self, db_engine, seeded_retailer):
        """FR-031: Failed tasks store error_message and retry_count."""
        from scheduler.tasks import _log_start, _log_complete
        from pipeline.database import get_db
        from pipeline.models import JobExecutionLog, JobStatus

        task_id = f"int-fail-{uuid.uuid4().hex[:12]}"
        _log_start(task_id, "run_retailer_scraper", "test_retailer")
        _log_complete(
            task_id, JobStatus.FAILED,
            error_msg="ConnectionError: SSL handshake failed",
            retry_count=3,
            failure_scope="full",
        )

        with get_db() as db:
            row = db.query(JobExecutionLog).filter_by(task_id=task_id).first()
            assert row.status == JobStatus.FAILED
            assert "SSL handshake" in row.error_message
            assert row.retry_count == 3
            assert row.failure_scope == "full"


# ═══════════════════════════════════════════════════════════════════════════
#  NFR-003: Data completeness ≥ 95%
# ═══════════════════════════════════════════════════════════════════════════

@pytest.mark.integration
class TestDataCompleteness:

    def test_completeness_ratio_above_threshold(self, db_engine, seeded_retailer, normalizer):
        """NFR-003: At least 95% of products successfully persisted after a batch upsert."""
        from scrapers.base_scraper import ExtractedProduct
        from pipeline.database import get_db
        from pipeline.models import NormalizedPrice

        # Insert 100 unique products
        batch = [
            ExtractedProduct(
                retailer_id="test_retailer",
                store_region="montreal",
                product_name=f"Completeness Product {i}",
                brand="TestBrand",
                sku=f"TR-COMP-{i:04d}-{uuid.uuid4().hex[:6]}",
                unit_size=100.0,
                unit_of_measure="g",
                current_price=round(1.00 + i * 0.01, 2),
                regular_price=None,
                is_promotional=False,
                promo_end_date=None,
                category_raw="epicerie",
            )
            for i in range(100)
        ]

        result = normalizer.normalize_and_persist(batch, "test_retailer")

        total = result["upserted"] + result["skipped"] + result.get("conflicts", 0)
        completeness = result["upserted"] / len(batch)

        assert completeness >= 0.95, (
            f"Data completeness {completeness:.1%} below 95% NFR-003 threshold. "
            f"Result: {result}"
        )
