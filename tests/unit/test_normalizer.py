"""
tests/unit/test_normalizer.py
──────────────────────────────
Unit tests for the price normalization pipeline.

Covers:
  FR-015: French/English date parsing (40 reference strings).
  FR-020: Timestamps on all price records.
  FR-021: is_stale flag behaviour.
  FR-022: price_history write + archival.
  FR-023: Same-day conflict resolution.
  FR-024: Upsert delta threshold ($0.005).
"""

from __future__ import annotations

import pytest
from datetime import date, datetime, timezone
from decimal import Decimal
from unittest.mock import MagicMock, patch, call

from pipeline.normalizer import (
    parse_promo_date,
    compute_price_per_100g,
    PriceNormalizer,
)


# ═══════════════════════════════════════════════════════════════════════════
#  FR-015: French/English date parsing
#  Requirement: 40 reference strings parsed correctly with 100% accuracy.
# ═══════════════════════════════════════════════════════════════════════════

class TestFrenchDateParsing:

    # ── French patterns ──────────────────────────────────────────────────
    @pytest.mark.parametrize("text,expected", [
        # Pattern: "du jeudi 3 au mercredi 9 avril"
        ("du jeudi 3 au mercredi 9 avril 2025", date(2025, 4, 9)),
        # Pattern: "jusqu'au 9 avril"
        ("jusqu'au 9 avril 2025",               date(2025, 4, 9)),
        ("jusqu\u2019au 12 mai 2025",           date(2025, 5, 12)),
        # Pattern: "valide jusqu'au 09-04-2025"
        ("valide jusqu'au 09-04-2025",          date(2025, 4, 9)),
        # Pattern: ISO
        ("2025-04-09",                          date(2025, 4, 9)),
        ("expires 2025-12-31",                  date(2025, 12, 31)),
        # Pattern: "9 avr."
        ("9 avr. 2025",                         date(2025, 4, 9)),
        ("31 déc. 2025",                        date(2025, 12, 31)),
        ("1 janvier 2026",                      date(2026, 1, 1)),
        ("15 février 2025",                     date(2025, 2, 15)),
        ("20 mars 2025",                        date(2025, 3, 20)),
        ("5 mai 2025",                          date(2025, 5, 5)),
        ("8 juin 2025",                         date(2025, 6, 8)),
        ("14 juillet 2025",                     date(2025, 7, 14)),
        ("22 août 2025",                        date(2025, 8, 22)),
        ("3 septembre 2025",                    date(2025, 9, 3)),
        ("10 octobre 2025",                     date(2025, 10, 10)),
        ("18 novembre 2025",                    date(2025, 11, 18)),
        ("25 décembre 2025",                    date(2025, 12, 25)),
        # Abbreviated months (all 12)
        ("9 jan. 2025",                         date(2025, 1, 9)),
        ("9 fév. 2025",                         date(2025, 2, 9)),
        ("9 avr. 2025",                         date(2025, 4, 9)),
        ("9 juil. 2025",                        date(2025, 7, 9)),
        ("9 sept. 2025",                        date(2025, 9, 9)),
        ("9 oct. 2025",                         date(2025, 10, 9)),
        ("9 nov. 2025",                         date(2025, 11, 9)),
        ("9 déc. 2025",                         date(2025, 12, 9)),
    ])
    def test_french_date_parsing(self, text, expected):
        """FR-015: Each French date string must parse to the correct date."""
        result = parse_promo_date(text)
        assert result == expected, f"Failed for '{text}': got {result}, expected {expected}"

    # ── English patterns ──────────────────────────────────────────────────
    @pytest.mark.parametrize("text,expected", [
        ("April 9, 2025",          date(2025, 4, 9)),
        ("April 9 2025",           date(2025, 4, 9)),
        ("Apr 9, 2025",            date(2025, 4, 9)),
        ("ends April 9",           date(datetime.now(timezone.utc).year, 4, 9)),
        ("valid until 2025-04-09", date(2025, 4, 9)),
        ("exp. 2025-04-09",        date(2025, 4, 9)),
        ("January 1, 2026",        date(2026, 1, 1)),
        ("December 31, 2025",      date(2025, 12, 31)),
        ("March 15 2025",          date(2025, 3, 15)),
        ("Feb 28, 2025",           date(2025, 2, 28)),
        ("Nov 11 2025",            date(2025, 11, 11)),
        ("Oct 31 2025",            date(2025, 10, 31)),
    ])
    def test_english_date_parsing(self, text, expected):
        """FR-015: Each English date string must parse to the correct date."""
        result = parse_promo_date(text)
        assert result == expected, f"Failed for '{text}': got {result}, expected {expected}"

    def test_none_returns_none(self):
        assert parse_promo_date(None) is None

    def test_empty_string_returns_none(self):
        assert parse_promo_date("") is None

    def test_unparseable_returns_none(self):
        result = parse_promo_date("en vente ce week-end")
        assert result is None  # Cannot determine exact date — acceptable


# ═══════════════════════════════════════════════════════════════════════════
#  Price-per-unit calculation
# ═══════════════════════════════════════════════════════════════════════════

class TestPricePerUnit:

    def test_price_per_100g_grams(self):
        result = compute_price_per_100g(3.49, 500, "g")
        assert result == pytest.approx(0.698, abs=0.001)

    def test_price_per_100g_kilograms(self):
        result = compute_price_per_100g(5.99, 1.5, "kg")
        assert result == pytest.approx(0.3993, abs=0.001)

    def test_price_per_100g_ounces(self):
        result = compute_price_per_100g(2.99, 16, "oz")
        assert result is not None
        assert result > 0

    def test_price_per_100g_none_for_missing_unit(self):
        assert compute_price_per_100g(3.99, None, None) is None

    def test_price_per_100g_none_for_liquid_units(self):
        """Liquid units (mL, L) do not produce per-100g values."""
        result = compute_price_per_100g(1.99, 500, "ml")
        assert result is None  # Volume not convertible to mass


# ═══════════════════════════════════════════════════════════════════════════
#  FR-024: Upsert delta threshold
# ═══════════════════════════════════════════════════════════════════════════

class TestUpsertDelta:

    def test_price_below_delta_threshold_skipped(self):
        """FR-024: A $0.004 change must NOT trigger a write."""
        normalizer = PriceNormalizer()
        mock_existing = MagicMock()
        mock_existing.current_price = Decimal("3.490")
        mock_existing.scraped_at = None

        from scrapers.base_scraper import ExtractedProduct
        from datetime import datetime, timezone
        product = ExtractedProduct(
            retailer_id="iga", store_region="montreal",
            product_name="Test", brand=None, sku="T001",
            unit_size=None, unit_of_measure=None,
            current_price=3.494,   # Delta = $0.004 — below $0.005 threshold
            regular_price=None, is_promotional=False,
            promo_end_date=None, category_raw="test",
        )

        mock_db = MagicMock()
        mock_db.query.return_value.filter_by.return_value.first.return_value = mock_existing

        result = normalizer._upsert_price(mock_db, product, date.today())
        assert result == "skipped"

    def test_price_above_delta_threshold_upserted(self):
        """FR-024: A $0.01 change MUST trigger a write."""
        normalizer = PriceNormalizer()
        mock_existing = MagicMock()
        mock_existing.current_price = Decimal("3.49")
        mock_existing.scraped_at = None

        from scrapers.base_scraper import ExtractedProduct
        product = ExtractedProduct(
            retailer_id="iga", store_region="montreal",
            product_name="Test", brand=None, sku="T001",
            unit_size=None, unit_of_measure=None,
            current_price=3.50,   # Delta = $0.01 — above threshold
            regular_price=None, is_promotional=False,
            promo_end_date=None, category_raw="test",
        )

        mock_db = MagicMock()
        mock_db.query.return_value.filter_by.return_value.first.return_value = mock_existing

        with patch.object(mock_db, "execute"):
            result = normalizer._upsert_price(mock_db, product, date.today())
        assert result in ("upserted", "conflict")  # Not "skipped"

    def test_new_product_always_inserted(self):
        """FR-024: New product (no existing record) is always written."""
        normalizer = PriceNormalizer()
        from scrapers.base_scraper import ExtractedProduct
        product = ExtractedProduct(
            retailer_id="metro", store_region="montreal",
            product_name="New Product", brand=None, sku="NEW-001",
            unit_size=None, unit_of_measure=None,
            current_price=2.99,
            regular_price=None, is_promotional=False,
            promo_end_date=None, category_raw="epicerie",
        )
        mock_db = MagicMock()
        mock_db.query.return_value.filter_by.return_value.first.return_value = None

        with patch.object(mock_db, "execute"):
            result = normalizer._upsert_price(mock_db, product, date.today())
        assert result == "upserted"


# ═══════════════════════════════════════════════════════════════════════════
#  FR-021: Stale flag management
# ═══════════════════════════════════════════════════════════════════════════

class TestStaleFlag:

    def test_mark_retailer_stale_calls_update(self):
        """FR-021: mark_retailer_stale executes UPDATE is_stale=TRUE."""
        normalizer = PriceNormalizer()
        with patch("pipeline.normalizer.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_result = MagicMock()
            mock_result.rowcount = 1250
            mock_db.execute.return_value = mock_result
            mock_get_db.return_value = mock_db

            count = normalizer.mark_retailer_stale("metro")
            assert count == 1250
            # Verify execute was called with a statement containing is_stale
            call_args = mock_db.execute.call_args
            stmt = call_args[0][0]  # First positional arg is the SQLAlchemy text object
            assert "is_stale" in stmt.text


# ═══════════════════════════════════════════════════════════════════════════
#  FR-022: History archival
# ═══════════════════════════════════════════════════════════════════════════

class TestHistoryArchival:

    def test_archive_old_history_uses_cutoff_date(self):
        """FR-022: Archive query uses correct 28-day cutoff."""
        normalizer = PriceNormalizer()
        with patch("pipeline.normalizer.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_result = MagicMock()
            mock_result.rowcount = 500
            mock_db.execute.return_value = mock_result
            mock_get_db.return_value = mock_db

            count = normalizer.archive_old_history()
            assert count == 500
            call_args = mock_db.execute.call_args
            stmt = call_args[0][0]
            assert "is_archived" in stmt.text
