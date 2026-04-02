"""
tests/unit/test_flyer_processor.py
────────────────────────────────────
Unit tests for the flyer ingestion subsystem.
Covers FR-010 to FR-018.
"""

from __future__ import annotations

import pytest
import hashlib
from datetime import date
from decimal import Decimal
from unittest.mock import AsyncMock, MagicMock, patch

from flyer.flyer_processor import (
    FlyerDownloader,
    FlyerItemExtractor,
    FlyerPersister,
    detect_mime_type,
    is_already_processed,
)


# ═══════════════════════════════════════════════════════════════════════════
#  FR-011: Download integrity checks
# ═══════════════════════════════════════════════════════════════════════════

class TestFlyerDownloader:

    @pytest.mark.asyncio
    async def test_valid_pdf_download_returns_hash(self):
        """FR-011: Valid PDF download returns bytes and SHA-256 hash."""
        pdf_bytes = b"%PDF-1.4 test content"
        mock_response = MagicMock()
        mock_response.content = pdf_bytes
        mock_response.raise_for_status = MagicMock()

        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = AsyncMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.get = AsyncMock(return_value=mock_response)
            mock_client_cls.return_value = mock_client

            downloader = FlyerDownloader()
            data, sha256 = await downloader.download("https://example.com/flyer.pdf")

        assert data == pdf_bytes
        expected_hash = hashlib.sha256(pdf_bytes).hexdigest()
        assert sha256 == expected_hash

    @pytest.mark.asyncio
    async def test_zero_byte_download_raises(self):
        """FR-011: Zero-byte download raises DOWNLOAD_CORRUPT."""
        mock_response = MagicMock()
        mock_response.content = b""
        mock_response.raise_for_status = MagicMock()

        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = AsyncMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.get = AsyncMock(return_value=mock_response)
            mock_client_cls.return_value = mock_client

            downloader = FlyerDownloader()
            with pytest.raises(ValueError, match="DOWNLOAD_CORRUPT"):
                await downloader.download("https://example.com/flyer.pdf")

    @pytest.mark.asyncio
    async def test_invalid_header_raises_corrupt(self):
        """FR-011: File with invalid magic bytes raises DOWNLOAD_CORRUPT."""
        mock_response = MagicMock()
        mock_response.content = b"\x00\x00\x00\x00 not a real file"
        mock_response.raise_for_status = MagicMock()

        with patch("httpx.AsyncClient") as mock_client_cls:
            mock_client = AsyncMock()
            mock_client.__aenter__ = AsyncMock(return_value=mock_client)
            mock_client.__aexit__ = AsyncMock(return_value=False)
            mock_client.get = AsyncMock(return_value=mock_response)
            mock_client_cls.return_value = mock_client

            downloader = FlyerDownloader()
            with pytest.raises(ValueError, match="DOWNLOAD_CORRUPT"):
                await downloader.download("https://example.com/bad.pdf")


# ═══════════════════════════════════════════════════════════════════════════
#  FR-017: MIME type detection
# ═══════════════════════════════════════════════════════════════════════════

class TestMimeTypeDetection:

    def test_detects_pdf(self):
        assert detect_mime_type(b"%PDF-1.4 content") == "application/pdf"

    def test_detects_png(self):
        assert detect_mime_type(b"\x89PNG\r\n\x1a\n rest") == "image/png"

    def test_detects_jpeg(self):
        assert detect_mime_type(b"\xff\xd8\xff\xe0 rest") == "image/jpeg"

    def test_detects_gif(self):
        assert detect_mime_type(b"GIF89a rest") == "image/gif"

    def test_unknown_returns_octet_stream(self):
        assert detect_mime_type(b"\x00\x00\x00\x00") == "application/octet-stream"


# ═══════════════════════════════════════════════════════════════════════════
#  FR-016: Deduplication
# ═══════════════════════════════════════════════════════════════════════════

class TestFlyerDeduplication:

    def test_is_already_processed_returns_true_for_known_hash(self):
        """FR-016: Known SHA-256 hash detected as duplicate."""
        mock_record = MagicMock()
        with patch("flyer.flyer_processor.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.query.return_value.filter_by.return_value.first.return_value = mock_record
            mock_get_db.return_value = mock_db

            result = is_already_processed("abc123")
            assert result is True

    def test_is_already_processed_returns_false_for_new_hash(self):
        """FR-016: Unknown hash returns False — safe to process."""
        with patch("flyer.flyer_processor.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.query.return_value.filter_by.return_value.first.return_value = None
            mock_get_db.return_value = mock_db

            result = is_already_processed("newhashabc")
            assert result is False


# ═══════════════════════════════════════════════════════════════════════════
#  FR-014: Confidence gating
# ═══════════════════════════════════════════════════════════════════════════

class TestConfidenceGating:

    def test_low_confidence_items_routed_to_review_queue(self):
        """FR-014: Items with confidence < 0.80 go to flyer_review_queue."""
        from flyer.flyer_processor import FlyerItem
        items = [
            FlyerItem(
                retailer_id="iga",
                product_name_raw="Lait 2%",
                promotional_price=3.99,
                regular_price=None,
                promo_start_date=None,
                promo_end_date=None,
                participating_regions=None,
                ocr_confidence=0.72,   # Below 0.80 threshold
                page_number=1,
            )
        ]
        with patch("flyer.flyer_processor.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.add = MagicMock()
            mock_db.flush = MagicMock()
            mock_get_db.return_value = mock_db

            persister = FlyerPersister()
            with patch.object(persister, "_reconcile_with_web"):
                result = persister.persist_items(items, "abc123", threshold=0.80)

            assert result["queued"] == 1
            assert result["published"] == 0

    def test_high_confidence_items_published(self):
        """FR-014: Items with confidence ≥ 0.80 are published."""
        from flyer.flyer_processor import FlyerItem
        items = [
            FlyerItem(
                retailer_id="metro",
                product_name_raw="Poulet entier",
                promotional_price=7.99,
                regular_price=12.99,
                promo_start_date=None,
                promo_end_date=date(2025, 4, 9),
                participating_regions=None,
                ocr_confidence=0.94,   # Above threshold
                page_number=2,
            )
        ]
        with patch("flyer.flyer_processor.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.add = MagicMock()
            mock_db.flush = MagicMock()
            mock_get_db.return_value = mock_db

            persister = FlyerPersister()
            with patch.object(persister, "_reconcile_with_web"):
                result = persister.persist_items(items, "xyz456", threshold=0.80)

            assert result["published"] == 1
            assert result["queued"] == 0

    def test_boundary_confidence_exactly_at_threshold_published(self):
        """FR-014: Exactly 0.80 confidence is published (not queued)."""
        from flyer.flyer_processor import FlyerItem
        items = [
            FlyerItem(
                retailer_id="maxi",
                product_name_raw="Pain blanc",
                promotional_price=2.49,
                regular_price=None,
                promo_start_date=None,
                promo_end_date=None,
                participating_regions=None,
                ocr_confidence=0.80,   # Exactly at boundary
                page_number=1,
            )
        ]
        with patch("flyer.flyer_processor.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.add = MagicMock()
            mock_db.flush = MagicMock()
            mock_get_db.return_value = mock_db

            persister = FlyerPersister()
            with patch.object(persister, "_reconcile_with_web"):
                result = persister.persist_items(items, "boundary123", threshold=0.80)

            assert result["published"] == 1


# ═══════════════════════════════════════════════════════════════════════════
#  FR-018: Flyer / web price reconciliation
# ═══════════════════════════════════════════════════════════════════════════

class TestFlyerReconciliation:

    def test_flyer_price_beats_web_price(self):
        """FR-018: When flyer price < web price, source changes to 'flyer'."""
        from flyer.flyer_processor import FlyerItem, FlyerPersister
        from pipeline.models import NormalizedPrice, PriceSource

        mock_existing = MagicMock(spec=NormalizedPrice)
        mock_existing.current_price = Decimal("4.99")

        item = FlyerItem(
            retailer_id="iga",
            product_name_raw="Lait Natrel",
            promotional_price=3.49,   # Lower than web price
            regular_price=None,
            promo_start_date=None,
            promo_end_date=date(2025, 4, 9),
            participating_regions=None,
            ocr_confidence=0.92,
            page_number=1,
        )

        mock_db = MagicMock()
        mock_db.query.return_value.filter.return_value.first.return_value = mock_existing

        persister = FlyerPersister()
        persister._reconcile_with_web(mock_db, item)

        assert mock_existing.current_price == Decimal("3.49")
        assert mock_existing.source == PriceSource.FLYER
        assert mock_existing.is_promotional is True

    def test_flyer_price_does_not_replace_lower_web_price(self):
        """FR-018: Flyer price does NOT replace an already-lower web price."""
        from flyer.flyer_processor import FlyerItem, FlyerPersister
        from pipeline.models import NormalizedPrice

        mock_existing = MagicMock(spec=NormalizedPrice)
        mock_existing.current_price = Decimal("2.99")  # Already cheaper than flyer

        item = FlyerItem(
            retailer_id="superc",
            product_name_raw="Bananes",
            promotional_price=3.49,   # Higher than current web price
            regular_price=None,
            promo_start_date=None,
            promo_end_date=None,
            participating_regions=None,
            ocr_confidence=0.88,
            page_number=3,
        )

        mock_db = MagicMock()
        mock_db.query.return_value.filter.return_value.first.return_value = mock_existing

        persister = FlyerPersister()
        persister._reconcile_with_web(mock_db, item)

        # Web price should remain unchanged
        assert mock_existing.current_price == Decimal("2.99")
