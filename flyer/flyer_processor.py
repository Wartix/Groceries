"""
flyer/flyer_processor.py
─────────────────────────
Full flyer ingestion pipeline.

FR-010: Poll flyer sources every 30 min, Wed 6am–12pm ET.
FR-011: Download + SHA-256 integrity check.
FR-012: Google Document AI OCR with language hint.
FR-013: Field extraction from OCR response.
FR-014: Confidence gate — items < 0.80 → flyer_review_queue.
FR-015: French/English date parsing (shared with normalizer).
FR-016: Deduplication via SHA-256 hash against processed_flyers.
FR-017: Multi-format support (PDF, image, Reebee, Flipp).
FR-018: Flyer price reconciliation with web-scraped prices.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import tempfile
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Optional

import aiofiles
import httpx
from google.cloud import documentai_v1 as documentai
from google.api_core.exceptions import GoogleAPIError

from config.logging_config import get_logger
from config.registry import RetailerConfig, get_enabled_retailers
from config.settings import get_settings
from pipeline.database import get_db
from pipeline.models import (
    FlyerRawItem, FlyerReviewQueue, ProcessedFlyer,
    NormalizedPrice, PriceSource, ReviewStatus
)
from pipeline.normalizer import parse_promo_date

logger = get_logger(__name__)
settings = get_settings()


# ── Flyer extracted item ──────────────────────────────────────────────────────

@dataclass
class FlyerItem:
    retailer_id:          str
    product_name_raw:     Optional[str]
    promotional_price:    Optional[float]
    regular_price:        Optional[float]
    promo_start_date:     Optional[date]
    promo_end_date:       Optional[date]
    participating_regions: Optional[str]
    ocr_confidence:       float           # 0.0–1.0 — FR-014
    page_number:          int
    raw_ocr_response:     Optional[dict] = None


# ── FR-011: Downloader with integrity check ───────────────────────────────────

class FlyerDownloader:

    async def download(self, url: str) -> tuple[bytes, str]:
        """
        FR-011: Download flyer and compute SHA-256 hash.
        Raises ValueError on zero-byte or corrupt download.
        """
        async with httpx.AsyncClient(
            timeout=60.0,
            follow_redirects=True,
            headers={"User-Agent": "PrixMin-Flyer-Bot/1.0"},
        ) as client:
            response = await client.get(url)
            response.raise_for_status()

        data = response.content

        # FR-011: Integrity check — non-zero size + valid magic bytes
        if not data:
            raise ValueError("DOWNLOAD_CORRUPT: Zero-byte response")

        # PDF magic bytes: %PDF | PNG: \x89PNG | JPEG: \xff\xd8
        valid_headers = (b"%PDF", b"\x89PNG", b"\xff\xd8", b"GIF8")
        if not any(data.startswith(h) for h in valid_headers):
            raise ValueError(
                f"DOWNLOAD_CORRUPT: Unrecognised file header: {data[:4]!r}"
            )

        sha256 = hashlib.sha256(data).hexdigest()
        logger.info("flyer_downloaded", url=url, size=len(data), sha256=sha256)
        return data, sha256


# ── FR-012: Google Document AI OCR ───────────────────────────────────────────

class DocumentAIProcessor:

    def __init__(self):
        self._client = documentai.DocumentProcessorServiceClient()
        self._processor_name = (
            f"projects/{settings.google_project_id}"
            f"/locations/{settings.google_docai_location}"
            f"/processors/{settings.google_docai_processor_id}"
        )

    def process(
        self, file_bytes: bytes, mime_type: str, language: str = "fr-CA"
    ) -> documentai.Document:
        """
        FR-012: Submit to Google Document AI with language hint.
        NFR-010: API calls route through ca-central-1 where possible.
        """
        raw_document = documentai.RawDocument(
            content=file_bytes,
            mime_type=mime_type,
        )
        # FR-012: Language hint for bilingual accuracy
        process_options = documentai.ProcessOptions(
            ocr_config=documentai.OcrConfig(
                language_hints=[language],
                enable_native_pdf_parsing=True,
            )
        )
        request = documentai.ProcessRequest(
            name=self._processor_name,
            raw_document=raw_document,
            process_options=process_options,
        )
        try:
            result = self._client.process_document(request=request)
            logger.info(
                "docai_processed",
                pages=len(result.document.pages),
                language=language,
            )
            return result.document
        except GoogleAPIError as exc:
            logger.error("docai_failed", error=str(exc))
            raise


# ── FR-013, FR-014: Field extractor with confidence gating ───────────────────

class FlyerItemExtractor:

    PRICE_PATTERN = r"\$?\s*(\d{1,3}(?:[.,]\d{2})?)"
    PRICE_RE = __import__("re").compile(PRICE_PATTERN)

    def extract_items(
        self,
        document: documentai.Document,
        retailer_id: str,
    ) -> list[FlyerItem]:
        """
        FR-013: Extract all fields per line item from the OCR response.
        FR-014: Tag each item with ocr_confidence.
        """
        items = []
        for page_idx, page in enumerate(document.pages, start=1):
            for block in page.blocks:
                confidence = block.layout.confidence
                text_block = self._extract_text(document, block.layout.text_anchor)
                if not text_block.strip():
                    continue
                item = self._parse_block(
                    text_block, retailer_id, confidence, page_idx
                )
                if item:
                    # Attach raw OCR fragment for audit
                    item.raw_ocr_response = {
                        "confidence": confidence,
                        "page": page_idx,
                        "raw_text": text_block[:500],
                    }
                    items.append(item)
        return items

    def _extract_text(
        self, document: documentai.Document, text_anchor
    ) -> str:
        """Reconstruct text from document text_anchor segments."""
        text = ""
        for segment in text_anchor.text_segments:
            start = int(segment.start_index)
            end   = int(segment.end_index)
            text += document.text[start:end]
        return text

    def _parse_block(
        self,
        text: str,
        retailer_id: str,
        confidence: float,
        page_number: int,
    ) -> Optional[FlyerItem]:
        """
        FR-013: Parse a text block into a FlyerItem.
        Heuristic: first price found = promotional_price;
                   second price (if higher) = regular_price.
        """
        prices = [float(m.group(1).replace(",", ".")) for m in self.PRICE_RE.finditer(text)]
        if not prices:
            return None  # No price found — not a product block

        promo_price = min(prices)
        regular_price = max(prices) if len(prices) > 1 and max(prices) > promo_price else None

        # Date extraction — FR-015 (full parsing in normalizer)
        promo_end = parse_promo_date(text)

        return FlyerItem(
            retailer_id=retailer_id,
            product_name_raw=text.strip()[:256],
            promotional_price=round(promo_price, 2),
            regular_price=round(regular_price, 2) if regular_price else None,
            promo_start_date=None,
            promo_end_date=promo_end,
            participating_regions=None,
            ocr_confidence=round(confidence, 4),
            page_number=page_number,
        )


# ── FR-014: Confidence gating and persistence ─────────────────────────────────

class FlyerPersister:

    def persist_items(
        self,
        items: list[FlyerItem],
        flyer_hash: str,
        threshold: float = None,
    ) -> dict:
        """
        FR-014: Items below threshold → flyer_review_queue.
        Items above threshold → flyer_raw_items (published).
        """
        threshold = threshold or settings.ocr_confidence_threshold
        published = queued = 0

        with get_db() as db:
            for item in items:
                raw = FlyerRawItem(
                    retailer_id=item.retailer_id,
                    flyer_hash=flyer_hash,
                    product_name_raw=item.product_name_raw,
                    promotional_price=(
                        Decimal(str(item.promotional_price))
                        if item.promotional_price else None
                    ),
                    regular_price=(
                        Decimal(str(item.regular_price))
                        if item.regular_price else None
                    ),
                    promo_start_date=item.promo_start_date,
                    promo_end_date=item.promo_end_date,
                    participating_regions=item.participating_regions,
                    ocr_confidence=item.ocr_confidence,
                    page_number=item.page_number,
                    raw_ocr_response=item.raw_ocr_response,
                )
                db.add(raw)
                db.flush()  # Get ID

                if item.ocr_confidence < threshold:
                    # FR-014: Route to review queue
                    review = FlyerReviewQueue(
                        raw_item_id=raw.id,
                        retailer_id=item.retailer_id,
                        product_name_raw=item.product_name_raw,
                        promotional_price=raw.promotional_price,
                        ocr_confidence=item.ocr_confidence,
                        status=ReviewStatus.PENDING,
                    )
                    db.add(review)
                    queued += 1
                    logger.debug(
                        "flyer_item_queued_review",
                        retailer=item.retailer_id,
                        confidence=item.ocr_confidence,
                    )
                else:
                    # FR-018: Reconcile with web-scraped price
                    self._reconcile_with_web(db, item)
                    published += 1

        return {"published": published, "queued": queued}

    def _reconcile_with_web(self, db, item: FlyerItem) -> None:
        """
        FR-018: If this product exists in normalized_prices with a web price,
        and the flyer price is lower, update source to 'flyer'.
        """
        if not item.product_name_raw or not item.promotional_price:
            return

        # Fuzzy match on product name (exact for MVP; NLP in Phase 2)
        existing = (
            db.query(NormalizedPrice)
            .filter(
                NormalizedPrice.retailer_id == item.retailer_id,
                NormalizedPrice.product_name.ilike(f"%{item.product_name_raw[:30]}%"),
            )
            .first()
        )
        if not existing:
            return

        flyer_price = Decimal(str(item.promotional_price))
        if flyer_price < existing.current_price:
            logger.info(
                "flyer_price_wins",
                retailer=item.retailer_id,
                product=item.product_name_raw[:60],
                web_price=float(existing.current_price),
                flyer_price=float(flyer_price),
            )
            existing.current_price = flyer_price
            existing.source = PriceSource.FLYER
            existing.is_promotional = True
            existing.promo_end_date = item.promo_end_date
            existing.normalized_at = datetime.now(timezone.utc)


# ── FR-016: Deduplication ────────────────────────────────────────────────────

def is_already_processed(file_hash: str) -> bool:
    """FR-016: Check SHA-256 hash against processed_flyers log."""
    with get_db() as db:
        exists = (
            db.query(ProcessedFlyer)
            .filter_by(file_hash=file_hash)
            .first()
        )
    return exists is not None


def record_processed_flyer(
    retailer_id: str,
    file_hash: str,
    source_url: str,
    page_count: int,
    items_extracted: int,
    items_published: int,
    items_queued: int,
) -> None:
    """FR-016: Record processed flyer to prevent reprocessing."""
    with get_db() as db:
        entry = ProcessedFlyer(
            retailer_id=retailer_id,
            file_hash=file_hash,
            source_url=source_url,
            page_count=page_count,
            items_extracted=items_extracted,
            items_published=items_published,
            items_queued=items_queued,
        )
        db.add(entry)


# ── FR-017: MIME type detection ───────────────────────────────────────────────

def detect_mime_type(data: bytes) -> str:
    """
    FR-017: Detect document format for correct Google Document AI mode.
    Supports: PDF, PNG, JPEG.
    """
    if data.startswith(b"%PDF"):
        return "application/pdf"
    if data.startswith(b"\x89PNG"):
        return "image/png"
    if data.startswith(b"\xff\xd8"):
        return "image/jpeg"
    if data.startswith(b"GIF8"):
        return "image/gif"
    return "application/octet-stream"


# ── Main orchestrator ─────────────────────────────────────────────────────────

class FlyerProcessor:
    """
    Orchestrates the full flyer pipeline for one retailer.
    FR-010 through FR-018.
    """

    def __init__(self):
        self._downloader  = FlyerDownloader()
        self._docai       = DocumentAIProcessor()
        self._extractor   = FlyerItemExtractor()
        self._persister   = FlyerPersister()

    async def process_retailer(self, config: RetailerConfig) -> dict:
        """Run full flyer pipeline for one retailer."""
        if not config.flyer_url:
            logger.info("no_flyer_url", retailer=config.retailer_id)
            return {"status": "skipped", "reason": "no_flyer_url"}

        logger.info("flyer_start", retailer=config.retailer_id, url=config.flyer_url)

        # FR-011: Download
        try:
            file_bytes, file_hash = await self._downloader.download(config.flyer_url)
        except Exception as exc:
            logger.error("flyer_download_failed", retailer=config.retailer_id, error=str(exc))
            return {"status": "failed", "reason": str(exc)}

        # FR-016: Deduplication
        if is_already_processed(file_hash):
            logger.info(
                "flyer_duplicate_skipped",
                retailer=config.retailer_id,
                hash=file_hash,
            )
            return {"status": "skipped", "reason": "DUPLICATE_SKIPPED"}

        # FR-017: Detect format
        mime_type = detect_mime_type(file_bytes)

        # FR-012: OCR
        try:
            document = self._docai.process(file_bytes, mime_type, config.language)
        except Exception as exc:
            logger.error("flyer_ocr_failed", retailer=config.retailer_id, error=str(exc))
            return {"status": "failed", "reason": f"OCR_ERROR: {exc}"}

        # FR-013, FR-014: Extract and gate
        items = self._extractor.extract_items(document, config.retailer_id)
        persistence_result = self._persister.persist_items(items, file_hash)

        # FR-016: Record in processed_flyers
        record_processed_flyer(
            retailer_id=config.retailer_id,
            file_hash=file_hash,
            source_url=config.flyer_url,
            page_count=len(document.pages),
            items_extracted=len(items),
            items_published=persistence_result["published"],
            items_queued=persistence_result["queued"],
        )

        logger.info(
            "flyer_complete",
            retailer=config.retailer_id,
            pages=len(document.pages),
            extracted=len(items),
            published=persistence_result["published"],
            queued_for_review=persistence_result["queued"],
        )
        return {
            "status": "success",
            "pages": len(document.pages),
            "extracted": len(items),
            **persistence_result,
        }
