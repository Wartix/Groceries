"""
pipeline/normalizer.py
───────────────────────
Price normalization, upsert, history archival, and stale flagging.

FR-020: Timestamps on every price record.
FR-021: is_stale flag management.
FR-022: price_history table + 28-day archival.
FR-023: Same-day conflict resolution.
FR-024: Upsert keyed on (retailer_id, sku) — only writes when delta > $0.005.
FR-015: French/English date parsing.
"""

from __future__ import annotations

import re
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Optional

from sqlalchemy import text
from sqlalchemy.dialects.postgresql import insert as pg_insert

from config.logging_config import get_logger
from config.settings import get_settings
from pipeline.database import get_db
from pipeline.models import (
    NormalizedPrice, PriceHistory, PriceConflictLog, PriceSource
)
from scrapers.base_scraper import ExtractedProduct

logger = get_logger(__name__)
settings = get_settings()


# ── FR-015: French / English date parser ──────────────────────────────────────

_FR_MONTHS = {
    "janvier": 1,   "jan": 1,
    "février": 2,   "fév": 2,   "fev": 2,   "fevrier": 2,
    "mars": 3,
    "avril": 4,     "avr": 4,
    "mai": 5,
    "juin": 6,
    "juillet": 7,   "juil": 7,
    "août": 8,      "aout": 8,
    "septembre": 9, "sept": 9,  "sep": 9,
    "octobre": 10,  "oct": 10,
    "novembre": 11, "nov": 11,
    "décembre": 12, "dec": 12,  "déc": 12,  "decembre": 12,
}

# French words that look like month names but are NOT — filter before dict lookup
_FR_STOPWORDS = {
    "au", "du", "le", "la", "les", "en", "de", "et", "un", "une",
    "par", "sur", "sous", "avec", "pour", "dans", "qui", "que",
    "jeudi", "lundi", "mardi", "mercredi", "vendredi", "samedi", "dimanche",
    "valide", "jusqu", "semaine", "vigueur",
}

# 12 French date patterns observed across the 5 retailers (FR-015)
_FR_DATE_PATTERNS = [
    # "du jeudi 3 au mercredi 9 avril 2025"
    r"au\s+\w+\s+(\d{1,2})\s+(\w+)(?:\s+(\d{4}))?",
    # "jusqu'au 9 avril"
    r"jusqu['\u2019]au\s+(\d{1,2})\s+(\w+)(?:\s+(\d{4}))?",
    # "valide jusqu'au 09-04-2025"
    r"jusqu['\u2019]au\s+(\d{1,2})-(\d{1,2})-(\d{4})",
    # "en vigueur le 9 avril"
    r"le\s+(\d{1,2})\s+(\w+)(?:\s+(\d{4}))?",
    # "9 avr."
    r"(\d{1,2})\s+(\w+\.?)(?:\s+(\d{4}))?",
    # "2025-04-09" ISO
    r"(\d{4})-(\d{2})-(\d{2})",
    # "09/04/2025"
    r"(\d{2})/(\d{2})/(\d{4})",
    # "April 9, 2025" English
    r"(\w+)\s+(\d{1,2}),?\s+(\d{4})",
    # "Apr 9"
    r"(\w+)\s+(\d{1,2})(?:\s+(\d{4}))?",
    # "ends April 9"
    r"ends?\s+(\w+)\s+(\d{1,2})",
    # "valid until 2025-04-09"
    r"valid\s+until\s+(\d{4})-(\d{2})-(\d{2})",
    # "exp. 2025-04-09"
    r"exp\.?\s+(\d{4})-(\d{2})-(\d{2})",
]

_EN_MONTHS = {
    "january": 1,   "jan": 1,
    "february": 2,  "feb": 2,
    "march": 3,     "mar": 3,
    "april": 4,     "apr": 4,
    "may": 5,
    "june": 6,      "jun": 6,
    "july": 7,      "jul": 7,
    "august": 8,    "aug": 8,
    "september": 9, "sep": 9,  "sept": 9,
    "october": 10,  "oct": 10,
    "november": 11, "nov": 11,
    "december": 12, "dec": 12,
}


def parse_promo_date(text: Optional[str]) -> Optional[date]:
    """
    FR-015: Parse promotional end-date strings in both French and English.
    Handles the 12 observed patterns across the 5 covered retailers.
    Returns ISO date or None.
    """
    if not text:
        return None

    # Normalise: lowercase, collapse whitespace, replace typographic apostrophe
    text_clean = text.lower().strip()
    text_clean = text_clean.replace("\u2019", "'").replace("\u2018", "'")
    current_year = datetime.now(timezone.utc).year

    # ── 1. ISO 8601: YYYY-MM-DD (fastest path) ───────────────────────────────
    iso_match = re.search(r"(\d{4})-(\d{2})-(\d{2})", text_clean)
    if iso_match:
        try:
            return date(int(iso_match.group(1)), int(iso_match.group(2)), int(iso_match.group(3)))
        except ValueError:
            pass

    # ── 2. DD-MM-YYYY (French numeric, e.g. "09-04-2025") ────────────────────
    dmy_dash = re.search(r"(\d{1,2})-(\d{1,2})-(\d{4})", text_clean)
    if dmy_dash:
        try:
            return date(int(dmy_dash.group(3)), int(dmy_dash.group(2)), int(dmy_dash.group(1)))
        except ValueError:
            pass

    # ── 3. DD/MM/YYYY ─────────────────────────────────────────────────────────
    dmy_slash = re.search(r"(\d{1,2})/(\d{1,2})/(\d{4})", text_clean)
    if dmy_slash:
        try:
            return date(int(dmy_slash.group(3)), int(dmy_slash.group(2)), int(dmy_slash.group(1)))
        except ValueError:
            pass

    # ── 4. French: "au DD MonthName [YYYY]" (e.g. "du jeudi 3 au mercredi 9 avril 2025")
    #     Match the LAST occurrence of "number + month_name" to get the end date
    au_match = re.search(
        r"au\s+\w+\s+(\d{1,2})\s+([a-z\u00e0-\u00ff]+\.?)(?:\s+(\d{4}))?", text_clean
    )
    if au_match:
        day       = int(au_match.group(1))
        month_str = au_match.group(2).rstrip(".")
        year      = int(au_match.group(3)) if au_match.group(3) else current_year
        if month_str not in _FR_STOPWORDS:
            month = _FR_MONTHS.get(month_str) or _EN_MONTHS.get(month_str)
            if month:
                try:
                    return date(year, month, day)
                except ValueError:
                    pass

    # ── 5. French: DD MonthName [YYYY]  e.g. "9 avr. 2025", "31 décembre 2025" ──
    #     Unicode character class covers all accented French letters
    fr_match = re.search(
        r"(\d{1,2})\s+([a-z\u00e0-\u00ff]+\.?)(?:\s+(\d{4}))?", text_clean
    )
    if fr_match:
        day       = int(fr_match.group(1))
        month_str = fr_match.group(2).rstrip(".")
        year      = int(fr_match.group(3)) if fr_match.group(3) else current_year
        if month_str not in _FR_STOPWORDS:
            month = _FR_MONTHS.get(month_str) or _EN_MONTHS.get(month_str)
            if month:
                try:
                    return date(year, month, day)
                except ValueError:
                    pass

    # ── 5. English: MonthName DD[,] [YYYY]  e.g. "April 9, 2025", "Apr 9" ────
    en_match = re.search(
        r"\b([a-z]+\.?)\s+(\d{1,2})(?:[,\s]+(\d{4}))?", text_clean
    )
    if en_match:
        month_str = en_match.group(1).rstrip(".")
        month     = _EN_MONTHS.get(month_str)
        if month:
            day  = int(en_match.group(2))
            year = int(en_match.group(3)) if en_match.group(3) else current_year
            try:
                return date(year, month, day)
            except ValueError:
                pass

    logger.warning("date_parse_failed", raw_text=text)
    return None


# ── Price-per-unit calculator ─────────────────────────────────────────────────

def compute_price_per_100g(
    price: float, unit_size: Optional[float], unit_of_measure: Optional[str]
) -> Optional[float]:
    """Normalize price to per-100g for comparison across package sizes."""
    if unit_size is None or unit_of_measure is None:
        return None
    uom = unit_of_measure.lower()
    grams = None
    if uom in ("g", "gram", "grams"):
        grams = unit_size
    elif uom in ("kg", "kilogram", "kilograms"):
        grams = unit_size * 1000
    elif uom in ("oz", "ounce", "ounces"):
        grams = unit_size * 28.3495
    elif uom in ("lb", "lbs", "pound", "pounds"):
        grams = unit_size * 453.592
    if grams and grams > 0:
        return round((price / grams) * 100, 4)
    return None


# ── Main normalizer ───────────────────────────────────────────────────────────

class PriceNormalizer:
    """
    Converts raw ExtractedProduct list into NormalizedPrice upserts.
    """

    def __init__(self):
        self._min_delta = settings.price_change_min_delta  # FR-024

    def normalize_and_persist(
        self,
        products: list[ExtractedProduct],
        retailer_id: str,
    ) -> dict:
        """
        FR-024: Upsert prices only when delta exceeds threshold.
        FR-022: Write to price_history per product per day.
        FR-023: Resolve same-day conflicts.
        Returns summary dict for job log.
        """
        today = datetime.now(timezone.utc).date()
        upserted = skipped = conflicts = 0

        with get_db() as db:
            for product in products:
                try:
                    result = self._upsert_price(db, product, today)
                    if result == "upserted":
                        upserted += 1
                    elif result == "skipped":
                        skipped += 1
                    elif result == "conflict":
                        conflicts += 1
                except Exception as exc:
                    logger.error(
                        "normalize_failed",
                        retailer=retailer_id,
                        sku=product.sku,
                        error=str(exc),
                    )

        logger.info(
            "normalization_complete",
            retailer=retailer_id,
            upserted=upserted,
            skipped=skipped,
            conflicts=conflicts,
        )
        return {"upserted": upserted, "skipped": skipped, "conflicts": conflicts}

    def _upsert_price(
        self, db, product: ExtractedProduct, today: date
    ) -> str:
        """
        FR-024: INSERT ... ON CONFLICT DO UPDATE, only when delta > $0.005.
        FR-023: Detect and log same-day conflicts.
        """
        scraped_at = datetime.fromisoformat(product.scraped_at)
        promo_end = parse_promo_date(product.promo_end_date)
        price_per_100g = compute_price_per_100g(
            product.current_price, product.unit_size, product.unit_of_measure
        )

        # Check existing record for delta and conflict detection (FR-023, FR-024)
        existing = (
            db.query(NormalizedPrice)
            .filter_by(retailer_id=product.retailer_id, sku=product.sku)
            .first()
        )

        if existing:
            price_delta = abs(
                float(existing.current_price) - product.current_price
            )

            # FR-024: Skip if delta below threshold
            if price_delta < self._min_delta:
                return "skipped"

            # FR-023: Same-day conflict — log superseded value
            if existing.scraped_at and existing.scraped_at.date() == today:
                conflict = PriceConflictLog(
                    retailer_id=product.retailer_id,
                    sku=product.sku,
                    conflict_date=today,
                    superseded_price=existing.current_price,
                    superseded_scraped_at=existing.scraped_at,
                    winning_price=Decimal(str(product.current_price)),
                    winning_scraped_at=scraped_at,
                )
                db.add(conflict)
                db.flush()

        # Upsert (FR-024)
        stmt = (
            pg_insert(NormalizedPrice)
            .values(
                retailer_id=product.retailer_id,
                sku=product.sku,
                store_region=product.store_region,
                product_name=product.product_name,
                brand=product.brand,
                unit_size=product.unit_size,
                unit_of_measure=product.unit_of_measure,
                category_raw=product.category_raw,
                current_price=Decimal(str(product.current_price)),
                regular_price=(
                    Decimal(str(product.regular_price))
                    if product.regular_price else None
                ),
                price_per_100g=price_per_100g,
                is_promotional=product.is_promotional,
                promo_end_date=promo_end,
                source=PriceSource.WEB,
                is_stale=False,  # Fresh data — reset stale flag (FR-021)
                scraped_at=scraped_at,
                normalized_at=datetime.now(timezone.utc),
            )
            .on_conflict_do_update(
                constraint="uq_retailer_sku",
                set_=dict(
                    store_region=product.store_region,
                    product_name=product.product_name,
                    brand=product.brand,
                    unit_size=product.unit_size,
                    unit_of_measure=product.unit_of_measure,
                    category_raw=product.category_raw,
                    current_price=Decimal(str(product.current_price)),
                    regular_price=(
                        Decimal(str(product.regular_price))
                        if product.regular_price else None
                    ),
                    price_per_100g=price_per_100g,
                    is_promotional=product.is_promotional,
                    promo_end_date=promo_end,
                    source=PriceSource.WEB,
                    is_stale=False,
                    scraped_at=scraped_at,
                    normalized_at=datetime.now(timezone.utc),
                ),
            )
        )
        db.execute(stmt)

        # Write to price_history (FR-022)
        self._write_history(db, product, today, promo_end)

        if existing:
            return "conflict" if existing.scraped_at and existing.scraped_at.date() == today else "upserted"
        return "upserted"

    def _write_history(
        self,
        db,
        product: ExtractedProduct,
        today: date,
        promo_end: Optional[date],
    ) -> None:
        """
        FR-022: One row per (retailer, sku, date) in price_history.
        """
        stmt = (
            pg_insert(PriceHistory)
            .values(
                retailer_id=product.retailer_id,
                sku=product.sku,
                price_date=today,
                current_price=Decimal(str(product.current_price)),
                regular_price=(
                    Decimal(str(product.regular_price))
                    if product.regular_price else None
                ),
                is_promotional=product.is_promotional,
                source=PriceSource.WEB,
                is_archived=False,
            )
            .on_conflict_do_update(
                constraint="uq_history_retailer_sku_date",
                set_=dict(
                    current_price=Decimal(str(product.current_price)),
                    regular_price=(
                        Decimal(str(product.regular_price))
                        if product.regular_price else None
                    ),
                    is_promotional=product.is_promotional,
                ),
            )
        )
        db.execute(stmt)

    # ── FR-021: Mark retailer records as stale ────────────────────────────────

    def mark_retailer_stale(self, retailer_id: str) -> int:
        """
        FR-021: Called by Celery when a scraper fails.
        Sets is_stale=True for all records of the failed retailer.
        Returns count of affected rows.
        """
        with get_db() as db:
            result = db.execute(
                text(
                    "UPDATE normalized_prices SET is_stale = TRUE "
                    "WHERE retailer_id = :rid AND is_stale = FALSE"
                ),
                {"rid": retailer_id},
            )
            count = result.rowcount
        logger.warning(
            "retailer_marked_stale",
            retailer=retailer_id,
            records_flagged=count,
        )
        return count

    # ── FR-022: Archive price history older than 28 days ─────────────────────

    def archive_old_history(self) -> int:
        """
        FR-022: Move price_history rows older than PRICE_HISTORY_DAYS to
        archive partition by setting is_archived=True.
        """
        cutoff = date.today()
        from dateutil.relativedelta import relativedelta
        cutoff = date.today() - relativedelta(days=settings.price_history_days)

        with get_db() as db:
            result = db.execute(
                text(
                    "UPDATE price_history SET is_archived = TRUE "
                    "WHERE price_date < :cutoff AND is_archived = FALSE"
                ),
                {"cutoff": cutoff},
            )
            count = result.rowcount
        logger.info("history_archived", records=count, cutoff=str(cutoff))
        return count

    # ── BR-005: Purge raw_scrape_log older than retention period ─────────────

    def purge_old_raw_logs(self) -> int:
        """
        BR-005: Delete raw_scrape_log entries older than RAW_LOG_RETENTION_DAYS.
        """
        from dateutil.relativedelta import relativedelta
        cutoff = datetime.now(timezone.utc) - relativedelta(
            days=settings.raw_log_retention_days
        )
        with get_db() as db:
            result = db.execute(
                text(
                    "DELETE FROM raw_scrape_log WHERE scraped_at < :cutoff"
                ),
                {"cutoff": cutoff},
            )
            count = result.rowcount
        logger.info("raw_logs_purged", records=count, cutoff=str(cutoff))
        return count
