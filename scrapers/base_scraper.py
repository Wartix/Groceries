"""
scrapers/base_scraper.py
─────────────────────────
Abstract base class for all retailer scrapers.

FR-001: Each retailer implements this and is registered in config/registry.py.
FR-002: Anti-bot / CAPTCHA handling with exponential back-off.
FR-003: Rotating proxy pool via configurable env vars.
FR-004: Standardized extracted field contract.
FR-005: Raw payload logged before transformation.
FR-006: Structure-change detection via selector validation.
FR-007: Configurable per-request rate limiting.
FR-008: Incremental scrape mode support.
FR-009: New retailers register without touching this file.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import random
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from typing import Optional, AsyncIterator

from playwright.async_api import (
    async_playwright, Browser, BrowserContext, Page,
    TimeoutError as PlaywrightTimeout,
    Error as PlaywrightError,
)

from config.logging_config import get_logger
from config.registry import RetailerConfig
from config.settings import get_settings
from pipeline.models import RawScrapeLog
from pipeline.database import get_db

logger = get_logger(__name__)
settings = get_settings()


# ── Extracted product data contract (FR-004) ─────────────────────────────────

@dataclass
class ExtractedProduct:
    """
    FR-004: All non-nullable fields must be populated.
    Nullable fields are None only when the retailer does not publish them.
    """
    retailer_id:     str
    store_region:    str
    product_name:    str                    # raw, as scraped
    brand:           Optional[str]
    sku:             str                    # retailer-assigned
    unit_size:       Optional[float]
    unit_of_measure: Optional[str]          # g, kg, ml, L, unit
    current_price:   float                  # CAD
    regular_price:   Optional[float]        # CAD — nullable
    is_promotional:  bool
    promo_end_date:  Optional[str]          # ISO 8601 date string — nullable
    category_raw:    Optional[str]
    scraped_at:      str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    product_url:     Optional[str] = None


# ── Error codes (FR-006, FR-002) ──────────────────────────────────────────────

class ScraperErrorCode:
    STRUCTURE_CHANGED = "STRUCTURE_CHANGED"    # FR-006
    CAPTCHA_BLOCK     = "CAPTCHA_BLOCK"        # FR-002
    RATE_LIMITED      = "RATE_LIMITED"         # HTTP 429
    FORBIDDEN         = "FORBIDDEN"            # HTTP 403
    TIMEOUT           = "TIMEOUT"
    NETWORK_ERROR     = "NETWORK_ERROR"
    PARSE_ERROR       = "PARSE_ERROR"


# ── Scrape result wrapper ─────────────────────────────────────────────────────

@dataclass
class ScrapeResult:
    retailer_id:      str
    run_id:           str
    started_at:       datetime
    completed_at:     Optional[datetime] = None
    status:           str = "running"       # running | success | partial | failed
    products:         list[ExtractedProduct] = field(default_factory=list)
    error_code:       Optional[str] = None
    error_message:    Optional[str] = None
    pages_scraped:    int = 0
    products_found:   int = 0
    categories_failed: list[str] = field(default_factory=list)


# ── Base scraper ──────────────────────────────────────────────────────────────

class BaseRetailerScraper(ABC):
    """
    FR-009: New retailers subclass this, declare in registry — no other changes.
    """

    # ── Subclasses MUST declare these selectors for FR-006 validation ────────
    REQUIRED_SELECTORS: list[str] = []  # e.g. ["[data-testid='product-tile']"]
    CATEGORIES: list[str] = []          # Category paths to scrape

    def __init__(self, config: RetailerConfig):
        self.config    = config
        self.settings  = settings
        self._run_id   = str(uuid.uuid4())
        self._browser: Optional[Browser] = None
        self._context: Optional[BrowserContext] = None

    # ── Abstract interface every scraper must implement ───────────────────────

    @abstractmethod
    async def scrape_category(
        self, page: Page, category: str, incremental: bool = False
    ) -> list[ExtractedProduct]:
        """Scrape one product category page. Must return ExtractedProduct list."""
        ...

    @abstractmethod
    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        """Extract a single product from its detail page."""
        ...

    @abstractmethod
    def validate_selectors(self, page_content: str) -> bool:
        """
        FR-006: Return True if the page structure matches expected selectors.
        Called before extraction begins. Emit STRUCTURE_CHANGED if False.
        """
        ...

    # ── Browser lifecycle ─────────────────────────────────────────────────────

    async def _launch_browser(self) -> BrowserContext:
        """
        FR-003: Route via rotating proxy pool.
        """
        playwright = await async_playwright().start()
        self._browser = await playwright.chromium.launch(
            headless=True,
            args=[
                "--no-sandbox",
                "--disable-blink-features=AutomationControlled",
                "--disable-dev-shm-usage",
            ],
        )
        context_opts: dict = {
            "user_agent": self._random_user_agent(),
            "viewport": {"width": 1366, "height": 768},
            "locale": "fr-CA",
            "timezone_id": "America/Toronto",
            "extra_http_headers": {
                "Accept-Language": "fr-CA,fr;q=0.9,en-CA;q=0.8",
            },
        }
        # FR-003: Proxy configuration from env vars only (NFR-006)
        if self.settings.proxy_url:
            context_opts["proxy"] = {"server": self.settings.proxy_url}
            logger.info("proxy_enabled", retailer=self.config.retailer_id)
        else:
            logger.warning(
                "proxy_not_configured",
                retailer=self.config.retailer_id,
                msg="Running without proxy — may be blocked by retailer",
            )

        self._context = await self._browser.new_context(**context_opts)

        # Stealth: mask automation signals
        await self._context.add_init_script("""
            Object.defineProperty(navigator, 'webdriver', { get: () => undefined });
            Object.defineProperty(navigator, 'plugins', { get: () => [1, 2, 3] });
        """)
        return self._context

    async def _close_browser(self) -> None:
        if self._context:
            await self._context.close()
        if self._browser:
            await self._browser.close()

    # ── Anti-bot handling (FR-002) ────────────────────────────────────────────

    async def _handle_response(self, page: Page, url: str) -> Optional[str]:
        """
        FR-002: Detect and handle anti-bot measures.
        Returns page content or raises with specific error code.
        """
        CAPTCHA_INDICATORS = [
            "captcha", "robot", "challenge", "verify you are human",
            "êtes-vous un robot", "vérification humaine",
        ]
        BACKOFF_DELAYS = [30, 90, 300]  # FR-002: 30s, 90s, 300s

        for attempt, delay in enumerate(BACKOFF_DELAYS, start=1):
            try:
                response = await page.goto(url, wait_until="domcontentloaded", timeout=30_000)

                if response is None:
                    raise PlaywrightError("No response received")

                # FR-002: Handle rate limit / soft block
                if response.status in (429, 403):
                    error_code = (
                        ScraperErrorCode.RATE_LIMITED
                        if response.status == 429
                        else ScraperErrorCode.FORBIDDEN
                    )
                    logger.warning(
                        "http_block",
                        retailer=self.config.retailer_id,
                        status=response.status,
                        attempt=attempt,
                        retry_in=delay,
                    )
                    if attempt < len(BACKOFF_DELAYS):
                        await asyncio.sleep(delay)
                        continue
                    raise RuntimeError(f"{error_code}: {response.status} after {attempt} attempts")

                content = await page.content()

                # FR-002: CAPTCHA detection
                content_lower = content.lower()
                if any(indicator in content_lower for indicator in CAPTCHA_INDICATORS):
                    logger.error(
                        "captcha_detected",
                        retailer=self.config.retailer_id,
                        url=url,
                        error_code=ScraperErrorCode.CAPTCHA_BLOCK,
                    )
                    if attempt < len(BACKOFF_DELAYS):
                        await asyncio.sleep(delay)
                        continue
                    raise RuntimeError(f"{ScraperErrorCode.CAPTCHA_BLOCK}: CAPTCHA on {url}")

                return content

            except PlaywrightTimeout:
                logger.warning(
                    "page_timeout",
                    retailer=self.config.retailer_id,
                    url=url,
                    attempt=attempt,
                )
                if attempt < len(BACKOFF_DELAYS):
                    await asyncio.sleep(delay)
                    continue
                raise RuntimeError(f"{ScraperErrorCode.TIMEOUT}: Page timeout on {url}")

        return None

    # ── Rate limiter (FR-007) ─────────────────────────────────────────────────

    async def _rate_limit(self) -> None:
        """
        FR-007: Randomized delay between requests.
        Default: 2–5s. Configurable per retailer via registry.
        """
        delay = random.uniform(
            self.config.request_delay_min,
            self.config.request_delay_max,
        )
        await asyncio.sleep(delay)

    # ── Structure validation (FR-006) ─────────────────────────────────────────

    async def _assert_structure(self, page: Page, url: str) -> None:
        """
        FR-006: Validate expected selectors before extraction.
        Aborts and emits STRUCTURE_CHANGED if selectors return zero results.
        """
        if not self.REQUIRED_SELECTORS:
            return
        for selector in self.REQUIRED_SELECTORS:
            elements = await page.query_selector_all(selector)
            if not elements:
                logger.error(
                    "structure_changed",
                    retailer=self.config.retailer_id,
                    selector=selector,
                    url=url,
                    error_code=ScraperErrorCode.STRUCTURE_CHANGED,
                )
                raise RuntimeError(
                    f"{ScraperErrorCode.STRUCTURE_CHANGED}: "
                    f"Selector '{selector}' returned 0 elements on {url}"
                )

    # ── Raw log persistence (FR-005) ──────────────────────────────────────────

    def _persist_raw(
        self,
        products: list[ExtractedProduct],
        http_status: int = 200,
        error_code: Optional[str] = None,
        product_url: Optional[str] = None,
    ) -> None:
        """
        FR-005: Write raw payload to raw_scrape_log BEFORE normalization.
        BR-005: Records retained ≥ 30 days (enforced by DB archival job).
        """
        if not products and not error_code:
            return
        raw_payload = {
            "products": [asdict(p) for p in products],
            "count": len(products),
        }
        log_entry = RawScrapeLog(
            retailer_id=self.config.retailer_id,
            run_id=self._run_id,
            http_status=http_status,
            product_url=product_url,
            raw_payload=raw_payload,
            error_code=error_code,
        )
        with get_db() as db:
            db.add(log_entry)

    # ── Main scrape orchestration ─────────────────────────────────────────────

    async def run(self, incremental: bool = False) -> ScrapeResult:
        """
        Main entry point called by Celery task.
        FR-008: incremental=True uses ETag/Last-Modified if retailer supports it.
        """
        result = ScrapeResult(
            retailer_id=self.config.retailer_id,
            run_id=self._run_id,
            started_at=datetime.now(timezone.utc),
        )

        logger.info(
            "scraper_started",
            retailer=self.config.retailer_id,
            run_id=self._run_id,
            incremental=incremental,
        )

        try:
            context = await self._launch_browser()
            page = await context.new_page()
            all_products: list[ExtractedProduct] = []
            failed_categories: list[str] = []

            for category in self.CATEGORIES:
                await self._rate_limit()
                try:
                    products = await self.scrape_category(
                        page, category, incremental=incremental
                    )
                    all_products.extend(products)
                    result.pages_scraped += 1
                    logger.info(
                        "category_scraped",
                        retailer=self.config.retailer_id,
                        category=category,
                        products_found=len(products),
                    )
                except RuntimeError as exc:
                    error_str = str(exc)
                    if ScraperErrorCode.STRUCTURE_CHANGED in error_str:
                        # FR-006: Write empty record, emit error
                        self._persist_raw(
                            [],
                            error_code=ScraperErrorCode.STRUCTURE_CHANGED,
                        )
                        raise  # Abort entire scrape
                    logger.warning(
                        "category_failed",
                        retailer=self.config.retailer_id,
                        category=category,
                        error=error_str,
                    )
                    failed_categories.append(category)

            # FR-005: Persist all raw data before normalization
            self._persist_raw(all_products)

            result.products = all_products
            result.products_found = len(all_products)
            result.categories_failed = failed_categories
            result.completed_at = datetime.now(timezone.utc)

            # Determine partial vs full success
            if failed_categories and all_products:
                result.status = "partial"
            elif not all_products:
                result.status = "failed"
            else:
                result.status = "success"

            logger.info(
                "scraper_completed",
                retailer=self.config.retailer_id,
                run_id=self._run_id,
                status=result.status,
                products=result.products_found,
                failed_categories=failed_categories,
            )

        except Exception as exc:
            result.status = "failed"
            result.error_message = str(exc)
            result.completed_at = datetime.now(timezone.utc)
            logger.error(
                "scraper_failed",
                retailer=self.config.retailer_id,
                run_id=self._run_id,
                error=str(exc),
                exc_info=True,
            )
            raise

        finally:
            await self._close_browser()

        return result

    # ── Helpers ───────────────────────────────────────────────────────────────

    @staticmethod
    def _random_user_agent() -> str:
        agents = [
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) "
            "Gecko/20100101 Firefox/125.0",
        ]
        return random.choice(agents)

    @staticmethod
    def _safe_price(value: str) -> Optional[float]:
        """
        Parse a price string to float.
        Handles: '$3.49', '3,49 $', '4\xa099' (non-breaking space as decimal separator).
        """
        if not value:
            return None
        cleaned = value.strip()

        # Remove currency symbols
        cleaned = cleaned.replace("$", "").replace("CAD", "").strip()

        # Non-breaking space used as decimal separator in some French price formats
        # e.g. "4\xa099" means "$4.99" — only when it separates exactly 2 trailing digits
        import re as _re
        nbsp_decimal = _re.match(r"^(\d+)\xa0(\d{2})$", cleaned)
        if nbsp_decimal:
            cleaned = f"{nbsp_decimal.group(1)}.{nbsp_decimal.group(2)}"
        else:
            # Regular non-breaking space = thousands separator — just remove it
            cleaned = cleaned.replace("\xa0", "").replace("\u202f", "")

        # French locale: comma as decimal separator
        # But only if comma is followed by exactly 1-2 digits and is the last separator
        if "," in cleaned and "." not in cleaned:
            cleaned = cleaned.replace(",", ".")
        elif "," in cleaned:
            # Thousands separator comma: "1,299.99" → remove comma
            cleaned = cleaned.replace(",", "")

        try:
            return round(float(cleaned), 2)
        except (ValueError, TypeError):
            return None
