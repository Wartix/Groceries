"""
scrapers/iga_scraper.py
────────────────────────
IGA retailer scraper.
FR-001: Dedicated Playwright-based scraper for IGA.
FR-004: Extracts all required fields per product.
FR-006: REQUIRED_SELECTORS validated before extraction.
FR-007: Per-request rate limiting via base class.
"""

from __future__ import annotations

import re
from typing import Optional

from playwright.async_api import Page

from config.registry import RETAILER_REGISTRY
from config.logging_config import get_logger
from scrapers.base_scraper import BaseRetailerScraper, ExtractedProduct

logger = get_logger(__name__)


class IGAScraper(BaseRetailerScraper):
    """
    Scraper for IGA (www.iga.net/fr/epicerie-en-ligne).
    Language: fr-CA
    """

    # FR-006: If these selectors return 0 results, emit STRUCTURE_CHANGED
    REQUIRED_SELECTORS = [
        "[data-product-code]",            # Product tile root
        ".pricing-unit__value-group",     # Price container
    ]

    # Product categories to crawl (FR-003: Covers all 8 required categories)
    CATEGORIES = [
        "/fr/epicerie-en-ligne/fruits-et-legumes",
        "/fr/epicerie-en-ligne/viandes-et-substituts",
        "/fr/epicerie-en-ligne/produits-laitiers-et-oeufs",
        "/fr/epicerie-en-ligne/charcuterie-et-fromages",
        "/fr/epicerie-en-ligne/boulangerie-et-patisserie",
        "/fr/epicerie-en-ligne/epicerie",
        "/fr/epicerie-en-ligne/surgeles",
        "/fr/epicerie-en-ligne/boissons",
    ]

    def __init__(self):
        super().__init__(RETAILER_REGISTRY["iga"])

    async def scrape_category(
        self, page: Page, category: str, incremental: bool = False
    ) -> list[ExtractedProduct]:
        """Scrape one IGA product category, paginating through all results."""
        url = f"{self.config.base_url.rstrip('/')}{category}"
        products: list[ExtractedProduct] = []
        page_num = 1

        while True:
            paginated_url = f"{url}?page={page_num}" if page_num > 1 else url
            content = await self._handle_response(page, paginated_url)
            if content is None:
                break

            # FR-006: Validate structure before extraction
            await self._assert_structure(page, paginated_url)

            page_products = await self._extract_page_products(page, category)
            if not page_products:
                break

            products.extend(page_products)

            # Check for next page
            next_btn = await page.query_selector(".pagination__item--next:not(.pagination__item--disabled)")
            if not next_btn:
                break
            page_num += 1
            await self._rate_limit()

        return products

    async def _extract_page_products(
        self, page: Page, category: str
    ) -> list[ExtractedProduct]:
        """Extract all product tiles from the current page."""
        products = []
        tiles = await page.query_selector_all("[data-product-code]")

        for tile in tiles:
            try:
                product = await self._extract_tile(tile, category)
                if product:
                    products.append(product)
            except Exception as exc:
                logger.warning(
                    "tile_extraction_failed",
                    retailer="iga",
                    category=category,
                    error=str(exc),
                )
        return products

    async def _extract_tile(self, tile, category: str) -> Optional[ExtractedProduct]:
        """
        FR-004: Extract all required fields from a single product tile.
        """
        # SKU — retailer-assigned (FR-004)
        sku = await tile.get_attribute("data-product-code")
        if not sku:
            return None

        # Product name
        name_el = await tile.query_selector(".item-product__name")
        if not name_el:
            return None
        product_name = (await name_el.inner_text()).strip()

        # Brand
        brand_el = await tile.query_selector(".item-product__brand")
        brand = (await brand_el.inner_text()).strip() if brand_el else None

        # Current price (FR-004)
        price_el = await tile.query_selector(".pricing-unit__value-group .price")
        current_price_str = await price_el.inner_text() if price_el else None
        current_price = self._safe_price(current_price_str)
        if current_price is None:
            return None

        # Regular price — nullable (FR-004)
        reg_el = await tile.query_selector(".pricing-unit__was-price .price")
        regular_price = self._safe_price(await reg_el.inner_text()) if reg_el else None

        # Promotional flag and end date (FR-004)
        promo_badge = await tile.query_selector(".item-product__sale-flag")
        is_promotional = promo_badge is not None or (
            regular_price is not None and current_price < regular_price
        )
        promo_date_el = await tile.query_selector(".item-product__promo-end")
        promo_end_date = None
        if promo_date_el:
            promo_end_date = self._parse_promo_date(
                await promo_date_el.inner_text()
            )

        # Unit size and measure (FR-004)
        unit_el = await tile.query_selector(".item-product__unit")
        unit_text = (await unit_el.inner_text()).strip() if unit_el else None
        unit_size, unit_of_measure = self._parse_unit(unit_text)

        # Product URL
        link_el = await tile.query_selector("a.item-product__body")
        href = await link_el.get_attribute("href") if link_el else None
        product_url = f"https://www.iga.net{href}" if href else None

        return ExtractedProduct(
            retailer_id="iga",
            store_region="montreal",        # Default; region-specific scraping in Phase 2
            product_name=product_name,
            brand=brand,
            sku=sku,
            unit_size=unit_size,
            unit_of_measure=unit_of_measure,
            current_price=current_price,
            regular_price=regular_price,
            is_promotional=is_promotional,
            promo_end_date=promo_end_date,
            category_raw=category.split("/")[-1],
            product_url=product_url,
        )

    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        """FR-004: Extract from product detail page (used for incremental updates)."""
        content = await self._handle_response(page, url)
        if not content:
            return None
        # Detail-page extraction follows same field contract as tile extraction
        # Implementation detail: reuse tile logic on the detail container
        await self._assert_structure(page, url)
        container = await page.query_selector(".product-detail")
        if not container:
            return None
        return await self._extract_tile(container, "detail")

    def validate_selectors(self, page_content: str) -> bool:
        """FR-006: Basic content-level selector validation."""
        return (
            "data-product-code" in page_content
            and "pricing-unit__value-group" in page_content
        )

    # ── Parsing helpers ───────────────────────────────────────────────────────

    @staticmethod
    def _parse_unit(text: Optional[str]) -> tuple[Optional[float], Optional[str]]:
        """Parse '500 g', '1.5 L', '6 x 355 mL' etc."""
        if not text:
            return None, None
        patterns = [
            r"(\d+(?:\.\d+)?)\s*(kg|g|L|ml|mL|litre|oz|lb)",
            r"(\d+)\s*x\s*\d+\s*(ml|mL|g|oz)",
        ]
        for pattern in patterns:
            m = re.search(pattern, text, re.IGNORECASE)
            if m:
                size = float(m.group(1))
                unit = m.group(2).lower().replace("litre", "L")
                return size, unit
        return None, None

    @staticmethod
    def _parse_promo_date(text: Optional[str]) -> Optional[str]:
        """Parse promo end date from French text like 'jusqu'au 9 mai'."""
        if not text:
            return None
        # Simple extraction — full FR date parsing in pipeline/normalizer.py
        date_match = re.search(r"(\d{1,2})\s+(\w+)(?:\s+(\d{4}))?", text)
        if date_match:
            return text.strip()   # Raw text forwarded to date normalizer
        return None
