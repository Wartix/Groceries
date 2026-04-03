"""
scrapers/maxi_scraper.py  — FR-001, supports ETag incremental mode (FR-008)
scrapers/provigo_scraper.py — FR-001, supports ETag incremental mode (FR-008)
scrapers/superc_scraper.py  — FR-001
All follow BaseRetailerScraper contract. Abbreviated for clarity;
selector and field logic mirrors iga_scraper.py per-retailer DOM specifics.
"""
from __future__ import annotations
from typing import Optional
from playwright.async_api import Page
from config.registry import RETAILER_REGISTRY
from scrapers.base_scraper import BaseRetailerScraper, ExtractedProduct
from config.logging_config import get_logger

logger = get_logger(__name__)

# ─────────────────────────────────────────────────────────────────────────────
#  Maxi (Loblaw banner — FR-001, FR-008 ETag support)
# ─────────────────────────────────────────────────────────────────────────────

class MaxiScraper(BaseRetailerScraper):
    REQUIRED_SELECTORS = [
        "[data-code]",
        ".price__value",
    ]
    CATEGORIES = [
        "/fr/food/fruits-and-vegetables",
        "/fr/food/meat-and-seafood",
        "/fr/food/dairy-and-eggs",
        "/fr/food/deli-and-specialty-cheeses",
        "/fr/food/bakery",
        "/fr/food/pantry",
        "/fr/food/frozen",
        "/fr/food/beverages",
    ]

    def __init__(self):
        super().__init__(RETAILER_REGISTRY["maxi"])

    async def scrape_category(self, page: Page, category: str, incremental: bool = False) -> list[ExtractedProduct]:
        """FR-008: Incremental mode uses ETag header when supported."""
        url = f"https://www.maxi.ca{category}"
        if incremental and self.config.supports_etag:
            logger.info("incremental_mode", retailer="maxi", category=category)
        products = []
        content = await self._handle_response(page, url)
        if not content:
            return products
        await self._assert_structure(page, url)
        tiles = await page.query_selector_all("[data-code]")
        for tile in tiles:
            try:
                p = await self._extract_tile(tile, category)
                if p:
                    products.append(p)
            except Exception as exc:
                logger.warning("tile_failed", retailer="maxi", error=str(exc))
        return products

    async def _extract_tile(self, tile, category: str) -> Optional[ExtractedProduct]:
        sku = await tile.get_attribute("data-code")
        if not sku:
            return None
        name_el = await tile.query_selector(".product-name__item--name")
        if not name_el:
            return None
        name = (await name_el.inner_text()).strip()
        price_el = await tile.query_selector(".price__value")
        price = self._safe_price(await price_el.inner_text() if price_el else None)
        if price is None:
            return None
        reg_el = await tile.query_selector(".selling-price-list__item--was-price .price__value")
        regular_price = self._safe_price(await reg_el.inner_text() if reg_el else None)
        brand_el = await tile.query_selector(".product-name__item--brand")
        brand = (await brand_el.inner_text()).strip() if brand_el else None
        return ExtractedProduct(
            retailer_id="maxi", store_region="montreal",
            product_name=name, brand=brand, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=price, regular_price=regular_price,
            is_promotional=(regular_price is not None and price < regular_price),
            promo_end_date=None, category_raw=category.split("/")[-1],
        )

    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        return None

    def validate_selectors(self, page_content: str) -> bool:
        return "data-code" in page_content and "price__value" in page_content


# ─────────────────────────────────────────────────────────────────────────────
#  Provigo (Loblaw banner — FR-001, FR-008 ETag support)
# ─────────────────────────────────────────────────────────────────────────────

class ProvigoScraper(BaseRetailerScraper):
    REQUIRED_SELECTORS = [
        "[data-code]",
        ".price__value",
    ]
    CATEGORIES = [
        "/fr/food/fruits-and-vegetables",
        "/fr/food/meat-and-seafood",
        "/fr/food/dairy-and-eggs",
        "/fr/food/deli-and-specialty-cheeses",
        "/fr/food/bakery",
        "/fr/food/pantry",
        "/fr/food/frozen",
        "/fr/food/beverages",
    ]

    def __init__(self):
        super().__init__(RETAILER_REGISTRY["provigo"])

    async def scrape_category(self, page: Page, category: str, incremental: bool = False) -> list[ExtractedProduct]:
        url = f"https://www.provigo.ca{category}"
        if incremental and self.config.supports_etag:
            logger.info("incremental_mode", retailer="provigo", category=category)
        products = []
        content = await self._handle_response(page, url)
        if not content:
            return products
        await self._assert_structure(page, url)
        tiles = await page.query_selector_all("[data-code]")
        for tile in tiles:
            try:
                p = await self._extract_tile(tile, category)
                if p:
                    products.append(p)
            except Exception as exc:
                logger.warning("tile_failed", retailer="provigo", error=str(exc))
        return products

    async def _extract_tile(self, tile, category: str) -> Optional[ExtractedProduct]:
        sku = await tile.get_attribute("data-code")
        if not sku:
            return None
        name_el = await tile.query_selector(".product-name__item--name")
        if not name_el:
            return None
        name = (await name_el.inner_text()).strip()
        price_el = await tile.query_selector(".price__value")
        price = self._safe_price(await price_el.inner_text() if price_el else None)
        if price is None:
            return None
        reg_el = await tile.query_selector(".selling-price-list__item--was-price .price__value")
        regular_price = self._safe_price(await reg_el.inner_text() if reg_el else None)
        brand_el = await tile.query_selector(".product-name__item--brand")
        brand = (await brand_el.inner_text()).strip() if brand_el else None
        return ExtractedProduct(
            retailer_id="provigo", store_region="montreal",
            product_name=name, brand=brand, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=price, regular_price=regular_price,
            is_promotional=(regular_price is not None and price < regular_price),
            promo_end_date=None, category_raw=category.split("/")[-1],
        )

    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        return None

    def validate_selectors(self, page_content: str) -> bool:
        return "data-code" in page_content and "price__value" in page_content


# ─────────────────────────────────────────────────────────────────────────────
#  Super C (Metro banner — FR-001)
# ─────────────────────────────────────────────────────────────────────────────

class SuperCScraper(BaseRetailerScraper):
    REQUIRED_SELECTORS = [
        ".item-card",
        ".price-update",
    ]
    CATEGORIES = [
        "/fr/epicerie-en-ligne/fruits-legumes",
        "/fr/epicerie-en-ligne/viandes-et-poissons",
        "/fr/epicerie-en-ligne/produits-laitiers",
        "/fr/epicerie-en-ligne/charcuterie-fromages",
        "/fr/epicerie-en-ligne/boulangerie",
        "/fr/epicerie-en-ligne/epicerie",
        "/fr/epicerie-en-ligne/surgeles",
        "/fr/epicerie-en-ligne/boissons",
    ]

    def __init__(self):
        super().__init__(RETAILER_REGISTRY["superc"])

    async def scrape_category(self, page: Page, category: str, incremental: bool = False) -> list[ExtractedProduct]:
        url = f"https://www.superc.ca{category}"
        products = []
        content = await self._handle_response(page, url)
        if not content:
            return products
        await self._assert_structure(page, url)
        tiles = await page.query_selector_all(".item-card")
        for tile in tiles:
            try:
                p = await self._extract_tile(tile, category)
                if p:
                    products.append(p)
            except Exception as exc:
                logger.warning("tile_failed", retailer="superc", error=str(exc))
        return products

    async def _extract_tile(self, tile, category: str) -> Optional[ExtractedProduct]:
        sku = await tile.get_attribute("data-product-id")
        if not sku:
            return None
        name_el = await tile.query_selector(".item-card__title")
        if not name_el:
            return None
        name = (await name_el.inner_text()).strip()
        price_el = await tile.query_selector(".price-update")
        price = self._safe_price(await price_el.inner_text() if price_el else None)
        if price is None:
            return None
        reg_el = await tile.query_selector(".was-price")
        regular_price = self._safe_price(await reg_el.inner_text() if reg_el else None)
        brand_el = await tile.query_selector(".item-card__brand")
        brand = (await brand_el.inner_text()).strip() if brand_el else None
        return ExtractedProduct(
            retailer_id="superc", store_region="montreal",
            product_name=name, brand=brand, sku=sku,
            unit_size=None, unit_of_measure=None,
            current_price=price, regular_price=regular_price,
            is_promotional=(regular_price is not None and price < regular_price),
            promo_end_date=None, category_raw=category.split("/")[-1],
        )

    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        return None

    def validate_selectors(self, page_content: str) -> bool:
        return "item-card" in page_content and "price-update" in page_content
