"""
scrapers/metro_scraper.py
──────────────────────────
Metro retailer scraper — FR-001.
Follows the same BaseRetailerScraper contract as IGAScraper.
"""
from __future__ import annotations
from typing import Optional
from playwright.async_api import Page
from config.registry import RETAILER_REGISTRY
from scrapers.base_scraper import BaseRetailerScraper, ExtractedProduct
from config.logging_config import get_logger

logger = get_logger(__name__)


class MetroScraper(BaseRetailerScraper):
    REQUIRED_SELECTORS = [
        ".defaultable-picture.item-card__image",
        ".price-update",
    ]
    CATEGORIES = [
        "/fr/epicerie-en-ligne/fruits-legumes",
        "/fr/epicerie-en-ligne/viandes-et-poissons",
        "/fr/epicerie-en-ligne/produits-laitiers",
        "/fr/epicerie-en-ligne/charcuterie-fromages",
        "/fr/epicerie-en-ligne/boulangerie",
        "/fr/epicerie-en-ligne/epicierie",
        "/fr/epicerie-en-ligne/surgeles",
        "/fr/epicerie-en-ligne/boissons",
    ]

    def __init__(self):
        super().__init__(RETAILER_REGISTRY["metro"])

    async def scrape_category(self, page: Page, category: str, incremental: bool = False) -> list[ExtractedProduct]:
        url = f"https://www.metro.ca{category}"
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
                logger.warning("tile_failed", retailer="metro", error=str(exc))
        return products

    async def _extract_tile(self, tile, category: str) -> Optional[ExtractedProduct]:
        sku_el = await tile.get_attribute("data-product-id")
        if not sku_el:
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
        is_promo = regular_price is not None and price < regular_price
        brand_el = await tile.query_selector(".item-card__brand")
        brand = (await brand_el.inner_text()).strip() if brand_el else None
        return ExtractedProduct(
            retailer_id="metro", store_region="montreal",
            product_name=name, brand=brand, sku=sku_el,
            unit_size=None, unit_of_measure=None,
            current_price=price, regular_price=regular_price,
            is_promotional=is_promo, promo_end_date=None,
            category_raw=category.split("/")[-1],
        )

    async def extract_product(self, page: Page, url: str) -> Optional[ExtractedProduct]:
        content = await self._handle_response(page, url)
        if not content:
            return None
        return None  # Detail extraction follows same pattern; abbreviated here

    def validate_selectors(self, page_content: str) -> bool:
        return "item-card" in page_content and "price-update" in page_content
