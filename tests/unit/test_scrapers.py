"""
tests/unit/test_scrapers.py
────────────────────────────
Unit tests for the scraper subsystem.
NFR-009: ≥ 10 unit tests per scraper, ≥ 90% coverage of extraction logic.
Tests cover: FR-001 to FR-009.
"""

from __future__ import annotations

import pytest
from unittest.mock import AsyncMock, MagicMock, patch, PropertyMock
from dataclasses import asdict

from scrapers.base_scraper import BaseRetailerScraper, ExtractedProduct, ScraperErrorCode


# ═══════════════════════════════════════════════════════════════════════════
#  Fixtures
# ═══════════════════════════════════════════════════════════════════════════

@pytest.fixture
def iga_scraper():
    """IGA scraper instance with mocked browser."""
    from scrapers.iga_scraper import IGAScraper
    scraper = IGAScraper()
    return scraper


@pytest.fixture
def metro_scraper():
    from scrapers.metro_scraper import MetroScraper
    return MetroScraper()


@pytest.fixture
def maxi_scraper():
    from scrapers.retailer_scrapers import MaxiScraper
    return MaxiScraper()


@pytest.fixture
def provigo_scraper():
    from scrapers.retailer_scrapers import ProvigoScraper
    return ProvigoScraper()


@pytest.fixture
def superc_scraper():
    from scrapers.retailer_scrapers import SuperCScraper
    return SuperCScraper()


@pytest.fixture
def sample_product():
    return ExtractedProduct(
        retailer_id="iga",
        store_region="montreal",
        product_name="Lait 2% Natrel",
        brand="Natrel",
        sku="IGA-12345",
        unit_size=2.0,
        unit_of_measure="L",
        current_price=4.49,
        regular_price=5.29,
        is_promotional=True,
        promo_end_date="2025-04-09",
        category_raw="produits-laitiers-et-oeufs",
    )


# ═══════════════════════════════════════════════════════════════════════════
#  FR-001: Scraper independence — each retailer is a separate module
# ═══════════════════════════════════════════════════════════════════════════

class TestScraperRegistry:

    def test_all_five_retailers_registered(self):
        """FR-001: All 5 retailers must be in the registry."""
        from config.registry import RETAILER_REGISTRY
        required = {"iga", "metro", "maxi", "provigo", "superc"}
        assert required.issubset(set(RETAILER_REGISTRY.keys()))

    def test_each_retailer_has_unique_scraper_class(self):
        """FR-001: Each retailer must declare a distinct scraper class."""
        from config.registry import RETAILER_REGISTRY
        classes = [r.scraper_class for r in RETAILER_REGISTRY.values()]
        assert len(classes) == len(set(classes)), "Duplicate scraper classes found"

    def test_each_scraper_module_importable(self):
        """FR-009: All scraper modules must be importable without error."""
        import importlib
        from config.registry import RETAILER_REGISTRY
        for retailer_id, config in RETAILER_REGISTRY.items():
            try:
                mod = importlib.import_module(config.scraper_module)
                cls = getattr(mod, config.scraper_class)
                assert cls is not None, f"Class {config.scraper_class} not found"
            except ImportError as e:
                pytest.fail(f"Cannot import {config.scraper_module}: {e}")

    def test_get_retailer_raises_for_unknown(self):
        """FR-009: KeyError raised for unregistered retailer."""
        from config.registry import get_retailer
        with pytest.raises(KeyError, match="Unknown retailer"):
            get_retailer("nonexistent_chain")

    def test_get_enabled_retailers_returns_all_enabled(self):
        """FR-001: get_enabled_retailers returns all enabled retailers."""
        from config.registry import get_enabled_retailers
        enabled = get_enabled_retailers()
        assert len(enabled) == 5


# ═══════════════════════════════════════════════════════════════════════════
#  FR-004: Extracted field contract
# ═══════════════════════════════════════════════════════════════════════════

class TestExtractedProduct:

    def test_non_nullable_fields_populated(self, sample_product):
        """FR-004: All non-nullable fields must be present."""
        required = [
            "retailer_id", "store_region", "product_name",
            "sku", "current_price", "is_promotional", "scraped_at",
        ]
        d = asdict(sample_product)
        for field in required:
            assert d[field] is not None, f"Non-nullable field '{field}' is None"

    def test_nullable_fields_allowed_none(self):
        """FR-004: Nullable fields may be None when retailer doesn't publish them."""
        p = ExtractedProduct(
            retailer_id="metro",
            store_region="montreal",
            product_name="Pommes Gala",
            brand=None,          # nullable
            sku="M-9999",
            unit_size=None,      # nullable
            unit_of_measure=None,# nullable
            current_price=3.99,
            regular_price=None,  # nullable
            is_promotional=False,
            promo_end_date=None, # nullable
            category_raw=None,   # nullable
        )
        assert p.brand is None
        assert p.regular_price is None

    def test_price_stored_as_float(self, sample_product):
        """FR-004: Prices must be numeric (float)."""
        assert isinstance(sample_product.current_price, float)
        assert isinstance(sample_product.regular_price, float)

    def test_scraped_at_is_iso_utc(self, sample_product):
        """FR-020: scraped_at must be a valid ISO 8601 UTC timestamp."""
        from datetime import datetime
        dt = datetime.fromisoformat(sample_product.scraped_at.replace("Z", "+00:00"))
        assert dt.tzinfo is not None


# ═══════════════════════════════════════════════════════════════════════════
#  FR-006: Structure change detection
# ═══════════════════════════════════════════════════════════════════════════

class TestStructureChangeDetection:

    def test_validate_selectors_returns_true_for_valid_content(self, iga_scraper):
        """FR-006: Valid page content passes selector validation."""
        valid_html = '<div data-product-code="123"><div class="pricing-unit__value-group">$3.49</div></div>'
        assert iga_scraper.validate_selectors(valid_html) is True

    def test_validate_selectors_returns_false_for_changed_layout(self, iga_scraper):
        """FR-006: Changed layout returns False — triggers STRUCTURE_CHANGED."""
        changed_html = '<div class="new-product-tile"><span class="new-price">$3.49</span></div>'
        assert iga_scraper.validate_selectors(changed_html) is False

    def test_metro_validate_selectors_valid(self, metro_scraper):
        valid = '<div class="item-card"><span class="price-update">$4.99</span></div>'
        assert metro_scraper.validate_selectors(valid) is True

    def test_metro_validate_selectors_invalid(self, metro_scraper):
        invalid = '<div class="product-card"><span class="cost">$4.99</span></div>'
        assert metro_scraper.validate_selectors(invalid) is False

    def test_maxi_validate_selectors_valid(self, maxi_scraper):
        valid = '<div data-code="XYZ"><span class="price__value">$2.99</span></div>'
        assert maxi_scraper.validate_selectors(valid) is True

    @pytest.mark.asyncio
    async def test_assert_structure_raises_on_zero_results(self, iga_scraper):
        """FR-006: _assert_structure raises RuntimeError with STRUCTURE_CHANGED code."""
        mock_page = AsyncMock()
        mock_page.query_selector_all.return_value = []  # Zero results
        with pytest.raises(RuntimeError, match=ScraperErrorCode.STRUCTURE_CHANGED):
            await iga_scraper._assert_structure(mock_page, "https://www.iga.net/test")

    @pytest.mark.asyncio
    async def test_assert_structure_passes_with_results(self, iga_scraper):
        """FR-006: _assert_structure does not raise when selectors return elements."""
        mock_page = AsyncMock()
        mock_page.query_selector_all.return_value = [MagicMock()]  # One element found
        # Should not raise
        await iga_scraper._assert_structure(mock_page, "https://www.iga.net/test")


# ═══════════════════════════════════════════════════════════════════════════
#  FR-007: Rate limiting
# ═══════════════════════════════════════════════════════════════════════════

class TestRateLimiting:

    @pytest.mark.asyncio
    async def test_rate_limit_respects_minimum_delay(self, iga_scraper):
        """FR-007: Rate limit enforces minimum delay."""
        import time
        start = time.monotonic()
        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            await iga_scraper._rate_limit()
            mock_sleep.assert_called_once()
            delay = mock_sleep.call_args[0][0]
            assert delay >= iga_scraper.config.request_delay_min
            assert delay <= iga_scraper.config.request_delay_max

    @pytest.mark.asyncio
    async def test_rate_limit_delay_within_bounds(self, metro_scraper):
        """FR-007: Delay is within configured min/max bounds."""
        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            await metro_scraper._rate_limit()
            delay = mock_sleep.call_args[0][0]
            assert metro_scraper.config.request_delay_min <= delay <= metro_scraper.config.request_delay_max

    def test_per_retailer_delay_configurable(self):
        """FR-007: Delay floor/ceiling is per-retailer from registry."""
        from config.registry import RETAILER_REGISTRY
        # IGA has higher minimum (more aggressive anti-bot)
        assert RETAILER_REGISTRY["iga"].request_delay_min >= 2.0
        assert RETAILER_REGISTRY["iga"].request_delay_max <= 6.0


# ═══════════════════════════════════════════════════════════════════════════
#  FR-008: Incremental mode
# ═══════════════════════════════════════════════════════════════════════════

class TestIncrementalMode:

    def test_maxi_supports_etag(self, maxi_scraper):
        """FR-008: Maxi and Provigo declare ETag support in registry."""
        assert maxi_scraper.config.supports_etag is True

    def test_provigo_supports_etag(self, provigo_scraper):
        assert provigo_scraper.config.supports_etag is True

    def test_iga_does_not_support_etag(self, iga_scraper):
        """FR-008: IGA falls back to full mode."""
        assert iga_scraper.config.supports_etag is False


# ═══════════════════════════════════════════════════════════════════════════
#  FR-002: Anti-bot / backoff logic
# ═══════════════════════════════════════════════════════════════════════════

class TestAntiBot:

    @pytest.mark.asyncio
    async def test_429_triggers_retry(self, iga_scraper):
        """FR-002: HTTP 429 triggers exponential back-off."""
        mock_page = AsyncMock()
        mock_response = MagicMock()
        mock_response.status = 429
        mock_response.raise_for_status = MagicMock()

        # 3 attempts all 429, then raises
        mock_page.goto = AsyncMock(return_value=mock_response)

        with patch("asyncio.sleep", new_callable=AsyncMock) as mock_sleep:
            with pytest.raises(RuntimeError, match="RATE_LIMITED"):
                await iga_scraper._handle_response(mock_page, "https://iga.net/test")

            # Should sleep with backoff delays: 30s, 90s, 300s
            delays = [call[0][0] for call in mock_sleep.call_args_list]
            assert len(delays) >= 2
            assert delays[0] < delays[1]   # Each delay larger than last (exponential)

    @pytest.mark.asyncio
    async def test_captcha_detected_emits_error_code(self, iga_scraper):
        """FR-002: CAPTCHA in page content triggers CAPTCHA_BLOCK code."""
        mock_page = AsyncMock()
        mock_response = MagicMock()
        mock_response.status = 200
        mock_page.goto = AsyncMock(return_value=mock_response)
        mock_page.content = AsyncMock(
            return_value="<html><body>Veuillez vérifier que vous êtes un robot humain</body></html>"
        )
        with patch("asyncio.sleep", new_callable=AsyncMock):
            with pytest.raises(RuntimeError, match="CAPTCHA_BLOCK"):
                await iga_scraper._handle_response(mock_page, "https://iga.net/test")


# ═══════════════════════════════════════════════════════════════════════════
#  FR-003: Proxy configuration
# ═══════════════════════════════════════════════════════════════════════════

class TestProxyConfiguration:

    def test_proxy_url_built_from_env_vars(self):
        """FR-003: Proxy URL constructed from env vars, never hardcoded."""
        from config.settings import Settings
        s = Settings(
            database_url="postgresql://test:test@localhost/test",
            proxy_username="user",
            proxy_password="pass",
            proxy_host="proxy.example.com",
            proxy_port=8080,
        )
        assert s.proxy_url == "http://user:pass@proxy.example.com:8080"

    def test_proxy_url_none_when_not_configured(self):
        """FR-003: proxy_url returns None gracefully when not set."""
        from config.settings import Settings
        s = Settings(
            database_url="postgresql://test:test@localhost/test",
            proxy_username=None,
            proxy_host=None,
            proxy_password=None,
        )
        assert s.proxy_url is None


# ═══════════════════════════════════════════════════════════════════════════
#  Base scraper helpers
# ═══════════════════════════════════════════════════════════════════════════

class TestBaseScraperHelpers:

    def test_safe_price_parses_dollar_sign(self, iga_scraper):
        assert iga_scraper._safe_price("$3.49") == 3.49

    def test_safe_price_parses_french_format(self, iga_scraper):
        """French locale uses comma as decimal separator."""
        assert iga_scraper._safe_price("3,49") == 3.49

    def test_safe_price_strips_whitespace(self, iga_scraper):
        assert iga_scraper._safe_price("  $4.99  ") == 4.99

    def test_safe_price_returns_none_for_invalid(self, iga_scraper):
        assert iga_scraper._safe_price("N/A") is None
        assert iga_scraper._safe_price("") is None
        assert iga_scraper._safe_price(None) is None

    def test_safe_price_handles_nbsp(self, iga_scraper):
        """Non-breaking space common in French price strings."""
        assert iga_scraper._safe_price("4\xa099") == 4.99

    def test_parse_unit_grams(self, iga_scraper):
        size, uom = iga_scraper._parse_unit("500 g")
        assert size == 500.0
        assert uom == "g"

    def test_parse_unit_kilograms(self, iga_scraper):
        size, uom = iga_scraper._parse_unit("1.5 kg")
        assert size == 1.5
        assert uom == "kg"

    def test_parse_unit_litres(self, iga_scraper):
        size, uom = iga_scraper._parse_unit("2 L")
        assert size == 2.0

    def test_parse_unit_none_on_unknown(self, iga_scraper):
        size, uom = iga_scraper._parse_unit("unknown")
        assert size is None
        assert uom is None

    def test_user_agent_randomly_selected(self, iga_scraper):
        agents = {iga_scraper._random_user_agent() for _ in range(20)}
        assert len(agents) > 1  # Should vary
