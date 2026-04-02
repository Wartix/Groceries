"""
config/registry.py
──────────────────
Central scraper registry.
FR-009: New retailers are added here only — no pipeline changes required.
FR-001: Each of the 5 retailers has an independent module declared here.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class RetailerConfig:
    retailer_id: str                    # Stable internal ID
    display_name: str                   # Human-readable name
    scraper_module: str                 # Dotted module path to scraper class
    scraper_class: str                  # Class name within that module
    base_url: str                       # Storefront root URL
    language: str                       # 'fr-CA' or 'en-CA' — FR-012
    regions: list[str]                  # Quebec regions served
    request_delay_min: float = 2.0      # FR-007: min seconds between requests
    request_delay_max: float = 5.0      # FR-007: max seconds between requests
    supports_etag: bool = False         # FR-008: incremental mode eligibility
    flyer_url: Optional[str] = None     # FR-010: weekly flyer source
    flyer_format: str = "pdf"           # 'pdf', 'image', 'reebee', 'flipp'
    enabled: bool = True


# ── Retailer registry (FR-001) ───────────────────────────────────────────────
RETAILER_REGISTRY: dict[str, RetailerConfig] = {
    "iga": RetailerConfig(
        retailer_id="iga",
        display_name="IGA",
        scraper_module="scrapers.iga_scraper",
        scraper_class="IGAScraper",
        base_url="https://www.iga.net/fr/epicerie-en-ligne",
        language="fr-CA",
        regions=["montreal", "quebec_city", "laval", "longueuil", "sherbrooke"],
        request_delay_min=2.5,
        request_delay_max=5.5,
        supports_etag=False,
        flyer_url="https://www.iga.net/fr/circulaire",
        flyer_format="pdf",
    ),
    "metro": RetailerConfig(
        retailer_id="metro",
        display_name="Metro",
        scraper_module="scrapers.metro_scraper",
        scraper_class="MetroScraper",
        base_url="https://www.metro.ca/fr/epicerie-en-ligne",
        language="fr-CA",
        regions=["montreal", "quebec_city", "laval", "longueuil", "gatineau"],
        request_delay_min=2.0,
        request_delay_max=5.0,
        supports_etag=False,
        flyer_url="https://www.metro.ca/fr/circulaire",
        flyer_format="pdf",
    ),
    "maxi": RetailerConfig(
        retailer_id="maxi",
        display_name="Maxi",
        scraper_module="scrapers.retailer_scrapers",
        scraper_class="MaxiScraper",
        base_url="https://www.maxi.ca/fr/food",
        language="fr-CA",
        regions=["montreal", "quebec_city", "laval", "longueuil", "saguenay"],
        request_delay_min=2.0,
        request_delay_max=4.5,
        supports_etag=True,
        flyer_url="https://www.maxi.ca/fr/circulaires",
        flyer_format="pdf",
    ),
    "provigo": RetailerConfig(
        retailer_id="provigo",
        display_name="Provigo",
        scraper_module="scrapers.retailer_scrapers",
        scraper_class="ProvigoScraper",
        base_url="https://www.provigo.ca/fr/food",
        language="fr-CA",
        regions=["montreal", "quebec_city", "laval"],
        request_delay_min=2.0,
        request_delay_max=4.5,
        supports_etag=True,
        flyer_url="https://www.provigo.ca/fr/circulaires",
        flyer_format="pdf",
    ),
    "superc": RetailerConfig(
        retailer_id="superc",
        display_name="Super C",
        scraper_module="scrapers.retailer_scrapers",
        scraper_class="SuperCScraper",
        base_url="https://www.superc.ca/fr/epicerie-en-ligne",
        language="fr-CA",
        regions=["montreal", "quebec_city", "laval", "longueuil"],
        request_delay_min=2.0,
        request_delay_max=5.0,
        supports_etag=False,
        flyer_url="https://www.superc.ca/fr/circulaire",
        flyer_format="pdf",
    ),
}


def get_retailer(retailer_id: str) -> RetailerConfig:
    """Retrieve a retailer config by ID. Raises KeyError if not found."""
    if retailer_id not in RETAILER_REGISTRY:
        raise KeyError(f"Unknown retailer: '{retailer_id}'. "
                       f"Registered: {list(RETAILER_REGISTRY.keys())}")
    return RETAILER_REGISTRY[retailer_id]


def get_enabled_retailers() -> list[RetailerConfig]:
    """Return all enabled retailers in registry order."""
    return [r for r in RETAILER_REGISTRY.values() if r.enabled]
