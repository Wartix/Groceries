"""
config/settings.py
──────────────────
Central, Pydantic-validated configuration.
All secrets are sourced exclusively from environment variables.
NFR-006: No credentials in source code or committed config files.
"""

from __future__ import annotations

import os
from functools import lru_cache
from typing import Optional

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ── Database ──────────────────────────────────────────────────────────
    database_url: str
    database_pool_size: int = 10
    database_max_overflow: int = 20

    # ── Redis / Celery ────────────────────────────────────────────────────
    redis_url: str = "redis://localhost:6379/0"
    celery_result_backend: str = "redis://localhost:6379/1"

    # ── Scheduling (FR-019, FR-025) ───────────────────────────────────────
    scrape_start_time_et: str = "02:00"
    flyer_poll_start_et: str = "06:00"
    flyer_poll_end_et: str = "12:00"
    flyer_poll_interval_minutes: int = 30

    # ── Proxy (FR-003) ────────────────────────────────────────────────────
    proxy_provider: str = "brightdata"
    proxy_username: Optional[str] = None
    proxy_password: Optional[str] = None
    proxy_host: Optional[str] = None
    proxy_port: int = 22225

    # ── Google Document AI (FR-012) ───────────────────────────────────────
    google_application_credentials: Optional[str] = None
    google_project_id: Optional[str] = None
    google_docai_processor_id: Optional[str] = None
    google_docai_location: str = "us"

    # ── Alerting (FR-032, FR-034) ─────────────────────────────────────────
    sendgrid_api_key: Optional[str] = None
    alert_email_from: str = "alerts@prixmin.ca"
    alert_email_to: str = "ops@prixmin.ca"
    slack_webhook_url: Optional[str] = None

    # ── Celery concurrency (FR-029) ───────────────────────────────────────
    celery_scraper_concurrency: int = 5
    celery_flyer_concurrency: int = 3
    celery_normalize_concurrency: int = 4

    # ── Flower (FR-035) ───────────────────────────────────────────────────
    flower_user: str = "ops"
    flower_password: str = "changeme"

    # ── Quality thresholds ────────────────────────────────────────────────
    ocr_confidence_threshold: float = 0.80   # FR-014
    price_change_min_delta: float = 0.005    # FR-024
    price_history_days: int = 28             # FR-022
    stale_hours_threshold: int = 26          # FR-021
    raw_log_retention_days: int = 30         # BR-005

    # ── Runtime ───────────────────────────────────────────────────────────
    environment: str = "development"
    log_level: str = "INFO"
    aws_region: str = "ca-central-1"         # NFR-010 data residency

    @field_validator("scrape_start_time_et")
    @classmethod
    def validate_time(cls, v: str) -> str:
        parts = v.split(":")
        assert len(parts) == 2, "Time must be HH:MM"
        h, m = int(parts[0]), int(parts[1])
        assert 0 <= h <= 23 and 0 <= m <= 59, "Invalid time"
        return v

    @property
    def proxy_url(self) -> Optional[str]:
        if self.proxy_username and self.proxy_password and self.proxy_host:
            return (
                f"http://{self.proxy_username}:{self.proxy_password}"
                f"@{self.proxy_host}:{self.proxy_port}"
            )
        return None

    @property
    def is_production(self) -> bool:
        return self.environment == "production"

    def scrape_start_hour_minute(self) -> tuple[int, int]:
        h, m = self.scrape_start_time_et.split(":")
        return int(h), int(m)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
