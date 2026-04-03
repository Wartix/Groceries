"""
config/logging_config.py
──────────────────────────
Structured JSON logging via structlog.
NFR-008: All logs in JSON format consumable by Datadog within 30 seconds.
NFR-007: Security — no PII in logs.
"""

from __future__ import annotations

import logging
import sys

import structlog
from structlog.types import EventDict, WrappedLogger

from config.settings import get_settings


def _add_service_context(
    logger: WrappedLogger, method: str, event_dict: EventDict
) -> EventDict:
    """Inject service-level context into every log event."""
    event_dict.setdefault("service", "prixmin-ingestion")
    event_dict.setdefault("env", get_settings().environment)
    return event_dict


def _sanitize_pii(
    logger: WrappedLogger, method: str, event_dict: EventDict
) -> EventDict:
    """
    NFR-007: Strip any accidentally-logged PII fields.
    This is a safety net — code should never log PII in the first place.
    """
    _PII_KEYS = {"email", "password", "user_id", "phone", "name", "address"}
    for key in list(event_dict.keys()):
        if key.lower() in _PII_KEYS:
            event_dict[key] = "***REDACTED***"
    return event_dict


def configure_logging() -> None:
    settings = get_settings()
    log_level = getattr(logging, settings.log_level.upper(), logging.INFO)

    shared_processors = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_logger_name,
        structlog.stdlib.add_log_level,
        structlog.processors.TimeStamper(fmt="iso"),
        _add_service_context,
        _sanitize_pii,
        structlog.processors.StackInfoRenderer(),
        structlog.processors.format_exc_info,
    ]

    structlog.configure(
        processors=shared_processors + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processor=structlog.processors.JSONRenderer(),
        foreign_pre_chain=shared_processors,
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.addHandler(handler)
    root_logger.setLevel(log_level)

    # Suppress noisy libraries
    for noisy in ["urllib3", "playwright", "asyncio"]:
        logging.getLogger(noisy).setLevel(logging.WARNING)


def get_logger(name: str) -> structlog.stdlib.BoundLogger:
    configure_logging()
    return structlog.get_logger(name)
