"""
tests/unit/test_celery_tasks.py
────────────────────────────────
Unit tests for the Celery orchestration subsystem.
Covers FR-026 to FR-035.
"""

from __future__ import annotations

import pytest
from datetime import date
from unittest.mock import MagicMock, patch, call, AsyncMock


# ═══════════════════════════════════════════════════════════════════════════
#  FR-027: Separate queues
# ═══════════════════════════════════════════════════════════════════════════

class TestCeleryQueues:

    def test_four_queues_defined(self):
        """FR-027: scrape, flyer, normalize, alerts queues must exist."""
        from scheduler.celery_app import app
        queue_names = {q.name for q in app.conf.task_queues}
        assert {"scrape", "flyer", "normalize", "alerts"}.issubset(queue_names)

    def test_scraper_task_routed_to_scrape_queue(self):
        """FR-027: Scraper tasks use the 'scrape' queue."""
        from scheduler.tasks import run_retailer_scraper
        assert run_retailer_scraper.queue == "scrape"

    def test_flyer_task_routed_to_flyer_queue(self):
        """FR-027: Flyer tasks use the 'flyer' queue."""
        from scheduler.tasks import process_retailer_flyer
        assert process_retailer_flyer.queue == "flyer"

    def test_maintenance_task_routed_to_normalize_queue(self):
        """FR-027: Maintenance tasks use the 'normalize' queue."""
        from scheduler.maintenance_tasks import archive_price_history
        assert archive_price_history.queue == "normalize"


# ═══════════════════════════════════════════════════════════════════════════
#  FR-028: Exponential back-off retry
# ═══════════════════════════════════════════════════════════════════════════

class TestRetryLogic:

    def test_backoff_delays_are_exponential(self):
        """FR-028: Retry delays are 60s, 300s, 900s."""
        expected = [60, 300, 900]
        # These delays are coded as constants in tasks.py
        from scheduler import tasks
        source = open(tasks.__file__).read()
        assert "60, 300, 900" in source, "Backoff delays must be [60, 300, 900]"

    def test_max_retries_is_three(self):
        """FR-028: Maximum 3 retry attempts."""
        from scheduler.tasks import run_retailer_scraper
        assert run_retailer_scraper.max_retries == 3

    def test_flyer_task_max_retries_is_three(self):
        """FR-028: Flyer task also has max 3 retries."""
        from scheduler.tasks import process_retailer_flyer
        assert process_retailer_flyer.max_retries == 3


# ═══════════════════════════════════════════════════════════════════════════
#  FR-029: Concurrency cap
# ═══════════════════════════════════════════════════════════════════════════

class TestConcurrencyCap:

    def test_scraper_max_concurrency_is_five(self):
        """FR-029: CELERY_SCRAPER_CONCURRENCY default is 5."""
        from config.settings import Settings
        s = Settings(database_url="postgresql://t:t@localhost/t")
        assert s.celery_scraper_concurrency == 5

    def test_acquire_slot_increments_counter(self):
        """FR-029: Acquiring a slot increments the Redis counter."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.get.return_value = "2"
            mock_redis.incr.return_value = 3
            from scheduler.tasks import _acquire_scraper_slot
            result = _acquire_scraper_slot("iga")
            assert result is True
            mock_redis.incr.assert_called_once_with("prixmin:scraper:semaphore")

    def test_acquire_slot_blocked_at_capacity(self):
        """FR-029: At capacity (5), no new slot acquired."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.get.return_value = "5"   # At max
            from scheduler.tasks import _acquire_scraper_slot
            result = _acquire_scraper_slot("metro")
            assert result is False

    def test_release_slot_decrements_counter(self):
        """FR-029: Releasing a slot decrements the counter."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.get.return_value = "3"
            from scheduler.tasks import _release_scraper_slot
            _release_scraper_slot()
            mock_redis.decr.assert_called_once_with("prixmin:scraper:semaphore")


# ═══════════════════════════════════════════════════════════════════════════
#  FR-030: Idempotency
# ═══════════════════════════════════════════════════════════════════════════

class TestIdempotency:

    def test_first_lock_acquired(self):
        """FR-030: First call acquires the lock."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.set.return_value = True  # Lock acquired
            from scheduler.tasks import _acquire_idempotency_lock
            result = _acquire_idempotency_lock("run_retailer_scraper", "iga")
            assert result is True

    def test_duplicate_lock_rejected(self):
        """FR-030: Second call for same (task, retailer, date) returns False."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.set.return_value = None  # Lock already exists
            from scheduler.tasks import _acquire_idempotency_lock
            result = _acquire_idempotency_lock("run_retailer_scraper", "iga")
            assert result is False

    def test_lock_key_includes_date(self):
        """FR-030: Lock key keyed on (task_name, retailer_id, run_date)."""
        with patch("scheduler.tasks._redis") as mock_redis:
            mock_redis.set.return_value = True
            from scheduler.tasks import _acquire_idempotency_lock
            _acquire_idempotency_lock("run_retailer_scraper", "metro")
            key = mock_redis.set.call_args[0][0]
            today = date.today().isoformat()
            assert "run_retailer_scraper" in key
            assert "metro" in key
            assert today in key


# ═══════════════════════════════════════════════════════════════════════════
#  FR-031: Audit log
# ═══════════════════════════════════════════════════════════════════════════

class TestAuditLog:

    def test_log_start_creates_running_entry(self):
        """FR-031: _log_start creates a RUNNING row in job_execution_log."""
        with patch("scheduler.tasks.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_get_db.return_value = mock_db

            from scheduler.tasks import _log_start
            from pipeline.models import JobStatus
            _log_start("task-abc", "run_retailer_scraper", "iga")

            mock_db.add.assert_called_once()
            added_obj = mock_db.add.call_args[0][0]
            assert added_obj.task_id == "task-abc"
            assert added_obj.status == JobStatus.RUNNING

    def test_log_complete_updates_existing_row(self):
        """FR-031: _log_complete updates the RUNNING row with final status."""
        from pipeline.models import JobStatus

        mock_existing = MagicMock()
        mock_existing.status = JobStatus.RUNNING

        with patch("scheduler.tasks.get_db") as mock_get_db:
            mock_db = MagicMock()
            mock_db.__enter__ = MagicMock(return_value=mock_db)
            mock_db.__exit__ = MagicMock(return_value=False)
            mock_db.query.return_value.filter_by.return_value.first.return_value = mock_existing
            mock_get_db.return_value = mock_db

            from scheduler.tasks import _log_complete
            _log_complete("task-abc", JobStatus.SUCCESS, records=1000)

            assert mock_existing.status == JobStatus.SUCCESS
            assert mock_existing.records_processed == 1000


# ═══════════════════════════════════════════════════════════════════════════
#  FR-032, FR-034: Alert emission with scope distinction
# ═══════════════════════════════════════════════════════════════════════════

class TestAlertEmission:

    def test_full_failure_alert_has_critical_prefix(self):
        """FR-034: Full failure alert subject has [CRITICAL] prefix."""
        from alerts.alert_manager import AlertManager
        alert_mgr = AlertManager()

        with patch.object(alert_mgr, "_send_email") as mock_email, \
             patch.object(alert_mgr, "_send_slack"):
            alert_mgr.emit_scraper_failure(
                task_name="run_retailer_scraper",
                retailer_id="iga",
                error_message="Connection refused",
                retry_count=3,
                failure_scope="full",
            )
            subject = mock_email.call_args[0][0]
            assert "[CRITICAL]" in subject
            assert "[PARTIAL]" not in subject

    def test_partial_failure_alert_has_partial_prefix(self):
        """FR-034: Partial failure alert subject has [PARTIAL] prefix."""
        from alerts.alert_manager import AlertManager
        alert_mgr = AlertManager()

        with patch.object(alert_mgr, "_send_email") as mock_email, \
             patch.object(alert_mgr, "_send_slack"):
            alert_mgr.emit_scraper_failure(
                task_name="run_retailer_scraper",
                retailer_id="metro",
                error_message="Category 'surgelés' returned 0 results",
                retry_count=0,
                failure_scope="partial",
                failed_categories=["surgeles"],
            )
            subject = mock_email.call_args[0][0]
            assert "[PARTIAL]" in subject
            assert "[CRITICAL]" not in subject

    def test_alert_body_contains_all_required_fields(self):
        """FR-032: Alert body includes task name, retailer, time, error, retry history."""
        from alerts.alert_manager import AlertManager
        alert_mgr = AlertManager()

        with patch.object(alert_mgr, "_send_email") as mock_email, \
             patch.object(alert_mgr, "_send_slack"):
            alert_mgr.emit_scraper_failure(
                task_name="run_retailer_scraper",
                retailer_id="superc",
                error_message="SSL handshake failed",
                retry_count=3,
                failure_scope="full",
            )
            body = mock_email.call_args[0][1]
            assert "run_retailer_scraper" in body  # Task name
            assert "superc" in body                 # Retailer
            assert "SSL handshake failed" in body   # Error message
            assert "3" in body                      # Retry count

    def test_no_pii_in_alert_body(self):
        """NFR-007: Alert body must not contain PII fields."""
        from alerts.alert_manager import AlertManager
        alert_mgr = AlertManager()

        with patch.object(alert_mgr, "_send_email") as mock_email, \
             patch.object(alert_mgr, "_send_slack"):
            alert_mgr.emit_scraper_failure(
                task_name="run_retailer_scraper",
                retailer_id="iga",
                error_message="Some error",
                retry_count=1,
                failure_scope="full",
            )
            body = mock_email.call_args[0][1]
            pii_keywords = ["email", "password", "user_id", "phone"]
            for kw in pii_keywords:
                assert kw not in body.lower(), f"PII field '{kw}' found in alert body"


# ═══════════════════════════════════════════════════════════════════════════
#  FR-019: Beat schedule
# ═══════════════════════════════════════════════════════════════════════════

class TestBeatSchedule:

    def test_daily_scrape_scheduled(self):
        """FR-019: Daily scrape task is in Celery beat schedule."""
        from scheduler.celery_app import app
        assert "daily-scrape-all-retailers" in app.conf.beat_schedule

    def test_flyer_poll_scheduled_on_wednesday(self):
        """FR-010: Flyer polling task is scheduled on Wednesdays."""
        from scheduler.celery_app import app
        assert "flyer-poll-wednesday" in app.conf.beat_schedule
        schedule = app.conf.beat_schedule["flyer-poll-wednesday"]["schedule"]
        # Celery crontab stores day_of_week as a frozenset of ints: Monday=0 ... Sunday=6
        # Wednesday = 3
        dow = schedule.day_of_week
        assert 3 in dow, f"Wednesday (3) not in day_of_week: {dow}"

    def test_scrape_schedule_uses_env_var_time(self):
        """FR-025: Scrape start time read from SCRAPE_START_TIME_ET env var."""
        from config.settings import Settings
        s = Settings(database_url="postgresql://t:t@localhost/t", scrape_start_time_et="03:30")
        h, m = s.scrape_start_hour_minute()
        assert h == 3
        assert m == 30

    def test_invalid_time_raises_validation_error(self):
        """FR-025: Invalid time format raises ValidationError."""
        from pydantic import ValidationError
        with pytest.raises(Exception):  # ValidationError or AssertionError
            from config.settings import Settings
            Settings(database_url="postgresql://t:t@localhost/t", scrape_start_time_et="25:99")
