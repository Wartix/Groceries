"""
alerts/alert_manager.py
────────────────────────
Alert emission for scraper and flyer failures.

FR-032: Notify ops within 15 minutes of final retry failure.
        Alert includes: task name, retailer, failure time, error, retry history.
FR-034: Distinguish PARTIAL_FAILURE vs FULL_FAILURE.
        [PARTIAL] in subject for partial; [CRITICAL] for full failure.
NFR-007: No PII in alerts.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

import httpx
from sendgrid import SendGridAPIClient
from sendgrid.helpers.mail import Mail

from config.logging_config import get_logger
from config.settings import get_settings

logger   = get_logger(__name__)
settings = get_settings()


class AlertManager:

    def emit_scraper_failure(
        self,
        task_name: str,
        retailer_id: str,
        error_message: str,
        retry_count: int,
        failure_scope: str = "full",           # 'full' | 'partial'
        failed_categories: Optional[list] = None,
    ) -> None:
        """
        FR-032: Emit alert after all retries exhausted.
        FR-034: [CRITICAL] for full failure, [PARTIAL] for partial.
        """
        prefix = "[CRITICAL]" if failure_scope == "full" else "[PARTIAL]"
        subject = (
            f"{prefix} PrixMin Scraper Failure — {retailer_id.upper()} "
            f"({task_name})"
        )

        # FR-032: Body includes all required fields
        body_lines = [
            f"Task:        {task_name}",
            f"Retailer:    {retailer_id}",
            f"Failure time: {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}",
            f"Scope:       {failure_scope.upper()}",
            f"Retries:     {retry_count} of 3 exhausted",
            f"Backoff:     60s → 300s → 900s",
            f"Error:       {error_message[:500]}",
        ]
        if failed_categories:
            body_lines.append(f"Failed categories: {', '.join(failed_categories)}")

        body = "\n".join(body_lines)

        self._send_email(subject, body)
        self._send_slack(subject, body)

        logger.warning(
            "alert_emitted",
            subject=subject,
            retailer=retailer_id,
            scope=failure_scope,
        )

    def emit_structure_changed(self, retailer_id: str, selector: str, url: str) -> None:
        """FR-006: Alert when a retailer site layout change is detected."""
        subject = f"[CRITICAL] PrixMin Structure Change — {retailer_id.upper()}"
        body = (
            f"Retailer:  {retailer_id}\n"
            f"Selector:  {selector}\n"
            f"URL:       {url}\n"
            f"Time:      {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M UTC')}\n"
            f"Action:    Scraper aborted. Manual selector update required."
        )
        self._send_email(subject, body)
        self._send_slack(subject, body)

    # ── Email via SendGrid ────────────────────────────────────────────────────

    def _send_email(self, subject: str, body: str) -> None:
        if not settings.sendgrid_api_key:
            logger.warning("sendgrid_not_configured", subject=subject)
            return
        try:
            message = Mail(
                from_email=settings.alert_email_from,
                to_emails=settings.alert_email_to,
                subject=subject,
                plain_text_content=body,
            )
            sg = SendGridAPIClient(settings.sendgrid_api_key)
            response = sg.send(message)
            logger.info(
                "alert_email_sent",
                status_code=response.status_code,
                subject=subject,
            )
        except Exception as exc:
            logger.error("alert_email_failed", error=str(exc))

    # ── Slack webhook ─────────────────────────────────────────────────────────

    def _send_slack(self, subject: str, body: str) -> None:
        if not settings.slack_webhook_url:
            return
        try:
            payload = {
                "text": f"*{subject}*\n```{body}```",
                "mrkdwn": True,
            }
            response = httpx.post(
                settings.slack_webhook_url,
                json=payload,
                timeout=10.0,
            )
            response.raise_for_status()
            logger.info("alert_slack_sent", subject=subject)
        except Exception as exc:
            logger.error("alert_slack_failed", error=str(exc))
