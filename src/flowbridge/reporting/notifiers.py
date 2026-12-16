"""Notifiers: Telegram, generic webhook (Slack/Discord/Mattermost) and e-mail."""

from __future__ import annotations

import html
import logging
import smtplib
from email.message import EmailMessage
from pathlib import Path
from typing import Any

import requests
from pydantic import Field

from flowbridge.connectors.base import Connector, Options
from flowbridge.errors import ConnectorError
from flowbridge.pipeline import RunResult
from flowbridge.registry import register_notifier

log = logging.getLogger("flowbridge.notify")

STATUS_ICON = {"success": "✅", "partial": "⚠️", "failed": "❌"}


def summary_lines(result: RunResult) -> list[str]:
    """A short, plain-text summary shared by every notifier."""
    icon = STATUS_ICON.get(result.status, "ℹ️")
    lines = [
        f"{icon} {result.pipeline}: {result.status.upper()}"
        + (" (dry run)" if result.dry_run else ""),
        f"Run {result.run_id} · {result.seconds:.1f}s",
        f"Read: {result.records_read:,}",
    ]
    for sink, n in result.records_written.items():
        lines.append(f"Wrote {n:,} → {sink}")
    if result.rejects_total:
        lines.append(f"Rejected: {result.rejects_total:,}")
        for reason, n in sorted(result.reject_reasons.items(), key=lambda x: -x[1])[:5]:
            lines.append(f"  • {reason} ({n})")
    if result.error:
        lines.append(f"Error: {result.error}")
    return lines


class Notifier(Connector):
    def send(self, result: RunResult) -> bool | None:  # pragma: no cover - interface
        """Deliver the summary. Return False if the notifier chose to skip."""
        raise NotImplementedError


class TelegramOptions(Options):
    bot_token: str
    chat_id: str | int
    attach_report: bool = True
    api_base: str = "https://api.telegram.org"
    timeout: float = 20.0


@register_notifier("telegram")
class TelegramNotifier(Notifier):
    """Send the summary to a Telegram chat, with the HTML report attached."""

    Options = TelegramOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, session: Any = None) -> None:
        super().__init__(options, pipeline)
        self.session = session or requests.Session()

    def _call(self, method: str, **kwargs: Any) -> Any:
        url = f"{self.opts.api_base}/bot{self.opts.bot_token}/{method}"
        resp = self.session.post(url, timeout=self.opts.timeout, **kwargs)
        data = resp.json() if resp.content else {}
        if resp.status_code != 200 or not data.get("ok", False):
            raise ConnectorError(f"Telegram {method} failed: {data.get('description', resp.text)}")
        return data

    def send(self, result: RunResult) -> bool:
        if not self.opts.bot_token or not str(self.opts.chat_id):
            log.info("Telegram is not configured (empty bot_token/chat_id); skipping")
            return False
        lines = summary_lines(result)
        text = f"<b>{html.escape(lines[0])}</b>\n" + html.escape("\n".join(lines[1:]))
        self._call(
            "sendMessage",
            data={"chat_id": self.opts.chat_id, "text": text, "parse_mode": "HTML"},
        )
        report = result.artifacts.get("html")
        if self.opts.attach_report and report and Path(report).is_file():
            with open(report, "rb") as fh:
                self._call(
                    "sendDocument",
                    data={"chat_id": self.opts.chat_id, "caption": "Full run report"},
                    files={"document": (Path(report).name, fh, "text/html")},
                )
        return True


class WebhookOptions(Options):
    url: str
    text_key: str = "text"  # "text" for Slack/Mattermost, "content" for Discord
    include_result: bool = False
    timeout: float = 20.0


@register_notifier("webhook")
class WebhookNotifier(Notifier):
    """POST ``{text: summary}`` (and optionally the whole result) to a URL."""

    Options = WebhookOptions

    def __init__(self, options: dict[str, Any], pipeline: Any = None, session: Any = None) -> None:
        super().__init__(options, pipeline)
        self.session = session or requests.Session()

    def send(self, result: RunResult) -> None:
        import json

        from flowbridge.connectors.files import _json_default

        body: dict[str, Any] = {self.opts.text_key: "\n".join(summary_lines(result))}
        if self.opts.include_result:
            body["result"] = json.loads(json.dumps(result.to_dict(), default=_json_default))
        resp = self.session.post(self.opts.url, json=body, timeout=self.opts.timeout)
        if resp.status_code >= 400:
            raise ConnectorError(f"Webhook returned HTTP {resp.status_code}")


class EmailOptions(Options):
    host: str
    port: int = 587
    username: str | None = None
    password: str | None = None
    use_tls: bool = True
    sender: str
    to: list[str] = Field(min_length=1)
    attach_report: bool = True


@register_notifier("email")
class EmailNotifier(Notifier):
    """Send the summary by SMTP with the HTML report as the message body."""

    Options = EmailOptions

    def send(self, result: RunResult) -> None:
        lines = summary_lines(result)
        msg = EmailMessage()
        msg["Subject"] = lines[0]
        msg["From"] = self.opts.sender
        msg["To"] = ", ".join(self.opts.to)
        msg.set_content("\n".join(lines))
        report = result.artifacts.get("html")
        if self.opts.attach_report and report and Path(report).is_file():
            msg.add_alternative(Path(report).read_text(encoding="utf-8"), subtype="html")
        with smtplib.SMTP(self.opts.host, self.opts.port, timeout=30) as smtp:
            if self.opts.use_tls:
                smtp.starttls()
            if self.opts.username:
                smtp.login(self.opts.username, self.opts.password or "")
            smtp.send_message(msg)
