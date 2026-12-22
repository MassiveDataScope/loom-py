"""Slack webhook notifier."""

from __future__ import annotations

import json as _json
import logging
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any

from loom.core.errors import InvalidUse, InvalidValue
from loom.core.model.redaction import Dsn
from loom.prefect.event import PrefectEvent
from loom.prefect.notify._event import NotifyEvent
from loom.prefect.notify._format import FAILURE_STATES, NotifyFilter

_log = logging.getLogger(__name__)


HttpPost = Callable[..., Any]


class SlackNotifier:
    """Post terminal flow events to a Slack incoming webhook.

    Args:
        webhook_url: Slack incoming webhook URL; it must use https.
        on_failure: Post when state is ``"Failed"``.
        on_completion: Post when state is ``"Completed"``.
        on_crashed: Post when state is ``"Crashed"``. ``None`` follows
            ``on_failure``; ``False`` leaves crashes to another channel, such
            as a Prefect server automation.
        notify_filter: The states to report, replacing ``on_failure``,
            ``on_completion`` and ``on_crashed`` when given.
        channel: Optional channel override (``"#data-alerts"``). When
            ``None``, Slack uses the webhook's default channel.
        http_post: Injected HTTP poster used by tests. Defaults to
            ``urllib.request``-backed implementation that has no extra
            runtime dependency.
    """

    def __init__(
        self,
        *,
        webhook_url: Dsn | str,
        on_failure: bool = True,
        on_completion: bool = False,
        on_crashed: bool | None = None,
        notify_filter: NotifyFilter | None = None,
        channel: str | None = None,
        http_post: HttpPost | None = None,
    ) -> None:
        webhook = webhook_url.reveal() if isinstance(webhook_url, Dsn) else webhook_url
        if urllib.parse.urlsplit(webhook).scheme != "https":
            raise InvalidValue("A Slack webhook URL must use https.")
        self._webhook_url = webhook_url
        if notify_filter is None:
            notify_filter = NotifyFilter(
                on_failure=on_failure, on_completion=on_completion, on_crashed=on_crashed
            )
        self._filter = notify_filter
        self._channel = channel
        self._http_post = http_post or _default_http_post

    def notify(self, event: NotifyEvent) -> None:
        """Post *event* to Slack when filters match."""
        if not self._filter.accepts(event.state):
            return
        payload = self._render(event)
        url = self._webhook_url
        webhook = url.reveal() if isinstance(url, Dsn) else url
        try:
            self._http_post(webhook, json=payload, timeout=5.0)
        except (urllib.error.URLError, TimeoutError, RuntimeError):
            _log.warning(
                PrefectEvent.NOTIFICATION_FAILED,
                extra=event.log_fields(),
                exc_info=True,
            )

    def _render(self, event: NotifyEvent) -> dict[str, Any]:
        icon = ":x:" if event.state in FAILURE_STATES else ":white_check_mark:"
        header = f"{icon} *{event.title}* → `{event.state}`"
        meta = "  ".join(f"{label}: `{value}`" for label, value in event.run_details())

        lines = [header, meta]
        if event.message:
            if "\n" in event.message or "Traceback" in event.message:
                lines.append(f"```{event.message}```")
            else:
                lines.append(event.message)
        if event.flow_run_url:
            lines.append(f"<{event.flow_run_url}|Open in Prefect>")

        payload: dict[str, Any] = {"text": "\n".join(lines)}
        if self._channel:
            payload["channel"] = self._channel
        return payload


def _default_http_post(url: str, *, json: dict[str, Any], timeout: float) -> None:
    data = _json.dumps(json).encode("utf-8")
    req = urllib.request.Request(  # noqa: S310
        url,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:  # noqa: S310
            resp.read()
    except urllib.error.URLError as exc:
        raise InvalidUse("Slack webhook POST failed") from exc


__all__ = ["SlackNotifier"]
