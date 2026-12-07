"""AWS SNS topic notifier."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext
from loom.core.config.keys import ConfigSection
from loom.core.connections.aws import AwsClientConfig
from loom.prefect.event import PrefectEvent
from loom.prefect.notify._event import NotifyEvent
from loom.prefect.notify._format import NotifyFilter

_ERROR_MAX_CHARS = 60_000

_log = logging.getLogger(__name__)


class SnsNotifier:
    """Publish terminal flow events to an AWS SNS topic.

    Args:
        topic_arn: ARN of the topic to publish to; its region is the client's.
        on_failure: Publish when state is ``"Failed"``.
        on_completion: Publish when state is ``"Completed"``.
        on_crashed: Publish when state is ``"Crashed"``. ``None`` follows
            ``on_failure``; ``False`` leaves crashes to another channel, such
            as a Prefect server automation.
        notify_filter: The states to report, replacing ``on_failure``,
            ``on_completion`` and ``on_crashed`` when given.
        client: boto3 ``sns`` client. Defaults to one for the topic's region.
        aws: The ``aws:`` section of the flow's YAML, whose keys the default
            client takes; the topic's region overrides ``aws.region``.
        clients: The AWS clients the default client is taken from; the notifier
            owns its own when none is given.
    """

    def __init__(
        self,
        *,
        topic_arn: str,
        on_failure: bool = True,
        on_completion: bool = False,
        on_crashed: bool | None = None,
        notify_filter: NotifyFilter | None = None,
        client: Any = None,
        aws: Mapping[str, Any] | None = None,
        clients: AwsClients | None = None,
    ) -> None:
        self._topic_arn = topic_arn
        if notify_filter is None:
            notify_filter = NotifyFilter(
                on_failure=on_failure, on_completion=on_completion, on_crashed=on_crashed
            )
        self._filter = notify_filter
        if client is None:
            region = topic_arn.split(":")[3]
            ctx = ConfigContext.from_dict({ConfigSection.AWS: aws})
            config = AwsClientConfig.from_config(ctx, ConfigSection.AWS, region=region)
            client = (clients or AwsClients()).client("sns", config)
        self._client = client

    def notify(self, event: NotifyEvent) -> None:
        """Publish *event* to the topic when filters match."""
        if not self._filter.accepts(event.state):
            return
        try:
            self._client.publish(
                TopicArn=self._topic_arn,
                Subject=f"[{event.state}] {event.title}"[:99],
                Message=self._render_message(event),
            )
        except (BotoCoreError, ClientError):
            _log.warning(
                PrefectEvent.NOTIFICATION_FAILED,
                extra=event.log_fields(),
                exc_info=True,
            )

    @staticmethod
    def _render_message(event: NotifyEvent) -> str:
        lines = [f"{event.title} -> {event.state}"]
        lines.extend(f"{label}: {value}" for label, value in event.run_details())
        if event.message:
            lines.extend(["", event.message[-_ERROR_MAX_CHARS:]])
        if event.flow_run_url:
            lines.extend(["", f"Open in Prefect: {event.flow_run_url}"])
        return "\n".join(lines)


__all__ = ["SnsNotifier"]
