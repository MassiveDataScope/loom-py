"""AWS SNS topic notifier."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from loom.core.config.aws import decode_aws
from loom.core.config.keys import ConfigKey
from loom.core.connections.aws import AwsClientConfig
from loom.core.connections.aws.client import build_aws_client
from loom.core.logger import get_logger
from loom.prefect.notify._event import NotifyEvent
from loom.prefect.notify._format import NotifyFilter, run_details, title

_ERROR_MAX_CHARS = 60_000

_log = get_logger(__name__)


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
    ) -> None:
        self._topic_arn = topic_arn
        if notify_filter is None:
            notify_filter = NotifyFilter(
                on_failure=on_failure, on_completion=on_completion, on_crashed=on_crashed
            )
        self._filter = notify_filter
        if client is None:
            region = topic_arn.split(":")[3]
            config = decode_aws(aws, {}, ConfigKey.AWS, AwsClientConfig, region=region)
            client = build_aws_client("sns", config)
        self._client = client

    def notify(self, event: NotifyEvent) -> None:
        """Publish *event* to the topic when filters match."""
        if not self._filter.accepts(event.state):
            return
        try:
            self._client.publish(
                TopicArn=self._topic_arn,
                Subject=f"[{event.state}] {title(event)}"[:99],
                Message=_render_message(event),
            )
        except (BotoCoreError, ClientError):
            _log.warning(
                "SNS publish failed",
                flow=event.flow_name,
                run=event.flow_run_name,
                state=event.state,
                exc_info=True,
            )


def _render_message(event: NotifyEvent) -> str:
    lines = [f"{title(event)} -> {event.state}"]
    lines.extend(f"{label}: {value}" for label, value in run_details(event))
    if event.message:
        lines.extend(["", event.message[-_ERROR_MAX_CHARS:]])
    if event.flow_run_url:
        lines.extend(["", f"Open in Prefect: {event.flow_run_url}"])
    return "\n".join(lines)


__all__ = ["SnsNotifier"]
