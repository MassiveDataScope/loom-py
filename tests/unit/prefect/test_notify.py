"""Tests for ``loom.prefect.notify`` notification subsystem."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import msgspec
import pytest
from botocore.exceptions import ClientError

from loom.core.errors import InvalidValue
from loom.core.log_names import LogField
from loom.core.model.redaction import Dsn
from loom.etl.event import ETLKey
from loom.prefect import FlowIdentity
from loom.prefect.event import PrefectEvent, PrefectKey
from loom.prefect.flow._hooks import make_notification_hooks
from loom.prefect.notify import (
    NotifyFilter,
    SlackNotifier,
    SnsNotifier,
    build_notifiers,
)
from loom.testing import make
from tests.helpers.aws import OTHER_REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.loggers import CapturedLog
from tests.unit.prefect.doubles import SNS_TOPIC_ARN


def _publish_failures(caplog: pytest.LogCaptureFixture) -> list[dict[str, Any]]:
    return CapturedLog(caplog).named(PrefectEvent.NOTIFICATION_FAILED)


_FAILURE_FIELDS = {
    PrefectKey.FLOW: "etl-x",
    LogField.STATUS: "Failed",
    ETLKey.RUN_KEY: "orders-2026-06-03",
}


class TestSlackNotifier:
    def test_posts_to_webhook_on_matching_state(self, notification_event) -> None:
        http = MagicMock()
        notifier = SlackNotifier(
            webhook_url="https://hooks.slack.com/X",
            on_failure=True,
            http_post=http,
        )
        notifier.notify(notification_event(state="Failed"))
        assert http.call_count == 1
        url, _, kwargs = http.call_args.args[0], http.call_args.args, http.call_args.kwargs
        assert url == "https://hooks.slack.com/X"
        assert "etl-x" in kwargs["json"]["text"]
        assert "Failed" in kwargs["json"]["text"]

    def test_does_not_post_when_state_filter_excludes_event(self, notification_event) -> None:
        http = MagicMock()
        notifier = SlackNotifier(
            webhook_url="https://hooks.slack.com/X",
            on_failure=True,
            on_completion=False,
            http_post=http,
        )
        notifier.notify(notification_event(state="Completed"))
        assert http.call_count == 0

    def test_posts_on_completion_when_enabled(self, notification_event) -> None:
        http = MagicMock()
        notifier = SlackNotifier(
            webhook_url="https://hooks.slack.com/X",
            on_failure=False,
            on_completion=True,
            http_post=http,
        )
        notifier.notify(notification_event(state="Completed"))
        assert http.call_count == 1

    def test_renders_header_details_message_and_link(self, notification_event) -> None:
        http = MagicMock()
        event = notification_event(duration_seconds=65, env="production")
        SlackNotifier(webhook_url="https://hooks.slack.com/X", http_post=http).notify(event)
        assert http.call_args.kwargs["json"]["text"] == (
            ":x: *etl-x* → `Failed`\n"
            "run: `run-1`  env: `production`  run key: `orders-2026-06-03`  duration: `1m 05s`\n"
            "boom\n"
            "<https://prefect/runs/1|Open in Prefect>"
        )

    def test_swallows_http_failure(self, notification_event) -> None:
        def _boom(*_: Any, **__: Any) -> None:
            raise RuntimeError("network down")

        notifier = SlackNotifier(
            webhook_url="https://hooks.slack.com/X",
            on_failure=True,
            http_post=_boom,
        )
        notifier.notify(notification_event(state="Failed"))  # must not raise

    @pytest.mark.parametrize(
        "webhook_url",
        ["http://hooks.slack.com/X", Dsn("file:///etc/passwd")],
        ids=["http-str", "file-dsn"],
    )
    def test_refuses_to_post_to_a_webhook_url_without_https(
        self, webhook_url: Dsn | str, notification_event
    ) -> None:
        http = MagicMock()
        notifier = SlackNotifier(webhook_url=webhook_url, http_post=http)
        event = notification_event(state="Failed")

        with pytest.raises(InvalidValue, match="https"):
            notifier.notify(event)
        http.assert_not_called()


class TestBuildNotifiers:
    def test_returns_empty_when_block_missing(self) -> None:
        assert build_notifiers(None) == ()
        assert build_notifiers([]) == ()

    def test_builds_slack_notifier_from_yaml_block(self) -> None:
        block = [
            {
                "kind": "slack",
                "webhook_url": "https://hooks.slack.com/abc",
                "on_failure": True,
                "on_completion": False,
            }
        ]
        notifiers = build_notifiers(block)
        assert len(notifiers) == 1
        assert isinstance(notifiers[0], SlackNotifier)

    def test_rejects_unknown_kind(self) -> None:
        with pytest.raises(ValueError, match="unknown notifier kind"):
            build_notifiers([{"kind": "carrier-pigeon", "address": "north"}])

    def test_rejects_missing_kind(self) -> None:
        with pytest.raises(ValueError, match="kind"):
            build_notifiers([{"webhook_url": "x"}])

    @pytest.mark.parametrize(
        "webhook_url",
        [
            pytest.param("", id="skips_slack_when_webhook_url_empty"),
            pytest.param("   ", id="skips_slack_when_webhook_url_whitespace"),
        ],
    )
    def test_skips_slack_when_webhook_url_blank(self, webhook_url: str) -> None:
        block = [{"kind": "slack", "webhook_url": webhook_url, "on_failure": True}]
        assert build_notifiers(block) == ()

    def test_supports_multiple_notifiers(self) -> None:
        block = [
            {"kind": "slack", "webhook_url": "https://a", "on_failure": True},
            {"kind": "slack", "webhook_url": "https://b", "on_completion": True},
        ]
        notifiers = build_notifiers(block)
        assert len(notifiers) == 2


def _sent(client: MagicMock) -> dict[str, str]:
    return client.publish.call_args.kwargs


class TestSnsNotifier:
    def test_publishes_on_failure(self, notification_event) -> None:
        client = MagicMock()
        SnsNotifier(topic_arn=SNS_TOPIC_ARN, client=client).notify(
            notification_event(state="Failed")
        )
        client.publish.assert_called_once_with(
            TopicArn=SNS_TOPIC_ARN,
            Subject="[Failed] etl-x",
            Message=(
                "etl-x -> Failed\n"
                "run: run-1\n"
                "run key: orders-2026-06-03\n"
                "\n"
                "boom\n"
                "\n"
                "Open in Prefect: https://prefect/runs/1"
            ),
        )

    def test_does_not_publish_on_completion_by_default(self, notification_event) -> None:
        client = MagicMock()
        SnsNotifier(topic_arn=SNS_TOPIC_ARN, client=client).notify(
            notification_event(state="Completed")
        )
        client.publish.assert_not_called()

    def test_publishes_on_completion_when_enabled(self, notification_event) -> None:
        client = MagicMock()
        notifier = SnsNotifier(topic_arn=SNS_TOPIC_ARN, on_completion=True, client=client)
        notifier.notify(notification_event(state="Completed"))
        assert _sent(client)["Subject"] == "[Completed] etl-x"

    def test_subject_is_cut_to_99_characters(self, notification_event) -> None:
        client = MagicMock()
        notifier = SnsNotifier(topic_arn=SNS_TOPIC_ARN, client=client)
        notifier.notify(notification_event(flow_name="f" * 150))
        assert _sent(client)["Subject"] == ("[Failed] " + "f" * 150)[:99]

    def test_message_keeps_the_end_of_a_huge_error(self, notification_event) -> None:
        client = MagicMock()
        notifier = SnsNotifier(topic_arn=SNS_TOPIC_ARN, client=client)
        notifier.notify(
            notification_event(message="Traceback\n" + "x" * 100_000 + "ValueError: end")
        )
        message = _sent(client)["Message"]
        assert "Traceback" not in message
        assert "x" * 59_985 + "ValueError: end\n" in message
        assert len(message) < 60_100

    def test_swallows_and_logs_a_client_error(
        self, notification_event, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = MagicMock()
        client.publish.side_effect = ClientError(
            {"Error": {"Code": "AuthorizationError"}}, "Publish"
        )
        SnsNotifier(topic_arn=SNS_TOPIC_ARN, client=client).notify(
            notification_event(state="Failed")
        )
        assert _publish_failures(caplog) == [_FAILURE_FIELDS]

    def test_default_client_uses_the_topic_region(self, island: FakeAwsIsland) -> None:
        SnsNotifier(topic_arn=SNS_TOPIC_ARN)
        assert island.regions_built == [("sns", OTHER_REGION)]


class TestBuildSnsNotifier:
    def test_builds_sns_notifier_from_yaml_block(self, island: FakeAwsIsland) -> None:
        block = [{"kind": "sns", "topic_arn": SNS_TOPIC_ARN, "on_failure": True}]
        (notifier,) = build_notifiers(block)
        assert isinstance(notifier, SnsNotifier)

    @pytest.mark.parametrize("topic_arn", ["", "   ", None])
    def test_skips_sns_when_topic_arn_empty(self, topic_arn: str | None) -> None:
        assert build_notifiers([{"kind": "sns", "topic_arn": topic_arn}]) == ()


class TestSnsNotifierOnMoto:
    """The real request shape: a publish captured by a queue subscribed to a moto topic."""

    def test_a_failure_is_published_to_the_topic_of_its_arn_region(
        self, notification_event, sns_topic
    ) -> None:

        SnsNotifier(topic_arn=SNS_TOPIC_ARN).notify(notification_event(state="Failed"))

        [published] = sns_topic.published()
        assert published["TopicArn"] == SNS_TOPIC_ARN
        assert published["Subject"] == "[Failed] etl-x"
        assert "Open in Prefect: https://prefect/runs/1" in published["Message"]

    def test_a_publish_to_a_missing_topic_is_swallowed_and_logged(
        self, notification_event, mocked_aws: None, caplog: pytest.LogCaptureFixture
    ) -> None:
        SnsNotifier(topic_arn=SNS_TOPIC_ARN).notify(notification_event(state="Failed"))

        assert _publish_failures(caplog) == [_FAILURE_FIELDS]


class TestFailureHookNotification:
    def test_the_notification_names_the_state_and_run_key_but_never_the_failure_text(
        self, recording_notifier
    ) -> None:
        """Prefect's state message quotes the exception, so loom never forwards it."""
        canary = "card 4111"
        on_failure, _, _ = make_notification_hooks(
            FlowIdentity.named("etl-x"), [recording_notifier]
        )
        state = SimpleNamespace(message=f"Flow run encountered an exception: ValueError: {canary}")
        flow_run = SimpleNamespace(name="run-1", parameters={"run_key": "orders-again"})

        on_failure[0](None, flow_run, state)

        (event,) = recording_notifier.events
        assert (event.state, event.run_key) == ("Failed", "orders-again")
        assert canary not in msgspec.json.encode(event).decode()


class TestCrashFilter:
    @pytest.mark.parametrize(
        ("filters", "state", "posts"),
        [
            ({}, "Crashed", 1),
            ({"on_failure": True, "on_crashed": False}, "Crashed", 0),
            ({"on_failure": True, "on_crashed": False}, "Failed", 1),
            ({"notify_filter": make(NotifyFilter, on_crashed=False)}, "Crashed", 0),
        ],
        ids=["defaults-report-crash", "crash-disabled", "failure-enabled", "ready-filter"],
    )
    def test_slack_applies_the_state_filter(
        self, slack_requests, notification_event, filters, state, posts
    ) -> None:
        SlackNotifier(webhook_url="https://hooks.slack.com/X", **filters).notify(
            notification_event(state=state)
        )

        assert len(slack_requests) == posts

    @pytest.mark.parametrize(
        ("filters", "states", "subjects"),
        [
            ({"on_failure": False}, ("Crashed",), []),
            ({"on_failure": False, "on_crashed": True}, ("Failed", "Crashed"), ["[Crashed] etl-x"]),
        ],
        ids=["follows-failure", "crash-only"],
    )
    def test_sns_applies_the_state_filter(
        self, sns_topic, notification_event, filters, states, subjects
    ) -> None:
        notifier = SnsNotifier(topic_arn=SNS_TOPIC_ARN, **filters)
        for state in states:
            notifier.notify(notification_event(state=state))

        assert [published["Subject"] for published in sns_topic.published()] == subjects

    @pytest.mark.parametrize(
        ("flags", "states", "posts"),
        [
            ({"on_crashed": False}, ("Crashed", "Failed"), 1),
            ({"on_failure": "false"}, ("Failed",), 0),
        ],
        ids=["explicit-crash-false", "text-failure-false"],
    )
    def test_the_notifications_block_reads_state_flags(
        self, slack_requests, notification_event, flags, states, posts
    ) -> None:
        (notifier,) = build_notifiers(
            [{"kind": "slack", "webhook_url": "https://hooks.slack.com/X", **flags}]
        )
        for state in states:
            notifier.notify(notification_event(state=state))

        assert len(slack_requests) == posts


class TestNotifyFilter:
    @pytest.mark.parametrize("on_failure", [True, False], ids=["on-failure", "off-failure"])
    def test_a_crash_follows_on_failure_when_on_crashed_is_unset(self, on_failure: bool) -> None:
        assert (
            make(NotifyFilter, on_failure=on_failure, on_crashed=None).accepts("Crashed")
            is on_failure
        )

    @pytest.mark.parametrize(
        ("state", "expected"), [("Crashed", False), ("Failed", True)], ids=["crash", "failure"]
    )
    def test_on_crashed_overrides_on_failure_for_a_crash_only(self, state, expected) -> None:
        assert make(NotifyFilter, on_failure=True, on_crashed=False).accepts(state) is expected

    @pytest.mark.parametrize(
        ("cfg", "expected"),
        [
            (
                {"on_failure": "false", "on_completion": "true", "on_crashed": "1"},
                (False, True, True),
            ),
            ({"kind": "slack"}, (True, False, None)),
        ],
        ids=["text-flags", "absent-flags"],
    )
    def test_from_mapping_reads_flags_and_defaults(self, cfg, expected) -> None:
        result = NotifyFilter.from_mapping(cfg)

        assert (result.on_failure, result.on_completion, result.on_crashed) == expected

    def test_from_mapping_refuses_a_flag_that_is_not_a_boolean(self) -> None:
        with pytest.raises(ValueError, match="must be a boolean.*on_crashed"):
            NotifyFilter.from_mapping({"on_crashed": "sometimes"})

    def test_a_filter_built_in_python_refuses_a_flag_that_is_not_a_boolean(self) -> None:
        with pytest.raises(ValueError, match="'on_failure' must be a boolean"):
            NotifyFilter(on_failure="false")  # type: ignore[arg-type]


class TestNotifyEventTitle:
    @pytest.mark.parametrize(
        ("deployment", "label", "heading"),
        [(None, None, "etl-x"), ("daily", "etl-x/daily", "etl-x/daily")],
        ids=["flow-name", "deployment-label"],
    )
    def test_the_event_heading(self, notification_event, deployment, label, heading) -> None:
        assert notification_event(deployment=deployment, label=label).title == heading

    @pytest.mark.parametrize(
        ("deployment", "label", "subject", "header"),
        [
            (None, None, "[Crashed] orders-ledger", "orders-ledger -> Crashed"),
            (
                "daily",
                "orders-ledger/daily",
                "[Crashed] orders-ledger/daily",
                "orders-ledger/daily -> Crashed",
            ),
        ],
        ids=["classic", "grouped"],
    )
    def test_sns_uses_the_event_heading(
        self, sns_topic, notification_event, deployment, label, subject, header
    ) -> None:
        SnsNotifier(topic_arn=SNS_TOPIC_ARN).notify(
            notification_event(
                state="Crashed", flow_name="orders-ledger", deployment=deployment, label=label
            )
        )

        [published] = sns_topic.published()
        assert published["Subject"] == subject
        assert published["Message"].startswith(header)
