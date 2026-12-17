"""The ``sns`` notifier publishes through the endpoint the flow YAML's ``aws:`` names."""

from __future__ import annotations

from typing import Any

import pytest
from omegaconf import OmegaConf

from loom.core.config.loader import load_config
from loom.prefect.notify import NotifyEvent, build_notifiers
from loom.testing import make
from tests.integration.aws.conftest import REGION, AwsClientFactory, ConfigWriter, _Subscribed

pytestmark = [pytest.mark.integration, pytest.mark.timeout(60)]


class TestSnsNotifier:
    def test_a_completed_flow_reaches_the_topic(
        self, write_config: ConfigWriter, aws: AwsClientFactory, subscribed: _Subscribed
    ) -> None:
        assert subscribed.topic_arn.split(":")[3] == REGION
        notification = {"kind": "sns", "topic_arn": subscribed.topic_arn, "on_completion": True}
        path = write_config({"notifications": [notification]})
        raw: Any = OmegaConf.to_container(load_config(str(path)))
        (notifier,) = build_notifiers(raw["notifications"], aws=raw["aws"])

        notifier.notify(
            make(
                NotifyEvent,
                flow_name="daily-orders",
                flow_run_name="run-1",
                flow_run_url="",
                state="Completed",
                correlation_id="c-1",
            )
        )

        response = aws("sqs").receive_message(QueueUrl=subscribed.queue_url, WaitTimeSeconds=5)
        (message,) = response["Messages"]
        assert message["Body"].startswith("daily-orders -> Completed")
