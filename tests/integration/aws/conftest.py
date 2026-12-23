"""loom's AWS integrations against the AWS emulator of ``docker-compose.local.yaml``.

Gating: ``LOOM_AWS_IT_URL`` names the emulator endpoint; unset or
unreachable, every test here skips, naming the command that starts it.
Each test configures loom through a YAML file whose ``aws:`` section points
at the emulator, so every product reaches it by inheriting that section, and
names its own resources with a uuid so reruns never collide.
"""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from uuid import uuid4

import boto3  # type: ignore[import-untyped]
import pytest
import yaml
from botocore.config import Config  # type: ignore[import-untyped]
from botocore.exceptions import BotoCoreError, ClientError  # type: ignore[import-untyped]

from loom.testing import make
from tests.helpers.aws import FAKE_KEY, REGION, scrub_aws_environment

URL_ENV_VAR = "LOOM_AWS_IT_URL"
COMPOSE_COMMAND = "docker compose -f docker-compose.local.yaml up -d localstack"
_CREDENTIALS = {"aws_access_key_id": FAKE_KEY, "aws_secret_access_key": FAKE_KEY}

AwsClientFactory = Callable[[str], Any]
ConfigWriter = Callable[[dict[str, Any]], Path]


def unique(prefix: str) -> str:
    """Return *prefix* with a uuid suffix: a resource name no other run uses."""
    return f"{prefix}-{uuid4().hex}"


def _client(url: str, service: str) -> Any:
    return boto3.client(
        service,
        endpoint_url=url,
        region_name=REGION,
        config=Config(connect_timeout=2, read_timeout=10, retries={"total_max_attempts": 1}),
        **_CREDENTIALS,
    )


@pytest.fixture(scope="session")
def aws_url() -> str:
    url = os.environ.get(URL_ENV_VAR)
    if not url:
        pytest.skip(
            f"{URL_ENV_VAR} is not set; start the AWS emulator with `{COMPOSE_COMMAND}` "
            "and export it"
        )
    try:
        with pytest.MonkeyPatch.context() as patch:
            scrub_aws_environment(patch)
            _client(url, "sqs").list_queues()
    except (BotoCoreError, ClientError) as exc:
        pytest.skip(
            f"the AWS emulator at ${URL_ENV_VAR} is not reachable ({type(exc).__name__});"
            f" start it with `{COMPOSE_COMMAND}`"
        )
    return url


@pytest.fixture
def aws(aws_url: str) -> AwsClientFactory:
    """Build a boto3 client on the emulator, to create and inspect what loom uses."""
    return lambda service: _client(aws_url, service)


@pytest.fixture
def sqs(aws: AwsClientFactory) -> Any:
    """The SQS client of the emulator."""
    return aws("sqs")


@pytest.fixture
def write_config(tmp_path: Path, aws_url: str) -> ConfigWriter:
    """Write *sections* to a YAML file under ``aws: {url, region}`` and return its path."""

    def write(sections: dict[str, Any]) -> Path:
        path = tmp_path / "config.yaml"
        document = {"aws": {"url": aws_url, "region": REGION}, **sections}
        path.write_text(yaml.safe_dump(document, sort_keys=False), encoding="utf-8")
        return path

    return write


@dataclass(frozen=True, slots=True)
class _Subscribed:
    topic_arn: str
    queue_url: str


@pytest.fixture
def subscribed(aws: AwsClientFactory) -> Iterator[_Subscribed]:
    """A topic whose messages land, raw, in a queue the test reads."""
    sns, sqs = aws("sns"), aws("sqs")
    topic_arn = sns.create_topic(Name=unique("loom-it-flows"))["TopicArn"]
    queue_url = sqs.create_queue(QueueName=unique("loom-it-flow-events"))["QueueUrl"]
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])
    sns.subscribe(
        TopicArn=topic_arn,
        Protocol="sqs",
        Endpoint=queue_arn["Attributes"]["QueueArn"],
        Attributes={"RawMessageDelivery": "true"},
    )
    yield make(_Subscribed, topic_arn=topic_arn, queue_url=queue_url)
    sns.delete_topic(TopicArn=topic_arn)
    sqs.delete_queue(QueueUrl=queue_url)
