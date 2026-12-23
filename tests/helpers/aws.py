"""The AWS side of the test environment: a bare environment, moto clients and a moto probe."""

from __future__ import annotations

import os
from functools import cache
from typing import Any

import pytest

from loom.core.connections.aws import AwsClientConfig
from loom.core.model.redaction import reveal_for_driver
from loom.pytest_isolation import FAKE_AWS_SETUP

REGION = "us-east-1"
OTHER_REGION = "eu-west-1"
ACCOUNT = "123456789012"
FAKE_KEY = FAKE_AWS_SETUP["AWS_ACCESS_KEY_ID"]
_ABSENT_MODELS_DIR = "/nonexistent/loom-tests-aws/models"


def drop_sdk_overrides(patch: pytest.MonkeyPatch) -> None:
    """Remove every ``BOTO_*`` and ``MOTO_*`` variable and hide the host's botocore models.

    The ``loom_isolation`` plugin already replaced the host's ``AWS_*`` setup.
    """
    for name in tuple(os.environ):
        if name.startswith(("BOTO_", "MOTO_")):
            patch.delenv(name)
    try:
        from botocore.loaders import Loader
    except ModuleNotFoundError as error:
        if error.name != "botocore":
            raise
    else:
        patch.setattr(Loader, "CUSTOMER_DATA_PATH", _ABSENT_MODELS_DIR)


def scrub_aws_environment(patch: pytest.MonkeyPatch) -> None:
    """Put back the plugin's fake AWS setup over whatever a test set, without SDK overrides."""
    for name in tuple(os.environ):
        if name.startswith("AWS_"):
            patch.delenv(name)
    for name, value in FAKE_AWS_SETUP.items():
        patch.setenv(name, value)
    drop_sdk_overrides(patch)


def build_moto_client(
    service: str, region: str = REGION, config: AwsClientConfig | None = None
) -> Any:
    """Build a client of *service* in *region* in the bare environment, for use under moto.

    Args:
        service: The boto3 service name.
        region: The region of the client.
        config: Settings whose bounds the client takes, when given.
    """
    import boto3
    from botocore.config import Config

    options = {} if config is None else reveal_for_driver(config.client_options())
    bounds = Config(**options["config"]) if options else None
    with pytest.MonkeyPatch.context() as patch:
        scrub_aws_environment(patch)
        return boto3.Session().client(service, region_name=region, config=bounds)


@cache
def moto_client(service: str, region: str = REGION) -> Any:
    """Return the shared client of *service* in *region*, which a test must not change."""
    return build_moto_client(service, region)


@cache
def _moto_probe() -> Any:
    from loom.testing._moto import unanswered

    client = build_moto_client("sqs")
    client.meta.events.register_last(
        "before-send", lambda request, **_: unanswered(request, "moto is stopped")
    )
    return client


def is_moto_answering() -> bool:
    """Return whether moto answers a request now."""
    from botocore.exceptions import ClientError

    from loom.testing._moto import UNANSWERED

    try:
        _moto_probe().list_queues()
    except ClientError as error:
        if error.response["Error"]["Code"] != UNANSWERED:
            raise
        return False
    return True
