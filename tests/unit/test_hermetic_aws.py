"""The environment every test starts from: no ambient AWS setup, no proxy, no stray models."""

from __future__ import annotations

import os

from loom.pytest_isolation import FAKE_AWS_SETUP
from tests.helpers.aws import build_moto_client


class TestBareEnvironment:
    def test_only_the_plugin_fake_aws_setup_without_a_region_is_left(self) -> None:
        left = {name: value for name, value in os.environ.items() if name.startswith("AWS_")}

        assert left == {k: v for k, v in FAKE_AWS_SETUP.items() if k != "AWS_DEFAULT_REGION"}

    def test_no_proxy_is_named_and_every_host_bypasses_it(self) -> None:
        proxies = {name for name in os.environ if name.lower().endswith("_proxy")}

        assert proxies == {"NO_PROXY", "no_proxy"}
        assert {os.environ[name] for name in proxies} == {"*"}

    def test_a_client_reads_only_the_models_botocore_ships(self) -> None:
        client = build_moto_client("dynamodb")

        assert client.meta.service_model.metadata["serviceFullName"] == "Amazon DynamoDB"
