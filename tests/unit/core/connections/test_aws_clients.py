"""``AwsClients``: one client per service and distinct settings, built once, closed together."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import pytest
from omegaconf import OmegaConf

from loom.connections.aws import AwsClients
from loom.connections.aws._resolver_client import ResolverClient
from loom.connections.aws.loader import aws_island
from loom.core.connections.aws import AwsClientConfig, AwsPool
from loom.core.model.redaction import Dsn
from loom.core.plugins.optional import MissingExtraError
from loom.serverless.aws.lambda_ import _jobs
from loom.testing import make
from tests.helpers.aws import OTHER_REGION, REGION
from tests.helpers.aws_island import FakeAwsIsland, FakeSdkError

_THREADS = 8


_CONFIG = make(AwsClientConfig, region=OTHER_REGION)


class TestFakeIsland:
    def test_every_importer_of_the_island_resolves_the_fake(self, island: FakeAwsIsland) -> None:
        assert aws_island() is island
        assert _jobs.aws_island() is island

    def test_an_island_of_mock_clients_reports_only_its_own_error(
        self, island: FakeAwsIsland
    ) -> None:
        assert aws_island().sdk_errors() == (FakeSdkError,)


class TestClientCache:
    def test_the_same_service_and_settings_give_the_same_client(
        self, island: FakeAwsIsland, clients: AwsClients
    ) -> None:
        first = clients.client("dynamodb", _CONFIG)

        assert clients.client("dynamodb", _CONFIG) is first
        assert clients.client("dynamodb", make(AwsClientConfig, region=OTHER_REGION)) is first
        assert len(island.built) == 1

    def test_another_service_gives_another_client(
        self, island: FakeAwsIsland, clients: AwsClients
    ) -> None:
        assert clients.client("dynamodb", _CONFIG) is not clients.client("sqs", _CONFIG)

    @pytest.mark.parametrize(
        "other",
        [
            make(AwsClientConfig, region=REGION),
            make(AwsClientConfig, region=OTHER_REGION, url=Dsn("http://localhost:4566")),
            make(AwsClientConfig, region=OTHER_REGION, pool=make(AwsPool, size=2)),
            make(AwsClientConfig, region=OTHER_REGION, read_timeout=30),
        ],
        ids=["region", "url", "pool", "timeout"],
    )
    def test_other_settings_give_another_client(
        self, island: FakeAwsIsland, clients: AwsClients, other: AwsClientConfig
    ) -> None:
        assert clients.client("dynamodb", other) is not clients.client("dynamodb", _CONFIG)

    def test_a_subclass_of_the_settings_shares_the_client_of_its_base(
        self, island: FakeAwsIsland, clients: AwsClients
    ) -> None:
        class Queued(AwsClientConfig, frozen=True, kw_only=True):
            queues: dict[str, str]

        base = clients.client("sqs", make(AwsClientConfig, region=OTHER_REGION))

        assert clients.client("sqs", make(Queued, region=OTHER_REGION, queues={"a": "u"})) is base

    def test_one_session_serves_every_client_of_a_profile(
        self, island: FakeAwsIsland, clients: AwsClients
    ) -> None:
        clients.client("dynamodb", _CONFIG)
        clients.client("sqs", _CONFIG)
        clients.client("sqs", make(AwsClientConfig, region=REGION))
        clients.client("sns", make(AwsClientConfig, profile="dev"))

        assert island.sessions == [None, "dev"]

    def test_a_missing_boto3_names_the_aws_extra(
        self, clients: AwsClients, absent_boto3: None
    ) -> None:
        with pytest.raises(MissingExtraError, match=r"needs the 'aws' extra"):
            clients.client("s3", _CONFIG)


class TestConcurrentFirstCalls:
    def test_threads_asking_at_once_build_exactly_one_client(
        self, monkeypatch: pytest.MonkeyPatch, clients: AwsClients
    ) -> None:
        island = FakeAwsIsland(build_seconds=0.05).install(monkeypatch)
        start = Barrier(_THREADS)

        def ask(_: int) -> Any:
            start.wait()
            return clients.client("dynamodb", _CONFIG)

        with ThreadPoolExecutor(_THREADS) as pool:
            answers = list(pool.map(ask, range(_THREADS)))

        assert len(island.built) == 1
        assert all(answer is answers[0] for answer in answers)


class TestClose:
    def test_a_reopened_client_is_the_same_and_the_second_close_releases_its_connection(
        self, pooled: FakeAwsIsland, clients: AwsClients
    ) -> None:
        client = clients.client("dynamodb", _CONFIG)
        client.call()

        clients.close()
        reopened = clients.client("dynamodb", _CONFIG)
        reopened.call()
        assert reopened.connected
        clients.close()

        assert reopened is client
        assert (client.connected, client.closes) == (False, 2)
        assert len(pooled.built) == 1

    def test_close_keeps_the_sessions(self, island: FakeAwsIsland, clients: AwsClients) -> None:
        clients.client("dynamodb", _CONFIG)
        clients.close()
        clients.client("sqs", _CONFIG)

        assert island.sessions == [None]

    def test_every_client_is_closed_even_when_one_fails_and_the_failures_are_grouped(
        self, island: FakeAwsIsland, clients: AwsClients
    ) -> None:
        failing, other = clients.client("dynamodb", _CONFIG), clients.client("sqs", _CONFIG)
        failing.close.side_effect = OSError("boom")

        with pytest.raises(ExceptionGroup) as raised:
            clients.close()

        other.close.assert_called_once_with()
        assert raised.value.exceptions == (failing.close.side_effect,)


class TestRealIslandPath:
    def test_the_region_and_endpoint_of_the_settings_reach_boto3(self, mocked_aws: None) -> None:
        settings = make(AwsClientConfig, region=OTHER_REGION, url=Dsn("http://localhost:4566"))

        client = AwsClients().client("sqs", settings)

        assert client.meta.region_name == OTHER_REGION
        assert client.meta.endpoint_url == "http://localhost:4566"


class TestResolverClient:
    def test_build_uses_the_service_and_region(
        self, mocked_aws: None, resolver_client: ResolverClient
    ) -> None:
        metadata = resolver_client.build(None).meta

        assert (metadata.service_model.service_name, metadata.region_name) == ("ssm", "eu-west-3")

    @pytest.mark.usefixtures("island")
    def test_a_list_root_is_rejected(self, resolver_client: ResolverClient) -> None:
        root = OmegaConf.create([])

        with pytest.raises(ValueError, match="masked_copy is only supported for DictConfig"):
            resolver_client.build(root)
