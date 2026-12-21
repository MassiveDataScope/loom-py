"""A ``dynamodb`` store: timeouts, retries and parallelism reach the boto3 client."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import msgspec
import pytest

from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext, ConfigError
from loom.core.config.convert import convert_config
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.dynamodb.plugin import DynamoDBRepositoryConfig, DynamoDBStorePlugin
from loom.stores.dynamodb.repository import DynamoDBRepository
from tests.helpers.aws import OTHER_REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.persistence import build_backend
from tests.helpers.silent_endpoint import silent_endpoint  # noqa: F401 - pytest fixture

from .doubles import Product

_REQUIRED = {"region": OTHER_REGION, "table": "products"}


BotocoreConfig = Callable[[dict[str, Any]], dict[str, Any]]


@pytest.fixture
def botocore_config(island: FakeAwsIsland) -> BotocoreConfig:
    """The ``botocore.Config`` keywords the backend of a ``dynamodb`` store asks the island for."""

    def asked_for(section: dict[str, Any]) -> dict[str, Any]:
        ctx = ConfigContext.from_dict(
            {"stores": {"default": {"backend": "dynamodb", **_REQUIRED, **section}}}
        )
        build_backend(DynamoDBStorePlugin(), ctx, (), SERVER_PROFILE)
        [(service, config)] = island.built
        assert service == "dynamodb"
        options: dict[str, Any] = config.client_options()["config"]
        return options

    return asked_for


class TestDynamoDBClientConfig:
    def test_bounded_defaults_reach_the_client(self, botocore_config: BotocoreConfig) -> None:
        config = botocore_config({})

        assert config["connect_timeout"] == 2
        assert config["read_timeout"] == 5
        assert config["retries"] == {"total_max_attempts": 3, "mode": "standard"}
        assert config["max_pool_connections"] == 32

    def test_declared_values_reach_the_client(self, botocore_config: BotocoreConfig) -> None:
        config = botocore_config(
            {
                "connect_timeout": 1,
                "read_timeout": 3,
                "max_attempts": 5,
                "retry_mode": "adaptive",
                "pool": {"size": 8},
            },
        )

        assert (
            config["connect_timeout"],
            config["read_timeout"],
            config["max_pool_connections"],
        ) == (1, 3, 8)
        assert config["retries"] == {"total_max_attempts": 5, "mode": "adaptive"}

    @pytest.mark.parametrize(
        ("section", "named"),
        [
            ({"read_timout": 1}, "read_timout"),
            ({"retry_mode": "legacy"}, "retry_mode"),
            ({"connect_timeout": 0}, "connect_timeout"),
            ({"read_timeout": 0}, "read_timeout"),
            ({"max_attempts": 0}, "max_attempts"),
            ({"pool": {"size": 0}}, "pool.size"),
        ],
    )
    def test_an_invalid_key_is_refused_naming_it(self, section: dict[str, Any], named: str) -> None:
        with pytest.raises(msgspec.ValidationError, match=named):
            convert_config(
                {**_REQUIRED, **section}, DynamoDBRepositoryConfig, strict=True, environment=None
            )

    def test_a_missing_section_still_names_the_section(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"default": {"backend": "dynamodb"}}})

        backend = DynamoDBStorePlugin()
        with pytest.raises(ConfigError, match="stores.default"):
            build_backend(backend, ctx, (), SERVER_PROFILE)

    async def test_a_silent_service_fails_within_the_declared_bounds(
        self,
        silent_endpoint: str,  # noqa: F811
    ) -> None:
        cfg = convert_config(
            {
                **_REQUIRED,
                "url": silent_endpoint,
                "connect_timeout": 1,
                "read_timeout": 1,
                "max_attempts": 1,
            },
            DynamoDBRepositoryConfig,
            strict=True,
            environment=None,
        )
        repository: DynamoDBRepository[Any, Any] = DynamoDBRepository(
            AwsClients().client("dynamodb", cfg), "products", Product
        )

        started = time.perf_counter()
        with pytest.raises(Exception) as raised:
            await repository.get_by_id(1)
        elapsed = time.perf_counter() - started

        # (connect + read) x attempts plus at most one second of standard backoff jitter.
        # One attempt keeps the test short; test_declared_values_reach_the_client pins retries.
        assert elapsed < (1 + 1) * 1 + 1
        assert "timeout" in type(raised.value).__name__.lower() or "timed out" in str(raised.value)
