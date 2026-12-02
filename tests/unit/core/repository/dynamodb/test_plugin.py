"""``DynamoDBStorePlugin``: the readiness probe over the configured table."""

from __future__ import annotations

import logging
from collections.abc import Callable
from unittest.mock import MagicMock

import pytest

import loom.stores.dynamodb.plugin as backend_module
from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext, ConfigError
from loom.core.model import BaseModel, BusinessKey, ColumnFieldSpec
from loom.core.stores import StoreWiring
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from tests.helpers.aws import OTHER_REGION, REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.dynamodb import MotoTable
from tests.helpers.persistence import build_backend


def _wiring(table: str) -> StoreWiring:
    ctx = ConfigContext.from_dict(
        {
            "app": {"name": "demo"},
            "stores": {
                "default": {"backend": "dynamodb", "region": REGION, "table": table},
            },
        }
    )
    return build_backend(DynamoDBStorePlugin(), ctx, (), SERVER_PROFILE)


def _describing(status: str) -> Callable[[MagicMock], None]:
    def setup(client: MagicMock) -> None:
        client.describe_table.return_value = {"Table": {"TableStatus": status}}

    return setup


class TestDynamoDBReadiness:
    @pytest.mark.asyncio
    async def test_readiness_is_true_for_an_existing_table(self, products_table: MotoTable) -> None:
        wiring = _wiring("products")

        assert wiring.readiness is not None
        assert await wiring.readiness() is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "expected"),
        [("ACTIVE", True), ("UPDATING", True), ("CREATING", False), ("DELETING", False)],
    )
    async def test_readiness_reflects_the_table_status(
        self, monkeypatch: pytest.MonkeyPatch, status: str, expected: bool
    ) -> None:
        FakeAwsIsland(setup=_describing(status)).install(monkeypatch)
        wiring = _wiring("products")

        assert wiring.readiness is not None
        assert await wiring.readiness() is expected

    @pytest.mark.asyncio
    async def test_readiness_is_false_when_the_table_is_missing(
        self, caplog: pytest.LogCaptureFixture, mocked_aws: None
    ) -> None:
        wiring = _wiring("missing")

        assert wiring.readiness is not None
        with caplog.at_level(logging.WARNING, logger=backend_module.__name__):
            assert await wiring.readiness() is False

        assert "readiness" in caplog.text
        assert "missing" in caplog.text


class AcmeDynamoSlot(BaseModel):
    __tablename__ = "slots"
    __business_key__ = BusinessKey("portal")

    id: str = ColumnFieldSpec.column(primary_key=True)
    portal: str = ColumnFieldSpec.column()


class TestDynamoDBModelPreparation:
    def test_a_business_key_without_a_hash_is_refused_naming_the_model(
        self, products_table: MotoTable
    ) -> None:
        wiring = _wiring("products")

        with pytest.raises(ConfigError, match="AcmeDynamoSlot declares a business key"):
            wiring.prepare_models((AcmeDynamoSlot,))


class TestDynamoDBClientsPerStore:
    @staticmethod
    def _build_stores(aws: AwsClients, stores: dict[str, dict[str, str]]) -> None:
        ctx = ConfigContext.from_dict(
            {
                "app": {"name": "demo"},
                "stores": {
                    name: {"backend": "dynamodb", "table": "t", **settings}
                    for name, settings in stores.items()
                },
            }
        )
        for name in stores:
            build_backend(DynamoDBStorePlugin(), ctx, (), SERVER_PROFILE, store=name, aws=aws)

    def test_stores_with_different_settings_get_different_clients(
        self, island: FakeAwsIsland
    ) -> None:
        aws = AwsClients()

        self._build_stores(
            aws,
            {"orders": {"region": OTHER_REGION}, "audit": {"region": REGION}},
        )

        assert island.regions_built == [("dynamodb", OTHER_REGION), ("dynamodb", REGION)]
        assert len(island.built) == 2

    def test_stores_with_the_same_settings_share_one_client(self, island: FakeAwsIsland) -> None:
        aws = AwsClients()

        self._build_stores(
            aws,
            {"orders": {"region": OTHER_REGION}, "audit": {"region": OTHER_REGION, "table": "u"}},
        )

        assert len(island.built) == 1
