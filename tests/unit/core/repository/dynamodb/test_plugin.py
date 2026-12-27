"""``DynamoDBStorePlugin``: the readiness probe over the configured table."""

from __future__ import annotations

import logging
from collections.abc import Callable
from unittest.mock import MagicMock

import pytest

import loom.stores.dynamodb.plugin as backend_module
from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext, ConfigError
from loom.core.model import BaseModel, BusinessKey, ColumnField
from loom.core.stores.profile import SERVER_PROFILE
from loom.stores.dynamodb.plugin import DynamoDBStorePlugin
from loom.stores.dynamodb.table import DynamoDBTable
from tests.helpers.aws import OTHER_REGION, REGION
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.dynamodb import MotoTable
from tests.helpers.encrypted_models import AcmeSealedAccount, AcmeSealedArchive
from tests.helpers.persistence import build_backend

from .doubles import ModelFactory, Product, RequestRow, WiringFactory


def _describing(status: str) -> Callable[[MagicMock], None]:
    def setup(client: MagicMock) -> None:
        client.describe_table.return_value = {"Table": {"TableStatus": status}}

    return setup


class TestDynamoDBReadiness:
    @pytest.mark.asyncio
    async def test_readiness_is_true_for_an_existing_table(
        self, products_table: MotoTable, wiring_of: WiringFactory
    ) -> None:
        wiring = wiring_of()

        assert wiring.readiness is not None
        assert await wiring.readiness() is True

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "expected"),
        [("ACTIVE", True), ("UPDATING", True), ("CREATING", False), ("DELETING", False)],
    )
    async def test_readiness_reflects_the_table_status(
        self,
        monkeypatch: pytest.MonkeyPatch,
        status: str,
        expected: bool,
        wiring_of: WiringFactory,
    ) -> None:
        FakeAwsIsland(setup=_describing(status)).install(monkeypatch)
        wiring = wiring_of()

        assert wiring.readiness is not None
        assert await wiring.readiness() is expected

    @pytest.mark.asyncio
    async def test_readiness_is_false_when_the_table_is_missing(
        self, caplog: pytest.LogCaptureFixture, mocked_aws: None, wiring_of: WiringFactory
    ) -> None:
        wiring = wiring_of(table="missing")

        assert wiring.readiness is not None
        with caplog.at_level(logging.WARNING, logger=backend_module.__name__):
            assert await wiring.readiness() is False

        assert "readiness" in caplog.text
        assert "missing" in caplog.text


class AcmeDynamoSlot(BaseModel):
    __tablename__ = "slots"
    __business_key__ = BusinessKey("portal")

    id: str = ColumnField(primary_key=True)
    portal: str = ColumnField()


class AcmeArchivedRequestRow(RequestRow):
    pass


_SORTED = {"run_id": str, "key": str}
_EXPIRING = DynamoDBTable(
    partition_key="run_id", sort_key="key", time_to_live_attribute="delete_after"
)


class TestDynamoDBModelPreparation:
    @pytest.mark.parametrize(
        ("other", "refusal"),
        [
            (lambda _: Product, "Product: no __table__"),
            (
                lambda of: of({"run_id": str}, DynamoDBTable(partition_key="run_id")),
                "AcmeRow: pk S, time_to_live_attribute=None",
            ),
            (
                lambda of: of(_SORTED, DynamoDBTable(partition_key="run_id", sort_key="key")),
                "AcmeRow: pk S, sk S, time_to_live_attribute=None",
            ),
            (
                lambda of: of({"run_id": int, "key": str}, _EXPIRING, delete_after=int),
                "AcmeRow: pk N, sk S",
            ),
            (
                lambda of: of({"run_id": str, "key": int}, _EXPIRING, delete_after=int),
                "AcmeRow: pk S, sk N",
            ),
        ],
        ids=["without-table", "sort-key", "time-to-live", "partition-type", "sort-type"],
    )
    def test_models_of_one_store_need_one_table_shape(
        self,
        other: Callable[[ModelFactory], type[BaseModel]],
        refusal: str,
        model_of: ModelFactory,
        products_table: MotoTable,
        wiring_of: WiringFactory,
    ) -> None:
        with pytest.raises(ConfigError, match=refusal):
            wiring_of((RequestRow, other(model_of)))

    def test_models_with_other_field_names_share_one_shape(
        self, model_of: ModelFactory, products_table: MotoTable, wiring_of: WiringFactory
    ) -> None:
        table = DynamoDBTable(
            partition_key="source", sort_key="url", time_to_live_attribute="delete_after"
        )
        urls = model_of({"source": str, "url": str}, table, delete_after=int)

        wiring_of((RequestRow, AcmeArchivedRequestRow, urls))

    def test_a_business_key_without_a_hash_is_refused_naming_the_model(
        self, products_table: MotoTable, wiring_of: WiringFactory
    ) -> None:
        wiring = wiring_of()

        with pytest.raises(ConfigError, match="AcmeDynamoSlot declares a business key"):
            wiring.prepare_models((AcmeDynamoSlot,))

    @pytest.mark.parametrize(
        ("model", "refusal"),
        [
            pytest.param(
                AcmeSealedAccount,
                r"AcmeSealedAccount declares encrypted columns \(iban\).*DynamoDB",
                id="own",
            ),
            pytest.param(
                AcmeSealedArchive,
                r"AcmeSealedArchive\.accounts holds .*AcmeSealedAccount\.iban.*DynamoDB",
                id="nested",
            ),
        ],
    )
    def test_an_encrypted_column_is_refused_naming_the_model(
        self,
        products_table: MotoTable,
        wiring_of: WiringFactory,
        model: type[BaseModel],
        refusal: str,
    ) -> None:
        wiring = wiring_of()

        with pytest.raises(ConfigError, match=refusal):
            wiring.prepare_models((model,))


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
