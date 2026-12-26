"""A ``stores.<name>`` section as the ETL connects to it."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from loom.core.config import ConfigError
from loom.core.errors import InvalidUse
from loom.core.stores.catalog import StoreSpec
from loom.etl.declarative.expr._refs import col
from loom.etl.declarative.source import FromTable
from loom.etl.engines.polars._postgres_connection import PostgresAccess
from loom.etl.engines.polars.sources._postgres import PostgresTableReader
from tests.helpers.rds import FakeRdsSigner

from .conftest import RecordingIsland


class TestPostgresAccess:
    def test_translates_the_section_to_libpq(
        self, default_store: Callable[..., StoreSpec], island: RecordingIsland
    ) -> None:
        spec = default_store(
            url="postgresql+asyncpg://url_user:url_pw@db.example:6543/shop?ssl=require",
            username="etl",
            password="p'w\\d",
            connect_timeout=3,
            connect_args={"application_name": "nightly"},
        )

        with PostgresAccess(spec, island).read_only("order"):
            pass

        assert island.conninfo == (
            "host='db.example' port='6543' user='etl' password='p\\'w\\\\d' dbname='shop' "
            "sslmode='require' application_name='nightly' connect_timeout='3'"
        )

    def test_reads_in_a_read_only_transaction_and_closes_the_connection(
        self, default_store: Callable[..., StoreSpec], island: RecordingIsland
    ) -> None:
        access = PostgresAccess(
            default_store(read_timeout=2, isolation_level="SERIALIZABLE"), island
        )

        with access.read_only("order"):
            pass

        assert (island.statements, island.closed) == (
            [
                "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
                "SET TRANSACTION READ ONLY",
                "SET LOCAL row_security = off",
                "SET LOCAL TIME ZONE 'UTC'",
                "SET LOCAL statement_timeout = 2000",
            ],
            True,
        )

    def test_writes_in_a_transaction_it_commits(
        self, default_store: Callable[..., StoreSpec], island: RecordingIsland
    ) -> None:
        with PostgresAccess(default_store(read_timeout=2), island).read_write("order"):
            pass

        assert (island.statements, island.committed) == (
            [
                "SET LOCAL row_security = off",
                "SET LOCAL TIME ZONE 'UTC'",
                "SET LOCAL statement_timeout = 2000",
            ],
            True,
        )

    def test_with_rds_iam_each_transaction_logs_in_with_the_fresh_token(
        self,
        default_store: Callable[..., StoreSpec],
        island: RecordingIsland,
        rds_signer: FakeRdsSigner,
        minutes_pass: Callable[[int], None],
    ) -> None:
        access = PostgresAccess(
            default_store(url="postgresql+asyncpg://reader@db.example/shop", rds_iam={}), island
        )
        with access.read_only("order"):
            pass
        first = island.conninfo

        minutes_pass(11)
        with access.read_only("order"):
            pass

        libpq = "host='db.example' port='5432' user='reader' dbname='shop' sslmode='verify-full'"
        assert (first, island.conninfo) == (
            f"{libpq} password='token-1'",
            f"{libpq} password='token-2'",
        )

    @pytest.mark.parametrize(
        ("section", "message"),
        [
            pytest.param(
                {"url": "sqlite+aiosqlite:///x.db"}, "is not a postgresql:// URL", id="not-postgres"
            ),
            pytest.param(
                {"connect_args": {"statement_cache_size": 0}},
                "stores.default.connect_args.statement_cache_size has no libpq equivalent",
                id="connect-args-key",
            ),
            pytest.param(
                {"connect_args": {"ssl": True}},
                "stores.default.connect_args.ssl has no libpq equivalent",
                id="boolean-ssl",
            ),
        ],
    )
    def test_refuses_a_section_libpq_cannot_take(
        self,
        default_store: Callable[..., StoreSpec],
        island: RecordingIsland,
        section: dict[str, Any],
        message: str,
    ) -> None:
        spec = default_store(**section)

        with pytest.raises(ConfigError, match=message):
            PostgresAccess(spec, island)

    def test_a_libpq_string_as_url_does_not_leak_its_password(
        self, default_store: Callable[..., StoreSpec], island: RecordingIsland
    ) -> None:
        spec = default_store(url="host=db dbname=shop password=s3cret")

        with pytest.raises(ConfigError) as refusal:
            PostgresAccess(spec, island)

        assert "s3cret" not in str(refusal.value)


class TestPostgresTableReader:
    def test_refuses_a_nested_field_in_where_without_reading(
        self, default_store: Callable[..., StoreSpec], island: RecordingIsland
    ) -> None:
        reader = PostgresTableReader(PostgresAccess(default_store(), island))
        spec = FromTable("order").where(col("line.units") > 1)._to_spec("orders")

        with pytest.raises(InvalidUse, match="nested field 'line.units'"):
            reader.read(spec, object())
