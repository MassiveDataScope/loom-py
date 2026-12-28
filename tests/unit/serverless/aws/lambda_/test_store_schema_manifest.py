"""What the manifest says of a relational store: its IAM login and the schema to create."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog
from loom.serverless.aws.lambda_.manifest import StoreManifest
from tests.unit.conftest import ShopStores


class TestStoreSchemaManifest:
    @staticmethod
    def _published(document: dict[str, Any], installed: InstalledEntryPoints) -> Any:
        catalog = StoreCatalog.from_config(ConfigContext.from_dict(document), installed=installed)
        manifest = StoreManifest.from_spec(catalog.specs[DEFAULT_STORE])
        return msgspec.json.decode(msgspec.json.encode(manifest))

    def test_a_schema_with_roles_is_published(
        self, shop_stores: ShopStores, installed: InstalledEntryPoints
    ) -> None:
        document = shop_stores(rds_iam={}, url="${secrets:url}")
        document["stores"]["default"]["schema"].update(
            mode="${app.mode}",
            migrations=[{"name": "engine"}, {"name": "shop"}],
        )

        published = self._published(document, installed)

        assert published == {
            "backend": "sqlalchemy",
            "table": None,
            "bucket": None,
            "table_shape": None,
            "rds_iam": True,
            "schema": {
                "name": "shop",
                "roles": {"owner": "shop__owner", "migrator": "shop__migrator"},
                "groups": {"readers": "shop__read_access", "writers": "shop__write_access"},
                "database_users": {
                    "shop__worker": {"login": True, "access": "write", "service": "worker"},
                    "shop__api": {"login": True, "access": "read", "service": "api"},
                    "operator_reader": {"login": True, "access": "read_all", "service": None},
                },
                "migrations": ["engine", "shop"],
            },
        }

    def test_a_store_without_roles_has_no_schema(
        self, shop_stores: ShopStores, installed: InstalledEntryPoints
    ) -> None:
        document = shop_stores(schema={"mode": "external"})

        published = self._published(document, installed)

        assert (published["rds_iam"], published["schema"]) == (False, None)

    @pytest.mark.parametrize(
        ("changed", "message"),
        [
            ({"name": None}, r"stores\.default\.schema\.name must be a name"),
            ({"name": "${oc.env:SCHEMA}"}, r"schema\.name must be written as a value"),
            ({"roles": {"owner": "o"}}, "missing required field `migrator`"),
            ({"groups": None}, r"schema\.groups\.readers must be a name"),
            ({"database_users": None}, r"schema\.database_users is missing"),
            (
                {"database_users": {"u": {"login": True, "access": "${app.access}"}}},
                r"database_users\.u\.access must be a name",
            ),
            ({"migrations": [{}]}, r"schema\.migrations must be a list of groups"),
        ],
        ids=[
            "no-name",
            "placeholder",
            "no-migrator",
            "no-groups",
            "no-users",
            "unwritten-reference",
            "group-without-name",
        ],
    )
    def test_a_name_not_written_is_refused(
        self,
        shop_stores: ShopStores,
        installed: InstalledEntryPoints,
        changed: dict[str, object],
        message: str,
    ) -> None:
        document = shop_stores()
        document["stores"]["default"]["schema"].update(changed)

        with pytest.raises(ConfigError, match=message):
            self._published(document, installed)
