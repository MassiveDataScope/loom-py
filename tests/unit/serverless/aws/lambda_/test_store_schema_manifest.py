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

_DSN = "postgresql+asyncpg://admin:s3cret@db.internal:5432/shop"
_URL = "${stores.default.url}"
_USER = {"login": True, "access": "read"}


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
            guard="${app.guard}",
            migrations=[{"name": "engine", "models": "${app.models}"}, {"name": "my-shop"}],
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
                "migrations": ["engine", "my-shop"],
            },
        }

    @pytest.mark.parametrize("schema", [{"mode": "external"}, None], ids=["no-roles", "empty"])
    def test_a_store_without_roles_has_no_schema(
        self,
        shop_stores: ShopStores,
        installed: InstalledEntryPoints,
        schema: dict[str, object] | None,
    ) -> None:
        document = shop_stores(schema=schema)

        published = self._published(document, installed)

        assert (published["rds_iam"], published["schema"]) == (False, None)

    @pytest.mark.parametrize(
        ("changed", "message"),
        [
            ({"name": None}, r"stores\.default\.schema\.name is missing"),
            ({"name": "${oc.env:SCHEMA}"}, r"schema\.name must be written as a value"),
            ({"roles": {"owner": "o"}}, "missing required field `migrator`"),
            ({"groups": None}, r"schema\.groups is missing"),
            ({"database_users": None}, r"schema\.database_users is missing"),
            (
                {"database_users": {"u": {"login": True, "access": "${app.access}"}}},
                r"database_users\.u\.access must be a name",
            ),
            ({"migrations": [{}]}, "migrations"),
            ({"migrations": [{"name": _URL}]}, r"migrations\.0\.name must be written as a value"),
            ({"migrations": {"name": "shop"}}, r"schema\.migrations must be a list of groups"),
            (
                {
                    "database_users": {
                        "a": {"login": True, "access": "write", "service": "worker"},
                        "b": {"login": True, "access": "read", "service": "${app.first}"},
                    }
                },
                "database_users repeats the service of another user: b",
            ),
        ],
        ids=[
            "no-name",
            "placeholder",
            "no-migrator",
            "no-groups",
            "no-users",
            "unwritten-reference",
            "group-without-name",
            "group-by-reference",
            "lone-group",
            "service-named-twice-by-reference",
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
        document["app"] = {"first": "worker"}
        document["stores"]["default"]["schema"].update(changed)

        with pytest.raises(ConfigError, match=message):
            self._published(document, installed)

    @pytest.mark.parametrize(
        ("changed", "key"),
        [
            ({"name": _URL}, "schema.name"),
            ({"roles": {"owner": _URL, "migrator": "m"}}, "schema.roles.owner"),
            ({"groups": {"readers": "r", "writers": _URL}}, "schema.groups.writers"),
            ({"database_users": {_DSN: _USER}}, "schema.database_users"),
        ],
        ids=["name", "role", "group", "user"],
    )
    def test_a_value_that_is_no_name_is_refused_without_repeating_it(
        self,
        shop_stores: ShopStores,
        installed: InstalledEntryPoints,
        changed: dict[str, object],
        key: str,
    ) -> None:
        document = shop_stores(url=_DSN)
        document["stores"]["default"]["schema"].update(changed)

        with pytest.raises(ConfigError) as refused:
            self._published(document, installed)

        message = str(refused.value)
        assert (key in message, message.count("s3cret")) == (True, 0)

    def test_iam_users_without_roles_are_refused(
        self, shop_stores: ShopStores, installed: InstalledEntryPoints
    ) -> None:
        document = shop_stores(rds_iam={})
        del document["stores"]["default"]["schema"]["roles"]

        with pytest.raises(ConfigError, match=r"stores\.default\.schema\.roles"):
            self._published(document, installed)

    def test_password_users_without_roles_publish_no_schema(
        self, shop_stores: ShopStores, installed: InstalledEntryPoints
    ) -> None:
        document = shop_stores()
        del document["stores"]["default"]["schema"]["roles"]

        assert self._published(document, installed)["schema"] is None
