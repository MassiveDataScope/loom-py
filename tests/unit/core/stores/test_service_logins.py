"""A served process logs in to each store as the database user of its service."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.errors import InvalidValue
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog
from loom.core.stores.database import DatabaseConfig
from loom.etl.engines.polars._postgres_connection import PostgresAccess
from loom.stores.sqlalchemy.engine import StoreEngine
from tests.unit.conftest import ShopStores

_OTHER_USER = "postgresql+asyncpg://postgres@db.internal:5432/shop"
_NOBODY = {"shop_rw": {"login": True, "access": "write"}}


class TestServiceLogin:
    @staticmethod
    def _served(document: dict[str, Any], service: str | None) -> DatabaseConfig:
        return DatabaseConfig.load(ConfigContext.from_dict(document).serving(service), "default")

    @pytest.mark.parametrize(
        "section", [{}, {"url": _OTHER_USER}, {"rds_iam": {}}], ids=["no-user", "url-user", "iam"]
    )
    def test_a_served_service_logs_in_as_its_user(
        self, shop_stores: ShopStores, section: dict[str, object]
    ) -> None:
        database = self._served(shop_stores(**section), "worker")

        assert database.username == "shop__worker"

    def test_app_entry_names_the_service_when_none_is_given(self, shop_stores: ShopStores) -> None:
        database = self._served({**shop_stores(), "app": {"entry": "api"}}, None)

        assert database.username == "shop__api"

    @pytest.mark.parametrize(
        ("entry", "users"),
        [(None, None), ("fastapi", None), ("worker", _NOBODY)],
        ids=["no-service", "fastapi-entry", "nobody-declares-a-service"],
    )
    def test_the_section_keeps_its_login(
        self,
        shop_stores: ShopStores,
        entry: str | None,
        users: dict[str, Any] | None,
    ) -> None:
        database = self._served({**shop_stores(users=users), "app": {"entry": entry}}, None)

        assert database.username is None

    def test_a_context_no_runtime_serves_keeps_the_section_login(
        self, shop_stores: ShopStores
    ) -> None:
        ctx = ConfigContext.from_dict({**shop_stores(), "app": {"entry": "worker"}})

        assert DatabaseConfig.load(ctx, "default").username is None

    @pytest.mark.parametrize(
        ("section", "service", "message"),
        [
            ({}, "batch", r"stores\.default\.schema\.database_users .* service 'batch'"),
            ({"username": "shop_rw"}, "worker", r"stores\.default\.username .*remove username"),
            (
                {"url": "postgresql+asyncpg://db.internal:5432/shop?user=admin"},
                "worker",
                r"^stores\.default\.url sets user or password in its query: remove them$",
            ),
        ],
        ids=["service-without-a-user", "written-username", "user-in-the-url-query"],
    )
    def test_a_login_loom_cannot_decide_is_refused(
        self,
        shop_stores: ShopStores,
        section: dict[str, object],
        service: str,
        message: str,
    ) -> None:
        document = shop_stores(**section)

        with pytest.raises(ConfigError, match=message):
            self._served(document, service)

    @pytest.mark.parametrize(
        ("users", "message"),
        [
            (
                {
                    "a": {"login": True, "access": "write", "service": "worker"},
                    "b": {"login": True, "access": "read", "service": "worker"},
                },
                "repeats the service of another user: b",
            ),
            (
                {"a": {"login": False, "access": "write", "service": "worker"}},
                "database_users.a names a service, so it needs login: true",
            ),
        ],
        ids=["two-users", "no-login"],
    )
    def test_a_service_no_user_can_log_in_for_is_refused(
        self, shop_stores: ShopStores, users: dict[str, Any], message: str
    ) -> None:
        document = shop_stores(users=users)

        with pytest.raises(ConfigError, match=message):
            self._served(document, None)


class TestIamLoginWithoutAUser:
    def test_the_engine_signs_no_token(self, shop_stores: ShopStores) -> None:
        database = DatabaseConfig.load(ConfigContext.from_dict(shop_stores(rds_iam={})), "default")
        engine = StoreEngine(database)

        with pytest.raises(InvalidValue, match="needs the database user"):
            engine.create()

    def test_the_etl_signs_no_token(
        self, shop_stores: ShopStores, installed: InstalledEntryPoints
    ) -> None:
        ctx = ConfigContext.from_dict(shop_stores(rds_iam={}))
        spec = StoreCatalog.from_config(ctx, installed=installed).specs[DEFAULT_STORE]

        with pytest.raises(InvalidValue, match="needs the database user"):
            PostgresAccess(spec)

    def test_with_url_refuses_a_url_without_user(self, shop_stores: ShopStores) -> None:
        database = DatabaseConfig.load(ConfigContext.from_dict(shop_stores(rds_iam={})), "default")

        with pytest.raises(InvalidValue, match="needs the database user"):
            database.with_url("postgresql+asyncpg://db.internal:5432/shop")
