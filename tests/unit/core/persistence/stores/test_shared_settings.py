"""``stores.settings`` holds the settings every store shares and is no store."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.model import BaseModel, ColumnField, Integer
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import DEFAULT_STORE
from loom.testing import make
from tests.helpers.persistence import catalog_of

from .conftest import LoadStoreCatalog

_STORE: dict[str, Any] = {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///:memory:"}


class TestSharedSettings:
    def test_the_shared_settings_are_not_a_store(
        self, load_store_catalog: LoadStoreCatalog
    ) -> None:
        catalog = load_store_catalog(
            {
                "default": _STORE,
                "settings": {
                    "rollback_timeout": 5,
                    "cursors": {"signing": "ephemeral"},
                    "encryption": {},
                },
            }
        )

        assert list(catalog.specs) == [DEFAULT_STORE]

    def test_a_store_named_settings_is_refused(self, load_store_catalog: LoadStoreCatalog) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings.*declares no store"):
            load_store_catalog({"settings": _STORE})

    def test_a_model_cannot_belong_to_a_store_named_settings(self) -> None:
        class AcmeSettingsRecord(BaseModel):
            __tablename__ = "acme_settings_records"
            __store__ = "settings"
            id: int = ColumnField(Integer, primary_key=True)

        with pytest.raises(ConfigError) as error:
            _ = make(ModelDeclaration, model=AcmeSettingsRecord).store

        assert str(error.value) == (
            "AcmeSettingsRecord.__store__ 'settings' is reserved: stores.settings holds the shared "
            "settings, so no store can take that name"
        )

    def test_an_unknown_shared_setting_is_refused(
        self, load_store_catalog: LoadStoreCatalog
    ) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings\.pool is not a store setting"):
            load_store_catalog({"default": _STORE, "settings": {"pool": {"size": 1}}})

    def test_shared_settings_that_are_not_a_mapping_are_refused(
        self, load_store_catalog: LoadStoreCatalog
    ) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings must map"):
            load_store_catalog({"default": _STORE, "settings": 5})

    @pytest.mark.parametrize(
        "own",
        [{}, {"rollback_timeout": 2}, {"cursors": {}}, {"pool": {}}],
        ids=["empty", "rollback-timeout", "cursors", "other"],
    )
    def test_a_store_takes_no_settings_of_its_own(
        self, load_store_catalog: LoadStoreCatalog, own: dict[str, Any]
    ) -> None:
        with pytest.raises(
            ConfigError, match=r"stores\.default\.settings is not supported.*stores\.settings"
        ):
            load_store_catalog({"default": {**_STORE, "settings": own}})


class TestRetiredPersistenceSection:
    @pytest.mark.parametrize(
        ("section", "replacement"),
        [
            ({"cursors": {"signing": "ephemeral"}}, "stores.settings.cursors"),
            ({"rollback_timeout": 5}, "stores.settings.rollback_timeout"),
            ({"backend": "mongo"}, "stores.default.backend"),
            ({"pool": {}}, "stores.settings"),
            ({}, "stores.settings"),
        ],
        ids=["cursors", "rollback-timeout", "backend", "unknown-key", "empty"],
    )
    def test_any_persistence_key_names_its_replacement(
        self, section: dict[str, Any], replacement: str
    ) -> None:
        ctx = ConfigContext.from_dict({"persistence": section})

        with pytest.raises(ConfigError, match=rf"persistence.*was removed.*{replacement}"):
            catalog_of(ctx)
