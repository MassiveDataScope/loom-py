"""The store catalog's configuration and model assignment contract."""

from __future__ import annotations

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.errors import InvalidType
from loom.core.model import BaseModel, ColumnField, Integer
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.catalog import (
    DEFAULT_STORE,
    StoreKey,
)
from loom.testing import make
from tests.helpers.persistence import catalog_of
from tests.helpers.store_test_data import StoreTestData
from tests.unit.core._doubles import RECORD_EVENT_TABLE_ERROR, RecordEvent


class DefaultRecord(BaseModel):
    __tablename__ = "default_records"
    id: int = ColumnField(Integer, primary_key=True)


class AuditRecord(BaseModel):
    __tablename__ = "audit_records"
    __store__ = "audit"
    id: int = ColumnField(Integer, primary_key=True)


class SecondDefaultRecord(BaseModel):
    __tablename__ = "second_default_records"
    id: int = ColumnField(Integer, primary_key=True)


class DefaultRecordCopy(BaseModel):
    __tablename__ = "default_records"
    id: int = ColumnField(Integer, primary_key=True)


class AuditRecordOfDefaultTable(BaseModel):
    __tablename__ = "default_records"
    __store__ = "audit"
    id: int = ColumnField(Integer, primary_key=True)


class TestStoreCatalog:
    def test_default_store_loads_its_backend_and_own_config_section(self) -> None:
        ctx = ConfigContext.from_dict(
            {
                "stores": {
                    "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///:memory:"},
                },
                "service": {"name": "api"},
            }
        )

        catalog = catalog_of(ctx)
        spec = catalog.specs[DEFAULT_STORE]

        assert len(catalog.specs) == 1
        assert StoreKey.__supertype__ is str
        assert StoreKey("default") == DEFAULT_STORE
        assert spec.key == DEFAULT_STORE
        assert spec.backend == "sqlalchemy"
        assert spec.section() == {"url": "sqlite+aiosqlite:///:memory:"}
        with pytest.raises(AttributeError):
            spec.backend = "mongo"

    def test_catalog_loads_all_declared_store_keys_and_backends(self) -> None:
        catalog = catalog_of(
            ConfigContext.from_dict(
                {
                    "stores": {
                        "default": {"backend": "sqlalchemy"},
                        "audit": {"backend": "sqlalchemy"},
                        "sessions": {"backend": "dynamodb"},
                        "legacy": {
                            "backend": "mongo",
                            "url": "mongodb://localhost",
                            "database": "test",
                        },
                    }
                }
            )
        )

        assert {key: spec.backend for key, spec in catalog.specs.items()} == {
            StoreKey("default"): "sqlalchemy",
            StoreKey("audit"): "sqlalchemy",
            StoreKey("sessions"): "dynamodb",
            StoreKey("legacy"): "mongo",
        }
        assert catalog.specs[StoreKey("default")].section() == {}

    def test_absent_stores_section_loads_an_empty_catalog(self) -> None:
        catalog = catalog_of(ConfigContext.from_dict({"service": {"name": "api"}}))

        assert catalog.specs == {}

    def test_unknown_backend_names_the_store_and_backend(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"audit": {"backend": "redis"}}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "audit" in str(error.value)
        assert "redis" in str(error.value)

    def test_missing_backend_names_the_store(self) -> None:
        ctx = ConfigContext.from_dict({"stores": {"audit": {"url": "sqlite:///audit.db"}}})

        with pytest.raises(ConfigError, match="audit"):
            catalog_of(ctx)

    @pytest.mark.parametrize("key", ["my-store", ""])
    def test_invalid_store_key_is_refused_naming_the_key(self, key: str) -> None:
        ctx = ConfigContext.from_dict({"stores": {key: {"backend": "mongo"}}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert repr(key) in str(error.value)

    def test_retired_database_section_names_stores_replacement(self) -> None:
        ctx = ConfigContext.from_dict({"database": {"url": "sqlite:///old.db"}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "database" in str(error.value)
        assert "stores." in str(error.value)

    def test_retired_named_database_section_names_stores_replacement(self) -> None:
        ctx = ConfigContext.from_dict({"database": {"audit": {"url": "sqlite:///old.db"}}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "database.audit" in str(error.value)
        assert "stores." in str(error.value)

    def test_retired_persistence_backend_names_stores_replacement(self) -> None:
        ctx = ConfigContext.from_dict({"persistence": {"backend": "mongo"}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "persistence.backend" in str(error.value)
        assert "stores." in str(error.value)

    def test_retired_persistence_mongo_names_stores_replacement(self) -> None:
        ctx = ConfigContext.from_dict({"persistence": {"mongo": {"uri": "mongodb://localhost"}}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "persistence.mongo" in str(error.value)
        assert "stores." in str(error.value)

    def test_retired_persistence_dynamodb_names_stores_replacement(self) -> None:
        ctx = ConfigContext.from_dict({"persistence": {"dynamodb": {"region": "eu-west-1"}}})

        with pytest.raises(ConfigError) as error:
            catalog_of(ctx)

        assert "persistence.dynamodb" in str(error.value)
        assert "stores." in str(error.value)

    def test_the_shared_settings_alone_declare_no_store(self) -> None:
        ctx = ConfigContext.from_dict(
            {"stores": {"settings": {"cursors": {"signing": "unsigned"}}}}
        )

        assert catalog_of(ctx).specs == {}

    def test_legacy_database_model_attribute_names_store_replacement(self) -> None:
        class LegacyRecord(BaseModel):
            __tablename__ = "legacy_records"
            __database__ = "x"
            id: int = ColumnField(Integer, primary_key=True)

        catalog = StoreTestData().with_mongo_store("default").catalog()

        with pytest.raises(ConfigError) as error:
            catalog.models_by_store([LegacyRecord])

        assert "__database__" in str(error.value)
        assert "__store__" in str(error.value)
        assert "LegacyRecord" in str(error.value)

    def test_store_of_defaults_a_model_without_store_to_default(self) -> None:
        assert make(ModelDeclaration, model=DefaultRecord).store == DEFAULT_STORE

    def test_store_of_reads_a_models_declared_store(self) -> None:
        assert make(ModelDeclaration, model=AuditRecord).store == StoreKey("audit")

    def test_models_by_store_groups_default_first_and_preserves_model_order(self) -> None:
        catalog = (
            StoreTestData().with_mongo_store("audit").with_store("default", "sqlalchemy").catalog()
        )

        groups = catalog.models_by_store([AuditRecord, DefaultRecord, SecondDefaultRecord])

        assert groups == {
            DEFAULT_STORE: (DefaultRecord, SecondDefaultRecord),
            StoreKey("audit"): (AuditRecord,),
        }
        assert list(groups) == [DEFAULT_STORE, StoreKey("audit")]

    def test_models_by_store_keeps_an_undeclared_default_and_drops_a_store_without_models(
        self,
    ) -> None:
        catalog = StoreTestData().with_store("audit", "mongo", url="mongodb://localhost").catalog()

        assert catalog.models_by_store([DefaultRecord]) == {DEFAULT_STORE: (DefaultRecord,)}

    def test_model_declaring_an_unknown_store_names_model_and_store(self) -> None:
        catalog = StoreTestData().with_mongo_store("default").catalog()

        with pytest.raises(ConfigError) as error:
            catalog.models_by_store([AuditRecord])

        assert "AuditRecord" in str(error.value)
        assert "audit" in str(error.value)

    def test_a_store_serving_one_table_from_two_models_is_refused(self) -> None:
        catalog = StoreTestData().with_store("default", "sqlalchemy").catalog()

        with pytest.raises(
            ConfigError,
            match=r"twice: .*DefaultRecord and .*DefaultRecordCopy",
        ):
            catalog.models_by_store([DefaultRecord, DefaultRecordCopy])

    def test_a_model_without_its_own_table_is_refused(self) -> None:
        catalog = catalog_of(ConfigContext.from_dict({}))

        with pytest.raises(InvalidType, match=RECORD_EVENT_TABLE_ERROR):
            catalog.models_by_store([RecordEvent])

    def test_two_stores_may_serve_one_table_name(self) -> None:
        catalog = (
            StoreTestData()
            .with_store("default", "sqlalchemy")
            .with_store("audit", "sqlalchemy")
            .catalog()
        )

        groups = catalog.models_by_store([DefaultRecord, AuditRecordOfDefaultTable])

        assert groups == {
            DEFAULT_STORE: (DefaultRecord,),
            StoreKey("audit"): (AuditRecordOfDefaultTable,),
        }
