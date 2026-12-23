"""What a store schema reads from an Alembic configuration, with no database."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest
from alembic.config import Config

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import AlembicAttribute, StoreSchema
from loom.stores.sqlalchemy.migrations import alembic_config


@pytest.fixture
def store(tmp_path: Path) -> StoreSchema:
    config = tmp_path / "app.yaml"
    config.write_text(
        "app:\n  name: plain\n  packages: []\n"
        "stores:\n  default:\n    backend: sqlalchemy\n"
        "    url: postgresql+asyncpg://app@db/app\n    connect_timeout: 3\n"
    )
    return StoreSchema.from_config(config)


class TestMigrationDatabase:
    @pytest.mark.parametrize(
        "url",
        ["postgresql+asyncpg://m:p%40ss@db/app", "postgresql+asyncpg://m:p%%ss@db/app"],
        ids=["percent-encoded", "double-percent"],
    )
    def test_the_recorded_url_carries_the_store_section(
        self, tmp_path: Path, store: StoreSchema, url: str
    ) -> None:
        database = store.migration_database(alembic_config(str(tmp_path), url))

        assert database == store.database.with_url(url)

    @pytest.mark.parametrize(
        ("config", "refusal"),
        [
            (Config, r"set sqlalchemy\.url"),
            (lambda: alembic_config("alembic", ""), r"set sqlalchemy\.url"),
            (
                lambda: alembic_config("alembic", "sqlite+aiosqlite://"),
                r"sqlalchemy\.url: connect_timeout applies",
            ),
        ],
        ids=["missing", "empty", "unfit"],
    )
    def test_a_url_it_cannot_use_names_the_option(
        self, store: StoreSchema, config: Callable[[], Config], refusal: str
    ) -> None:
        alembic = config()
        with pytest.raises(ConfigError, match=refusal):
            store.migration_database(alembic)


class TestDatabaseAt:
    def test_a_url_the_section_does_not_fit_names_its_source(self, store: StoreSchema) -> None:
        with pytest.raises(ConfigError, match=r"^migrator_url: connect_timeout applies"):
            store.database_at("sqlite+aiosqlite://", source="migrator_url")


class TestFromAlembicConfig:
    def test_the_recorded_schema_is_the_one_migrated(self, store: StoreSchema) -> None:
        config = Config()
        config.attributes[AlembicAttribute.STORE_SCHEMA] = store

        assert StoreSchema.from_alembic_config(config) is store
