"""What an Alembic run reads from its configuration, with no database."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest
from alembic.config import CommandLine, Config

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import STORE_SCHEMA, StoreSchema
from loom.stores.sqlalchemy.migrations import alembic_config

BASE_URL = "postgresql+asyncpg://app@db/app"
OVERLAY_URL = "postgresql+asyncpg://app@overlay/app"


@pytest.fixture
def base_config(tmp_path: Path) -> Path:
    config = tmp_path / "app.yaml"
    config.write_text(
        "app:\n  name: plain\n  packages: []\n"
        "stores:\n  default:\n    backend: sqlalchemy\n"
        f"    url: {BASE_URL}\n    connect_timeout: 3\n"
    )
    return config


@pytest.fixture
def store_schema(base_config: Path) -> StoreSchema:
    return StoreSchema.from_config(base_config)


class TestMigrationDatabase:
    @pytest.mark.parametrize(
        "url",
        ["postgresql+asyncpg://m:p%40ss@db/app", "postgresql+asyncpg://m:p%%ss@db/app"],
        ids=["percent-encoded", "double-percent"],
    )
    def test_the_recorded_url_carries_the_store_section(
        self, tmp_path: Path, store_schema: StoreSchema, url: str
    ) -> None:
        database = store_schema.migration_database(alembic_config(str(tmp_path), url))

        assert database == store_schema.database.with_url(url)

    @pytest.mark.parametrize(
        "config",
        [Config, lambda: alembic_config("alembic", "")],
        ids=["missing", "empty"],
    )
    def test_an_unset_url_names_the_option(
        self, store_schema: StoreSchema, config: Callable[[], Config]
    ) -> None:
        with pytest.raises(ConfigError, match=r"set sqlalchemy\.url"):
            store_schema.migration_database(config())

    def test_a_url_the_section_does_not_fit_names_the_option(
        self, tmp_path: Path, store_schema: StoreSchema
    ) -> None:
        config = alembic_config(str(tmp_path), "sqlite+aiosqlite://")

        with pytest.raises(ConfigError, match=r"sqlalchemy\.url: connect_timeout applies"):
            store_schema.migration_database(config)


class TestStoreFromAlembicConfig:
    def test_the_recorded_schema_is_the_one_migrated(self, store_schema: StoreSchema) -> None:
        config = Config()
        config.attributes[STORE_SCHEMA] = store_schema

        assert StoreSchema.from_alembic_config(config) is store_schema

    @pytest.mark.parametrize(
        ("order", "url"),
        [(("base", "overlay"), OVERLAY_URL), (("base", "overlay", "base"), BASE_URL)],
        ids=["last-wins", "repeat-kept"],
    )
    def test_config_arguments_merge_in_the_order_given(
        self, tmp_path: Path, base_config: Path, order: tuple[str, ...], url: str
    ) -> None:
        overlay = tmp_path / "overlay.yaml"
        overlay.write_text(f"stores:\n  default:\n    url: {OVERLAY_URL}\n")
        paths = {"base": base_config, "overlay": overlay}
        arguments = [part for name in order for part in ("-x", f"config={paths[name]}")]
        command_line = CommandLine().parser.parse_args(
            [*arguments, "-x", "unrelated=1", "upgrade", "head"]
        )

        schema = StoreSchema.from_alembic_config(Config(cmd_opts=command_line))

        assert schema.database.url == url
