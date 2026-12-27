"""The shipped ``env.py`` refusing a run through a real Alembic command, with no database."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path

import pytest
from alembic import command
from alembic.config import CommandLine, Config

from loom.core.config import ConfigError
from loom.stores.sqlalchemy.alembic import AlembicAttribute
from loom.stores.sqlalchemy.migrations import ENV_TEMPLATE_PATH, alembic_config
from tests.unit.core.repository.sqlalchemy.migrations.conftest import StoreBuilder

UNREACHABLE_URL = "postgresql+asyncpg://migrator:pw@127.0.0.1:9/app"


@pytest.fixture
def structure_dir(tmp_path: Path) -> Path:
    location = tmp_path / "alembic"
    (location / "versions").mkdir(parents=True)
    shutil.copy(ENV_TEMPLATE_PATH, location / "env.py")
    return location


class TestRunAlembicEnv:
    def test_offline_mode_is_refused_before_the_configuration_loads(
        self, tmp_path: Path, structure_dir: Path
    ) -> None:
        missing = tmp_path / "missing.yaml"
        config = Config(cmd_opts=CommandLine().parser.parse_args(["-x", f"config={missing}"]))
        config.set_main_option("script_location", str(structure_dir))

        with pytest.raises(SystemExit, match="offline"):
            command.upgrade(config, "head", sql=True)

    @pytest.mark.parametrize(
        ("url", "refusal"),
        [
            ("", r"set sqlalchemy\.url"),
            (UNREACHABLE_URL, r"migrations need stores\.default\.schema\.roles"),
        ],
        ids=["url-first", "before-connecting"],
    )
    def test_an_unguarded_store_is_refused_after_its_url_and_before_connecting(
        self, structure_dir: Path, build_store: StoreBuilder, url: str, refusal: str
    ) -> None:
        config = alembic_config(str(structure_dir), url)
        config.attributes[AlembicAttribute.STORE_SCHEMA] = replace(build_store(), bootstrap=None)

        with pytest.raises(ConfigError, match=refusal):
            command.upgrade(config, "head")


class TestCheck:
    def test_an_unguarded_store_is_refused_before_the_config_is_touched(
        self, tmp_path: Path, build_store: StoreBuilder
    ) -> None:
        config = alembic_config(str(tmp_path / "missing"), UNREACHABLE_URL)

        store = replace(build_store(), bootstrap=None)
        with pytest.raises(ConfigError) as refused:
            store.check(config)

        assert (str(refused.value), dict(config.attributes)) == (
            "migrations need stores.default.schema.roles; declare it with schema.name, "
            "schema.database_users, schema.groups and schema.version_tables",
            {},
        )
