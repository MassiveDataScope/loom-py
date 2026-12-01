"""Every engine loom creates for a store connects with the store's driver arguments.

The store's ``server_settings`` carry a value Postgres refuses when the
connection starts, so a site that connects with them fails naming the
parameter, and a site that connects with the URL alone does not. The drift
check runs with an environment that compares nothing, so the registry
engine is its only connection.
"""

from __future__ import annotations

import asyncio
import datetime as dt
from collections.abc import Awaitable, Callable
from dataclasses import replace
from pathlib import Path

import msgspec
import pytest
import yaml
from sqlalchemy.exc import DBAPIError
from typer.testing import CliRunner

from loom.cli.app import app
from loom.core.config import ConfigError
from loom.core.model.redaction import RedactedMap
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.migrations import alembic_config, check
from loom.stores.sqlalchemy.rls import (
    apply_bootstrap,
    create_schema,
    detach_range_partitions,
    ensure_range_partitions,
    verify,
)
from tests.integration.agnosticism import notes
from tests.integration.rls.conftest import ScopedDatabase, application_for

pytestmark = pytest.mark.integration

SCHEMA = "engine_sites"
_REFUSED = {"server_settings": {"statement_timeout": "not-a-duration"}}
_SILENT_ENV = "from alembic import context\n"

Site = Callable[[StoreSchema, str, Path], Awaitable[object]]


async def _bootstrap(application: StoreSchema, url: str, config: Path) -> object:
    bootstrap = application.require_bootstrap("bootstrap")
    logins = [bootstrap.roles.migrator, *bootstrap.database_users]
    return await apply_bootstrap(
        application.database.with_url(url), bootstrap, dict.fromkeys(logins, "pw")
    )


async def _cli_migrator(application: StoreSchema, url: str, config: Path) -> object:
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("LOOM_MIGRATOR_URL", url)
        result = await asyncio.to_thread(
            CliRunner().invoke,
            app,
            ["schema", "audit", "ensure-partitions", "--config", str(config)],
        )
    if result.exception is not None:
        raise result.exception
    return result.output


async def _check(application: StoreSchema, url: str, config: Path) -> object:
    tree = config.parent / "drift_tree"
    tree.mkdir()
    (tree / "env.py").write_text(_SILENT_ENV)
    return await asyncio.to_thread(check, alembic_config(str(tree), url), application)


_SITES: dict[str, Site] = {
    "verify": lambda application, url, config: verify(url, application),
    "create_schema": lambda application, url, config: create_schema(url, application),
    "ensure_partitions": lambda application, url, config: ensure_range_partitions(
        url, application, notes.NoteEvent, dt.date(2026, 1, 1), dt.date(2026, 2, 1)
    ),
    "detach_partitions": lambda application, url, config: detach_range_partitions(
        url, application, notes.NoteEvent, dt.date(2026, 1, 1), dt.date(2026, 2, 1)
    ),
    "bootstrap": _bootstrap,
    "cli_migrator": _cli_migrator,
    "check": _check,
}


@pytest.fixture
def refusing_store(module_database_uri: str, tmp_path: Path) -> tuple[StoreSchema, Path]:
    """The notes store whose driver arguments Postgres refuses, and its configuration file."""
    database = ScopedDatabase(
        schema=SCHEMA,
        superuser=module_database_uri,
        migrator=module_database_uri,
        read=module_database_uri,
        write=module_database_uri,
        bypass=module_database_uri,
    )
    application = application_for(notes, database, tmp_path, schema=SCHEMA)
    config = tmp_path / f"{SCHEMA}.yaml"
    document = yaml.safe_load(config.read_text())
    document["stores"]["default"]["connect_args"] = _REFUSED
    config.write_text(yaml.safe_dump(document))
    section = msgspec.structs.replace(application.database, connect_args=RedactedMap(_REFUSED))
    return replace(application, database=section), config


class TestEngineSites:
    @pytest.mark.parametrize("site", list(_SITES), ids=list(_SITES))
    async def test_the_site_connects_with_the_stores_server_settings(
        self, module_database_uri: str, refusing_store: tuple[StoreSchema, Path], site: str
    ) -> None:
        application, config = refusing_store

        with pytest.raises(DBAPIError, match="statement_timeout"):
            await _SITES[site](application, module_database_uri, config)


class TestIllFittingUrl:
    @pytest.mark.parametrize(
        ("site", "source"),
        [
            ("verify", "url"),
            ("create_schema", "migrator_url"),
            ("ensure_partitions", "target"),
            ("detach_partitions", "target"),
        ],
        ids=["verify", "create_schema", "ensure_partitions", "detach_partitions"],
    )
    async def test_a_url_the_section_does_not_fit_is_a_config_error_naming_its_source(
        self, refusing_store: tuple[StoreSchema, Path], site: str, source: str
    ) -> None:
        application, config = refusing_store
        timed = msgspec.structs.replace(application.database, connect_timeout=3)

        with pytest.raises(ConfigError, match=f"^{source}: connect_timeout applies"):
            await _SITES[site](replace(application, database=timed), "sqlite+aiosqlite://", config)

    async def test_a_url_that_is_not_one_reaches_the_dialect_refusal_before_the_driver(
        self, refusing_store: tuple[StoreSchema, Path]
    ) -> None:
        application, config = refusing_store

        with pytest.raises(ConfigError, match="dialect 'garbage' cannot protect scoped tables"):
            await _SITES["create_schema"](application, "garbage", config)
