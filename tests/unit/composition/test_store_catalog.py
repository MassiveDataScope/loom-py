"""One store catalog per composition: loaded once, shared through DI, each store resolved once.

ADR 0008: the composition root loads ``stores`` once; the backend, the
container and every other reader take that catalog instead of reading the
configuration again, and a store's section resolves its placeholders once.
"""

from __future__ import annotations

import functools
from collections import Counter
from collections.abc import Callable, Mapping
from pathlib import Path

import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition import Project
from loom.core.config import ConfigContext, ConfigError
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, PLUGIN_ENTRY_POINT_GROUP, StoreCatalog
from loom.http.fastapi.runtime import FastAPIRuntime
from tests.helpers.call_counts import CallCounter
from tests.helpers.composition import UUID4_ID_FIELD, ProjectFactory
from tests.helpers.installed import LoadedEntryPoint
from tests.helpers.persistence import catalog_of
from tests.unit.composition.conftest import StoreWorkerProject
from tests.unit.core.repository.mongo._fake import FakeClientMongoStorePlugin, FakeMongoClient


class _CountingResolver:
    """Serves ``${count:<key>}`` from *values*, counting each lookup.

    Asking for ``_root_`` turns off OmegaConf's per-key resolver cache, so every read of a
    section reaches the resolver and the count is the number of resolutions.
    """

    name = "count"

    def __init__(self, values: dict[str, str]) -> None:
        self.values = values
        self.calls: Counter[str] = Counter()

    def resolve(self, key: str, *, _root_: object = None) -> object:
        del _root_
        self.calls[key] += 1
        return self.values[key]


class TestStoreCatalog:
    def test_the_api_builds_its_catalog_once_and_binds_that_one(
        self, fixture_project: ProjectFactory
    ) -> None:
        with CallCounter(StoreCatalog.__init__.__code__) as constructions:
            project = Project.load(fixture_project("catalog_api"), environment="test")
            application = project.compose(FastAPIRuntime())
            resolved = application.kernel.container.resolve(StoreCatalog)
            catalog = project.catalog

        assert len(constructions.receivers) == 1
        assert resolved is catalog is constructions.receivers[0]

    def test_the_worker_builds_its_catalog_once_and_binds_that_one(
        self, store_worker_project: StoreWorkerProject
    ) -> None:
        with CallCounter(StoreCatalog.__init__.__code__) as constructions:
            project = store_worker_project(
                {DEFAULT_STORE: {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"}}
            )
            application = project.compose(CeleryRuntime())
            resolved = application.kernel.container.resolve(StoreCatalog)
            catalog = project.catalog

        assert len(constructions.receivers) == 1
        assert resolved is catalog is constructions.receivers[0]

    def test_a_connection_only_default_store_fails_the_composition(
        self, store_worker_project: StoreWorkerProject
    ) -> None:
        project = store_worker_project(
            {DEFAULT_STORE: {"backend": "clickhouse", "url": "clickhouse://ch"}}
        )

        adapter = CeleryRuntime()
        with pytest.raises(ConfigError, match=r"stores\.default\.backend is 'clickhouse'"):
            project.compose(adapter)

    @pytest.mark.parametrize(
        ("archive", "message"),
        [
            ({}, r"model ArchivedRecord needs stores\.archive, which is not declared"),
            (
                {"backend": "clickhouse", "url": "clickhouse://ch"},
                "ArchivedRecord belongs to store 'archive', a connection-only clickhouse "
                "store that serves no model",
            ),
            (
                {"backend": "s3", "bucket": "archive"},
                "ArchivedRecord belongs to store 'archive', a connection-only s3 "
                "store that serves no model",
            ),
        ],
        ids=("undeclared", "clickhouse", "s3"),
    )
    def test_catalog_refuses_generated_crud_before_graph_analysis(
        self,
        generated_catalog_project: Callable[[Mapping[str, object]], Project],
        archive: Mapping[str, object],
        message: str,
    ) -> None:
        project = generated_catalog_project(archive)

        with pytest.raises(ConfigError, match=message):
            project.compose(FastAPIRuntime())

    def test_a_sqlalchemy_store_resolves_its_section_once_per_composition(
        self, fixture_project: ProjectFactory
    ) -> None:
        counter = _CountingResolver({"url": "sqlite+aiosqlite:///"})
        path = fixture_project(
            "resolved_sqlalchemy", store={"backend": "sqlalchemy", "url": "${count:url}"}
        )

        Project.load(path, environment="test", resolvers=[counter]).compose(FastAPIRuntime())

        assert counter.calls == Counter({"url": 1})

    def test_a_mongo_store_resolves_its_section_once_per_composition(
        self,
        fixture_project: ProjectFactory,
        installed: InstalledEntryPoints,
    ) -> None:
        client = FakeMongoClient()
        mongo_entry = LoadedEntryPoint(
            "mongo", PLUGIN_ENTRY_POINT_GROUP, functools.partial(FakeClientMongoStorePlugin, client)
        )
        counter = _CountingResolver({"url": "mongodb://localhost:27017", "database": "demo"})
        path = fixture_project(
            "resolved_mongo",
            store={"backend": "mongo", "url": "${count:url}", "database": "${count:database}"},
            id_field=UUID4_ID_FIELD,
        )

        installed = installed.with_entries(mongo_entry)
        project = Project.load(path, environment="test", resolvers=[counter], installed=installed)
        project.compose(FastAPIRuntime())

        assert counter.calls == Counter({"url": 1, "database": 1})

    def test_a_store_spec_resolves_once_for_settings_and_decode(
        self,
        tmp_path: Path,
    ) -> None:
        path = tmp_path / "stores.yaml"
        path.write_text(
            "stores:\n  default:\n    backend: none\n    url: ${count:url}\n",
            encoding="utf-8",
        )
        counter = _CountingResolver({"url": "u"})
        ctx = ConfigContext.from_yaml(str(path), resolvers=[counter])
        spec = catalog_of(ctx).specs[DEFAULT_STORE]

        settings = spec.section()
        settings["url"] = "changed"

        assert spec.decode(dict) == {"url": "u"}
        assert counter.calls == Counter({"url": 1})
