"""The Polars provider must load and wire without ``pymongo`` installed."""

from __future__ import annotations

import subprocess
import sys
import textwrap
from pathlib import Path

import pytest

from loom.core.connections import MongoConnection
from loom.core.model.redaction import Dsn
from loom.core.plugins.optional import MissingExtraError
from loom.etl.storage._config import StorageConfig, StorageDefaults, TablePathConfig
from tests.helpers.extras import MONGO_ISLAND, without_extra


class TestOptionalMongoProvider:
    def test_provider_imports_with_pymongo_hidden(self, tmp_path: Path) -> None:
        script = textwrap.dedent(
            f"""
            import sys

            sys.modules["pymongo"] = None
            from loom.core.model.redaction import Dsn
            from loom.etl.engines.polars.engine import PolarsETLEngine
            from loom.etl.storage._config import StorageConfig, StorageDefaults, TablePathConfig

            config = StorageConfig(
                engine="polars",
                defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn({str(tmp_path)!r}))),
            )
            reader, writer = PolarsETLEngine().for_run(config).io()
            print(type(reader).__name__, type(writer).__name__)
            """
        )

        result = subprocess.run(
            [sys.executable, "-c", script],
            capture_output=True,
            text=True,
            check=False,
        )

        assert result.returncode == 0, result.stderr
        assert result.stdout.split() == ["PolarsSourceReader", "PolarsTargetWriter"]

    def test_mongo_source_without_pymongo_names_the_extra(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        from loom.etl.engines.polars.engine import PolarsETLEngine

        without_extra(monkeypatch, ["pymongo"], [MONGO_ISLAND])
        config = StorageConfig(
            engine="polars",
            defaults=StorageDefaults(table_path=TablePathConfig(uri=Dsn(str(tmp_path)))),
            mongo=MongoConnection(url=Dsn("mongodb://localhost:27017"), database="app"),
        )

        provider = PolarsETLEngine()
        backends = provider.for_run(config)

        with pytest.raises(MissingExtraError, match="needs the 'mongo' extra") as raised:
            backends.io()

        assert raised.value.extra == "mongo"
