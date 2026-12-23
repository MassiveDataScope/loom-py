"""Connection settings import no driver; a driver is imported only by its island.

The contracts of :mod:`loom.core.connections` are read by every layer, so
importing them must load no SDK. The import check runs in a clean
interpreter, since the pytest process has already imported the drivers for
other suites. The source check walks the tree: a driver SDK appears in an
``import`` only inside the modules allowed to hold it (the island rule of
``docs/architecture/clean-architecture.md``). An import under
``if TYPE_CHECKING:`` loads nothing at run time, so a loader naming the
driver's types in its Protocol is no island.
"""

from __future__ import annotations

import ast
import json
import os
import subprocess
import sys
from pathlib import Path

from tests.helpers.imports import imported_roots
from tests.helpers.source_tree import parsed

_SRC = Path(__file__).resolve().parents[2] / "src"

_SDKS = ("boto3", "botocore", "clickhouse_connect", "pymongo")

_CORE_DRIVERS = ("sqlalchemy", *_SDKS, "motor")

_CORE_CLIENT_ISLANDS = frozenset(
    {
        "loom.connections.aws.client",
        "loom.connections.mongo.client",
        "loom.connections.clickhouse.client",
    }
)

_CORE_WEIGHT_SCRIPT = """
import importlib
import json
import sys

drivers = tuple(sys.argv[1].split(","))
first_loaded = {}
for name in sys.argv[2:]:
    importlib.import_module(name)
    for loaded in sys.modules:
        root = loaded.split(".")[0]
        if root in drivers:
            first_loaded.setdefault(root, name)
print(json.dumps(first_loaded))
"""

_SCRIPT = """
import json
import sys

import loom.core.connections
import loom.core.connections.aws
import loom.core.connections.aws.config
import loom.connections.aws.loader
import loom.core.connections.clickhouse
import loom.core.connections.clickhouse.config
import loom.connections.clickhouse.loader
import loom.core.connections.mongo
import loom.core.connections.mongo.config
import loom.connections.mongo.loader
import loom.etl.deployment

sdks = {sdks!r}
print(json.dumps(sorted(
    name for name in sys.modules
    if any(name == root or name.startswith(root + ".") for root in sdks)
)))
""".replace("{sdks!r}", repr(_SDKS))

# The exact modules allowed to import a driver SDK, under src/loom. A new
# module importing one is either a new island, named here on purpose, or a
# leak this test catches.
_ISLANDS: dict[str, frozenset[str]] = {
    "boto3": frozenset(
        {
            "connections/aws/client.py",
            "stores/dynamodb/repository.py",  # item serializers, conditions
            "etl/engines/polars/sources/_dynamodb_items.py",  # item deserializers
            "etl/engines/polars/sources/_dynamodb_predicate.py",  # condition builders
        }
    ),
    "botocore": frozenset(
        {
            "connections/aws/client.py",
            "stores/dynamodb/repository.py",  # error types
            "prefect/notify/_sns.py",  # error types
            "testing/_moto.py",  # the response of a request nobody answered
        }
    ),
    "clickhouse_connect": frozenset(
        {
            "connections/clickhouse/client.py",
            "stores/clickhouse/_client.py",  # error types, multi-role transport
        }
    ),
    "pymongo": frozenset(
        {
            "connections/mongo/client.py",
            "stores/mongo/plugin.py",  # client type of the backend
            "stores/mongo/repository.py",  # results, errors
            "stores/mongo/uow.py",  # sessions
            "streaming/mongo/_bytewax_source.py",  # change-stream errors
        }
    ),
}


def _core_module_names() -> list[str]:
    core = _SRC / "loom" / "core"
    names = []
    for path in sorted(core.rglob("*.py")):
        parts = list(path.relative_to(_SRC).with_suffix("").parts)
        if parts[-1] == "__init__":
            parts.pop()
        names.append(".".join(parts))
    return names


class TestCoreImportWeight:
    def test_importing_every_core_module_loads_no_driver(self) -> None:
        """Each driver maps to the first ``loom.core`` module that loaded it."""
        result = subprocess.run(
            [
                sys.executable,
                "-I",
                "-c",
                _CORE_WEIGHT_SCRIPT,
                ",".join(_CORE_DRIVERS),
                *_core_module_names(),
            ],
            capture_output=True,
            text=True,
            check=False,
        )

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout.splitlines()[-1]) == {}


class TestCoreImportsNoDriver:
    def test_no_core_module_imports_a_driver(self) -> None:
        """A driver is an adapter's: nothing under ``loom.core`` imports one, even lazily."""
        offenders = [
            f"{path.relative_to(_SRC).as_posix()} imports {driver}"
            for path in sorted((_SRC / "loom" / "core").rglob("*.py"))
            for driver in sorted(imported_roots(parsed(path)) & set(_CORE_DRIVERS))
        ]

        assert offenders == []


class TestConnectionsContainment:
    def test_importing_the_connection_contracts_loads_no_sdk(self) -> None:
        result = subprocess.run(
            # Not -I: it ignores PYTHONPATH, and the check must run against this tree.
            [sys.executable, "-s", "-c", _SCRIPT],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout.splitlines()[-1]) == []

    def test_a_driver_sdk_is_imported_only_by_its_islands(self) -> None:
        """Static imports only; a dynamic ``importlib`` load is what the island rule forbids."""
        offenders = []
        for path in sorted((_SRC / "loom").rglob("*.py")):
            relative = path.relative_to(_SRC / "loom").as_posix()
            for sdk in imported_roots(parsed(path)) & set(_ISLANDS):
                if relative not in _ISLANDS[sdk]:
                    offenders.append(f"{relative} imports {sdk}")

        assert offenders == []

    def test_the_import_check_skips_type_only_imports(self) -> None:
        sample = ast.parse(
            "from typing import TYPE_CHECKING\n"
            "import typing\n"
            "if TYPE_CHECKING:\n"
            "    import pymongo\n"
            "if typing.TYPE_CHECKING:\n"
            "    import boto3\n"
            "else:\n"
            "    import botocore\n"
            "import clickhouse_connect\n"
        )

        assert imported_roots(sample) == {"typing", "botocore", "clickhouse_connect"}

    def test_reading_configuration_loads_no_persistence_layer(self) -> None:
        """The resolvers name a connection type; that must not pull persistence into config."""
        script = (
            "import json, sys\n"
            "import loom.core.config\n"
            "print(json.dumps(sorted(m for m in sys.modules if m.startswith("
            "('loom.core.stores', 'loom.core.stores.uow', 'loom.core.di')))))\n"
        )
        result = subprocess.run(
            [sys.executable, "-s", "-c", script],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout.splitlines()[-1]) == []
