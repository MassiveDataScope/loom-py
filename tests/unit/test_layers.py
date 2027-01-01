"""Each layer imports only the layers inside it (ADR 0006).

The check reads the source, so an import inside a function counts; one under
``if TYPE_CHECKING:`` loads nothing and does not. Two tests complement it at
run time, catching what a module pulls in transitively:
``tests/unit/test_core_transport_containment.py`` for ``loom.core`` and
``tests/unit/composition/test_boundary.py`` for ``loom.composition``.
"""

from __future__ import annotations

import ast
import sys
from functools import cache
from pathlib import Path

import pytest

from tests.helpers.imports import imported_modules
from tests.helpers.source_tree import parsed, source_files

_SRC = Path(__file__).resolve().parents[2] / "src"

_HTTP_FRAMEWORK_FREE = sorted(
    f"loom.http.{entry.stem}"
    for entry in (_SRC / "loom" / "http").iterdir()
    if entry.name not in {"__init__.py", "fastapi"}
    and (entry.suffix == ".py" or (entry / "__init__.py").is_file())
)
"""Every ``loom.http`` module and package outside ``fastapi/``, named from the files."""

_FASTAPI = _SRC / "loom" / "http" / "fastapi"

_FASTAPI_ROOT = sorted(entry.stem for entry in _FASTAPI.glob("*.py") if entry.name != "__init__.py")
"""Every shared module at the ``loom.http.fastapi`` root, named from the files."""

_FASTAPI_ROOT_EDGES: dict[str, tuple[str, ...]] = {
    "runtime": (
        "loom.http.fastapi._a2a.server",
        "loom.http.fastapi._agents.endpoints",
        "loom.http.fastapi._auth.wiring",
        "loom.http.fastapi._rest.openapi",
        "loom.http.fastapi._rest.router",
        "loom.http.fastapi._sql.endpoints",
        "loom.http.fastapi._sql.exposure",
    ),
}
"""The surface modules a root module may import: runtime mounts them."""

_FASTAPI_FOLDER_EDGES: dict[str, tuple[str, ...]] = {
    "_auth": (),
    "_rest": ("loom.http.fastapi._response",),
    "_sql": ("loom.http.fastapi._response", "loom.http.fastapi._auth.wiring"),
    "_agents": (
        "loom.http.fastapi._response",
        "loom.http.fastapi._auth.wiring",
        "loom.http.fastapi._sse",
    ),
    "_a2a": (
        "loom.http.fastapi._agents.response",
        "loom.http.fastapi._agents.transport",
        "loom.http.fastapi._auth.wiring",
        "loom.http.fastapi._sse",
    ),
}
"""What each ``loom.http.fastapi`` folder may import from the rest of the adapter."""


# layer → (packages it must not import at run time, modules allowed inside them).
_RULES: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    # The core composes nothing: the composition root, transports, store and connection adapters sit
    # outside it.
    "loom.core": (
        (
            "loom.composition",
            "loom.http",
            "loom.rest",
            "loom.celery",
            "loom.ai",
            "loom.serverless",
            "loom.jobs",
            "loom.stores",
            "loom.connections",
            "loom.etl",
            "loom.streaming",
            "sqlalchemy",
            "polars",
            "pyspark",
            "deltalake",
            "pyarrow",
            "adbc_driver_manager",
        ),
        (),
    ),
    # The column vocabulary is a leaf: stdlib, msgspec and loom.core.errors, nothing else.
    "loom.core.model.types": (("loom",), ("loom.core.errors", "loom.core.model.types")),
    # The frame vocabulary translates models without reading an engine or a store.
    "loom.etl.schema": (
        (
            "loom.etl.declarative",
            "loom.etl.engines",
            "loom.etl.compiler",
            "loom.stores",
            "sqlalchemy",
            "polars",
            "pyspark",
            "deltalake",
        ),
        (),
    ),
    # An engine reads no other engine's runtime.
    "loom.etl.engines.polars": (("pyspark",), ()),
    "loom.etl.engines.spark": (("polars",), ()),
    # No transport but the JobService adapter and the ones app.entry selects, lazily.
    "loom.composition": (
        (
            "fastapi",
            "starlette",
            "celery",
            "loom.http",
            "loom.rest",
            "loom.celery",
            "loom.serverless",
        ),
        (
            "loom.celery.service",
            "loom.celery.config",
            "loom.http.fastapi.runtime",
            "loom.serverless.aws.lambda_.handler",
        ),
    ),
    "loom.composition._ai": (("loom.ai",), ()),
    # The acting identity sits under everything that acts: it reads no execution (spec 011, T09a).
    "loom.core.identity": (
        (
            "loom.core.execution",
            "loom.core.engine",
            "loom.core.di",
            "loom.core.use_case",
            "loom.core.stores.uow",
            "opentelemetry",
        ),
        (),
    ),
    # The execution context sits under the container, the engine and the use cases (spec 011).
    "loom.core.execution": (
        ("loom.core.di", "loom.core.engine", "loom.core.use_case", "loom.ai"),
        (),
    ),
    # The container reads keys through an injected classifier, never the packages above it.
    "loom.core.di": (
        ("loom.core.stores", "loom.core.use_case", "loom.ai"),
        (),
    ),
    "loom.core.engine": (("loom.core.observability", "opentelemetry"), ()),
    "loom.rest": (("loom.serverless",), ()),
    # The HTTP root says what HTTP is: no framework, no surface, no composition.
    **dict.fromkeys(
        _HTTP_FRAMEWORK_FREE,
        (
            (
                "fastapi",
                "starlette",
                "pydantic",
                "loom.rest",
                "loom.ai",
                "loom.composition",
                "loom.http.fastapi",
            ),
            (),
        ),
    ),
    # The adapter root shares pieces; only the runtime reaches into the surfaces it mounts.
    **{
        f"loom.http.fastapi.{module}": (
            (*(f"loom.http.fastapi.{folder}" for folder in _FASTAPI_FOLDER_EDGES), "fasta2a"),
            _FASTAPI_ROOT_EDGES.get(module, ()),
        )
        for module in _FASTAPI_ROOT
    },
    # Each adapter folder imports the others only through today's edges; only a2a loads fasta2a.
    **{
        f"loom.http.fastapi.{folder}": (
            ("loom.http.fastapi", *(() if folder == "_a2a" else ("fasta2a",))),
            (f"loom.http.fastapi.{folder}", *edges),
        )
        for folder, edges in _FASTAPI_FOLDER_EDGES.items()
    },
    # The agent run endpoints know nothing of A2A; only the publication mounts it, lazily.
    **dict.fromkeys(
        (
            "loom.http.fastapi._agents.endpoints",
            "loom.http.fastapi._agents.response",
            "loom.http.fastapi._agents.streaming",
        ),
        (("loom.http.fastapi._a2a",), ()),
    ),
    # The agent pillar is served by the adapter, never the other way round.
    "loom.ai": (("loom.rest", "loom.http.fastapi", "fasta2a", "fastapi", "starlette"), ()),
    # A job transport raises its own errors; the composition root maps them.
    "loom.jobs": (("loom.composition",), ()),
    # loom-devtools builds on the kernel; the kernel reaches it only through the CLI entry points.
    "loom": (("loom_devtools",), ()),
}


def _module_of(path: Path) -> tuple[str, str]:
    """Return the dotted module of *path* and the package its relative imports start from."""
    parts = list(path.relative_to(_SRC).with_suffix("").parts)
    if parts[-1] == "__init__":
        parts.pop()
        return ".".join(parts), ".".join(parts)
    return ".".join(parts), ".".join(parts[:-1])


def _within(module: str, package: str) -> bool:
    return module == package or module.startswith(package + ".")


def _layer_files(layer: str) -> list[Path]:
    """The source files of *layer*, a package or a single module."""
    location = _SRC / Path(*layer.split("."))
    if location.is_dir():
        return sorted(location.rglob("*.py"))
    return [location.with_suffix(".py")] if location.with_suffix(".py").is_file() else []


class TestLayerImports:
    @pytest.mark.parametrize(("layer", "rule"), _RULES.items(), ids=list(_RULES))
    def test_a_layer_imports_nothing_outside_it(
        self, layer: str, rule: tuple[tuple[str, ...], tuple[str, ...]]
    ) -> None:
        forbidden, allowed = rule
        offenders = []
        files = _layer_files(layer)
        assert files, f"{layer} matches no source file"
        for path in files:
            module, package = _module_of(path)
            tree = parsed(path)
            for imported in sorted(imported_modules(tree, package=package)):
                if any(_within(imported, banned) for banned in forbidden) and not any(
                    _within(imported, kept) for kept in allowed
                ):
                    offenders.append(f"{module} imports {imported}")

        assert offenders == []

    def test_the_column_vocabulary_imports_only_stdlib_msgspec_and_core_errors(self) -> None:
        kept = ("msgspec", "loom.core.errors", "loom.core.model.types")
        offenders = []
        for path in _layer_files("loom.core.model.types"):
            module, package = _module_of(path)
            for imported in sorted(imported_modules(parsed(path), package=package)):
                outside = imported.split(".")[0] not in sys.stdlib_module_names
                if outside and not any(_within(imported, name) for name in kept):
                    offenders.append(f"{module} imports {imported}")

        assert offenders == []

    def test_the_check_sees_function_local_and_relative_imports(self) -> None:
        sample = ast.parse(
            "from typing import TYPE_CHECKING\n"
            "if TYPE_CHECKING:\n"
            "    from loom.rest.model import RestInterface\n"
            "def build():\n"
            "    from loom.celery.service import CeleryJobTransport\n"
            "from ..rest import errors\n"
            "from . import sibling\n"
            "from loom import composition\n"
        )

        assert imported_modules(sample, package="loom.core.engine") == {
            "typing",
            "typing.TYPE_CHECKING",
            "loom.celery.service",
            "loom.celery.service.CeleryJobTransport",
            "loom.core.rest",
            "loom.core.rest.errors",
            "loom.core.engine",
            "loom.core.engine.sibling",
            "loom",
            "loom.composition",
        }


class TestFrameworkImporters:
    @pytest.mark.parametrize(
        ("frameworks", "adapter", "named"),
        [
            pytest.param(
                ("fastapi", "starlette"),
                "loom.http.fastapi",
                [
                    "loom.serverless.aws.lambda_.triggers.http",
                    "loom.testing.api_client",
                    "loom.testing.http_harness",
                ],
                id="fastapi",
            ),
            pytest.param(("fasta2a",), "loom.http.fastapi._a2a", [], id="fasta2a"),
        ],
        ids=["fastapi", "fasta2a"],
    )
    def test_outside_its_adapter_only_the_named_modules_import_a_framework(
        self, frameworks: tuple[str, ...], adapter: str, named: list[str]
    ) -> None:
        importers = []
        for path in source_files():
            module, package = _module_of(path)
            imported = imported_modules(parsed(path), package=package)
            if not _within(module, adapter) and any(
                _within(name, framework) for name in imported for framework in frameworks
            ):
                importers.append(module)

        assert importers == named


_NAMED_TRANSPORTS = ("loom.http", "loom.rest", "loom.serverless")


def _imported_by_name(tree: ast.AST) -> list[str]:
    """The string literals *tree* passes to ``importlib.import_module`` or ``import_module``."""
    names = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not node.args:
            continue
        function = node.func
        called = (
            function.attr if isinstance(function, ast.Attribute) else getattr(function, "id", "")
        )
        argument = node.args[0]
        if (
            called == "import_module"
            and isinstance(argument, ast.Constant)
            and isinstance(argument.value, str)
        ):
            names.append(argument.value)
    return names


class TestImportByName:
    def test_the_composition_names_no_transport_in_an_import_by_name(self) -> None:
        offenders = [
            f"{path.relative_to(_SRC)} imports {name} by name"
            for path in sorted((_SRC / "loom" / "composition").rglob("*.py"))
            for name in _imported_by_name(parsed(path))
            if any(_within(name, transport) for transport in _NAMED_TRANSPORTS)
        ]

        assert offenders == []

    def test_the_import_by_name_check_sees_both_call_forms(self) -> None:
        sample = ast.parse(
            "import importlib\n"
            "importlib.import_module('loom.rest')\n"
            "import_module('loom.serverless.x')\n"
            "importlib.import_module(name)\n"
        )

        assert _imported_by_name(sample) == ["loom.rest", "loom.serverless.x"]


# Who may write the acting identity (spec 011, T09a): transports install it,
# work fixes it, and only the modules that touch each name may name it, matched
# exactly (a package entry is its ``__init__``, a re-export). ``_log`` is not
# fenced: it is the module-local logger's name in many modules.
_IDENTITY, _IDENTITY_CONTEXT = "loom.core.identity", "loom.core.identity.context"
_EXECUTION = "loom.core.execution.context"
_WRITERS: dict[str, tuple[str, ...]] = {
    "as_transport_caller": (
        _IDENTITY,
        _IDENTITY_CONTEXT,
        "loom.http.auth.middleware",
    ),
    "pinned_for": (_IDENTITY_CONTEXT, _EXECUTION),
    "enter": (
        "loom.core.execution",
        _EXECUTION,
        "loom.core.engine.executor",
    ),
    "limit_delegation_to": (
        _IDENTITY,
        _IDENTITY_CONTEXT,
        "loom.composition.phases",
    ),
    "_max_delegation_seconds": (_IDENTITY_CONTEXT,),
    "_acting": (_IDENTITY_CONTEXT, _EXECUTION),
    "_NO_EXECUTION_ACTING": (_EXECUTION,),
    "_CLOSED_CONTEXT_ACTING": (_EXECUTION,),
}


def _read_names(tree: ast.AST) -> frozenset[str]:
    """Every name *tree* reads, as a name or an attribute, or imports under any alias."""
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
    return frozenset(names)


@cache
def _names_in(path: Path) -> frozenset[str]:
    return _read_names(parsed(path))


class TestIdentityWriters:
    @pytest.mark.parametrize(("writer", "allowed"), _WRITERS.items(), ids=list(_WRITERS))
    def test_only_the_allowed_modules_write_the_acting_identity(
        self, writer: str, allowed: tuple[str, ...]
    ) -> None:
        offenders = []
        for path in source_files():
            module, _ = _module_of(path)
            if module not in allowed and writer in _names_in(path):
                offenders.append(module)

        assert offenders == []

    @pytest.mark.parametrize(
        "source",
        [
            "with IdentityContext.as_transport_caller(a): pass",
            "with identity.IdentityContext.as_transport_caller(a): pass",
            "install = IdentityContext.as_transport_caller",
        ],
        ids=[
            "class-method",
            "qualified-class-method",
            "attribute-load",
        ],
    )
    def test_the_check_sees_every_way_to_reach_a_writer(self, source: str) -> None:
        assert "as_transport_caller" in _read_names(ast.parse(source))

    def test_the_check_allows_reading_the_context(self) -> None:
        assert "as_transport_caller" not in _read_names(
            ast.parse("from loom.core.identity import IdentityContext\nIdentityContext.current()")
        )


class TestCoreNamesNoStoreIsland:
    @staticmethod
    def _islands(tree: ast.AST) -> list[str]:
        """Every string literal passed as the island of an ``import_optional`` call in *tree*."""
        islands: list[str] = []
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call) or not node.args:
                continue
            callee = node.func
            name = callee.attr if isinstance(callee, ast.Attribute) else getattr(callee, "id", None)
            island = node.args[0]
            if name == "import_optional" and isinstance(island, ast.Constant):
                islands.append(str(island.value))
        return islands

    def test_no_core_module_loads_a_store_adapter_by_name(self) -> None:
        offenders = []
        for path in sorted((_SRC / "loom" / "core").rglob("*.py")):
            module, _ = _module_of(path)
            offenders.extend(
                f"{module} loads {island}"
                for island in self._islands(parsed(path))
                if _within(island, "loom.stores")
            )

        assert offenders == []

    @pytest.mark.parametrize(
        "source",
        [
            'import_optional("loom.stores.clickhouse", extra="clickhouse")',
            'optional.import_optional("loom.stores.mongo", extra="mongo")',
        ],
        ids=["plain-call", "qualified-call"],
    )
    def test_the_check_sees_the_island_literal(self, source: str) -> None:
        assert self._islands(ast.parse(source))[0].startswith("loom.stores.")

    def test_the_check_ignores_a_computed_island(self) -> None:
        assert self._islands(ast.parse('import_optional(name, extra="x")')) == []
