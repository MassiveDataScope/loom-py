"""PublicApi: the public symbols of a loom-py checkout, read with ast."""

from __future__ import annotations

import ast
import sys
import textwrap
import tomllib
from collections.abc import Iterator, Sequence
from importlib.metadata import packages_distributions
from pathlib import Path

import pytest

from loom_devtools.index_build.public_api import (
    DOCSTRING_LIMIT,
    FALLBACK_EXTRAS,
    VARIABLE_SIGNATURE_LIMIT,
    ExtraDeclarations,
    PublicApi,
    PublicSymbol,
    SymbolKind,
)
from loom_devtools.index_build.source import LoomSource, SourceModule

REPOSITORY = Path(__file__).resolve().parents[3]


class _Checkout:
    """A throwaway checkout: a ``src/loom`` tree written module by module."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def write(self, relative: str, source: str = "") -> None:
        path = self.root / "src" / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(textwrap.dedent(source), encoding="utf-8")

    def symbols(self) -> dict[str, PublicSymbol]:
        return {symbol.qualified_name: symbol for symbol in PublicApi.read(self.root).symbols}


@pytest.fixture
def checkout(tmp_path: Path) -> _Checkout:
    """An empty ``loom`` package."""
    checkout = _Checkout(tmp_path)
    checkout.write("loom/__init__.py")
    return checkout


class _ThirdPartyImports:
    """The third-party modules a loom module imports at run time, outside loom's core.

    Core means a module that a distribution of ``[project] dependencies`` of the
    root pyproject installs, as this environment's metadata maps it; a module no
    installed distribution provides counts as third party. Only statements at
    module level and in top-level ``if`` bodies are read, not ``if TYPE_CHECKING:``
    ones, nor imports inside ``try`` blocks or functions.
    """

    def __init__(self, source: LoomSource) -> None:
        pyproject = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
        core = {
            _distribution_key(requirement) for requirement in pyproject["project"]["dependencies"]
        }
        self._core_modules = {
            module
            for module, distributions in packages_distributions().items()
            if any(_distribution_key(name) in core for name in distributions)
        }
        self._source = source

    def reached_from(self, package: SourceModule) -> set[str]:
        """What *package* imports, and what the loom modules it imports import: one level."""
        found: set[str] = set()
        for imported in self._runtime_imports(package):
            if imported == "loom" or imported.startswith("loom."):
                module = self._source.module(imported)
                found |= set() if module is None else self._third_party(module)
            elif self._is_third_party(imported):
                found.add(imported.partition(".")[0])
        return found

    def _third_party(self, module: SourceModule) -> set[str]:
        return {
            imported.partition(".")[0]
            for imported in self._runtime_imports(module)
            if self._is_third_party(imported)
        }

    def _is_third_party(self, imported: str) -> bool:
        top = imported.partition(".")[0]
        loom_or_standard = top == "loom" or top in sys.stdlib_module_names
        return not loom_or_standard and top not in self._core_modules

    def _runtime_imports(self, module: SourceModule) -> Iterator[str]:
        for statement in _runtime_statements(module.tree.body):
            match statement:
                case ast.Import(names=aliases):
                    yield from (alias.name for alias in aliases)
                case ast.ImportFrom(names=[first, *_] as aliases):
                    imported, _name = module.imports[first.asname or first.name]
                    yield imported
                    yield from (f"{imported}.{alias.name}" for alias in aliases)


def _runtime_statements(body: Sequence[ast.stmt]) -> Iterator[ast.stmt]:
    for statement in body:
        if not isinstance(statement, ast.If):
            yield statement
            continue
        if "TYPE_CHECKING" not in ast.unparse(statement.test):
            yield from _runtime_statements(statement.body)
        yield from _runtime_statements(statement.orelse)


def _distribution_key(requirement: str) -> str:
    name = requirement.split(";")[0].split("[")[0]
    for separator in "<>=!~ ":
        name = name.split(separator)[0]
    return name.strip().lower().replace("_", "-")


@pytest.fixture(scope="module")
def real_api() -> dict[str, PublicSymbol]:
    """The public API of this repository's ``src/loom``."""
    return {symbol.qualified_name: symbol for symbol in PublicApi.read(REPOSITORY).symbols}


class TestPublicApiCriteria:
    def test_keeps_public_definitions_of_every_kind(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/pkg/__init__.py",
            '''
            LIMIT: int = 3
            """How many."""


            class Box:
                """A box."""

                size: int = 1

                def __init__(self, size: int) -> None: ...

                def open(self, *, force: bool = False) -> str: ...


            async def pack(box: Box) -> None:
                """Pack it."""
            ''',
        )

        symbols = checkout.symbols()

        assert {name: symbol.kind for name, symbol in symbols.items()} == {
            "loom.pkg.LIMIT": SymbolKind.VARIABLE,
            "loom.pkg.Box": SymbolKind.CLASS,
            "loom.pkg.Box.size": SymbolKind.VARIABLE,
            "loom.pkg.Box.__init__": SymbolKind.METHOD,
            "loom.pkg.Box.open": SymbolKind.METHOD,
            "loom.pkg.pack": SymbolKind.FUNCTION,
        }

    def test_drops_private_names_dunders_and_private_path_segments(
        self, checkout: _Checkout
    ) -> None:
        checkout.write(
            "loom/pkg/mod.py",
            """
            _HIDDEN = 1
            __all__ = ["Shown"]


            class Shown:
                def __call__(self) -> None: ...

                def _helper(self) -> None: ...


            class _Hidden:
                def visible(self) -> None: ...


            def _private() -> None: ...
            """,
        )
        checkout.write("loom/pkg/_impl.py", "def exposed() -> None: ...\n")
        checkout.write("loom/_internal/__init__.py", "def exposed() -> None: ...\n")

        symbols = checkout.symbols()

        assert sorted(symbols) == ["loom.pkg.mod.Shown"]

    def test_drops_test_modules(self, checkout: _Checkout) -> None:
        checkout.write("loom/pkg/test_things.py", "def test_one() -> None: ...\n")
        checkout.write("loom/pkg/conftest.py", "def fixture() -> None: ...\n")
        checkout.write("loom/tests/helpers.py", "def helper() -> None: ...\n")

        symbols = checkout.symbols()

        assert symbols == {}

    def test_keeps_one_symbol_per_name_without_overload_stubs(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/mod.py",
            """
            from typing import overload


            @overload
            def parse(text: str) -> str: ...
            @overload
            def parse(text: bytes) -> bytes: ...
            def parse(text: str | bytes) -> str | bytes: ...


            class Item:
                @property
                def name(self) -> str: ...

                @name.setter
                def name(self, value: str) -> None: ...
            """,
        )

        symbols = checkout.symbols()

        assert (symbols["loom.mod.parse"].signature, symbols["loom.mod.Item.name"].signature) == (
            "def parse(text: str | bytes) -> str | bytes",
            "def name(self) -> str",
        )


class TestPublicApiDescriptions:
    def test_rebuilds_signatures_from_the_source(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/mod.py",
            """
            from typing import Final


            class Store(Base, metaclass=Meta):
                async def fetch(self, key: str, /, *keys: str, wait: float = 1.0) -> bytes: ...


            NAME: Final = "store"
            """,
        )

        symbols = checkout.symbols()

        assert [symbols[name].signature for name in sorted(symbols)] == [
            "NAME: Final = 'store'",
            "class Store(Base, metaclass=Meta)",
            "async def fetch(self, key: str, /, *keys: str, wait: float=1.0) -> bytes",
        ]

    def test_reads_attribute_docstrings_and_truncates_long_ones(self, checkout: _Checkout) -> None:
        long_text = "x" * (DOCSTRING_LIMIT + 50)
        checkout.write(
            "loom/mod.py",
            f'''
            LIMIT = 3
            """Upper bound."""


            def long() -> None:
                """{long_text}"""
            ''',
        )

        symbols = checkout.symbols()

        assert (symbols["loom.mod.LIMIT"].docstring, symbols["loom.mod.long"].docstring) == (
            "Upper bound.",
            long_text[:DOCSTRING_LIMIT],
        )

    def test_truncates_the_value_of_a_long_variable(self, checkout: _Checkout) -> None:
        checkout.write("loom/mod.py", f"TABLE = {list(range(500))}\n")

        symbols = checkout.symbols()

        assert len(symbols["loom.mod.TABLE"].signature) == VARIABLE_SIGNATURE_LIMIT

    def test_names_the_module_of_each_symbol(self, checkout: _Checkout) -> None:
        checkout.write("loom/pkg/__init__.py", "def top() -> None: ...\n")
        checkout.write("loom/pkg/mod.py", "class Leaf:\n    def grow(self) -> None: ...\n")

        symbols = checkout.symbols()

        assert {name: symbol.module for name, symbol in symbols.items()} == {
            "loom.pkg.top": "loom.pkg",
            "loom.pkg.mod.Leaf": "loom.pkg.mod",
            "loom.pkg.mod.Leaf.grow": "loom.pkg.mod",
        }


class TestRequiresExtra:
    def test_an_island_and_its_subpackages_require_the_declared_extra(
        self, checkout: _Checkout
    ) -> None:
        checkout.write(
            "loom/core/loader.py",
            """
            from loom.core.plugins.optional import import_optional

            _ISLAND = "loom.island"
            _EXTRA = "island-extra"


            def load() -> object:
                return import_optional(_ISLAND, extra=_EXTRA)
            """,
        )
        checkout.write("loom/island/__init__.py", "def top() -> None: ...\n")
        checkout.write("loom/island/deep/mod.py", "def deep() -> None: ...\n")
        checkout.write("loom/islander.py", "def neighbour() -> None: ...\n")

        symbols = checkout.symbols()

        assert {name: symbol.requires_extra for name, symbol in symbols.items()} == {
            "loom.core.loader.load": None,
            "loom.island.top": "island-extra",
            "loom.island.deep.mod.deep": "island-extra",
            "loom.islander.neighbour": None,
        }

    def test_resolves_an_imported_extra_and_the_longest_island_wins(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("loom/names.py", 'NARROW_EXTRA = "narrow"\n')
        checkout.write(
            "loom/loader.py",
            """
            from loom.core.plugins.optional import import_optional
            from loom.names import NARROW_EXTRA as EXTRA


            def load() -> None:
                import_optional("loom.wide", extra="wide")
                import_optional("loom.wide.narrow", extra=EXTRA)
            """,
        )
        checkout.write("loom/wide/narrow/mod.py", "def narrow() -> None: ...\n")
        checkout.write("loom/wide/other.py", "def other() -> None: ...\n")

        symbols = checkout.symbols()

        assert (
            symbols["loom.wide.narrow.mod.narrow"].requires_extra,
            symbols["loom.wide.other.other"].requires_extra,
        ) == ("narrow", "wide")

    def test_refuses_an_island_declared_with_two_extras(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/loader.py",
            """
            def load() -> None:
                import_optional("loom.island", extra="one")
                import_optional("loom.island", extra="two")
            """,
        )

        with pytest.raises(ValueError, match=r"loom\.island.*'one'.*'two'"):
            PublicApi.read(checkout.root)

    def test_the_fallback_table_covers_roots_without_a_declaration(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("loom/celery/runner.py", "def run() -> None: ...\n")

        symbols = checkout.symbols()

        assert symbols["loom.celery.runner.run"].requires_extra == FALLBACK_EXTRAS["loom.celery"]


class TestPublicApiReexports:
    def test_all_limits_the_reexports_of_a_module(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/pkg/_impl.py",
            """
            class Shown:
                def run(self) -> None: ...


            class Hidden: ...
            """,
        )
        checkout.write(
            "loom/pkg/__init__.py",
            """
            from ._impl import Hidden, Shown

            __all__ = ["Shown"]
            """,
        )

        symbols = checkout.symbols()

        assert {name: symbol.defined_in for name, symbol in symbols.items()} == {
            "loom.pkg.Shown": "loom.pkg._impl.Shown",
            "loom.pkg.Shown.run": "loom.pkg._impl.Shown.run",
        }

    def test_without_all_reexports_only_names_whose_definition_is_private(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("loom/pkg/_impl.py", 'class Engine:\n    """Runs."""\n')
        checkout.write("loom/other.py", "def helper() -> None: ...\n")
        checkout.write(
            "loom/pkg/__init__.py",
            """
            from typing import Final

            from loom.other import helper
            from ._impl import Engine as PublicEngine
            """,
        )

        symbols = checkout.symbols()

        assert {name: symbol.defined_in for name, symbol in symbols.items()} == {
            "loom.other.helper": "loom.other.helper",
            "loom.pkg.PublicEngine": "loom.pkg._impl.Engine",
        }

    def test_reexports_a_private_definition_under_its_public_alias(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("loom/pkg/_config.py", "def _load(path: str) -> None: ...\n")
        checkout.write(
            "loom/pkg/__init__.py",
            'from ._config import _load as load\n\n__all__ = ["load"]\n',
        )

        symbols = checkout.symbols()

        assert {name: symbol.signature for name, symbol in symbols.items()} == {
            "loom.pkg.load": "def _load(path: str) -> None",
        }

    def test_reads_exports_and_definitions_inside_top_level_ifs(self, checkout: _Checkout) -> None:
        checkout.write("loom/pkg/lazy.py", "class Lazy: ...\n")
        checkout.write(
            "loom/pkg/__init__.py",
            """
            import sys
            from typing import TYPE_CHECKING

            if TYPE_CHECKING:
                from loom.pkg.lazy import Lazy

            if sys.version_info >= (3, 12):
                def modern() -> None: ...
            else:
                def modern() -> None: ...

            __all__ = ["Lazy", "modern"]
            """,
        )

        symbols = checkout.symbols()

        assert {name: symbol.defined_in for name, symbol in symbols.items()} == {
            "loom.pkg.Lazy": "loom.pkg.lazy.Lazy",
            "loom.pkg.lazy.Lazy": "loom.pkg.lazy.Lazy",
            "loom.pkg.modern": "loom.pkg.modern",
        }

    def test_without_a_literal_all_reexports_only_runtime_private_definitions(
        self, checkout: _Checkout
    ) -> None:
        checkout.write("loom/pkg/_impl.py", "class Engine: ...\n\n\nclass Typed: ...\n")
        checkout.write("loom/other.py", "def helper() -> None: ...\n")
        checkout.write(
            "loom/pkg/__init__.py",
            """
            from typing import TYPE_CHECKING

            from loom.other import helper
            from ._impl import Engine

            if TYPE_CHECKING:
                from ._impl import Typed

            __all__ = [*_NAMES]
            """,
        )

        symbols = checkout.symbols()

        assert sorted(symbols) == ["loom.other.helper", "loom.pkg.Engine"]

    def test_a_reexport_requires_the_extra_of_its_exporter(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/core/loader.py",
            'def load() -> None:\n    import_optional("loom.island", extra="island-extra")\n',
        )
        checkout.write("loom/core/thing.py", "class Thing:\n    def use(self) -> None: ...\n")
        checkout.write(
            "loom/island/__init__.py",
            'from loom.core.thing import Thing\n\n__all__ = ["Thing"]\n',
        )

        symbols = checkout.symbols()

        assert {
            name: (symbol.requires_extra, symbol.definition_extra)
            for name, symbol in symbols.items()
            if "Thing" in name
        } == {
            "loom.core.thing.Thing": (None, None),
            "loom.core.thing.Thing.use": (None, None),
            "loom.island.Thing": ("island-extra", None),
            "loom.island.Thing.use": ("island-extra", None),
        }

    def test_a_reexport_describes_its_definition(self, checkout: _Checkout) -> None:
        checkout.write(
            "loom/core/loader.py",
            'def load() -> None:\n    import_optional("loom.island", extra="island-extra")\n',
        )
        checkout.write("loom/island/_engine.py", 'class Engine:\n    """Runs."""\n')
        checkout.write("loom/island/mid.py", "from loom.island._engine import Engine\n")
        checkout.write("loom/front.py", "from loom.island.mid import Engine\n")

        engine = checkout.symbols()["loom.front.Engine"]

        assert engine == PublicSymbol(
            qualified_name="loom.front.Engine",
            kind=SymbolKind.CLASS,
            module="loom.front",
            signature="class Engine",
            docstring="Runs.",
            requires_extra="island-extra",
            defined_in="loom.island._engine.Engine",
            definition_extra="island-extra",
        )


class TestPublicApiOnThisRepository:
    def test_reads_known_symbols(self, real_api: dict[str, PublicSymbol]) -> None:
        optional = real_api["loom.core.plugins.optional.import_optional"]

        assert (optional.kind, optional.module, optional.signature) == (
            SymbolKind.FUNCTION,
            "loom.core.plugins.optional",
            "def import_optional(module: str, *, extra: str) -> ModuleType",
        )

    @pytest.mark.parametrize(
        ("public_name", "defined_in"),
        [
            ("loom.etl.LineageConfig", "loom.etl.lineage._config.LineageConfig"),
            ("loom.streaming.ErrorEnvelope", "loom.streaming.core._errors.ErrorEnvelope"),
            ("loom.composition.SqlWiring", "loom.composition._sql.SqlWiring"),
            ("loom.prefect.load_flow_config", "loom.prefect._config._load_flow_config"),
        ],
        ids=["etl", "streaming", "composition", "private alias"],
    )
    def test_indexes_reexports_under_their_public_name(
        self, real_api: dict[str, PublicSymbol], public_name: str, defined_in: str
    ) -> None:
        assert real_api[public_name].defined_in == defined_in

    def test_indexes_the_lazy_and_aliased_exports_of_all(
        self, real_api: dict[str, PublicSymbol]
    ) -> None:
        lazy_exports = [
            "loom.testing.HttpTestHarness",
            "loom.testing.JwtTestAuth",
            "loom.testing.jwt_test_auth",
            "loom.testing.SampleFactory",
            "loom.testing.make",
            "loom.testing.LambdaTestClient",
            "loom.testing.LambdaWorker",
            "loom.testing.RepositoryIntegrationHarness",
            "loom.testing.ScenarioDict",
            "loom.testing.build_repository_harness",
            "loom.celery.create_app",
            "loom.celery.bootstrap_worker",
            "loom.celery.WorkerBootstrapResult",
            "loom.celery.CeleryJobTransport",
            "loom.serverless.aws.lambda_.LambdaRuntime",
            "loom.serverless.aws.lambda_.LambdaHandler",
            "loom.serverless.aws.lambda_.LambdaUnservedConfigError",
            "loom.serverless.aws.lambda_.S3Object",
            "loom.prefect.load_flow_config",
        ]

        missing = [name for name in lazy_exports if name not in real_api]

        assert missing == []

    def test_names_sharing_a_definition_describe_it_the_same_way(
        self, real_api: dict[str, PublicSymbol]
    ) -> None:
        descriptions: dict[str, set[tuple[object, ...]]] = {}
        for symbol in real_api.values():
            description = (
                symbol.kind,
                symbol.signature,
                symbol.docstring,
                symbol.definition_extra,
            )
            descriptions.setdefault(symbol.defined_in, set()).add(description)

        assert [name for name, found in descriptions.items() if len(found) > 1] == []

    def test_every_symbol_is_public(self, real_api: dict[str, PublicSymbol]) -> None:
        private = [
            name
            for name in real_api
            if any(part.startswith("_") and part != "__init__" for part in name.split("."))
        ]

        assert private == []

    def test_declared_and_fallback_extras_are_extras_of_the_root_pyproject(self) -> None:
        pyproject = tomllib.loads((REPOSITORY / "pyproject.toml").read_text(encoding="utf-8"))
        declared = ExtraDeclarations.read(LoomSource.read(REPOSITORY))

        fallback = {extra for extra in FALLBACK_EXTRAS.values() if extra is not None}
        used = {*declared.extras_by_island.values(), *fallback}

        assert used - set(pyproject["project"]["optional-dependencies"]) == set()

    def test_fallback_roots_have_no_declaration_of_their_own(self) -> None:
        declared = ExtraDeclarations.read(LoomSource.read(REPOSITORY))

        assert set(FALLBACK_EXTRAS) & set(declared.extras_by_island) == set()

    @pytest.mark.parametrize(
        ("qualified_name", "extra"),
        [
            ("loom.connections.aws.client.open_session", "aws"),
            ("loom.prometheus.scrape_response", "prometheus"),
            ("loom.core.checks.CHECK_ID", None),
            ("loom.etl.testing.loom_polars_runner", "etl-polars"),
            ("loom.ai.engines.pydantic_ai.extras.a2a.build_a2a_http_client", "ai-a2a"),
            ("loom.ai.engines.pydantic_ai.providers.bedrock.MODEL_CLASS", "ai-bedrock"),
            ("loom.ai.engines.pydantic_ai.extras.mcp.RequestHookAuth", None),
            ("loom.etl.LineageConfig", "etl-polars"),
            ("loom.etl.engines.spark.engine.SparkEtlEngine", "etl-spark"),
            ("loom.etl.OtelConfig", "etl-polars"),
            ("loom.core.config.observability.OtelConfig", None),
            ("loom.ai.execution.McpSession", "ai-pydantic"),
            ("loom.ai.abc.McpSession", None),
        ],
        ids=[
            "declared island",
            "declared package",
            "core",
            "etl testing",
            "a2a",
            "provider",
            "mcp",
            "etl root",
            "spark",
            "etl reexport",
            "its core definition",
            "ai execution reexport",
            "its ai definition",
        ],
    )
    def test_requires_the_extra_of_its_island(
        self, real_api: dict[str, PublicSymbol], qualified_name: str, extra: str | None
    ) -> None:
        assert real_api[qualified_name].requires_extra == extra

    def test_a_package_importing_a_non_core_distribution_requires_an_extra(self) -> None:
        source = LoomSource.read(REPOSITORY)
        extras = ExtraDeclarations.read(source)
        imports = _ThirdPartyImports(source)
        source_root = REPOSITORY / "src"
        package_names = {
            ".".join(path.parent.relative_to(source_root).parts)
            for path in (source_root / "loom").rglob("__init__.py")
        }
        packages = [m for m in source.modules if m.is_public and m.name in package_names]

        uncovered = {
            package.name: sorted(imports.reached_from(package))
            for package in packages
            if extras.extra_of(package.name) is None and imports.reached_from(package)
        }

        assert uncovered == {}
