"""PublicApi: the public symbols of a loom-py checkout, read with ``ast``.

Nothing here imports loom: the index is built in an environment without its
extras, so every fact comes from the source text of ``src/loom``.
"""

from __future__ import annotations

import ast
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from types import MappingProxyType
from typing import Final

from loom_devtools.index_build.source import (
    LoomSource,
    SourceModule,
    assigned_names,
    attribute_docstrings,
    is_public_name,
)

VARIABLE_SIGNATURE_LIMIT: Final = 300
"""Longest signature kept for a variable, whose value may be a large literal."""

FALLBACK_EXTRAS: Final[Mapping[str, str | None]] = MappingProxyType(
    {
        "loom.ai.engines.pydantic_ai": "ai-pydantic",
        "loom.ai.execution": "ai-pydantic",
        "loom.ai.engines.pydantic_ai.extras.a2a": "ai-a2a",
        # Trap: loom loads this island with extra "mcp", which the root pyproject does
        # not define, so no extra installs it; ai-pydantic would be a false answer.
        "loom.ai.engines.pydantic_ai.extras.mcp": None,
        "loom.ai.engines.pydantic_ai.extras.skills": "ai-harness",
        "loom.ai.engines.pydantic_ai.providers.anthropic": "ai-anthropic",
        "loom.ai.engines.pydantic_ai.providers.bedrock": "ai-bedrock",
        "loom.ai.engines.pydantic_ai.providers.gateway": "ai-openai",
        "loom.ai.engines.pydantic_ai.providers.openai": "ai-openai",
        "loom.ai.engines.pydantic_ai.providers.typesafe": "ai-typesafe",
        "loom.celery": "celery",
        "loom.cli": "cli",
        "loom.etl": "etl-polars",
        "loom.etl.engines.spark": "etl-spark",
        "loom.http.fastapi": "rest",
        "loom.prefect": "prefect",
        "loom.pytest_isolation": "testing",
        "loom.rest": "rest",
        "loom.serverless.aws": "lambda",
        "loom.stores.mongo": "mongo",
        "loom.stores.sqlalchemy": "sqlalchemy",
        "loom.streaming": "streaming",
        "loom.testing": "testing",
    }
)
"""Extra of each package that needs one without an ``import_optional`` declaring it.

The ``loom.ai`` islands are loaded through ``require_provider_sdk``, whose
arguments ``import_optional`` cannot see statically. ``None`` marks an
island that no extra of loom installs.
"""

_OVERLOAD: Final = "overload"
_PROPERTIES: Final = frozenset({"property", "cached_property"})
_ACCESS_DECORATORS: Final = _PROPERTIES | {"classmethod", "staticmethod"}
"""The decorators that change how a member is used, which its signature keeps."""


class SymbolKind(StrEnum):
    """What a public symbol is."""

    CLASS = "class"
    FUNCTION = "function"
    METHOD = "method"
    PROPERTY = "property"
    VARIABLE = "variable"


@dataclass(frozen=True, slots=True)
class PublicSymbol:
    """A public name of ``src/loom``: a definition, or a re-export of one.

    Args:
        qualified_name: Dotted public path from ``loom``, through classes for members.
        kind: What the symbol is.
        module: Dotted name of the public module the path goes through.
        signature: The definition line, rebuilt from the source, after its
            ``@property``, ``@cached_property``, ``@classmethod`` or ``@staticmethod``.
        docstring: The definition's docstring, or ``None``.
        requires_extra: The loom extra importing it by this path needs, or ``None``:
            the exporting module's for a re-export when it has one, else the
            defining module's.
        defined_in: Qualified name of the definition, private or not; equal to
            *qualified_name* for a definition, and the path CodeGraph knows.
        definition_extra: The loom extra the defining module needs, or ``None``.
    """

    qualified_name: str
    kind: SymbolKind
    module: str
    signature: str
    docstring: str | None
    requires_extra: str | None
    defined_in: str
    definition_extra: str | None

    def with_public_name(
        self, qualified_name: str, module: str, module_extra: str | None
    ) -> PublicSymbol:
        """This definition, re-exported as *qualified_name* by *module*, which needs *module_extra*.

        The re-export needs the exporter's extra when it has one: importing the
        path imports the exporter. Otherwise the definition's.
        """
        requires_extra = self.definition_extra if module_extra is None else module_extra
        return replace(
            self, qualified_name=qualified_name, module=module, requires_extra=requires_extra
        )


@dataclass(frozen=True, slots=True)
class ExtraDeclarations:
    """The extra each island needs, from the ``import_optional`` calls of ``src/loom``.

    Args:
        extras_by_island: Extra declared for each island module.
    """

    extras_by_island: Mapping[str, str]

    @classmethod
    def read(cls, source: LoomSource) -> ExtraDeclarations:
        """Collect the ``import_optional(island, extra=…)`` calls whose arguments are static.

        Raises:
            ValueError: An island is declared with two different extras.
        """
        extras: dict[str, str] = {}
        for island, extra in source.optional_imports():
            declared = extras.setdefault(island, extra)
            if declared != extra:
                raise ValueError(
                    f"{island} is imported with extra {declared!r} and with extra {extra!r}"
                )
        return cls(MappingProxyType(extras))

    def extra_of(self, module: str) -> str | None:
        """The extra *module* needs: its closest declared island, else the fallback table."""
        parts = module.split(".")
        for end in range(len(parts), 0, -1):
            prefix = ".".join(parts[:end])
            if prefix in self.extras_by_island:
                return self.extras_by_island[prefix]
            if prefix in FALLBACK_EXTRAS:
                return FALLBACK_EXTRAS[prefix]
        return None


@dataclass(frozen=True, slots=True)
class PublicApi:
    """The public symbols of ``src/loom`` in a checkout, sorted by qualified name.

    A name or path segment that starts with ``_`` is private, except
    ``__init__``; tests packages and test modules are skipped. A public module
    also exposes what it re-exports (:meth:`LoomSource.exports_of`) under its
    own path, with the public members of a re-exported class, even when the
    definition's own name is private.

    Every symbol sharing a ``defined_in`` carries the same definition (kind,
    signature, docstring), so a writer can store it once; ``requires_extra``
    belongs to the path and may differ between them.
    """

    symbols: tuple[PublicSymbol, ...]

    @classmethod
    def read(cls, checkout: Path, source: LoomSource | None = None) -> PublicApi:
        """Read the public API of the checkout at *checkout*, or of its parsed *source*.

        Raises:
            ValueError: An island is declared with two different extras.
        """
        source = LoomSource.read(checkout) if source is None else source
        extras = ExtraDeclarations.read(source)
        definitions = {
            module: _ModuleDefinitions.read(module, extras.extra_of(module.name))
            for module in source.modules
        }
        public_modules = [module for module in source.modules if module.is_public]
        symbols: dict[str, PublicSymbol] = {}
        for module in public_modules:
            for symbol in definitions[module].symbols():
                symbols.setdefault(symbol.qualified_name, symbol)
        for module in public_modules:
            for public_name, defining, defined_name in source.exports_of(module):
                exported = definitions[defining].reexported(
                    defined_name, module, public_name, extras.extra_of(module.name)
                )
                for symbol in exported:
                    symbols.setdefault(symbol.qualified_name, symbol)
        return cls(tuple(symbols[name] for name in sorted(symbols)))


@dataclass(frozen=True, slots=True)
class _ModuleDefinitions:
    """The definitions of one module, grouped by top-level name.

    Top-level names are kept even when private, since a module may re-export
    one under a public alias; members of a class are kept when public.
    """

    module: SourceModule
    by_name: Mapping[str, tuple[PublicSymbol, ...]]

    @classmethod
    def read(cls, module: SourceModule, requires_extra: str | None) -> _ModuleDefinitions:
        groups: defaultdict[str, list[PublicSymbol]] = defaultdict(list)
        seen: set[str] = set()
        for qualified_name, kind, node, docstring in _definitions(module.statements, module.name):
            if qualified_name in seen:
                continue
            seen.add(qualified_name)
            top_name = qualified_name[len(module.name) + 1 :].partition(".")[0]
            groups[top_name].append(
                PublicSymbol(
                    qualified_name=qualified_name,
                    kind=kind,
                    module=module.name,
                    signature=_signature(node),
                    docstring=docstring,
                    requires_extra=requires_extra,
                    defined_in=qualified_name,
                    definition_extra=requires_extra,
                )
            )
        return cls(module, {name: tuple(group) for name, group in groups.items()})

    def symbols(self) -> Iterator[PublicSymbol]:
        """Every definition with a public name, members after their class."""
        for name, group in self.by_name.items():
            if is_public_name(name):
                yield from group

    def reexported(
        self, name: str, exporter: SourceModule, public_name: str, exporter_extra: str | None
    ) -> Iterator[PublicSymbol]:
        """The definition *name* and its members, as *exporter* exposes it: *public_name*.

        *exporter_extra* is the extra *exporter* needs, or ``None``.
        """
        defined = f"{self.module.name}.{name}"
        public = f"{exporter.name}.{public_name}"
        for symbol in self.by_name.get(name, ()):
            qualified_name = public + symbol.qualified_name[len(defined) :]
            yield symbol.with_public_name(qualified_name, exporter.name, exporter_extra)


_Definition = tuple[str, SymbolKind, ast.stmt, str | None]


def _definitions(
    body: Sequence[ast.stmt], owner: str, *, in_class: bool = False
) -> Iterator[_Definition]:
    docstrings = attribute_docstrings(body)
    for statement in body:
        match statement:
            case ast.ClassDef(name=name) if not in_class or is_public_name(name):
                qualified_name = f"{owner}.{name}"
                yield qualified_name, SymbolKind.CLASS, statement, ast.get_docstring(statement)
                yield from _definitions(statement.body, qualified_name, in_class=True)
            case ast.FunctionDef(name=name) | ast.AsyncFunctionDef(name=name) if (
                not in_class or is_public_name(name)
            ) and not _is_overload(statement):
                kind = _member_kind(statement) if in_class else SymbolKind.FUNCTION
                yield f"{owner}.{name}", kind, statement, ast.get_docstring(statement)
            case ast.Assign() | ast.AnnAssign():
                for name in assigned_names(statement):
                    if not in_class or is_public_name(name):
                        docstring = docstrings.get(name)
                        yield f"{owner}.{name}", SymbolKind.VARIABLE, statement, docstring


def _is_overload(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    return _OVERLOAD in _decorator_names(function)


def _member_kind(function: ast.FunctionDef | ast.AsyncFunctionDef) -> SymbolKind:
    is_property = not _PROPERTIES.isdisjoint(_decorator_names(function))
    return SymbolKind.PROPERTY if is_property else SymbolKind.METHOD


def _decorator_names(function: ast.FunctionDef | ast.AsyncFunctionDef) -> list[str]:
    """The last name of each decorator written without a call, such as ``cached_property``."""
    return [
        decorator.id if isinstance(decorator, ast.Name) else decorator.attr
        for decorator in function.decorator_list
        if isinstance(decorator, ast.Name | ast.Attribute)
    ]


def _signature(node: ast.stmt) -> str:
    match node:
        case ast.ClassDef(name=name, bases=bases, keywords=keywords):
            arguments = ", ".join(ast.unparse(item) for item in [*bases, *keywords])
            return f"class {name}({arguments})" if arguments else f"class {name}"
        case ast.FunctionDef() | ast.AsyncFunctionDef():
            prefix = "async def" if isinstance(node, ast.AsyncFunctionDef) else "def"
            returns = "" if node.returns is None else f" -> {ast.unparse(node.returns)}"
            access = "".join(
                f"@{name}\n" for name in _decorator_names(node) if name in _ACCESS_DECORATORS
            )
            return f"{access}{prefix} {node.name}({ast.unparse(node.args)}){returns}"
    return ast.unparse(node)[:VARIABLE_SIGNATURE_LIMIT]
