"""CheckCatalog: the deploy check ids of a loom-py checkout, read with ``ast``.

A check is a module-level ``*_CHECK`` constant whose static value matches
``CHECK_ID`` of ``loom.core.checks`` in the same checkout. It belongs to the
module that registers it with ``register*(…)`` or ``@deploy_check(…)``, which
may import the constant from elsewhere.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Final

from loom_devtools.index_build.source import LoomSource, SourceModule

CHECKS_MODULE: Final = "loom.core.checks"
"""Module whose ``CHECK_ID`` gives the shape of a check id."""

_CHECK_ID: Final = "CHECK_ID"
_CHECK_SUFFIX: Final = "_CHECK"
_REGISTER_PREFIX: Final = "register"
_DEPLOY_CHECK: Final = "deploy_check"
_DOCS: Final = "docs"
_DOCS_SUFFIX: Final = ".md"
_HEADING: Final = re.compile(r"(#{1,3})\s+(.+?)\s*#*\s*")
_FENCE: Final = ("```", "~~~")
_NOT_IN_ANCHOR: Final = re.compile(r"[^\w\- ]")


class CheckLevel(StrEnum):
    """Severity of a check, given by the letter of its id."""

    ERROR = "error"
    WARNING = "warning"


_LEVELS: Final = {"E": CheckLevel.ERROR, "W": CheckLevel.WARNING}


@dataclass(frozen=True, slots=True)
class CatalogedCheck:
    """One check id of loom and where it lives.

    Args:
        id: The check id, such as ``loom.rest.E001``.
        level: Its severity, from the letter of the id.
        area: The dotted part of the id before the letter.
        module: The module that registers it, or defines it when nothing does.
        constant: Qualified name of the constant that holds the id.
        summary: The docstring of that constant, or ``None``.
        area_summary: The docstring of *module*, which describes its checks.
        docs_slug: ``<path under docs>#<heading anchor>`` of the first
            documentation section citing the id, or ``None``.
    """

    id: str
    level: CheckLevel
    area: str
    module: str
    constant: str
    summary: str | None
    area_summary: str | None
    docs_slug: str | None


@dataclass(frozen=True, slots=True)
class CheckCatalog:
    """The check ids of ``src/loom`` in a checkout, sorted by id."""

    checks: tuple[CatalogedCheck, ...]

    @classmethod
    def read(cls, checkout: Path, source: LoomSource | None = None) -> CheckCatalog:
        """Read the checks of *checkout*, or of its parsed *source*, and the ``docs`` citing them.

        Raises:
            ValueError: ``loom.core.checks`` has no static ``CHECK_ID`` pattern.
        """
        check_source = _CheckSource(LoomSource.read(checkout) if source is None else source)
        docs = _DocsSections.read(checkout / _DOCS)
        checks = []
        for (defining, name), check_id in check_source.defined_ids().items():
            owner = check_source.registering_module(defining, name) or defining
            area, _, code = check_id.rpartition(".")
            checks.append(
                CatalogedCheck(
                    id=check_id,
                    level=_LEVELS[code[0]],
                    area=area,
                    module=owner.name,
                    constant=f"{defining.name}.{name}",
                    summary=defining.attribute_docstring(name),
                    area_summary=owner.docstring,
                    docs_slug=docs.first_citing(check_id),
                )
            )
        return cls(tuple(sorted(checks, key=lambda check: check.id)))


class _CheckSource:
    """The ``*_CHECK`` constants of ``src/loom`` and the calls that register them."""

    def __init__(self, source: LoomSource) -> None:
        """Read the id pattern and the registrations of *source*.

        Raises:
            ValueError: ``loom.core.checks`` has no static ``CHECK_ID`` pattern.
        """
        self._source = source
        self._check_id = self._read_check_id()
        self._registrations: dict[tuple[SourceModule, str], SourceModule] = {}
        for constant, module in self._registered_constants():
            self._registrations.setdefault(constant, module)

    def defined_ids(self) -> dict[tuple[SourceModule, str], str]:
        """The id held by each ``*_CHECK`` constant whose value is a check id."""
        defined: dict[tuple[SourceModule, str], str] = {}
        for module in self._source.modules:
            for name, value in module.values.items():
                if not name.endswith(_CHECK_SUFFIX):
                    continue
                check_id = self._source.string_of(module, value)
                if check_id is not None and self._check_id.fullmatch(check_id):
                    defined[module, name] = check_id
        return defined

    def registering_module(self, module: SourceModule, name: str) -> SourceModule | None:
        """The first module, by name, that registers the constant *name* of *module*."""
        return self._registrations.get((module, name))

    def _read_check_id(self) -> re.Pattern[str]:
        checks = self._source.module(CHECKS_MODULE)
        match None if checks is None else checks.values.get(_CHECK_ID):
            case ast.Call(args=[expression]) if checks is not None:
                pattern = self._source.string_of(checks, expression)
                if pattern is not None:
                    return re.compile(pattern)
        raise ValueError(f"{CHECKS_MODULE} defines no static {_CHECK_ID} pattern")

    def _registered_constants(self) -> Iterator[tuple[tuple[SourceModule, str], SourceModule]]:
        for module in self._source.modules:
            for callee, call in module.calls():
                registers = callee.startswith(_REGISTER_PREFIX) or callee == _DEPLOY_CHECK
                if not registers or not call.args or not isinstance(call.args[0], ast.Name):
                    continue
                origin = self._source.origin_of(module, call.args[0].id)
                if origin is not None:
                    yield origin, module


@dataclass(frozen=True, slots=True)
class _DocsSections:
    """The Markdown sections of ``docs``, as ``(slug, text)`` in path order."""

    sections: tuple[tuple[str, str], ...]

    @classmethod
    def read(cls, docs: Path) -> _DocsSections:
        paths = sorted(docs.rglob(f"*{_DOCS_SUFFIX}")) if docs.is_dir() else []
        return cls(
            tuple(
                section
                for path in paths
                if not any(part.startswith("_") for part in path.relative_to(docs).parts)
                for section in _sections_of(path.relative_to(docs).as_posix(), path)
            )
        )

    def first_citing(self, check_id: str) -> str | None:
        """The slug of the first section whose text names *check_id* as a whole word."""
        citation = re.compile(rf"(?<![\w.]){re.escape(check_id)}(?!\w)")
        return next((slug for slug, text in self.sections if citation.search(text)), None)


def _sections_of(relative: str, path: Path) -> Iterator[tuple[str, str]]:
    slug, fenced = relative, False
    lines: list[str] = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith(_FENCE):
            fenced = not fenced
        heading = None if fenced else _HEADING.fullmatch(line)
        if heading is None:
            lines.append(line)
            continue
        yield slug, "\n".join(lines)
        slug, lines = f"{relative}#{_anchor_of(heading.group(2))}", []
    yield slug, "\n".join(lines)


def _anchor_of(heading: str) -> str:
    return _NOT_IN_ANCHOR.sub("", heading.lower()).replace(" ", "-")
