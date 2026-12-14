"""CheckCatalog: the deploy check ids of a loom-py checkout, read with ``ast``.

A check is a module-level ``*_CHECK`` constant whose static value matches
``CHECK_ID`` of ``loom.core.checks`` in the same checkout. It belongs to the
module that registers it with ``register*(…)`` or ``@deploy_check(…)``, which
may import the constant from elsewhere. Its documentation is the section of
:class:`DocsCorpus` that best cites its id.
"""

from __future__ import annotations

import ast
import re
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from loom_devtools.index_build.docs_corpus import DocsCorpus
from loom_devtools.index_build.source import LoomSource, SourceModule

CHECKS_MODULE: Final = "loom.core.checks"
"""Module whose ``CHECK_ID`` gives the shape of a check id."""

_CHECK_ID: Final = "CHECK_ID"
_CHECK_SUFFIX: Final = "_CHECK"
_REGISTER_PREFIX: Final = "register"
_DEPLOY_CHECK: Final = "deploy_check"

PREFERRED_DOCS: Final = ("getting-started/", "guides/", "reference/")
"""Where a check is best explained, best first; any other page comes after them."""

LAST_RESORT_DOCS: Final = "architecture/adr/"
"""Decision records: they cite a check to justify it, so they come after every other page."""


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
        docs_slug: Slug of the documentation section citing the id, or ``None``;
            see :meth:`CheckCatalog.read`.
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
    def read(cls, source: LoomSource, docs: DocsCorpus) -> CheckCatalog:
        """Read the checks of *source* and the section of *docs* each one points to.

        A check points to the first section, heading or body, naming its id as
        a whole word: on the pages of :data:`PREFERRED_DOCS` in that order,
        then on the other pages, then on those of :data:`LAST_RESORT_DOCS`;
        the order of *docs* breaks ties.

        Raises:
            ValueError: ``loom.core.checks`` has no static ``CHECK_ID`` pattern.
        """
        check_source = _CheckSource(source)
        check_docs = _CheckDocs(docs)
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
                    docs_slug=check_docs.slug_citing(check_id),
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
class _CheckDocs:
    """The documentation, read as the place that explains each check."""

    docs: DocsCorpus

    def slug_citing(self, check_id: str) -> str | None:
        """The slug of the best section naming *check_id* as a whole word, or ``None``."""
        citation = re.compile(rf"(?<![\w.]){re.escape(check_id)}(?!\w)")
        citing = [
            (_preference_of(section.slug), position, section.slug)
            for position, section in enumerate(self.docs.sections)
            if citation.search(section.heading) or citation.search(section.body)
        ]
        return min(citing)[2] if citing else None


def _preference_of(slug: str) -> int:
    """0 for the best kind of page; the other pages, then the decision records, after."""
    if slug.startswith(LAST_RESORT_DOCS):
        return len(PREFERRED_DOCS) + 1
    preferred = (rank for rank, prefix in enumerate(PREFERRED_DOCS) if slug.startswith(prefix))
    return next(preferred, len(PREFERRED_DOCS))
