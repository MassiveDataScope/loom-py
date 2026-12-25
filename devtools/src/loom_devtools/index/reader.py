"""DevtoolsIndex: the queries the MCP tools answer from, over the read-only index file.

Every call opens its own connection, so one ``DevtoolsIndex`` serves tools
running in several threads at once.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import datetime
from importlib.resources import as_file, files
from itertools import groupby, takewhile
from operator import itemgetter
from pathlib import Path
from typing import Any, Final, Self, TypeAlias

from packaging.version import Version

from loom_devtools.index.schema import (
    CHANGES_TABLE,
    CHECKS_TABLE,
    DOC_SECTIONS_FTS_TABLE,
    DOC_SECTIONS_TABLE,
    META_TABLE,
    RELATIONS_TABLE,
    SCHEMA_VERSION,
    SYMBOL_NAMES_TABLE,
    SYMBOLS_FTS_TABLE,
    SYMBOLS_TABLE,
    MetaKey,
)

MAX_LIMIT: Final = 50
"""The most matches a search returns."""

RELATED_PER_KIND: Final = 20
"""The most symbols a definition lists per relation kind and direction."""

EXCERPT_TOKENS: Final = 24
"""The words of a documentation section a search match quotes."""

WHOLE_SECTION_LIMIT: Final = 16_000
"""The most characters of a section read with the sections below it in its body."""

_PACKAGED_INDEX: Final = ("data", "loom-index.db")

_NAME_ORDER: Final = (
    "length(qualified_name) - length(replace(qualified_name, '.', '')), qualified_name"
)
"""The order of the public names of a definition: the shortest path first, the principal one."""


def _principal_name_join(symbol_id: str) -> str:
    """A join of ``principal``, the ``symbol_names`` row of the principal name of *symbol_id*."""
    return f"""{SYMBOL_NAMES_TABLE} AS principal ON principal.qualified_name = (
    SELECT qualified_name FROM {SYMBOL_NAMES_TABLE}
    WHERE symbol_id = {symbol_id} ORDER BY {_NAME_ORDER} LIMIT 1
)"""


def _related_query(near: str, far: str) -> str:
    """The relations whose *near* end is ``:symbol_id``, the first ``:per_kind`` of each kind.

    Each row is a kind, the principal name of the *far* end and how many
    relations of that kind there are.
    """
    return f"""WITH related AS (
    SELECT relation.kind, principal.qualified_name AS name,
        row_number() OVER (
            PARTITION BY relation.kind ORDER BY principal.qualified_name
        ) AS position,
        count(*) OVER (PARTITION BY relation.kind) AS total
    FROM {RELATIONS_TABLE} AS relation
    JOIN {_principal_name_join(f"relation.{far}")}
    WHERE relation.{near} = :symbol_id
)
SELECT kind, name, total FROM related WHERE position <= :per_kind ORDER BY kind, name"""


_SEARCH_SYMBOLS: Final = f"""SELECT principal.qualified_name, symbol.kind, principal.module,
    symbol.signature, symbol.docstring, principal.requires_extra
FROM {SYMBOLS_FTS_TABLE}
JOIN {SYMBOLS_TABLE} AS symbol ON symbol.id = {SYMBOLS_FTS_TABLE}.rowid
JOIN {_principal_name_join("symbol.id")}
WHERE {SYMBOLS_FTS_TABLE} MATCH :match
ORDER BY EXISTS (
        SELECT 1 FROM {SYMBOL_NAMES_TABLE} AS named
        WHERE named.symbol_id = symbol.id AND (
            named.qualified_name = :name
            OR substr(named.qualified_name, -length(:name) - 1) = '.' || :name
        )
    ) DESC,
    EXISTS (
        SELECT 1 FROM {SYMBOL_NAMES_TABLE} AS named
        WHERE named.symbol_id = symbol.id AND (
            lower(named.qualified_name) = lower(:name)
            OR lower(substr(named.qualified_name, -length(:name) - 1)) = lower('.' || :name)
        )
    ) DESC,
    bm25({SYMBOLS_FTS_TABLE}, 10.0, 1.0, 1.0),
    principal.qualified_name
LIMIT :limit"""
"""Definitions with a public name ending in the query first, the same case before any other.

Then bm25, names weighing most.
"""

_OUTGOING: Final = _related_query(near="source_symbol", far="target_symbol")
_INCOMING: Final = _related_query(near="target_symbol", far="source_symbol")

_MEMBERS: Final = f"""SELECT substr(defined_in, length(:owner) + 2), signature, docstring
FROM {SYMBOLS_TABLE}
WHERE defined_in > :owner || '.' AND defined_in < :owner || '/'
    AND instr(substr(defined_in, length(:owner) + 2), '.') = 0
ORDER BY defined_in"""
"""The definitions right under ``:owner``; ``/`` is the character after ``.``."""

_SEARCH_DOCS: Final = f"""SELECT section.slug, section.page_title, section.heading,
    snippet({DOC_SECTIONS_FTS_TABLE}, 2, '', '', '…', {EXCERPT_TOKENS})
FROM {DOC_SECTIONS_FTS_TABLE}
JOIN {DOC_SECTIONS_TABLE} AS section ON section.id = {DOC_SECTIONS_FTS_TABLE}.rowid
WHERE {DOC_SECTIONS_FTS_TABLE} MATCH :match
ORDER BY bm25({DOC_SECTIONS_FTS_TABLE}, 2.0, 4.0, 1.0), section.slug
LIMIT :limit"""
"""Sections by bm25, the heading weighing most, then the page title."""

_WORD: Final = re.compile(r"\w")

_MIGRATION_GUIDE: Final = re.compile(r"migration/(?P<version>\d+\.\d+)\.md#")
"""The start of the slugs of a migration guide, whose page is named after its version."""

_Parameters: TypeAlias = Mapping[str, object] | Sequence[object]


class DevtoolsIndexError(Exception):
    """The index cannot be read."""


class IndexSchemaError(DevtoolsIndexError):
    """The file is not an index this loom-devtools reads."""


class FullTextSearchUnavailableError(DevtoolsIndexError):
    """This Python's sqlite3 cannot search the index's full-text tables."""


@dataclass(frozen=True, slots=True)
class SymbolMatch:
    """A public definition a symbol search found.

    Args:
        name: Its principal public name, the shortest path to it.
        kind: ``class``, ``function``, ``method`` or ``variable``.
        module: The public module *name* goes through.
        signature: Its signature as written.
        summary: The first line of its docstring, if it has one.
        requires_extra: The loom-kernel extra importing it by *name* needs, if any.
    """

    name: str
    kind: str
    module: str
    signature: str
    summary: str | None
    requires_extra: str | None


@dataclass(frozen=True, slots=True)
class RelatedSymbols:
    """The symbols at the other end of one kind of relation, by principal public name.

    Args:
        kind: ``extends``, ``instantiates`` or ``calls``.
        names: The first ``RELATED_PER_KIND`` of them, by name.
        total: How many there are, listed or not.
    """

    kind: str
    names: tuple[str, ...]
    total: int


@dataclass(frozen=True, slots=True)
class SymbolMember:
    """A public member a class defines itself.

    Args:
        name: Its name within the class.
        signature: Its signature as written, its decorators included.
        summary: The first line of its docstring, if it has one.
    """

    name: str
    signature: str
    summary: str | None


@dataclass(frozen=True, slots=True)
class SymbolDefinition:
    """A public definition, whole.

    Args:
        name: Its principal public name.
        names: Every public name, the principal one first.
        defined_in: Where it is defined, a private path when only re-exported.
        kind: ``class``, ``function``, ``method`` or ``variable``.
        module: The public module *name* goes through.
        signature: Its signature as written.
        docstring: Its docstring, if it has one.
        requires_extra: The loom-kernel extra importing it needs, if any: by the
            public name asked for, else by *name*.
        members: What a class defines itself, by name; none for any other kind.
        outgoing: What it extends, instantiates and calls, by kind.
        incoming: What extends, instantiates and calls it, by kind.
    """

    name: str
    names: tuple[str, ...]
    defined_in: str
    kind: str
    module: str
    signature: str
    docstring: str | None
    requires_extra: str | None
    members: tuple[SymbolMember, ...]
    outgoing: tuple[RelatedSymbols, ...]
    incoming: tuple[RelatedSymbols, ...]


@dataclass(frozen=True, slots=True)
class DocMatch:
    """A documentation section a search found, with an excerpt of its body around the match."""

    slug: str
    page_title: str
    heading: str
    excerpt: str


@dataclass(frozen=True, slots=True)
class SectionLink:
    """A documentation section by its *slug*, page path and anchor, and its heading."""

    slug: str
    heading: str


@dataclass(frozen=True, slots=True)
class DocSection:
    """A documentation section.

    Args:
        slug: Its page path and anchor.
        page_title: The title of its page.
        heading: Its heading.
        body: Its text, followed by the sections below it when *subsections* is empty.
        subsections: The sections right under it that *body* leaves out, in page order.
    """

    slug: str
    page_title: str
    heading: str
    body: str
    subsections: tuple[SectionLink, ...] = ()


@dataclass(frozen=True, slots=True)
class CheckEntry:
    """A deploy check of the catalogue.

    Args:
        id: Its id, such as ``loom.rest.E001``.
        level: ``error`` or ``warning``.
        area: The area that registers it.
        module: The module that registers it.
        summary: What it checks, if documented.
        area_summary: What its area checks, if documented.
        docs: The first documentation section that cites it, if any.
    """

    id: str
    level: str
    area: str
    module: str
    summary: str | None
    area_summary: str | None
    docs: DocSection | None


@dataclass(frozen=True, slots=True)
class ChangeNote:
    """A breaking change of one loom-kernel version.

    Args:
        version: The version it came with.
        area: The area the changelog gives it, if any.
        summary: Its first sentence.
    """

    version: str
    area: str | None
    summary: str


@dataclass(frozen=True, slots=True)
class DevtoolsIndex:
    """The index of one loom-kernel version, read-only.

    Args:
        path: The index file, absolute.
        loom_version: The loom-kernel version it describes.
        codegraph_version: The CodeGraph release its relations come from.
        built_at: When it was built.
    """

    path: Path
    loom_version: str
    codegraph_version: str
    built_at: datetime

    @classmethod
    def open(cls, path: Path) -> Self:
        """Open the index at *path*, once it is known to be one this reader understands.

        Raises:
            DevtoolsIndexError: There is no file at *path*.
            IndexSchemaError: The file is not an index, one of another schema
                version, or one whose meta cannot be read.
            FullTextSearchUnavailableError: This Python's sqlite3 has no FTS5.
        """
        absolute = path.resolve()
        if not absolute.is_file():
            raise DevtoolsIndexError(f"no index at {absolute}")
        with _IndexFile.connect(absolute) as index_file:
            meta = index_file.meta()
            index_file.probe_full_text_search()
        try:
            built_at = datetime.fromisoformat(meta[MetaKey.BUILT_AT])
        except ValueError as exc:
            raise IndexSchemaError(
                f"the index at {absolute} has a built_at that is not an ISO 8601 time: {exc}"
            ) from exc
        return cls(
            path=absolute,
            loom_version=meta[MetaKey.LOOM_VERSION],
            codegraph_version=meta[MetaKey.CODEGRAPH_VERSION],
            built_at=built_at,
        )

    @classmethod
    @contextmanager
    def packaged(cls) -> Iterator[Self]:
        """Open the index shipped in this package, for as long as the block lasts.

        Raises:
            DevtoolsIndexError: As ``open`` does.
        """
        with as_file(files("loom_devtools").joinpath(*_PACKAGED_INDEX)) as path:
            yield cls.open(path)

    def search_symbols(self, query: str, limit: int = 10) -> tuple[SymbolMatch, ...]:
        """Public definitions whose names, signature or docstring hold every word of *query*.

        When none holds them all and *query* has several words, those holding
        any of them. A definition with a public name ending in *query* comes first,
        one written in the same case before the others; then bm25 decides, a
        name weighing more than a signature or a docstring.

        Raises:
            ValueError: *limit* is not between 1 and ``MAX_LIMIT``.
        """
        checked_limit = _checked_limit(limit)
        terms = _full_text_terms(query)
        parameters = {"name": query.strip(), "limit": checked_limit}
        with _IndexFile.connect(self.path) as index_file:
            rows = index_file.matching(_SEARCH_SYMBOLS, terms, parameters)
        return tuple(
            SymbolMatch(name, kind, module, signature, _summary_of(docstring), requires_extra)
            for name, kind, module, signature, docstring, requires_extra in rows
        )

    def symbol(self, qualified_name: str) -> SymbolDefinition | None:
        """The definition *qualified_name*, a public name or where it is defined, or ``None``.

        Its ``requires_extra`` is that of *qualified_name* when it is a public
        name, else that of the principal name.
        """
        with _IndexFile.connect(self.path) as index_file:
            found = index_file.first(
                f"SELECT id, defined_in, kind, signature, docstring "
                f"FROM {SYMBOLS_TABLE} WHERE defined_in = :name OR id = ("
                f"SELECT symbol_id FROM {SYMBOL_NAMES_TABLE} WHERE qualified_name = :name)",
                {"name": qualified_name},
            )
            if found is None:
                return None
            symbol_id, defined_in, kind, signature, docstring = found
            names = index_file.rows(
                f"SELECT qualified_name, module, requires_extra FROM {SYMBOL_NAMES_TABLE} "
                f"WHERE symbol_id = ? ORDER BY {_NAME_ORDER}",
                (symbol_id,),
            )
            members = index_file.members(defined_in) if kind == "class" else ()
            outgoing = index_file.related(_OUTGOING, symbol_id)
            incoming = index_file.related(_INCOMING, symbol_id)
        (name, module, principal_extra), *_ = names
        extra_by_name = {each: extra for each, _, extra in names}
        return SymbolDefinition(
            name=name,
            names=tuple(each for each, _, _ in names),
            defined_in=defined_in,
            kind=kind,
            module=module,
            signature=signature,
            docstring=docstring,
            requires_extra=extra_by_name.get(qualified_name, principal_extra),
            members=members,
            outgoing=outgoing,
            incoming=incoming,
        )

    def search_docs(self, query: str, limit: int = 5) -> tuple[DocMatch, ...]:
        """Documentation sections holding every word of *query*, in any of its forms.

        When none holds them all and *query* has several words, those holding any of them.

        Raises:
            ValueError: *limit* is not between 1 and ``MAX_LIMIT``.
        """
        checked_limit = _checked_limit(limit)
        terms = _full_text_terms(query)
        with _IndexFile.connect(self.path) as index_file:
            rows = index_file.matching(_SEARCH_DOCS, terms, {"limit": checked_limit})
        return tuple(DocMatch(*row) for row in rows)

    def section(self, slug: str) -> DocSection | None:
        """The documentation section *slug*, or ``None``.

        Its body holds the sections below it when all fit in ``WHOLE_SECTION_LIMIT``
        characters; otherwise ``subsections`` links those right under it.
        """
        with _IndexFile.connect(self.path) as index_file:
            return index_file.section(slug, whole_up_to=WHOLE_SECTION_LIMIT)

    def migration_guides_between(
        self, from_version: str, to_version: str | None = None
    ) -> tuple[SectionLink, ...]:
        """The migration guides an upgrade between two versions goes through, oldest first.

        Each is the first section of its page. An upgrade into a pre-release
        of a version needs the guide of that version.

        Args:
            from_version: The version upgraded from.
            to_version: The version upgraded to, by default the indexed one.

        Raises:
            packaging.version.InvalidVersion: A version is not a PEP 440 version.
        """
        after, target = Version(from_version), Version(to_version or self.loom_version)
        if target <= after:
            return ()
        up_to = Version(target.base_version)
        with _IndexFile.connect(self.path) as index_file:
            rows = index_file.rows(
                f"SELECT slug, heading FROM {DOC_SECTIONS_TABLE} "
                "WHERE slug LIKE 'migration/%' ORDER BY id",
                (),
            )
        guides: dict[Version, SectionLink] = {}
        for slug, heading in rows:
            guide = _MIGRATION_GUIDE.match(slug)
            if guide:
                guides.setdefault(Version(guide["version"]), SectionLink(slug, heading))
        return tuple(guides[version] for version in sorted(guides) if after < version <= up_to)

    def check_entry(self, check_id: str) -> CheckEntry | None:
        """The deploy check *check_id*, with its documentation section, or ``None``."""
        with _IndexFile.connect(self.path) as index_file:
            found = index_file.first(
                f"SELECT id, level, area, module, summary, area_summary, docs_slug "
                f"FROM {CHECKS_TABLE} WHERE id = ?",
                (check_id,),
            )
            if found is None:
                return None
            found_id, level, area, module, summary, area_summary, docs_slug = found
            docs = None if docs_slug is None else index_file.section(docs_slug)
        return CheckEntry(found_id, level, area, module, summary, area_summary, docs)

    def changes_between(
        self, from_version: str, to_version: str | None = None
    ) -> tuple[ChangeNote, ...]:
        """The changes after *from_version* up to *to_version*, by default the indexed one.

        Versions compare as PEP 440 says: ``12.0.0rc1`` comes before
        ``12.0.0``, and ``11.2.0.dev3`` after ``11.1.0``. Changes of one
        version keep their changelog order.

        Raises:
            packaging.version.InvalidVersion: A version is not a PEP 440 version.
        """
        after = Version(from_version)
        up_to = Version(self.loom_version if to_version is None else to_version)
        with _IndexFile.connect(self.path) as index_file:
            rows = index_file.rows(f"SELECT id, version, area, summary FROM {CHANGES_TABLE}", ())
        notes = sorted(
            (Version(version), row_id, ChangeNote(version, area, summary))
            for row_id, version, area, summary in rows
        )
        return tuple(note for version, _, note in notes if after < version <= up_to)


class _IndexFile:
    """The index file through one read-only connection, open for one call."""

    def __init__(self, connection: sqlite3.Connection, path: Path) -> None:
        self._connection = connection
        self._path = path

    @classmethod
    @contextmanager
    def connect(cls, path: Path) -> Iterator[_IndexFile]:
        """Connect to *path*, which nothing else changes meanwhile, and close on leaving."""
        uri = f"{path.resolve().as_uri()}?mode=ro&immutable=1"
        with closing(sqlite3.connect(uri, uri=True)) as connection:
            yield cls(connection, path)

    def rows(self, query: str, parameters: _Parameters) -> list[Any]:
        return self._connection.execute(query, parameters).fetchall()

    def matching(
        self, query: str, terms: Sequence[str], parameters: Mapping[str, object]
    ) -> list[Any]:
        """The rows of *query* whose ``:match`` holds every one of *terms*, else any of them.

        Falling back to any term keeps a query with one word the index lacks
        from finding nothing. No terms find nothing.
        """
        if not terms:
            return []
        rows = self.rows(query, {**parameters, "match": " ".join(terms)})
        if rows or len(terms) == 1:
            return rows
        return self.rows(query, {**parameters, "match": " OR ".join(terms)})

    def first(self, query: str, parameters: _Parameters) -> Any | None:
        return self._connection.execute(query, parameters).fetchone()

    def meta(self) -> dict[str, str]:
        """The ``meta`` pairs, once the schema version is known to be ``SCHEMA_VERSION``.

        Raises:
            IndexSchemaError: There is no ``meta``, it names another schema
                version or it lacks one of its keys.
        """
        try:
            meta = dict(self.rows(f"SELECT key, value FROM {META_TABLE}", ()))
        except sqlite3.DatabaseError as exc:
            raise IndexSchemaError(f"{self._path} is not a loom-devtools index: {exc}") from exc
        found = meta.get(MetaKey.SCHEMA_VERSION)
        if found != str(SCHEMA_VERSION):
            raise IndexSchemaError(
                f"the index at {self._path} has schema version {found}, and this "
                f"loom-devtools reads version {SCHEMA_VERSION}; reinstall loom-devtools "
                "to get an index it can read"
            )
        missing = [key.value for key in MetaKey if key not in meta]
        if missing:
            raise IndexSchemaError(
                f"{self._path} is not a complete loom-devtools index: meta lacks {missing}"
            )
        return meta

    def probe_full_text_search(self) -> None:
        """Fail unless this Python's sqlite3 can read the index's full-text tables.

        Raises:
            FullTextSearchUnavailableError: It cannot, as without FTS5.
            IndexSchemaError: The index has no full-text table to read.
        """
        try:
            self.rows(f"SELECT 1 FROM {SYMBOLS_FTS_TABLE} LIMIT 0", ())
        except sqlite3.OperationalError as exc:
            if "no such module" not in str(exc):
                raise IndexSchemaError(
                    f"{self._path} is not a complete loom-devtools index: {exc}"
                ) from exc
            raise FullTextSearchUnavailableError(
                f"this Python's sqlite3 cannot read the index's full-text tables ({exc}); "
                "loom-devtools needs SQLite built with FTS5"
            ) from exc

    def members(self, owner: str) -> tuple[SymbolMember, ...]:
        """The public members of the class defined at *owner*, inherited ones left out."""
        return tuple(
            SymbolMember(name, signature, _summary_of(docstring))
            for name, signature, docstring in self.rows(_MEMBERS, {"owner": owner})
        )

    def related(self, query: str, symbol_id: int) -> tuple[RelatedSymbols, ...]:
        """The relations *query*, ``_OUTGOING`` or ``_INCOMING``, finds for *symbol_id*."""
        rows = self.rows(query, {"symbol_id": symbol_id, "per_kind": RELATED_PER_KIND})
        grouped = ((kind, list(group)) for kind, group in groupby(rows, key=itemgetter(0)))
        return tuple(
            RelatedSymbols(kind, tuple(name for _, name, _ in group), total=group[0][2])
            for kind, group in grouped
        )

    def section(self, slug: str, *, whole_up_to: int = 0) -> DocSection | None:
        """The section *slug*, or ``None``.

        Its body holds the sections below it when all fit in *whole_up_to*
        characters; otherwise ``subsections`` links those right under it.
        """
        found = self.first(
            f"SELECT id, level, page_title, heading, body FROM {DOC_SECTIONS_TABLE} WHERE slug = ?",
            (slug,),
        )
        if found is None:
            return None
        section_id, level, page_title, heading, body = found
        whole = [body] if body else []
        links: list[SectionLink] = []
        shallowest: int | None = None
        for each, each_heading, each_level, each_body in self._below(slug, section_id, level):
            whole.append(f"{'#' * each_level} {each_heading}\n\n{each_body}".rstrip())
            if shallowest is None or each_level <= shallowest:
                links.append(SectionLink(each, each_heading))
                shallowest = each_level
        whole_body = "\n\n".join(whole)
        if len(whole_body) <= whole_up_to:
            return DocSection(slug, page_title, heading, whole_body, ())
        return DocSection(slug, page_title, heading, body, tuple(links))

    def _below(self, slug: str, section_id: int, level: int) -> Iterator[tuple[str, str, int, str]]:
        """Slug, heading, level and body of every section below *slug*, in page order."""
        following = self.rows(
            f"SELECT slug, heading, level, body FROM {DOC_SECTIONS_TABLE} "
            "WHERE id > ? AND substr(slug, 1, instr(slug, '#') - 1) = ? ORDER BY id",
            (section_id, slug.partition("#")[0]),
        )
        return takewhile(lambda section: section[2] > level, following)


def _full_text_terms(query: str) -> tuple[str, ...]:
    """The words of *query* as FTS5 quoted strings, so no character is an operator.

    Inside quotes ``*``, ``-``, ``:`` and parentheses only separate tokens; a
    NUL, which would end the query, separates words. Words without a letter
    or digit are left out.
    """
    return tuple(
        '"{}"'.format(term.replace('"', '""'))
        for term in query.replace("\0", " ").split()
        if _WORD.search(term)
    )


def _checked_limit(limit: int) -> int:
    if not 1 <= limit <= MAX_LIMIT:
        raise ValueError(f"limit must be between 1 and {MAX_LIMIT}, not {limit}")
    return limit


def _summary_of(docstring: str | None) -> str | None:
    """The first line of *docstring*, its summary line."""
    stripped = (docstring or "").strip()
    return stripped.splitlines()[0] if stripped else None
