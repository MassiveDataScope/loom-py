"""IndexWriter: the index SQLite, one file holding every table of the schema."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
from packaging.version import Version

from loom_devtools.index.schema import META_TABLE, SCHEMA_VERSION, MetaKey
from loom_devtools.index_build.changelog import ChangeEntry, ChangeKind
from loom_devtools.index_build.check_catalog import CatalogedCheck, CheckCatalog, CheckLevel
from loom_devtools.index_build.docs_corpus import DocsCorpus, DocSection
from loom_devtools.index_build.public_api import PublicApi
from loom_devtools.index_build.public_graph import PublicGraph
from loom_devtools.index_build.source import LoomSource
from loom_devtools.index_build.writer import IndexContents, IndexWriter

CODEGRAPH_FIXTURE = Path(__file__).resolve().parents[1] / "fixtures" / "codegraph"
MINIPKG = CODEGRAPH_FIXTURE / "minipkg"
BUILT_AT = datetime(2026, 12, 14, 9, 30, tzinfo=UTC)

_CHECK = CatalogedCheck(
    id="loom.rest.E001",
    level=CheckLevel.ERROR,
    area="loom.rest",
    module="loom.rest.checks",
    constant="loom.rest.checks.AUTH_CHECK",
    summary="Id of the check refusing an anonymous API.",
    area_summary="Deploy checks of the REST area.",
    docs_slug="guides/rest.md#deploy-checks",
)
_SECTIONS = (
    DocSection("guides/rest.md#rest", "REST", "REST", 1, "Serve use cases over HTTP."),
    DocSection(
        "guides/rest.md#deploy-checks", "REST", "Deploy checks", 2, "Checking before deploying."
    ),
)
_BREAKING = ChangeEntry(
    ChangeKind.BREAKING,
    "rest",
    "**rest:** Routes need a name. **Migration:** name them. **Migration:** rename the rest.",
    Version("12.0.0rc1"),
)
_BEHAVIOUR = ChangeEntry(ChangeKind.BEHAVIOUR, None, "Logs go to stderr.", Version("11.1.0"))


def _contents(changes: tuple[ChangeEntry, ...] = (_BREAKING, _BEHAVIOUR)) -> IndexContents:
    source = LoomSource.read(MINIPKG)
    api = PublicApi.read(MINIPKG, source)
    definitions = {symbol.defined_in for symbol in api.symbols}
    return IndexContents(
        loom_version="12.0.0rc1",
        codegraph_version="0.9.3",
        built_at=BUILT_AT,
        source=source,
        api=api,
        relations=PublicGraph(CODEGRAPH_FIXTURE / "codegraph.db").relations(among=definitions),
        checks=CheckCatalog((_CHECK,)),
        docs=DocsCorpus(_SECTIONS),
        changes=changes,
    )


@pytest.fixture(scope="module")
def index(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The index of the miniature package, with one check, two sections and two changes."""
    path = tmp_path_factory.mktemp("index") / "loom-index.db"
    IndexWriter(path).write(_contents())
    return path


def _rows(index: Path, query: str, *parameters: object) -> list[tuple[Any, ...]]:
    with closing(sqlite3.connect(f"file:{index}?mode=ro", uri=True)) as connection:
        return connection.execute(query, parameters).fetchall()


class TestIndexWriterMeta:
    def test_meta_describes_the_index(self, index: Path) -> None:
        rows = _rows(index, f"SELECT key, value FROM {META_TABLE}")

        assert dict(rows) == {
            MetaKey.LOOM_VERSION: "12.0.0rc1",
            MetaKey.SCHEMA_VERSION: str(SCHEMA_VERSION),
            MetaKey.CODEGRAPH_VERSION: "0.9.3",
            MetaKey.BUILT_AT: "2026-12-14T09:30:00+00:00",
        }


class TestIndexWriterSymbols:
    def test_a_definition_is_one_row_whatever_its_public_names(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT defined_in, kind, module, signature FROM symbols WHERE defined_in LIKE ?",
            "%Store",
        )

        assert rows == [
            (
                "loom.core._internal.store.Store",
                "class",
                "loom.core._internal.store",
                "class Store(Base)",
            )
        ]

    def test_every_public_name_points_to_its_definition(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT symbol_names.qualified_name, symbol_names.module, symbols.defined_in "
            "FROM symbol_names JOIN symbols ON symbols.id = symbol_names.symbol_id "
            "WHERE symbols.defined_in IN (?, ?) ORDER BY 1",
            "loom.core._internal.store.Store",
            "loom.core.base.Base",
        )

        assert rows == [
            ("loom.core.base.Base", "loom.core.base", "loom.core.base.Base"),
            ("loom.core.engine.Store", "loom.core.engine", "loom.core._internal.store.Store"),
        ]

    def test_full_text_search_finds_a_definition_by_a_public_name(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT symbols.defined_in FROM symbols_fts "
            "JOIN symbols ON symbols.id = symbols_fts.rowid WHERE symbols_fts MATCH ?",
            '"engine.Store"',
        )

        assert rows == [("loom.core._internal.store.Store",)]

    def test_full_text_search_reads_the_signature_of_the_definition(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT symbols.defined_in FROM symbols_fts "
            "JOIN symbols ON symbols.id = symbols_fts.rowid WHERE symbols_fts MATCH ? ORDER BY 1",
            "signature:Base",
        )

        assert rows == [
            ("loom.core._internal.store.Store",),
            ("loom.core.base.Base",),
            ("loom.core.engine.Engine",),
        ]

    def test_relations_join_symbol_rows(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT source.defined_in, target.defined_in, relations.kind FROM relations "
            "JOIN symbols AS source ON source.id = relations.source_symbol "
            "JOIN symbols AS target ON target.id = relations.target_symbol "
            "WHERE source.defined_in = ?",
            "loom.core._internal.store.Store",
        )

        assert rows == [("loom.core._internal.store.Store", "loom.core.base.Base", "extends")]


class TestIndexWriterChecks:
    def test_a_check_keeps_its_catalogue_fields(self, index: Path) -> None:
        rows = _rows(index, "SELECT * FROM checks")

        assert rows == [
            (
                "loom.rest.E001",
                "error",
                "loom.rest",
                "loom.rest.checks",
                "Id of the check refusing an anonymous API.",
                "Deploy checks of the REST area.",
                "guides/rest.md#deploy-checks",
            )
        ]


class TestIndexWriterDocs:
    def test_sections_keep_their_slug_and_text(self, index: Path) -> None:
        rows = _rows(index, "SELECT slug, page_title, heading, level, body FROM doc_sections")

        assert rows == [
            ("guides/rest.md#rest", "REST", "REST", 1, "Serve use cases over HTTP."),
            (
                "guides/rest.md#deploy-checks",
                "REST",
                "Deploy checks",
                2,
                "Checking before deploying.",
            ),
        ]

    def test_full_text_search_matches_word_forms(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT doc_sections.slug FROM doc_sections_fts "
            "JOIN doc_sections ON doc_sections.id = doc_sections_fts.rowid "
            "WHERE doc_sections_fts MATCH ?",
            "checks",
        )

        assert rows == [("guides/rest.md#deploy-checks",)]


class TestIndexWriterChanges:
    def test_a_change_keeps_its_version_parts_and_every_migration(self, index: Path) -> None:
        rows = _rows(
            index,
            "SELECT version, major, minor, patch, pre, kind, area, summary, migrations "
            "FROM changes ORDER BY id",
        )

        assert [(*row[:-1], json.loads(str(row[-1]))) for row in rows] == [
            (
                "12.0.0rc1",
                12,
                0,
                0,
                "rc1",
                "breaking",
                "rest",
                "Routes need a name.",
                ["name them.", "rename the rest."],
            ),
            ("11.1.0", 11, 1, 0, None, "behaviour", None, "Logs go to stderr.", []),
        ]


class TestIndexWriterFile:
    def test_the_index_is_one_file_in_delete_journal_mode(self, index: Path) -> None:
        rows = _rows(index, "PRAGMA journal_mode")

        assert (rows, sorted(path.name for path in index.parent.iterdir())) == (
            [("delete",)],
            ["loom-index.db"],
        )

    def test_writing_replaces_an_existing_file(self, tmp_path: Path) -> None:
        path = tmp_path / "loom-index.db"
        path.write_text("not an index", encoding="utf-8")

        IndexWriter(path).write(_contents())

        assert _rows(
            path, f"SELECT value FROM {META_TABLE} WHERE key = ?", MetaKey.LOOM_VERSION
        ) == [("12.0.0rc1",)]

    def test_a_failed_write_leaves_the_previous_file_alone(self, tmp_path: Path) -> None:
        path = tmp_path / "loom-index.db"
        path.write_text("previous", encoding="utf-8")
        unreleased = ChangeEntry(ChangeKind.BREAKING, None, "Something changed.")

        with pytest.raises(ValueError, match="no version"):
            IndexWriter(path).write(_contents(changes=(unreleased,)))

        assert [each.name for each in tmp_path.iterdir()] == ["loom-index.db"]
        assert path.read_text(encoding="utf-8") == "previous"


class TestIndexWriterExtras:
    def test_a_public_name_keeps_its_own_extra_and_the_definition_its_own(
        self, tmp_path: Path
    ) -> None:
        checkout = tmp_path / "checkout"
        for relative, text in {
            "loom/__init__.py": "",
            "loom/core/loader.py": (
                'def load() -> None:\n    import_optional("loom.island", extra="island-extra")\n'
            ),
            "loom/core/thing.py": "class Thing: ...\n",
            "loom/island/__init__.py": 'from loom.core.thing import Thing\n\n__all__ = ["Thing"]\n',
        }.items():
            path = checkout / "src" / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        source = LoomSource.read(checkout)
        contents = replace(
            _contents(), source=source, api=PublicApi.read(checkout, source), relations=()
        )
        path = tmp_path / "loom-index.db"

        IndexWriter(path).write(contents)

        assert _rows(
            path,
            "SELECT symbol_names.qualified_name, symbol_names.requires_extra, "
            "symbols.requires_extra FROM symbol_names "
            "JOIN symbols ON symbols.id = symbol_names.symbol_id "
            "WHERE symbols.defined_in = 'loom.core.thing.Thing' ORDER BY 1",
        ) == [
            ("loom.core.thing.Thing", None, None),
            ("loom.island.Thing", "island-extra", None),
        ]
