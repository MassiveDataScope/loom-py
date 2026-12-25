"""DevtoolsIndex: the queries the MCP tools answer from, over a read-only index file."""

from __future__ import annotations

import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from typing import Final

import pytest

from loom_devtools.index.reader import (
    EXCERPT_TOKENS,
    WHOLE_SECTION_LIMIT,
    ChangeNote,
    CheckEntry,
    DevtoolsIndex,
    DevtoolsIndexError,
    DocMatch,
    DocSection,
    FullTextSearchUnavailableError,
    IndexSchemaError,
    RelatedSymbols,
    SectionLink,
    SymbolMatch,
    SymbolMember,
)
from loom_devtools.index.schema import META_TABLE, SCHEMA_VERSION, SYMBOLS_FTS_TABLE, MetaKey
from loom_devtools.installation import LoomInstallation
from tests.index_files import SmallIndex, write_meta_only_index

PACKAGED_INDEX = (
    Path(__file__).resolve().parents[2] / "src" / "loom_devtools" / "data" / "loom-index.db"
)
_RELATION_CALLERS = 25

_INTO_HISTORY_DOC = "Write a target table as history.\n\nKeeps every version of each row."


def _small_index() -> SmallIndex:
    index = SmallIndex(loom_version="12.0.0")
    target = index.add_symbol(
        "loom.etl.declarative.target._base.Target",
        ["loom.etl.Target"],
        kind="class",
        signature="class Target",
        docstring="Where a step writes.",
    )
    into_history = index.add_symbol(
        "loom.etl.declarative.target._history.IntoHistory",
        ["loom.etl.declarative.IntoHistory", "loom.etl.IntoHistory"],
        kind="class",
        signature="class IntoHistory(Target)",
        docstring=_INTO_HISTORY_DOC,
        requires_extra="etl",
    )
    index.add_symbol(
        "loom.etl.declarative.target._history.IntoHistory.__init__",
        ["loom.etl.IntoHistory.__init__"],
        kind="method",
        signature="def __init__(self, keys: IntoHistoryKeys) -> None",
        docstring="Build an IntoHistory: IntoHistory keys, IntoHistory boundaries.",
    )
    create_app = index.add_symbol(
        "loom.composition.build.create_app",
        ["loom.composition.build.create_app", "loom.composition.create_app"],
        signature="def create_app(*config_paths: str) -> object",
        docstring="Compose an application from configuration.",
    )
    index.add_symbol(
        "loom.cli.serve.APPLICATION_FACTORY",
        ["loom.cli.serve.APPLICATION_FACTORY"],
        kind="variable",
        docstring="The create_app factory: create_app, create_app and create_app again.",
    )
    index.add_symbol(
        "loom.core.config.observability.OtelConfig",
        ["loom.core.config.observability.OtelConfig", "loom.etl.OtelConfig"],
        kind="class",
        signature="class OtelConfig",
        docstring="Where traces go.",
        name_extras={"loom.etl.OtelConfig": "etl-polars"},
    )
    for twin in ("loom.b.twin", "loom.a.twin"):
        index.add_symbol(twin, [twin], docstring="A twin.")
    index.add_relation(into_history, target, "extends")
    index.add_relation(create_app, into_history, "instantiates")
    for number in range(_RELATION_CALLERS):
        caller = index.add_symbol(f"loom.jobs.step_{number:02}", [f"loom.jobs.step_{number:02}"])
        index.add_relation(caller, create_app, "calls")
    index.add_section(
        "guides/rest.md#deploy-checks",
        "REST",
        "Deploy checks",
        "A deployed API refuses anonymous callers. Run the deploy checks in CI.",
    )
    index.add_section(
        "guides/etl.md#history", "ETL", "History", "IntoHistory keeps versions, in CI too."
    )
    index.add_check(
        "loom.rest.E001",
        summary="Refuses an anonymous API.",
        area_summary="Deploy checks of the REST area.",
        docs_slug="guides/rest.md#deploy-checks",
    )
    index.add_check("loom.config.W001", level="warning", summary="Password in a URL.")
    index.add_change("11.0.0", "Before the start.")
    index.add_change("11.1.0rc1", "A candidate of the start.")
    index.add_change("11.1.0", "The start itself.")
    index.add_change("12.0.0", "Routes need a name.", area="rest")
    index.add_change("12.0.0", "Logs go to stderr.")
    index.add_change("11.2.0.dev3", "A development build.", area="etl")
    index.add_change("12.0.0rc1", "Candidate.", area="cli")
    index.add_change("12.0.1", "After the installed one.")
    return index


@pytest.fixture(scope="module")
def index_path(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """A small index built for 12.0.0: a few symbols, two sections, two checks, changes."""
    return _small_index().write(tmp_path_factory.mktemp("index") / "loom index #1.db")


@pytest.fixture(scope="module")
def index(index_path: Path) -> DevtoolsIndex:
    return DevtoolsIndex.open(index_path)


class TestDevtoolsIndexOpen:
    def test_it_describes_the_index_from_meta(self, index: DevtoolsIndex) -> None:
        assert (index.loom_version, index.codegraph_version, index.built_at) == (
            "12.0.0",
            "0.9.3",
            datetime(2026, 12, 14, 9, 30, tzinfo=UTC),
        )

    def test_it_refuses_an_index_of_another_schema_version(self, tmp_path: Path) -> None:
        path = SmallIndex(schema_version=SCHEMA_VERSION + 1).write(tmp_path / "index.db")

        with pytest.raises(IndexSchemaError, match=f"schema version {SCHEMA_VERSION + 1}"):
            DevtoolsIndex.open(path)

    def test_it_refuses_a_file_that_is_not_an_index(self, tmp_path: Path) -> None:
        path = tmp_path / "other.db"
        with closing(sqlite3.connect(path)) as connection:
            connection.execute("CREATE TABLE other (id INTEGER)")

        with pytest.raises(IndexSchemaError, match="not a loom-devtools index"):
            DevtoolsIndex.open(path)

    def test_it_refuses_an_index_without_its_tables(self, tmp_path: Path) -> None:
        path = write_meta_only_index(tmp_path / "index.db", "12.0.0")

        with pytest.raises(IndexSchemaError, match="not a complete loom-devtools index"):
            DevtoolsIndex.open(path)

    def test_it_refuses_an_index_missing_its_full_text_table(self, tmp_path: Path) -> None:
        path = SmallIndex().write(tmp_path / "index.db")
        with closing(sqlite3.connect(path)) as connection:
            connection.execute(f"DROP TABLE {SYMBOLS_FTS_TABLE}")

        with pytest.raises(IndexSchemaError, match="no such table"):
            DevtoolsIndex.open(path)

    def test_it_refuses_a_build_time_that_is_not_iso(self, tmp_path: Path) -> None:
        path = SmallIndex().write(tmp_path / "index.db")
        with closing(sqlite3.connect(path)) as connection, connection:
            connection.execute(
                f"UPDATE {META_TABLE} SET value = 'yesterday' WHERE key = ?", (MetaKey.BUILT_AT,)
            )

        with pytest.raises(IndexSchemaError, match="built_at"):
            DevtoolsIndex.open(path)

    def test_a_relative_path_survives_a_change_of_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        SmallIndex().write(tmp_path / "index.db")
        monkeypatch.chdir(tmp_path)
        index = DevtoolsIndex.open(Path("index.db"))
        monkeypatch.chdir(tmp_path.parent)

        assert index.search_symbols("anything") == ()

    def test_it_refuses_a_missing_file(self, tmp_path: Path) -> None:
        with pytest.raises(DevtoolsIndexError, match="no index at"):
            DevtoolsIndex.open(tmp_path / "missing.db")

    def test_it_explains_a_sqlite_without_the_full_text_module(self, tmp_path: Path) -> None:
        path = SmallIndex().write(tmp_path / "index.db")
        _declare_with_unknown_module(path, SYMBOLS_FTS_TABLE)

        with pytest.raises(FullTextSearchUnavailableError, match="FTS5"):
            DevtoolsIndex.open(path)

    def test_it_never_writes_to_the_file(self, index_path: Path) -> None:
        before = index_path.read_bytes()

        DevtoolsIndex.open(index_path).search_symbols("IntoHistory")

        assert index_path.read_bytes() == before

    def test_its_version_is_compared_with_the_installed_one(self, index: DevtoolsIndex) -> None:
        installed = LoomInstallation(
            loom_version="12.0.1",
            devtools_version="12.0.1",
            python_version="3.13.0",
            installed_extras=(),
            missing_extras=(),
            has_fts5=True,
        )

        assert installed.has_version_mismatch(index.loom_version)


def _declare_with_unknown_module(path: Path, table: str) -> None:
    """Make *table* a virtual table of a module no SQLite has, as FTS5 is to one without it."""
    with closing(sqlite3.connect(path)) as connection, connection:
        connection.execute("PRAGMA writable_schema = ON")
        connection.execute(
            "UPDATE sqlite_master SET sql = ? WHERE name = ?",
            (f"CREATE VIRTUAL TABLE {table} USING nofts(names, signature, docstring)", table),
        )


class TestSearchSymbols:
    def test_a_definition_named_as_the_query_comes_first(self, index: DevtoolsIndex) -> None:
        matches = index.search_symbols("IntoHistory", limit=2)

        assert [match.name for match in matches] == [
            "loom.etl.IntoHistory",
            "loom.etl.IntoHistory.__init__",
        ]

    def test_a_name_in_the_case_of_the_query_beats_the_same_name_in_another(
        self, tmp_path: Path
    ) -> None:
        symbols = SmallIndex()
        symbols.add_symbol("loom.a.Spec.job", ["loom.a.Spec.job"], kind="variable")
        symbols.add_symbol("loom.b.Job", ["loom.b.Job"], kind="class", docstring="Work.")
        index = DevtoolsIndex.open(symbols.write(tmp_path / "index.db"))

        names = [index.search_symbols(query)[0].name for query in ("Job", "job")]

        assert names == ["loom.b.Job", "loom.a.Spec.job"]

    def test_a_name_with_underscores_beats_a_docstring_repeating_it(
        self, index: DevtoolsIndex
    ) -> None:
        matches = index.search_symbols("create_app", limit=2)

        assert [match.name for match in matches] == [
            "loom.composition.create_app",
            "loom.cli.serve.APPLICATION_FACTORY",
        ]

    def test_a_match_describes_its_principal_public_name(self, index: DevtoolsIndex) -> None:
        match = index.search_symbols("IntoHistory", limit=1)[0]

        assert match == SymbolMatch(
            name="loom.etl.IntoHistory",
            kind="class",
            module="loom.etl",
            signature="class IntoHistory(Target)",
            summary="Write a target table as history.",
            requires_extra="etl",
        )

    def test_a_match_needs_the_extra_of_its_principal_name(self, index: DevtoolsIndex) -> None:
        match = index.search_symbols("OtelConfig", limit=1)[0]

        assert (match.name, match.requires_extra) == ("loom.etl.OtelConfig", "etl-polars")

    def test_ties_are_ordered_by_name(self, index: DevtoolsIndex) -> None:
        matches = index.search_symbols("twin")

        assert [match.name for match in matches] == ["loom.a.twin", "loom.b.twin"]

    def test_the_limit_bounds_the_matches(self, index: DevtoolsIndex) -> None:
        assert len(index.search_symbols("step", limit=3)) == 3

    @pytest.mark.parametrize("limit", [0, 51], ids=["zero", "over-fifty"])
    def test_a_limit_out_of_range_is_refused(self, index: DevtoolsIndex, limit: int) -> None:
        with pytest.raises(ValueError, match="between 1 and 50"):
            index.search_symbols("twin", limit=limit)

    @pytest.mark.parametrize(
        "query",
        ['"IntoHistory', "IntoHistory*", "-IntoHistory", "loom.etl:IntoHistory", "(IntoHistory))"],
        ids=["quote", "star", "minus", "column", "parentheses"],
    )
    def test_operators_in_the_query_are_read_as_text(
        self, index: DevtoolsIndex, query: str
    ) -> None:
        matches = index.search_symbols(query)

        assert "loom.etl.IntoHistory" in [match.name for match in matches]

    def test_the_limit_is_checked_even_without_words(self, index: DevtoolsIndex) -> None:
        with pytest.raises(ValueError, match="between 1 and 50"):
            index.search_symbols("", limit=0)

    def test_a_word_found_nowhere_falls_back_to_any_word(self, index: DevtoolsIndex) -> None:
        matches = index.search_symbols("IntoHistory zeppelin")

        assert {match.name for match in matches} == {
            match.name for match in index.search_symbols("IntoHistory")
        }

    def test_every_word_found_together_keeps_to_them(self, index: DevtoolsIndex) -> None:
        matches = index.search_symbols("IntoHistory keys")

        assert [match.name for match in matches] == ["loom.etl.IntoHistory.__init__"]

    def test_a_nul_separates_words(self, index: DevtoolsIndex) -> None:
        assert index.search_symbols("IntoHistory\0keys") == index.search_symbols("IntoHistory keys")

    @pytest.mark.parametrize("query", ['"', "()", "  ", "* - :", "\0"])
    def test_a_query_without_words_finds_nothing(self, index: DevtoolsIndex, query: str) -> None:
        assert index.search_symbols(query) == ()


class TestSymbol:
    def test_any_public_name_finds_the_definition(self, index: DevtoolsIndex) -> None:
        by_public_name = index.symbol("loom.etl.declarative.IntoHistory")
        by_definition = index.symbol("loom.etl.declarative.target._history.IntoHistory")

        assert by_public_name == by_definition is not None

    def test_it_lists_every_public_name_principal_first(self, index: DevtoolsIndex) -> None:
        definition = index.symbol("loom.etl.IntoHistory")

        assert definition is not None
        assert definition.names == ("loom.etl.IntoHistory", "loom.etl.declarative.IntoHistory")

    def test_it_keeps_the_whole_docstring(self, index: DevtoolsIndex) -> None:
        definition = index.symbol("loom.etl.IntoHistory")

        assert definition is not None
        assert (definition.docstring, definition.requires_extra) == (_INTO_HISTORY_DOC, "etl")

    @pytest.mark.parametrize(
        ("asked", "extra"),
        [
            ("loom.core.config.observability.OtelConfig", None),
            ("loom.etl.OtelConfig", "etl-polars"),
        ],
        ids=["core path", "etl path"],
    )
    def test_it_needs_the_extra_of_the_name_asked_for(
        self, index: DevtoolsIndex, asked: str, extra: str | None
    ) -> None:
        definition = index.symbol(asked)

        assert definition is not None
        assert definition.requires_extra == extra

    def test_a_class_lists_the_members_it_defines(self, index: DevtoolsIndex) -> None:
        definition = index.symbol("loom.etl.IntoHistory")

        assert definition is not None
        assert definition.members == (
            SymbolMember(
                "__init__",
                "def __init__(self, keys: IntoHistoryKeys) -> None",
                "Build an IntoHistory: IntoHistory keys, IntoHistory boundaries.",
            ),
        )

    def test_a_nested_or_sibling_definition_is_not_a_member(self, tmp_path: Path) -> None:
        rows = SmallIndex()
        for name, kind in {
            "loom.jobs.Job": "class",
            "loom.jobs.Job.Meta": "class",
            "loom.jobs.Job.Meta.queue": "variable",
            "loom.jobs.JobService": "class",
        }.items():
            rows.add_symbol(name, [name], kind=kind)
        definition = DevtoolsIndex.open(rows.write(tmp_path / "index.db")).symbol("loom.jobs.Job")

        assert definition is not None
        assert [member.name for member in definition.members] == ["Meta"]

    def test_relations_name_the_other_end_by_its_public_name(self, index: DevtoolsIndex) -> None:
        definition = index.symbol("loom.etl.IntoHistory")

        assert definition is not None
        assert (definition.outgoing, definition.incoming) == (
            (RelatedSymbols("extends", ("loom.etl.Target",), total=1),),
            (RelatedSymbols("instantiates", ("loom.composition.create_app",), total=1),),
        )

    def test_relations_of_a_kind_are_bounded_and_counted(self, index: DevtoolsIndex) -> None:
        definition = index.symbol("loom.composition.create_app")

        assert definition is not None
        calls = definition.incoming[0]
        assert (calls.kind, len(calls.names), calls.total, calls.names[0]) == (
            "calls",
            20,
            _RELATION_CALLERS,
            "loom.jobs.step_00",
        )

    def test_an_unknown_name_finds_nothing(self, index: DevtoolsIndex) -> None:
        assert index.symbol("loom.etl.Nowhere") is None


_BELOW: Final = "\n\n### detail\n\n"
_LONGEST_HALF: Final = (WHOLE_SECTION_LIMIT - len(_BELOW)) // 2


class TestSection:
    @pytest.fixture
    def guide(self, tmp_path: Path, request: pytest.FixtureRequest) -> DevtoolsIndex:
        """A page whose sections skip a level, followed by another page; long by default."""
        text = getattr(request, "param", "Text." * WHOLE_SECTION_LIMIT)
        docs = SmallIndex()
        for slug, level in [
            ("a.md#top", 1),
            ("a.md#early", 3),
            ("a.md#area", 2),
            ("a.md#detail", 3),
            ("a.md#other", 2),
            ("b.md#next", 2),
        ]:
            docs.add_section(slug, "A", slug.partition("#")[2], text, level=level)
        return DevtoolsIndex.open(docs.write(tmp_path / "index.db"))

    @pytest.mark.parametrize(
        ("slug", "subsections"),
        [
            ("a.md#top", ["a.md#early", "a.md#area", "a.md#other"]),
            ("a.md#area", ["a.md#detail"]),
            ("a.md#other", []),
        ],
        ids=["a page", "stops at its level", "stops at its page"],
    )
    def test_it_links_the_sections_right_under_it(
        self, guide: DevtoolsIndex, slug: str, subsections: list[str]
    ) -> None:
        section = guide.section(slug)

        assert section is not None
        assert [link.slug for link in section.subsections] == subsections

    @pytest.mark.parametrize(
        ("guide", "whole"),
        [("x" * _LONGEST_HALF, True), ("x" * (_LONGEST_HALF + 1), False)],
        indirect=["guide"],
    )
    def test_the_limit_counts_the_sections_below(self, guide: DevtoolsIndex, whole: bool) -> None:
        section = guide.section("a.md#area")

        assert section is not None
        assert (_BELOW in section.body, section.subsections == ()) == (whole, whole)
        assert not whole or len(section.body) == WHOLE_SECTION_LIMIT

    def test_an_unknown_slug_finds_nothing(self, guide: DevtoolsIndex) -> None:
        assert guide.section("a.md#nowhere") is None


class TestMigrationGuidesBetween:
    @pytest.mark.parametrize(
        ("from_version", "to_version", "versions"),
        [
            ("11.1.0", "13.0.0", ["12.0", "13.0"]),
            ("11.1.0", None, ["12.0"]),
            ("12.0.0", "12.1.0", []),
            ("11.1.0", "12.0.0rc1", ["12.0"]),
            ("12.0.0rc1", "12.0.0rc1", []),
        ],
        ids=["oldest first", "up to the indexed one", "already there", "a candidate", "no upgrade"],
    )
    def test_it_links_the_first_section_of_each_guide(
        self, tmp_path: Path, from_version: str, to_version: str | None, versions: list[str]
    ) -> None:
        docs = SmallIndex(loom_version="12.0.0")
        docs.add_section("migration/index.md#guides", "Guides", "Guides", "", level=1)
        for version in ("13.0", "12.0"):
            docs.add_section(f"migration/{version}.md#top", version, version, "", level=1)
            docs.add_section(f"migration/{version}.md#etl", version, "ETL", "")
        index = DevtoolsIndex.open(docs.write(tmp_path / "index.db"))

        guides = index.migration_guides_between(from_version, to_version)

        assert guides == tuple(
            SectionLink(f"migration/{version}.md#top", version) for version in versions
        )


class TestSearchDocs:
    def test_a_section_is_found_by_a_word_form(self, index: DevtoolsIndex) -> None:
        matches = index.search_docs("deploying check")

        assert matches == (
            DocMatch(
                slug="guides/rest.md#deploy-checks",
                page_title="REST",
                heading="Deploy checks",
                excerpt="A deployed API refuses anonymous callers. Run the deploy checks in CI.",
            ),
        )

    def test_the_excerpt_is_bounded(self, tmp_path: Path) -> None:
        index_file = SmallIndex()
        index_file.add_section("long.md#long", "Long", "Long", "word " * 500 + "needle")
        index = DevtoolsIndex.open(index_file.write(tmp_path / "index.db"))

        excerpt = index.search_docs("needle")[0].excerpt

        assert len(excerpt.split()) <= EXCERPT_TOKENS

    def test_operators_in_the_query_are_read_as_text(self, index: DevtoolsIndex) -> None:
        matches = index.search_docs('history: "(keeps*) -versions')

        assert [match.slug for match in matches] == ["guides/etl.md#history"]

    def test_a_limit_out_of_range_is_refused(self, index: DevtoolsIndex) -> None:
        with pytest.raises(ValueError, match="between 1 and 50"):
            index.search_docs("history", limit=51)

    def test_a_query_without_words_finds_nothing(self, index: DevtoolsIndex) -> None:
        assert index.search_docs('"( )"') == ()

    def test_a_word_found_nowhere_falls_back_to_any_word(self, index: DevtoolsIndex) -> None:
        matches = index.search_docs("history zeppelin")

        assert [match.slug for match in matches] == ["guides/etl.md#history"]

    def test_every_word_found_together_keeps_to_them(self, index: DevtoolsIndex) -> None:
        matches = index.search_docs("deploy CI")

        assert [match.slug for match in matches] == ["guides/rest.md#deploy-checks"]

    def test_the_limit_is_checked_even_without_words(self, index: DevtoolsIndex) -> None:
        with pytest.raises(ValueError, match="between 1 and 50"):
            index.search_docs("", limit=0)


class TestCheck:
    def test_a_check_comes_with_its_documentation_section(self, index: DevtoolsIndex) -> None:
        assert index.check_entry("loom.rest.E001") == CheckEntry(
            id="loom.rest.E001",
            level="error",
            area="loom.rest",
            module="loom.rest.checks",
            summary="Refuses an anonymous API.",
            area_summary="Deploy checks of the REST area.",
            docs=DocSection(
                slug="guides/rest.md#deploy-checks",
                page_title="REST",
                heading="Deploy checks",
                body="A deployed API refuses anonymous callers. Run the deploy checks in CI.",
            ),
        )

    def test_a_check_without_documentation_has_no_section(self, index: DevtoolsIndex) -> None:
        check = index.check_entry("loom.config.W001")

        assert check is not None
        assert check.docs is None

    def test_an_unknown_check_finds_nothing(self, index: DevtoolsIndex) -> None:
        assert index.check_entry("loom.rest.E999") is None


class TestChangesBetween:
    def test_it_lists_the_changes_after_one_version_up_to_the_indexed_one(
        self, index: DevtoolsIndex
    ) -> None:
        changes = index.changes_between("11.1.0")

        assert [(change.version, change.summary) for change in changes] == [
            ("11.2.0.dev3", "A development build."),
            ("12.0.0rc1", "Candidate."),
            ("12.0.0", "Routes need a name."),
            ("12.0.0", "Logs go to stderr."),
        ]

    def test_an_upper_version_ends_the_range(self, index: DevtoolsIndex) -> None:
        changes = index.changes_between("11.0.0", "11.1.0")

        assert [change.summary for change in changes] == [
            "A candidate of the start.",
            "The start itself.",
        ]

    def test_a_change_keeps_its_area_and_summary(self, index: DevtoolsIndex) -> None:
        changes = index.changes_between("12.0.0rc1")

        assert changes == (
            ChangeNote(version="12.0.0", area="rest", summary="Routes need a name."),
            ChangeNote(version="12.0.0", area=None, summary="Logs go to stderr."),
        )

    def test_a_range_running_backwards_is_empty(self, index: DevtoolsIndex) -> None:
        assert index.changes_between("12.0.0", "11.0.0") == ()


class TestConcurrentCalls:
    def test_threads_share_one_index(self, index: DevtoolsIndex) -> None:
        queries = ["IntoHistory", "create_app", "twin", "step"] * 8
        expected = [index.search_symbols(query) for query in queries]

        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(index.search_symbols, queries))

        assert results == expected


@pytest.mark.skipif(not PACKAGED_INDEX.is_file(), reason="no index built into data/")
class TestPackagedIndex:
    def test_the_packaged_index_opens(self) -> None:
        with DevtoolsIndex.packaged() as index:
            assert index.loom_version

    def test_the_packaged_index_has_the_changes_of_the_changelog(self) -> None:
        with DevtoolsIndex.packaged() as index:
            assert index.changes_between("11.1.0", "12.0.0")

    @pytest.mark.parametrize(
        ("query", "first"),
        [
            ("create_app", "create_app"),
            ("IntoHistory", "loom.etl.declarative.target.IntoHistory"),
            ("job_service", "loom.composition.AppConfig.job_service"),
        ],
    )
    def test_a_public_name_comes_first(self, query: str, first: str) -> None:
        with DevtoolsIndex.packaged() as index:
            name = index.search_symbols(query, limit=1)[0].name

        assert name.endswith(first)

    def test_a_reexported_name_resolves_to_its_definition(self) -> None:
        with DevtoolsIndex.packaged() as index:
            definition = index.symbol("loom.etl.lineage.LineageConfig")

        assert definition is not None
        assert definition.defined_in == "loom.etl.lineage._config.LineageConfig"
