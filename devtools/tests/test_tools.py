"""DevtoolsTools: one method per MCP tool, over the index, the installation and loom check."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import msgspec
import pytest
from loom.cli.report import CheckReportDocument

from loom_devtools.index.reader import DevtoolsIndex
from loom_devtools.tools import (
    CONFIG_ERROR_LIMIT,
    FINDING_TEXT_LIMIT,
    REPORTED_RESULTS_LIMIT,
    UPGRADE_NOTES_CHARACTERS,
    CheckReport,
)
from tests.index_files import SmallIndex
from tests.tool_builders import INDEXED_VERSION, devtools_tools, small_index


@pytest.fixture
def index(tmp_path: Path) -> DevtoolsIndex:
    return DevtoolsIndex.open(small_index().write(tmp_path / "index.db"))


class TestInfo:
    def test_reports_the_installation_and_the_index(self, index: DevtoolsIndex) -> None:
        info = devtools_tools(index, Path.cwd()).info()

        assert info.model_dump() == {
            "loom_version": "12.0.0",
            "devtools_version": "12.0.0",
            "index_loom_version": "12.0.0",
            "version_mismatch": False,
            "python_version": "3.14.3",
            "installed_extras": ["cli"],
            "missing_extras": ["rest"],
            "has_fts5": True,
        }


class TestVersionMismatch:
    def test_every_index_tool_flags_it_and_still_answers(self, index: DevtoolsIndex) -> None:
        tools = devtools_tools(index, Path.cwd(), loom_version="11.1.0")

        answers = [
            tools.info(),
            tools.explain_check("loom.rest.E001"),
            tools.docs_search("authentication"),
            tools.docs_get("guides/rest.md#authentication"),
            tools.upgrade_notes("11.1.0"),
            tools.api_search("IntoHistory"),
            tools.api_get("loom.etl.IntoHistory"),
        ]

        assert [answer.version_mismatch for answer in answers] == [True] * len(answers)
        assert tools.api_get("loom.etl.IntoHistory").symbol is not None


class TestExplainCheck:
    def test_describes_a_check_with_its_documentation(self, index: DevtoolsIndex) -> None:
        explanation = devtools_tools(index, Path.cwd()).explain_check("loom.rest.E001")

        assert explanation.check is not None
        assert (explanation.check.level, explanation.check.summary) == (
            "error",
            "REST needs authentication.",
        )
        assert explanation.check.docs is not None
        assert explanation.check.docs.body == "JWT keys and audiences."
        assert explanation.error is None

    def test_an_unknown_id_is_a_not_found_answer(self, index: DevtoolsIndex) -> None:
        explanation = devtools_tools(index, Path.cwd()).explain_check("loom.rest.E999")

        assert explanation.check is None
        assert explanation.error is not None
        assert explanation.error.kind == "not_found"
        assert "loom.rest.E999" in explanation.error.message


class TestSearches:
    def test_docs_search_quotes_the_matching_section(self, index: DevtoolsIndex) -> None:
        found = devtools_tools(index, Path.cwd()).docs_search("audiences")

        assert [(match.slug, match.heading) for match in found.matches] == [
            ("guides/rest.md#authentication", "Authentication")
        ]

    def test_api_search_finds_a_symbol_by_name(self, index: DevtoolsIndex) -> None:
        found = devtools_tools(index, Path.cwd()).api_search("IntoHistory", limit=1)

        assert [(match.name, match.requires_extra) for match in found.matches] == [
            ("loom.etl.IntoHistory", "etl-polars")
        ]


class TestDocsGet:
    def test_returns_the_section_whole_with_its_subsections(self, index: DevtoolsIndex) -> None:
        tools = devtools_tools(index, Path.cwd())

        guide = tools.docs_get("migration/12.0.md#upgrade-to-120").section

        assert guide is not None
        assert [link.model_dump() for link in guide.subsections] == [
            {"slug": "migration/12.0.md#stores", "heading": "Stores"}
        ]
        stores = tools.docs_get(guide.subsections[0].slug).section
        assert stores is not None
        assert (stores.body, stores.subsections) == ("Rename the stores.", [])

    def test_an_unknown_slug_is_a_not_found_answer(self, index: DevtoolsIndex) -> None:
        found = devtools_tools(index, Path.cwd()).docs_get("guides/rest.md#nothing")

        assert found.section is None
        assert found.error is not None
        assert found.error.kind == "not_found"


class TestApiGet:
    def test_returns_the_definition_and_its_relations(self, index: DevtoolsIndex) -> None:
        found = devtools_tools(index, Path.cwd()).api_get("loom.etl.IntoHistory")

        assert found.symbol is not None
        assert found.symbol.signature == "class IntoHistory(Target)"
        assert [(each.kind, each.names) for each in found.symbol.outgoing] == [
            ("extends", ["loom.etl.Target"])
        ]

    def test_an_unknown_name_is_a_not_found_answer(self, index: DevtoolsIndex) -> None:
        found = devtools_tools(index, Path.cwd()).api_get("loom.etl.Nothing")

        assert found.symbol is None
        assert found.error is not None
        assert found.error.kind == "not_found"


class TestUpgradeNotes:
    def test_lists_the_changes_after_the_version(self, index: DevtoolsIndex) -> None:
        notes = devtools_tools(index, Path.cwd()).upgrade_notes("11.1.0")

        assert [(change.version, change.kind, change.summary) for change in notes.changes] == [
            ("12.0.0", "breaking", "Renamed names."),
            ("12.0.0", "behaviour", "Logs change level."),
        ]
        assert notes.changes[0].migrations == ["Use loom.names."]
        assert [guide.slug for guide in notes.guides] == ["migration/12.0.md#upgrade-to-120"]
        assert (notes.to_version, notes.total, notes.next_offset, notes.truncated) == (
            "12.0.0",
            2,
            None,
            False,
        )

    def test_pages_by_entries(self, index: DevtoolsIndex) -> None:
        tools = devtools_tools(index, Path.cwd())

        first = tools.upgrade_notes("11.0.0", limit=2)
        rest = tools.upgrade_notes("11.0.0", offset=2, limit=2)

        assert [change.summary for change in (*first.changes, *rest.changes)] == [
            "Before the range.",
            "Renamed names.",
            "Logs change level.",
        ]
        assert (first.next_offset, rest.next_offset, first.truncated) == (2, None, False)

    def test_a_page_past_its_characters_is_cut_and_marked(self, tmp_path: Path) -> None:
        synthetic = SmallIndex(loom_version=INDEXED_VERSION)
        migration = "m" * (UPGRADE_NOTES_CHARACTERS // 4)
        for number in range(6):
            synthetic.add_change("12.0.0", f"Change {number}.", migrations=[migration])
        index = DevtoolsIndex.open(synthetic.write(tmp_path / "index.db"))

        notes = devtools_tools(index, tmp_path).upgrade_notes("11.1.0", limit=6)

        assert (len(notes.changes), notes.total, notes.next_offset, notes.truncated) == (
            3,
            6,
            3,
            True,
        )
        assert notes.changes[0].migrations == [migration]

    def test_an_entry_longer_than_a_page_still_comes_whole(self, tmp_path: Path) -> None:
        synthetic = SmallIndex(loom_version=INDEXED_VERSION)
        migration = "m" * (UPGRADE_NOTES_CHARACTERS + 1)
        synthetic.add_change("12.0.0", "Huge.", migrations=[migration])
        synthetic.add_change("12.0.0", "Next.")
        index = DevtoolsIndex.open(synthetic.write(tmp_path / "index.db"))

        notes = devtools_tools(index, tmp_path).upgrade_notes("11.1.0")

        assert [change.migrations for change in notes.changes] == [[migration]]
        assert (notes.next_offset, notes.truncated) == (1, True)

    @pytest.mark.parametrize(
        ("small_before", "limit"),
        [(0, 1), (2, 3)],
        ids=["alone in its window", "last of the changes, limit to spare"],
    )
    def test_an_entry_past_the_characters_marks_the_page_truncated(
        self, tmp_path: Path, small_before: int, limit: int
    ) -> None:
        synthetic = SmallIndex(loom_version=INDEXED_VERSION)
        for number in range(small_before):
            synthetic.add_change("12.0.0", f"Small {number}.")
        huge = "m" * 70_000
        synthetic.add_change("12.0.0", "Huge.", migrations=[huge])
        index = DevtoolsIndex.open(synthetic.write(tmp_path / "index.db"))

        notes = devtools_tools(index, tmp_path).upgrade_notes(
            "11.1.0", offset=small_before, limit=limit
        )

        assert [change.migrations for change in notes.changes] == [[huge]]
        assert (notes.next_offset, notes.truncated) == (None, True)

    def test_an_empty_to_version_means_the_indexed_one(self, index: DevtoolsIndex) -> None:
        notes = devtools_tools(index, Path.cwd()).upgrade_notes("11.1.0", to_version="")

        assert (notes.to_version, notes.total, notes.error) == ("12.0.0", 2, None)

    @pytest.mark.parametrize(
        ("from_version", "to_version", "reason"),
        [
            ("eleven", None, "eleven"),
            ("12.0.0", "11.0.0", "11.0.0 is older than 12.0.0"),
            ("9" * 20, None, "is older than"),
            ("11.1.0", "13.0.0", "the index ends at 12.0.0; install loom-devtools 13.0.0"),
        ],
        ids=["not a version", "backwards", "huge", "past the index"],
    )
    def test_a_range_without_notes_is_a_structured_error(
        self, index: DevtoolsIndex, from_version: str, to_version: str | None, reason: str
    ) -> None:
        notes = devtools_tools(index, Path.cwd()).upgrade_notes(from_version, to_version)

        assert (notes.changes, notes.guides) == ([], [])
        assert notes.error is not None
        assert notes.error.kind == "invalid_version"
        assert reason in notes.error.message


@pytest.mark.anyio
class TestCheck:
    @pytest.fixture
    def anyio_backend(self) -> str:
        return "asyncio"

    async def test_returns_the_report_of_the_project(
        self, index: DevtoolsIndex, tmp_path: Path
    ) -> None:
        (tmp_path / "app.yaml").write_text("app:\n  name: demo\n", encoding="utf-8")

        outcome = await devtools_tools(index, tmp_path).check(["app.yaml"], skip=["app.rest"])

        assert outcome.error is None
        assert outcome.report is not None
        assert (outcome.report.format_version, outcome.report.errors) == (1, 0)

    async def test_a_refused_path_is_a_structured_error(
        self, index: DevtoolsIndex, tmp_path: Path
    ) -> None:
        outcome = await devtools_tools(index, tmp_path).check(["../elsewhere.yaml"])

        assert outcome.report is None
        assert outcome.error is not None
        assert outcome.error.kind == "usage_error"

    async def test_a_long_config_error_is_cut_and_marked(
        self, index: DevtoolsIndex, tmp_path: Path
    ) -> None:
        long_module = "m" * (CONFIG_ERROR_LIMIT * 2)
        (tmp_path / "app.yaml").write_text(
            f"app:\n  name: demo\nchecks:\n  modules: [{long_module}]\n", encoding="utf-8"
        )

        outcome = await devtools_tools(index, tmp_path).check(["app.yaml"])

        assert outcome.report is not None
        assert outcome.report.config_error is not None
        assert outcome.report.config_error.startswith("checks.modules entry")
        assert (len(outcome.report.config_error), outcome.report.truncated) == (
            CONFIG_ERROR_LIMIT,
            True,
        )


def _document(results: list[dict[str, Any]], config_error: str | None = None) -> Any:
    return msgspec.convert(
        {
            "format_version": 1,
            "environment": "production",
            "checked": [],
            "skipped": [],
            "silenced": [],
            "results": results,
            "jobs_without_service": ["SendInvoice"],
            "errors": len(results),
            "warnings": 0,
            "config_error": config_error,
        },
        CheckReportDocument,
    )


def _result(number: int, text: str = "short") -> dict[str, Any]:
    return {"id": f"acme.E{number:03d}", "level": "error", "message": text, "hint": text}


class TestCheckReport:
    def test_a_small_report_comes_whole(self) -> None:
        report = CheckReport.from_document(_document([_result(1)]))

        assert ([result.message for result in report.results], report.truncated) == (
            ["short"],
            False,
        )
        assert report.jobs_without_service == ["SendInvoice"]

    def test_long_texts_and_too_many_results_are_cut_and_marked(self) -> None:
        long_text = "x" * (FINDING_TEXT_LIMIT * 2)
        many = [_result(number, long_text) for number in range(REPORTED_RESULTS_LIMIT + 50)]

        report = CheckReport.from_document(_document(many))

        assert len(report.results) == REPORTED_RESULTS_LIMIT
        assert {(len(result.message), len(result.hint)) for result in report.results} == {
            (FINDING_TEXT_LIMIT, FINDING_TEXT_LIMIT)
        }
        assert (report.errors, report.truncated) == (REPORTED_RESULTS_LIMIT + 50, True)
