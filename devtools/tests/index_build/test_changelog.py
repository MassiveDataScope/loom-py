"""Breaking changes read from CHANGELOG.md, each with the version that released it."""

from __future__ import annotations

from pathlib import Path

import pytest
from packaging.version import InvalidVersion, Version

from loom_devtools.index_build.changelog import SUMMARY_LIMIT, ChangeEntry, Changelog

_TWO_RELEASES = """\
# Changelog

## [12.0.0](https://example.test) (2026-12-23)


### ⚠ BREAKING CHANGES

* **stores:** move the ports. Then the rest.
* a store is removed

### Features

* **cache:** take.

## [11.1.0](https://example.test) (2026-12-09)

### Features

* **etl:** read.

## [11.0.1](https://example.test) (2026-12-04)

### ⚠ BREAKING CHANGES

* **prefect:** reject empty names
"""


def _only_entry(bullet: str) -> ChangeEntry:
    (entry,) = Changelog.parse(
        f"## [12.0.0](https://example.test) (2026-12-23)\n\n### ⚠ BREAKING CHANGES\n\n{bullet}\n"
    ).entries
    return entry


class TestChangelog:
    def test_reads_only_the_breaking_changes_of_each_release(self) -> None:
        assert Changelog.parse(_TWO_RELEASES).entries == (
            ChangeEntry(Version("12.0.0"), "stores", "move the ports."),
            ChangeEntry(Version("12.0.0"), None, "a store is removed"),
            ChangeEntry(Version("11.0.1"), "prefect", "reject empty names"),
        )

    def test_reads_a_heading_with_a_variation_selector(self) -> None:
        changelog = Changelog.parse(_TWO_RELEASES.replace("⚠", "⚠️"))

        assert len(changelog.entries) == 3

    def test_a_changelog_without_releases_has_no_changes(self) -> None:
        assert Changelog.parse("# Changelog\n").entries == ()

    def test_refuses_a_release_heading_without_a_version(self) -> None:
        with pytest.raises(InvalidVersion):
            Changelog.parse(_TWO_RELEASES.replace("[12.0.0]", "[next]"))

    def test_reads_the_changelog_of_a_checkout(self, tmp_path: Path) -> None:
        (tmp_path / "CHANGELOG.md").write_text(_TWO_RELEASES, encoding="utf-8")

        assert Changelog.read(tmp_path) == Changelog.parse(_TWO_RELEASES)


class TestChangeEntry:
    def test_the_area_may_hold_parentheses(self) -> None:
        assert _only_entry("* **stores (sqlalchemy):** x").area == "stores (sqlalchemy)"

    def test_the_summary_joins_the_lines_of_its_sentence(self) -> None:
        entry = _only_entry("* **ai:** the provider\n  starts early. The hook runs last.")

        assert entry.summary == "the provider starts early."

    @pytest.mark.parametrize("abbreviation", ["e.g.", "i.e.", "etc.", "vs.", "E.g.", "v1.2"])
    def test_the_summary_runs_past_abbreviations_and_versions(self, abbreviation: str) -> None:
        entry = _only_entry(f"* **ai:** one {abbreviation} two. Three.")

        assert entry.summary == f"one {abbreviation} two."

    def test_the_summary_leaves_out_the_links_a_bullet_ends_with(self) -> None:
        links = "([#494](https://example.test/494)) ([ab12cd3](https://example.test/ab12cd3))"

        assert _only_entry(f"* **ai:** see [the guide](a.md) {links}").summary == (
            "see [the guide](a.md)"
        )

    def test_a_long_summary_is_cut(self) -> None:
        summary = _only_entry(f"* **ai:** {'word ' * 200}").summary

        assert (len(summary), summary[-1]) == (SUMMARY_LIMIT, "…")
