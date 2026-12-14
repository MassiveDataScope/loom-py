"""Breaking and behaviour changes read from CHANGELOG.md, and the version each belongs to."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest
from packaging.version import Version

from loom_devtools.index_build.changelog import (
    ChangeEntry,
    ChangeKind,
    Changelog,
    ChangelogHistory,
)

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "changelog"
FROZEN_TAGS = ("10.7.0", "11.0.0", "11.1.0")


def _fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


@pytest.fixture(scope="module")
def frozen_changelog() -> Changelog:
    """The CHANGELOG.md of commit c485a295, which the 12.0.0 index was planned on."""
    return Changelog.parse(_fixture("CHANGELOG-c485a295.md"))


@pytest.fixture(scope="module")
def frozen_history(frozen_changelog: Changelog) -> ChangelogHistory:
    """The history of the frozen changelog, with the Unreleased of three tags."""
    tagged = {
        Version(tag): Changelog.parse(_fixture(f"unreleased-v{tag}.md")) for tag in FROZEN_TAGS
    }
    return ChangelogHistory(frozen_changelog, tagged, Version("12.0.0"))


def _only_entry(changelog_text: str) -> ChangeEntry:
    (entry,) = Changelog.parse(changelog_text).unreleased
    return entry


def _frozen_entry(changelog: Changelog, starting_with: str) -> ChangeEntry:
    (entry,) = (entry for entry in changelog.unreleased if entry.text.startswith(starting_with))
    return entry


def _frozen_lines(first: int, last: int) -> list[str]:
    return _fixture("CHANGELOG-c485a295.md").splitlines()[first - 1 : last]


class TestChangelogSections:
    @pytest.mark.parametrize("name", [f"unreleased-v{tag}.md" for tag in FROZEN_TAGS])
    def test_recognises_every_unreleased_heading_of_a_tag(self, name: str) -> None:
        assert Changelog.parse(_fixture(name)).unrecognised_headings == ()

    def test_recognises_every_unreleased_heading_of_the_frozen_changelog(
        self, frozen_changelog: Changelog
    ) -> None:
        assert frozen_changelog.unrecognised_headings == ()

    def test_reports_a_heading_it_does_not_know(self) -> None:
        changelog = Changelog.parse("# Unreleased\n\n## 🧪 Experiments\n\n- **ai:** a probe.\n")

        assert changelog.unrecognised_headings == ("🧪 Experiments",)

    @pytest.mark.parametrize(
        ("heading", "kind"),
        [
            ("## 💥 Breaking", ChangeKind.BREAKING),
            ("## ⚠ Behaviour changes", ChangeKind.BEHAVIOUR),
            ("## ⚠️ Behaviour changes", ChangeKind.BEHAVIOUR),
            ("## Changed", ChangeKind.BEHAVIOUR),
        ],
        ids=["breaking", "behaviour", "behaviour-with-variation-selector", "changed"],
    )
    def test_an_unreleased_section_sets_the_kind_of_its_entries(
        self, heading: str, kind: ChangeKind
    ) -> None:
        entry = _only_entry(f"# Unreleased\n\n{heading}\n\n- **ai:** a change.\n")

        assert entry.kind is kind

    @pytest.mark.parametrize("heading", ["## ✨ Features", "## 🐛 Fixes", "## ♻️ Refactor"])
    def test_ignores_features_fixes_and_refactors(self, heading: str) -> None:
        changelog = Changelog.parse(f"# Unreleased\n\n{heading}\n\n- **ai:** something new.\n")

        assert changelog.unreleased == ()

    def test_unreleased_ends_at_the_first_published_version(self) -> None:
        changelog = Changelog.parse(
            "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** one.\n\n"
            "## [11.1.0](https://example.test) (2026-12-09)\n\n### Features\n\n* **ai:** two.\n"
        )

        assert [entry.text for entry in changelog.unreleased] == ["**ai:** one."]

    def test_unreleased_ends_at_the_next_top_level_heading(self) -> None:
        changelog = Changelog.parse(
            "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** one.\n\n"
            "# 🚀 Releases 9.1.0 to 11.0.0\n\n## 💥 Breaking\n\n- **ai:** two.\n"
        )

        assert [entry.text for entry in changelog.unreleased] == ["**ai:** one."]


class TestChangelogPublishedVersions:
    def test_reads_the_breaking_changes_of_a_published_version(
        self, frozen_changelog: Changelog
    ) -> None:
        entries = [
            entry for entry in frozen_changelog.released if entry.version == Version("11.0.1")
        ]

        assert [(entry.kind, entry.area) for entry in entries] == [
            (ChangeKind.BREAKING, "prefect"),
            (ChangeKind.BREAKING, "prefect"),
        ]

    def test_reads_a_breaking_changes_heading_with_a_variation_selector(self) -> None:
        changelog = Changelog.parse(
            "## [12.0.0](https://example.test) (2026-12-20)\n\n"
            "### ⚠️ BREAKING CHANGES\n\n* **ai:** gone.\n"
        )

        assert [entry.text for entry in changelog.released] == ["**ai:** gone."]

    def test_a_published_bullet_does_not_take_an_unreleased_subsection_as_area(self) -> None:
        changelog = Changelog.parse(
            "# Unreleased\n\n## 💥 Breaking\n\n### jobs\n\n- A job retries.\n\n"
            "## [1.0.0](https://example.test) (2026-12-20)\n\n"
            "### ⚠ BREAKING CHANGES\n\n* A store is removed.\n"
        )

        assert [entry.area for entry in changelog.released] == [None]

    def test_ignores_the_features_of_a_published_version(self) -> None:
        changelog = Changelog.parse(
            "# Changelog\n\n## [11.1.0](https://example.test) (2026-12-09)\n\n"
            "### Features\n\n* **cache:** take.\n"
        )

        assert changelog.released == ()


class TestChangeEntry:
    def test_area_comes_from_the_bullet(self) -> None:
        entry = _only_entry("# Unreleased\n\n## 💥 Breaking\n\n- **stores (sqlalchemy):** x.\n")

        assert entry.area == "stores (sqlalchemy)"

    def test_area_comes_from_the_previous_subsection_when_the_bullet_has_none(self) -> None:
        entry = _only_entry(
            "# Unreleased\n\n## ⚠ Behaviour changes\n\n### jobs\n\n- A job retries.\n"
        )

        assert entry.area == "jobs"

    def test_a_new_section_forgets_the_previous_subsection(self) -> None:
        changelog = Changelog.parse(
            "# Unreleased\n\n## ⚠ Behaviour changes\n\n### jobs\n\n- A job retries.\n\n"
            "## 💥 Breaking\n\n- A store is removed.\n"
        )

        assert [entry.area for entry in changelog.unreleased] == ["jobs", None]

    def test_a_numbered_list_belongs_to_its_entry(self, frozen_changelog: Changelog) -> None:
        entry = _frozen_entry(frozen_changelog, "**a2a:** the inbound endpoint serves A2A 0.3.")

        assert "8. Loom-to-loom delegation reaches the remote agent." in entry.text

    def test_summary_is_the_first_sentence_after_the_area(self) -> None:
        entry = _only_entry(
            "# Unreleased\n\n## Changed\n\n- **ai:** The provider starts early. The\n"
            "  output hook runs last.\n"
        )

        assert entry.summary == "The provider starts early."

    def test_summary_does_not_end_at_an_abbreviation(self) -> None:
        real_bullet = _frozen_lines(4174, 4174)[0]
        entry = _only_entry(f"# Unreleased\n\n## Changed\n\n{real_bullet}\n")

        assert entry.summary == (
            "several deployments may group under one flow, e.g. `orders-ledger/daily` "
            "and `orders-ledger/replay-model-by-day`."
        )

    @pytest.mark.parametrize("abbreviation", ["e.g.", "i.e.", "etc.", "vs.", "E.g.", "v1.2"])
    def test_summary_runs_past_abbreviations_and_versions(self, abbreviation: str) -> None:
        entry = _only_entry(
            f"# Unreleased\n\n## Changed\n\n- **ai:** one {abbreviation} two. Three.\n"
        )

        assert entry.summary == f"one {abbreviation} two."

    def test_summary_is_cut_at_400_characters(self) -> None:
        entry = _only_entry(f"# Unreleased\n\n## Changed\n\n- **ai:** {'word ' * 200}\n")

        assert len(entry.summary) == 400

    def test_a_migration_on_its_own_line_is_read(self) -> None:
        entry = _only_entry(
            "# Unreleased\n\n## 💥 Breaking\n\n- **jobs:** callbacks are removed.\n"
            "  **Migration:** chain the jobs.\n"
        )

        assert entry.migrations == ("chain the jobs.",)

    def test_a_migration_in_the_middle_of_a_line_is_read_whole(
        self, frozen_changelog: Changelog
    ) -> None:
        entry = _frozen_entry(frozen_changelog, "**composition:** `loom.composition.resources`")

        assert entry.migrations == (
            "import `Resource`,\n`ResourceKind` and `closing` from `loom.core.resources`.",
        )

    def test_every_migration_of_an_entry_is_read(self) -> None:
        entry = _only_entry(
            "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** two things change.\n"
            "  **Migration:** rename the first. Then\n  **Migration:** rename the second.\n"
        )

        assert entry.migrations == ("rename the first. Then", "rename the second.")

    def test_a_named_or_colon_less_migration_marker_is_read(self) -> None:
        entry = _only_entry(
            "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** two things change.\n"
            "  **Migration**, one line per route: `a` → `b`.\n"
            "  - **Migration (signatures):** `c` takes `d`.\n"
        )

        assert entry.migrations == (
            "one line per route: `a` → `b`.",
            "`c` takes `d`.",
        )

    def test_the_names_entry_keeps_its_whole_migration(self, frozen_changelog: Changelog) -> None:
        entry = _frozen_entry(frozen_changelog, "**names:** Runtime runs the application.")
        expected = "\n".join(line.removeprefix("  ") for line in _frozen_lines(1700, 1712))

        assert entry.migrations == (expected,)

    def test_the_key_ignores_how_the_text_wraps(self) -> None:
        one_line = _only_entry("# Unreleased\n\n## Changed\n\n- **ai:** a b c.\n")
        wrapped = _only_entry("# Unreleased\n\n## Changed\n\n- **ai:** a\n  b   c.\n")

        assert one_line.key == wrapped.key


class TestChangelogHistory:
    def test_attributes_the_entries_of_twelve_from_the_frozen_changelog(
        self, frozen_history: ChangelogHistory
    ) -> None:
        twelve = [entry for entry in frozen_history.entries() if entry.version == Version("12.0.0")]

        # Counted by hand on CHANGELOG-c485a295.md: the column-0 bullets of each
        # Unreleased section, minus those whose whitespace-normalised text is in
        # the Unreleased of v10.7.0, v11.0.0 or v11.1.0 (awk + sort, not this parser).
        #   ## 💥 Breaking (lines 5-1283):         168 of 168
        #   ## Changed (lines 1450-1486):            8 of 8
        #   ## 💥 Breaking (lines 1598-2892):      115 of 122
        #       90 before its first ### and 25 under ### ai 2, config 1, di 3,
        #       errors 4, execution 1, lambda 4, rest 1, stores 9
        #   ## ⚠ Behaviour changes (3369-4151):     32 of 105
        #       ### ai 3, composition 13, jobs 6, plugins 1, rls 1, stores 8
        #   168 + 8 + 115 + 32 = 323; there is no published ## [12.0.0].
        assert len(twelve) == 323

    def test_an_entry_belongs_to_the_first_tag_whose_unreleased_holds_it(self) -> None:
        first = "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** old.\n"
        second = "# Unreleased\n\n## 💥 Breaking\n\n- **ai:** old.\n- **ai:** new.\n"
        current = Changelog.parse(second + "- **ai:** unreleased.\n")
        tagged = {
            Version("2.0.0"): Changelog.parse(second),
            Version("1.0.0"): Changelog.parse(first),
        }

        history = ChangelogHistory(current, tagged, Version("3.0.0"))

        assert [(entry.text, entry.version) for entry in history.entries()] == [
            ("**ai:** old.", Version("1.0.0")),
            ("**ai:** new.", Version("2.0.0")),
            ("**ai:** unreleased.", Version("3.0.0")),
        ]

    def test_a_published_entry_keeps_its_version(self, frozen_history: ChangelogHistory) -> None:
        versions = {entry.version for entry in frozen_history.entries()}

        assert Version("11.0.1") in versions


def _git(repo: Path, *args: str) -> None:
    subprocess.run(
        ["git", "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *args],
        cwd=repo,
        check=True,
        capture_output=True,
    )


def _commit_changelog(repo: Path, text: str, tag: str) -> None:
    (repo / "CHANGELOG.md").write_text(text, encoding="utf-8")
    _git(repo, "add", "CHANGELOG.md")
    _git(repo, "commit", "-q", "-m", tag)
    _git(repo, "tag", tag)


@pytest.fixture
def tagged_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A git repository with tags v0.1.0 (no changelog), v1.0.0, v1.1.0 and a floating v1."""
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", str(tmp_path / "gitconfig"))
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_AUTHOR_NAME", "test")
    monkeypatch.setenv("GIT_AUTHOR_EMAIL", "test@example.test")
    monkeypatch.setenv("GIT_COMMITTER_NAME", "test")
    monkeypatch.setenv("GIT_COMMITTER_EMAIL", "test@example.test")
    repo = tmp_path / "repo"
    repo.mkdir()
    _git(repo, "init", "-q")
    (repo / "README.md").write_text("loom\n", encoding="utf-8")
    _git(repo, "add", "README.md")
    _git(repo, "commit", "-q", "-m", "start")
    _git(repo, "tag", "v0.1.0")
    unreleased = "# Changelog\n\n# Unreleased\n\n## 💥 Breaking\n\n- **ai:** first.\n"
    _commit_changelog(repo, unreleased, "v1.0.0")
    _commit_changelog(repo, unreleased + "- **ai:** second.\n", "v1.1.0")
    _git(repo, "tag", "v1")
    (repo / "CHANGELOG.md").write_text(
        unreleased + "- **ai:** second.\n- **ai:** third.\n", encoding="utf-8"
    )
    return repo


class TestChangelogHistoryFromRepo:
    def test_attributes_each_entry_to_the_first_tag_that_holds_it(self, tagged_repo: Path) -> None:
        history = ChangelogHistory.from_repo(tagged_repo, "2.0.0")

        assert [(entry.text, str(entry.version)) for entry in history.entries()] == [
            ("**ai:** first.", "1.0.0"),
            ("**ai:** second.", "1.1.0"),
            ("**ai:** third.", "2.0.0"),
        ]
