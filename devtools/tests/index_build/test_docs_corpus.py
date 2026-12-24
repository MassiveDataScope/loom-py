"""The documentation split into sections by heading, each with a stable slug."""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

from loom_devtools.index_build.docs_corpus import DocsCorpus, DocSection

FIXTURE_DOCS = Path(__file__).resolve().parents[1] / "fixtures" / "docs"
REPOSITORY_DOCS = Path(__file__).resolve().parents[3] / "docs"
SKILL_FILES = Path(__file__).resolve().parents[2] / "src" / "loom_devtools" / "skill"


def _git(repo: Path, *args: str) -> None:
    subprocess.run(["git", *args], cwd=repo, check=True, capture_output=True)


@pytest.fixture(scope="module")
def docs(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The fixture documentation committed to a fresh repository, next to pages git does not track.

    ``guides/untracked.md`` is not added and ``guides/ignored.md`` is in ``.gitignore``.
    """
    repo = tmp_path_factory.mktemp("repo")
    docs = repo / "docs"
    shutil.copytree(FIXTURE_DOCS, docs)
    (repo / ".gitignore").write_text("docs/guides/ignored.md\n", encoding="utf-8")
    _git(repo, "init", "-q")
    _git(repo, "add", "-A")
    for name in ("untracked", "ignored"):
        (docs / "guides" / f"{name}.md").write_text(f"# {name}\n\nNot versioned.\n", "utf-8")
    return docs


@pytest.fixture(scope="module")
def corpus(docs: Path) -> DocsCorpus:
    """The sections of the fixture documentation."""
    return DocsCorpus.read(docs)


def _section(corpus: DocsCorpus, slug: str) -> DocSection:
    (section,) = (section for section in corpus.sections if section.slug == slug)
    return section


class TestDocsCorpusPages:
    def test_reads_markdown_and_restructuredtext_pages(self, corpus: DocsCorpus) -> None:
        assert {section.slug.split("#")[0] for section in corpus.sections} == {
            "guides/fences.md",
            "guides/includes.md",
            "guides/jobs.md",
            "guides/setup.md",
            "reference/checks.rst",
            "reference/generated.rst",
        }

    def test_skips_what_conf_py_excludes_and_underscore_directories(
        self, corpus: DocsCorpus
    ) -> None:
        pages = {section.slug.split("#")[0] for section in corpus.sections}

        assert pages.isdisjoint({"guides/old.md", "drafts/idea.md", "_static/note.md"})

    def test_skips_pages_git_does_not_track(self, corpus: DocsCorpus) -> None:
        pages = {section.slug.split("#")[0] for section in corpus.sections}

        assert pages.isdisjoint({"guides/untracked.md", "guides/ignored.md"})


class TestDocsCorpusMarkdown:
    def test_splits_a_page_by_its_first_three_heading_levels(self, corpus: DocsCorpus) -> None:
        sections = [s for s in corpus.sections if s.slug.startswith("guides/jobs.md")]

        assert [(s.slug, s.level, s.heading) for s in sections] == [
            ("guides/jobs.md#jobs", 1, "Jobs"),
            ("guides/jobs.md#retry-policy", 2, "Retry policy"),
            ("guides/jobs.md#retry-policy-1", 2, "Retry policy"),
            (
                "guides/jobs.md#back-off-backoffdelay--jitter",
                3,
                "Back-off: `Backoff.delay` & jitter",
            ),
        ]

    def test_a_repeated_anchor_takes_the_first_free_suffix(self, corpus: DocsCorpus) -> None:
        sections = [s for s in corpus.sections if s.slug.startswith("guides/setup.md")]

        assert [s.slug.removeprefix("guides/setup.md#") for s in sections] == [
            "setup-guide",
            "setup",
            "setup-1",
            "setup-1-1",
            "setup-2",
        ]

    def test_fences_open_and_close_as_in_commonmark(self, corpus: DocsCorpus) -> None:
        sections = [s for s in corpus.sections if s.slug.startswith("guides/fences.md")]

        assert [s.heading for s in sections] == [
            "Fences",
            "After the code block",
            "After the tilde fence",
        ]

    def test_every_section_knows_its_page_title(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "guides/jobs.md#back-off-backoffdelay--jitter")

        assert section.page_title == "Jobs"

    def test_a_fenced_comment_and_a_deeper_heading_stay_in_the_body(
        self, corpus: DocsCorpus
    ) -> None:
        section = _section(corpus, "guides/jobs.md#retry-policy")

        assert section.body == (
            "A job retries three times.\n\n```bash\n# not a heading: a shell comment\n"
            "loom jobs run\n```\n\n#### Deep detail\n\nStays in the retry policy section."
        )


class TestDocsCorpusLiteralIncludes:
    def test_an_object_is_included_with_its_decorators(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "guides/includes.md#one-object")

        assert section.body == (
            "```python\n@dataclass(frozen=True)\nclass Order:\n"
            "    # not a heading: a comment of the example\n    reference: str\n```\n\n"
            "The order is immutable."
        )

    def test_a_file_is_included_whole(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "guides/includes.md#whole-file")

        assert section.body.startswith("```\nfrom dataclasses import dataclass\n")
        assert section.body.endswith("    return Order(reference)\n```\n\nText after the file.")

    def test_included_text_keeps_its_own_fences(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "guides/includes.md#text-with-a-fence")

        assert section.body == (
            "````markdown\n```\n# not a heading: inside the included block\n```\n````"
        )

    def test_a_directive_inside_a_code_block_is_text(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "guides/includes.md#shown-not-included")

        assert section.body == "````markdown\n```{literalinclude} nowhere.py\n```\n````"

    @pytest.mark.parametrize(
        ("option", "message"),
        [
            pytest.param(":pyobject: Invoice", "defines no top-level Invoice", id="no-object"),
            pytest.param(":lines: 1-3", "unsupported \\['lines'\\]", id="unsupported-option"),
        ],
    )
    def test_an_include_it_cannot_reproduce_stops_the_build(
        self, tmp_path: Path, option: str, message: str
    ) -> None:
        (tmp_path / "orders.py").write_text("class Order: ...\n", encoding="utf-8")
        page = f"# Page\n\n```{{literalinclude}} orders.py\n{option}\n```\n"
        (tmp_path / "page.md").write_text(page, encoding="utf-8")
        _git(tmp_path, "init", "-q")
        _git(tmp_path, "add", "-A")

        with pytest.raises(ValueError, match=message):
            DocsCorpus.read(tmp_path)


class TestDocsCorpusRestructuredText:
    def test_levels_follow_the_order_in_which_adornments_appear(self, corpus: DocsCorpus) -> None:
        sections = [s for s in corpus.sections if s.slug.startswith("reference/checks.rst")]

        assert [(s.slug, s.level, s.heading) for s in sections] == [
            ("reference/checks.rst#checks", 1, "Checks"),
            ("reference/checks.rst#loom-rest-e001", 2, "loom.rest.E001"),
            ("reference/checks.rst#details", 3, "Details"),
            ("reference/checks.rst#loom-config-w001", 2, "loom.config.W001"),
        ]

    def test_a_table_border_and_a_deeper_heading_stay_in_the_body(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "reference/checks.rst#loom-rest-e001")

        assert section.body == (
            "The REST section is invalid.\n\n======  ======\nid      level\n"
            "======  ======\nE001    error\n======  ======"
        )

    def test_an_indented_underline_is_not_a_heading(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "reference/checks.rst#loom-config-w001")

        assert section.body.endswith(".. code-block:: python\n\n   title\n   -----")

    def test_a_byte_order_mark_does_not_hide_the_title(self, corpus: DocsCorpus) -> None:
        section = _section(corpus, "reference/generated.rst#loom-ai-a2a")

        assert section.heading == "loom.ai.a2a"


class TestDocsCorpusOfTheRepository:
    def test_slugs_are_unique(self) -> None:
        slugs = [section.slug for section in DocsCorpus.read(REPOSITORY_DOCS).sections]

        assert len(slugs) == len(set(slugs))

    @pytest.mark.parametrize("name", ["SKILL.md", "agents_block.md"])
    def test_the_instructions_name_every_recipe(self, name: str) -> None:
        instructions = (SKILL_FILES / name).read_text(encoding="utf-8")
        pages = {f"recipes/{page.name}" for page in (REPOSITORY_DOCS / "recipes").glob("*.md")}
        slugs = {section.slug for section in DocsCorpus.read(REPOSITORY_DOCS).sections}

        named = set(re.findall(r"`(recipes/[^`]+)`", instructions))

        assert named <= slugs
        assert {slug.partition("#")[0] for slug in named} == pages

    def test_a_guide_carries_the_code_of_its_examples(self) -> None:
        corpus = DocsCorpus.read(REPOSITORY_DOCS)

        section = _section(corpus, "guides/ports-and-adapters.md#ports-in-use-case-constructors")

        assert "```python\nclass InvoiceNotifier(Protocol):" in section.body

    def test_leaves_out_the_excluded_architecture_directory(self) -> None:
        sections = DocsCorpus.read(REPOSITORY_DOCS).sections

        assert not [s.slug for s in sections if s.slug.startswith("architecture/")]
