"""loom-py's documentation, split into sections by heading.

Markdown and reStructuredText pages under ``docs/`` are cut at their first three
heading levels, once every MyST ``literalinclude`` holds the code it names: the
index travels without the files it includes. Each section has a slug,
``<path from docs/>#<anchor>``, that stays the same while the page path and the
heading text do.
"""

from __future__ import annotations

import ast
import re
import unicodedata
from collections.abc import Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from fnmatch import fnmatch
from functools import partial
from itertools import takewhile
from pathlib import Path, PurePosixPath
from typing import Final, Self

from loom_devtools.index_build.git import GitCheckout

SECTION_LEVELS: Final = 3
"""Headings deeper than this stay in the body of their section."""

_ATX_HEADING: Final = re.compile(r"^(?P<marks>#{1,6})[ \t]+(?P<title>.+?)(?:[ \t]+#+)?[ \t]*$")
_FENCE: Final = re.compile(r"^ {0,3}(?P<fence>`{3,}(?=[^`]*$)|~{3,})(?P<info>.*)$")
"""A fence line; text after backticks may not hold a backtick, or it is no fence."""
_LITERAL_INCLUDE: Final = re.compile(
    r"^ {0,3}(?P<fence>`{3,}|~{3,})\{literalinclude\}[ \t]+(?P<target>\S+)[ \t]*$"
)
_BACKTICKS: Final = re.compile(r"`+")
_DIRECTIVE_OPTION: Final = re.compile(r"^ {0,3}:(?P<name>[\w-]+):[ \t]*(?P<value>.*?)[ \t]*$")
_RST_ADORNMENT: Final = re.compile(r"^([!-/:-@\[-`{-~])\1+$")
_NOT_IN_MARKDOWN_ANCHOR: Final = re.compile(r"[^\w\- ]")
_NOT_IN_RST_ANCHOR: Final = re.compile(r"[^a-z0-9]+")
_RST_ANCHOR_ENDS: Final = re.compile(r"^[-0-9]+|-+$")


@dataclass(frozen=True, slots=True)
class DocSection:
    """One heading of a documentation page and the text under it.

    Attributes:
        slug: ``<path from docs/>#<anchor>``; a repeated anchor of a page ends
            in ``-1``, ``-2``…
        page_title: The first heading of the page.
        heading: The heading of this section.
        level: 1 for the page title, down to ``SECTION_LEVELS``.
        body: The text up to the next section, deeper headings included.
    """

    slug: str
    page_title: str
    heading: str
    level: int
    body: str


@dataclass(frozen=True, slots=True)
class DocsCorpus:
    """The sections of every page under a Sphinx ``docs/`` directory, by path."""

    sections: tuple[DocSection, ...]

    @classmethod
    def read(cls, docs: Path) -> Self:
        """Read the ``.md`` and ``.rst`` pages of ``docs`` that git tracks.

        Only tracked pages count, so the corpus is the same on every checkout of
        a commit, whether or not Sphinx generated pages there. A page is also left
        out when its top directory starts with ``_`` or when it, or a directory
        above it, matches ``exclude_patterns`` of ``docs/conf.py``.

        Raises:
            subprocess.CalledProcessError: ``docs`` is not inside a git work tree.
            FileNotFoundError: A page includes a file that does not exist.
            ValueError: A page includes an object its file does not define, or
                uses a ``literalinclude`` option this reader does not support.
        """
        exclusions = _Exclusions.from_conf(docs / "conf.py")
        pages = GitCheckout(docs).tracked_files(*(f"*{suffix}" for suffix in _MARKUPS))
        sections: list[DocSection] = []
        for relative in sorted(pages, key=PurePosixPath):
            if exclusions.excludes(relative):
                continue
            path = docs / relative
            lines = list(_PageFile(docs, path).lines())
            sections.extend(_Page(relative, lines, _MARKUPS[path.suffix]).sections())
        return cls(tuple(sections))


@dataclass(frozen=True, slots=True)
class _PageFile:
    """A page on disk, read with the code its ``literalinclude`` directives name."""

    docs: Path
    path: Path

    def lines(self) -> Iterator[str]:
        lines = iter(self.path.read_text(encoding="utf-8-sig").splitlines())
        open_fence: str | None = None
        for line in lines:
            directive = _LITERAL_INCLUDE.match(line) if open_fence is None else None
            if directive is None:
                open_fence = _open_fence_after(open_fence, line)
                yield line
                continue
            fence = directive["fence"]
            options = takewhile(partial(_open_fence_after, fence), lines)
            include = _LiteralInclude.from_options(self._included(directive["target"]), options)
            yield from include.fenced_code()

    def _included(self, target: str) -> Path:
        """The file *target* names: from ``docs`` when it starts with ``/``, as in Sphinx."""
        root = self.docs if target.startswith("/") else self.path.parent
        return root / target.lstrip("/")


@dataclass(frozen=True, slots=True)
class _LiteralInclude:
    """The code a ``literalinclude`` names: a file, or one top-level object of it."""

    source: Path
    language: str = ""
    pyobject: str | None = None

    @classmethod
    def from_options(cls, source: Path, lines: Iterable[str]) -> Self:
        """Read the option lines of the directive.

        Raises:
            ValueError: An option other than ``language`` and ``pyobject``, which
                would change the code Sphinx shows.
        """
        options = {m["name"]: m["value"] for m in map(_DIRECTIVE_OPTION.match, lines) if m}
        unsupported = options.keys() - {"language", "pyobject"}
        if unsupported:
            raise ValueError(f"literalinclude of {source}: unsupported {sorted(unsupported)}")
        return cls(source, options.get("language", ""), options.get("pyobject"))

    def fenced_code(self) -> list[str]:
        """The code as a Markdown block, its fence longer than any run of backticks inside."""
        code = self.code()
        longest = max(map(len, _BACKTICKS.findall("\n".join(code))), default=0)
        fence = "`" * max(3, longest + 1)
        return [f"{fence}{self.language}", *code, fence]

    def code(self) -> list[str]:
        """The lines of the file, or those of the object, decorators included.

        Raises:
            ValueError: The file defines no top-level class or function of that name.
        """
        text = self.source.read_text(encoding="utf-8")
        lines = text.splitlines()
        if self.pyobject is None:
            return lines
        for node in ast.parse(text).body:
            if (
                isinstance(node, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef)
                and node.name == self.pyobject
            ):
                start = min(n.lineno for n in (node, *node.decorator_list))
                return lines[start - 1 : node.end_lineno]
        raise ValueError(f"{self.source} defines no top-level {self.pyobject}")


@dataclass(frozen=True, slots=True)
class _Exclusions:
    """The pages Sphinx does not build: ``exclude_patterns`` and ``_`` directories."""

    patterns: tuple[str, ...]

    @classmethod
    def from_conf(cls, conf: Path) -> Self:
        """Read the literal ``exclude_patterns`` list of ``conf.py`` without running it."""
        if not conf.is_file():
            return cls(())
        for node in ast.parse(conf.read_text(encoding="utf-8")).body:
            if isinstance(node, ast.Assign) and _assigns(node, "exclude_patterns"):
                return cls(tuple(ast.literal_eval(node.value)))
        return cls(())

    def excludes(self, relative: str) -> bool:
        """Whether the page at ``relative`` (from ``docs/``, with ``/``) is left out."""
        path = PurePosixPath(relative)
        if path.parts[0].startswith("_"):
            return True
        candidates = [path, *path.parents[:-1]]
        return any(fnmatch(str(c), pattern) for c in candidates for pattern in self.patterns)


def _assigns(node: ast.Assign, name: str) -> bool:
    return any(isinstance(target, ast.Name) and target.id == name for target in node.targets)


@dataclass(frozen=True, slots=True)
class _Heading:
    """A heading found in a page: the lines it spans, its level and its text."""

    start: int
    end: int
    level: int
    title: str


@dataclass(frozen=True, slots=True)
class _Markup:
    """How one page format marks its headings and turns them into anchors."""

    headings: Callable[[Sequence[str]], Iterator[_Heading]]
    anchor: Callable[[str], str]


@dataclass(frozen=True, slots=True)
class _Page:
    """One documentation page, ready to be cut into sections."""

    relative: str
    lines: Sequence[str]
    markup: _Markup

    def sections(self) -> Iterator[DocSection]:
        headings = [h for h in self.markup.headings(self.lines) if h.level <= SECTION_LEVELS]
        if not headings:
            return
        page_title = headings[0].title
        taken: set[str] = set()
        for heading, following in zip(headings, [*headings[1:], None], strict=True):
            anchor = _unique_anchor(self.markup.anchor(heading.title), taken)
            taken.add(anchor)
            slug = f"{self.relative}#{anchor}"
            end = following.start if following else len(self.lines)
            body = "\n".join(self.lines[heading.end : end]).strip("\n").rstrip()
            yield DocSection(slug, page_title, heading.title, heading.level, body)


def _unique_anchor(anchor: str, taken: set[str]) -> str:
    """``anchor``, or the first ``anchor-N`` not taken, as MyST's ``unique_slug`` does."""
    unique, suffix = anchor, 1
    while unique in taken:
        unique, suffix = f"{anchor}-{suffix}", suffix + 1
    return unique


def _markdown_headings(lines: Sequence[str]) -> Iterator[_Heading]:
    """ATX headings (``#`` to ``######``) outside fenced code blocks."""
    fence: str | None = None
    for index, line in enumerate(lines):
        fence = _open_fence_after(fence, line)
        heading = _ATX_HEADING.match(line)
        if fence is None and heading:
            yield _Heading(index, index + 1, len(heading["marks"]), heading["title"])


def _open_fence_after(open_fence: str | None, line: str) -> str | None:
    """The fence still open once ``line`` is read, or ``None``.

    As in CommonMark, only a bare fence of the opening character, at least as
    long as the opening one, closes it.
    """
    fence = _FENCE.match(line)
    if fence is None:
        return open_fence
    marker = fence["fence"]
    if open_fence is None:
        return marker
    closes = (
        marker[0] == open_fence[0] and len(marker) >= len(open_fence) and not fence["info"].strip()
    )
    return None if closes else open_fence


def _markdown_anchor(title: str) -> str:
    """The anchor MyST gives a heading (``myst_heading_anchors``)."""
    return _NOT_IN_MARKDOWN_ANCHOR.sub("", title.strip().lower()).replace(" ", "-")


def _rst_headings(lines: Sequence[str]) -> Iterator[_Heading]:
    """Underlined (and optionally overlined) titles, levelled by order of appearance."""
    styles: list[tuple[str, bool]] = []
    index = 0
    while index < len(lines) - 1:
        style = _rst_style_at(lines, index)
        if style is None:
            index += 1
            continue
        if style not in styles:
            styles.append(style)
        _, overlined = style
        start = index - 1 if overlined else index
        level = styles.index(style) + 1
        yield _Heading(start, index + 2, level, lines[index].strip())
        index += 2


def _rst_style_at(lines: Sequence[str], index: int) -> tuple[str, bool] | None:
    """The adornment character and overline of the title at ``index``, if it is one."""
    title, underline = lines[index].rstrip(), lines[index + 1].rstrip()
    if not title.strip() or _RST_ADORNMENT.match(title) or not _RST_ADORNMENT.match(underline):
        return None
    overlined = index > 0 and lines[index - 1].rstrip() == underline
    if len(underline) < len(title.strip()) or (title[0].isspace() and not overlined):
        return None
    return underline[0], overlined


def _rst_anchor(title: str) -> str:
    """The id docutils gives a section title."""
    ascii_title = unicodedata.normalize("NFKD", title).encode("ascii", "ignore").decode()
    hyphenated = _NOT_IN_RST_ANCHOR.sub("-", ascii_title.lower())
    return _RST_ANCHOR_ENDS.sub("", hyphenated)


_MARKUPS: Final = {
    ".md": _Markup(_markdown_headings, _markdown_anchor),
    ".rst": _Markup(_rst_headings, _rst_anchor),
}
