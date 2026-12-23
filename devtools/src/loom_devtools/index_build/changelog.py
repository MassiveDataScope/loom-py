"""Breaking and behaviour changes read from loom-py's CHANGELOG.md, with their version.

``Changelog`` parses one changelog text. ``ChangelogHistory`` gives each entry of
``# Unreleased`` the version that released it, from the changelogs of the tags.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field, replace
from enum import StrEnum
from pathlib import Path
from typing import Final, Self

from packaging.version import InvalidVersion, Version

from loom_devtools.index_build.git import GitCheckout

SUMMARY_LIMIT: Final = 400
"""The longest summary, in characters."""

_UNRELEASED: Final = "# Unreleased"
_PUBLISHED_VERSION: Final = re.compile(r"^## \[(?P<version>[^\]]+)\]")
_BULLET: Final = re.compile(r"^[-*] ")
_AREA: Final = re.compile(r"^\*\*(?P<area>[^*]+?):\*\*\s*")
_MIGRATION: Final = re.compile(
    r"(?:^[ \t]*[-*][ \t]+)?\*\*Migration(?: \([^)]*\))?:?\*\*:?[ \t]*,?", re.MULTILINE
)
_LEADING_SYMBOLS: Final = re.compile(r"^[^A-Za-z]+")
_SENTENCE_END: Final = re.compile(
    r"(?<!\be\.g\.)(?<!\bi\.e\.)(?<!\betc\.)(?<!\bvs\.)(?<=[.!?])\s", re.IGNORECASE
)
"""Whitespace after a full stop that does not close an abbreviation; ``v1.2`` has none."""
_RELEASE_TAG: Final = "v[0-9]*.[0-9]*.[0-9]*"


class ChangeKind(StrEnum):
    """What an entry tells someone who upgrades."""

    BREAKING = "breaking"
    BEHAVIOUR = "behaviour"


_UNRELEASED_SECTIONS: Final[Mapping[str, ChangeKind | None]] = {
    "breaking": ChangeKind.BREAKING,
    "behaviour changes": ChangeKind.BEHAVIOUR,
    "changed": ChangeKind.BEHAVIOUR,
    "features": None,
    "fixes": None,
    "refactor": None,
}
"""The ``##`` sections of ``# Unreleased``, by name without emoji; ``None`` is not indexed."""

_PUBLISHED_BREAKING: Final = "breaking changes"
"""The ``###`` section of a published version that is indexed, by name without emoji."""


@dataclass(frozen=True, slots=True)
class ChangeEntry:
    """One bullet of a breaking or behaviour change section.

    Attributes:
        kind: Breaking or behaviour change.
        area: The ``**area:**`` of the bullet, or else its ``### area`` subsection;
            ``None`` when it has neither.
        text: The bullet without its marker, its continuation lines unindented.
        version: The version that released it; ``None`` while it is unreleased.
    """

    kind: ChangeKind
    area: str | None
    text: str
    version: Version | None = None

    @property
    def key(self) -> str:
        """The identity of the entry across changelogs: a hash of its text, whitespace aside."""
        return hashlib.sha256(" ".join(self.text.split()).encode()).hexdigest()

    @property
    def summary(self) -> str:
        """The first sentence after the area, up to ``SUMMARY_LIMIT`` characters."""
        description = " ".join(self._description.split())
        sentence = _SENTENCE_END.split(description, maxsplit=1)[0]
        if len(sentence) <= SUMMARY_LIMIT:
            return sentence
        return sentence[: SUMMARY_LIMIT - 1] + "…"

    @property
    def migrations(self) -> tuple[str, ...]:
        """Each ``**Migration:**`` of the entry, whole, from its marker to the next one."""
        return tuple(part.strip() for part in _MIGRATION.split(self.text)[1:])

    @property
    def _description(self) -> str:
        before_migrations = _MIGRATION.split(self.text, maxsplit=1)[0]
        return _AREA.sub("", before_migrations, count=1)

    def with_version(self, version: Version) -> ChangeEntry:
        """The same entry, released by ``version``."""
        return replace(self, version=version)


@dataclass(frozen=True, slots=True)
class Changelog:
    """The breaking and behaviour changes of one CHANGELOG.md text.

    Attributes:
        unreleased: The entries of ``# Unreleased``, without a version.
        released: The ``### ⚠ BREAKING CHANGES`` of each ``## [X.Y.Z]`` section.
        unrecognised_headings: ``##`` headings of ``# Unreleased`` that are neither
            indexed nor known to be ignored.
    """

    unreleased: tuple[ChangeEntry, ...]
    released: tuple[ChangeEntry, ...]
    unrecognised_headings: tuple[str, ...]

    @staticmethod
    def parse(text: str) -> Changelog:
        """Read a changelog written by hand (``# Unreleased``) and by release-please."""
        return _ChangelogReader().read_all(text.splitlines())


@dataclass(frozen=True, slots=True)
class ChangelogHistory:
    """Every change of a changelog, each with the version that released it.

    An entry of ``# Unreleased`` belongs to the first tag whose own
    ``# Unreleased`` holds it, and to ``version`` when no tag does. A
    published ``## [X.Y.Z]`` entry belongs to ``X.Y.Z``.
    """

    current: Changelog
    tagged: Mapping[Version, Changelog]
    version: Version

    @classmethod
    def from_repo(cls, repo: Path, version: str) -> Self:
        """Read ``CHANGELOG.md`` of the checkout and of each ``vX.Y.Z`` tag of ``repo``.

        Raises:
            subprocess.CalledProcessError: git failed for a reason other than a tag
                without ``CHANGELOG.md``.
        """
        current = Changelog.parse((repo / "CHANGELOG.md").read_text(encoding="utf-8"))
        checkout = GitCheckout(repo)
        tagged: dict[Version, Changelog] = {}
        for tag in checkout.tags(_RELEASE_TAG):
            tag_version = _release_version(tag)
            text = checkout.file_at(tag, "CHANGELOG.md")
            if tag_version is not None and text is not None:
                tagged[tag_version] = Changelog.parse(text)
        return cls(current, tagged, Version(version))

    def entries(self) -> tuple[ChangeEntry, ...]:
        """The unreleased entries, then the published ones, each with its version."""
        release_of = self._first_release_of_each_key()
        unreleased = (
            entry.with_version(release_of.get(entry.key, self.version))
            for entry in self.current.unreleased
        )
        return (*unreleased, *self.current.released)

    def _first_release_of_each_key(self) -> dict[str, Version]:
        release_of: dict[str, Version] = {}
        for tag_version in sorted(self.tagged, reverse=True):
            tag_entries = self.tagged[tag_version].unreleased
            release_of.update((entry.key, tag_version) for entry in tag_entries)
        return release_of


def _release_version(tag: str) -> Version | None:
    try:
        return Version(tag.removeprefix("v"))
    except InvalidVersion:
        return None


def _section_name(heading: str) -> str:
    """The heading without its leading emoji, in lowercase."""
    return _LEADING_SYMBOLS.sub("", heading).strip().lower()


@dataclass(slots=True)
class _ChangelogReader:
    """Reads a changelog line by line, keeping the section each line falls in."""

    _unreleased: list[ChangeEntry] = field(default_factory=list)
    _released: list[ChangeEntry] = field(default_factory=list)
    _unrecognised_headings: list[str] = field(default_factory=list)
    _in_unreleased: bool = False
    _published: Version | None = None
    _kind: ChangeKind | None = None
    _subsection: str | None = None
    _lines: list[str] = field(default_factory=list)

    def read_all(self, lines: Iterable[str]) -> Changelog:
        """The changelog made of ``lines``; a reader reads one changelog only."""
        for line in lines:
            self._read(line)
        self._end_entry()
        return Changelog(
            tuple(self._unreleased), tuple(self._released), tuple(self._unrecognised_headings)
        )

    def _read(self, line: str) -> None:
        if line.startswith("# ") or _PUBLISHED_VERSION.match(line):
            self._enter_part(line)
        elif line.startswith("## ") and self._in_unreleased:
            self._enter_unreleased_section(line.removeprefix("## "))
        elif line.startswith("### "):
            self._enter_subsection(line)
        elif _BULLET.match(line):
            self._end_entry()
            self._lines = [line[2:]] if self._kind else []
        elif self._lines:
            self._lines.append(line.removeprefix("  "))

    def _end_entry(self) -> None:
        if not self._lines or self._kind is None:
            return
        text = "\n".join(self._lines).strip()
        match = _AREA.match(text)
        area = match["area"] if match else self._subsection
        entry = ChangeEntry(self._kind, area, text, self._published)
        (self._released if self._published else self._unreleased).append(entry)
        self._lines = []

    def _enter_part(self, line: str) -> None:
        self._end_entry()
        self._in_unreleased = line.rstrip() == _UNRELEASED
        published = _PUBLISHED_VERSION.match(line)
        self._published = Version(published["version"]) if published else None
        self._kind = None
        self._subsection = None

    def _enter_unreleased_section(self, heading: str) -> None:
        self._end_entry()
        name = _section_name(heading)
        self._subsection = None
        if name not in _UNRELEASED_SECTIONS:
            self._unrecognised_headings.append(heading)
        self._kind = _UNRELEASED_SECTIONS.get(name)

    def _enter_subsection(self, line: str) -> None:
        self._end_entry()
        if self._in_unreleased:
            self._subsection = line.removeprefix("### ").strip()
        elif self._published:
            is_breaking = _section_name(line.removeprefix("### ")) == _PUBLISHED_BREAKING
            self._kind = ChangeKind.BREAKING if is_breaking else None
