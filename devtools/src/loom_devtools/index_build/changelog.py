"""The breaking changes of loom-py's CHANGELOG.md, as release-please writes it."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Self

from packaging.version import Version

SUMMARY_LIMIT: Final = 400
"""The longest summary, in characters."""

_RELEASE_HEADING: Final = re.compile(r"^## \[([^\]]+)\].*$", re.MULTILINE)
"""``## [X.Y.Z](…) (date)``; its only group is the version."""
_BREAKING_SECTION: Final = re.compile(
    r"^### [^A-Za-z\n]*BREAKING CHANGES[ \t]*$(?P<bullets>.*?)(?=^#+ |\Z)",
    re.MULTILINE | re.DOTALL,
)
_BULLET: Final = re.compile(r"^[-*] ", re.MULTILINE)
_AREA: Final = re.compile(r"^\*\*(?P<area>[^*]+?):\*\*\s*")
_TRAILING_LINKS: Final = re.compile(r"(?:\s*\(\[[^\]]+\]\([^)]*\)\))+$")
"""The pull requests and commits release-please ends a bullet with."""
_SENTENCE_END: Final = re.compile(
    r"(?<!\be\.g\.)(?<!\bi\.e\.)(?<!\betc\.)(?<!\bvs\.)(?<=[.!?])\s", re.IGNORECASE
)
"""Whitespace after a full stop that does not close an abbreviation; ``v1.2`` has none."""


@dataclass(frozen=True, slots=True)
class ChangeEntry:
    """One breaking change of a release.

    Attributes:
        version: The version that released it.
        area: The ``**area:**`` its bullet starts with, if any.
        summary: Its first sentence after the area, up to ``SUMMARY_LIMIT`` characters,
            without the links it ends with.
    """

    version: Version
    area: str | None
    summary: str

    @classmethod
    def from_bullet(cls, version: Version, bullet: str) -> Self:
        """Read the text of a bullet, without its marker."""
        match = _AREA.match(bullet)
        text = " ".join(_AREA.sub("", bullet, count=1).split())
        description = _TRAILING_LINKS.sub("", text)
        sentence = _SENTENCE_END.split(description, maxsplit=1)[0]
        if len(sentence) > SUMMARY_LIMIT:
            sentence = sentence[: SUMMARY_LIMIT - 1] + "…"
        return cls(version, match["area"] if match else None, sentence)


@dataclass(frozen=True, slots=True)
class Changelog:
    """The ``### ⚠ BREAKING CHANGES`` of every ``## [X.Y.Z]``, in the order of the file."""

    entries: tuple[ChangeEntry, ...]

    @classmethod
    def read(cls, repo: Path) -> Self:
        """Read the ``CHANGELOG.md`` of the checkout at *repo*."""
        return cls.parse((repo / "CHANGELOG.md").read_text(encoding="utf-8"))

    @classmethod
    def parse(cls, text: str) -> Self:
        """Read the text of a changelog.

        Raises:
            packaging.version.InvalidVersion: A release heading names no version.
        """
        _, *parts = _RELEASE_HEADING.split(text)
        return cls(
            tuple(
                ChangeEntry.from_bullet(Version(version), bullet)
                for version, release in zip(parts[::2], parts[1::2], strict=True)
                for section in _BREAKING_SECTION.finditer(release)
                for bullet in _BULLET.split(section["bullets"])[1:]
            )
        )
