"""The revision kinds a store's migrations keep apart, free of any SQL toolkit."""

from __future__ import annotations

from enum import StrEnum


class RevisionKind(StrEnum):
    """Which revisions a line holds.

    ``STRUCTURE`` revisions change the schema and run as its owner; ``DATA``
    revisions change rows and run as a declared user that reaches every row, once
    the structure is at head.
    """

    STRUCTURE = "structure"
    DATA = "data"
