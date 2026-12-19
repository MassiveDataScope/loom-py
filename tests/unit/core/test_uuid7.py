"""Ids are version 7, unique, and sort by the time they were made."""

from __future__ import annotations

import time
from uuid import RFC_4122

import pytest

from loom.core.uuid7 import uuid7


class TestUuid7:
    def test_it_is_a_version_7_uuid(self) -> None:
        made = uuid7()

        assert (made.version, made.variant) == (7, RFC_4122)

    def test_ids_of_one_millisecond_are_unique(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(time, "time_ns", lambda: 1_766_102_400_000_000_000)

        assert len({uuid7() for _ in range(10_000)}) == 10_000

    def test_the_text_sorts_by_creation_time(self, monkeypatch: pytest.MonkeyPatch) -> None:
        start = 1_766_102_400_000
        clock = iter(milliseconds * 1_000_000 for milliseconds in range(start, start + 1_000))
        monkeypatch.setattr(time, "time_ns", lambda: next(clock))
        made = [str(uuid7()) for _ in range(1_000)]

        assert made == sorted(made)
        assert int(made[0].replace("-", "")[:12], 16) == start
