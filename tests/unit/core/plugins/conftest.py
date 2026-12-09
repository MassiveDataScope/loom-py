"""Fixtures of the entry-point loader tests."""

from __future__ import annotations

from importlib.metadata import Distribution, EntryPoint
from pathlib import Path

import pytest

from loom.core.plugins.entrypoints import InstalledEntryPoints
from tests.unit.core.plugins.doubles import SUPPORTED, UNSUPPORTED


@pytest.fixture
def claimed_twice(tmp_path: Path) -> InstalledEntryPoints:
    """The engine name registered by ``loom-engine-alpha`` and then by ``loom-engine-beta``."""
    claims = {"loom-engine-alpha": SUPPORTED, "loom-engine-beta": UNSUPPORTED}
    registered: list[EntryPoint] = []
    for distribution, entry in claims.items():
        dist_info = tmp_path / f"{distribution}.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {distribution}\nVersion: 0.1.0\n"
        )
        (dist_info / "entry_points.txt").write_text(
            f"[{entry.group}]\n{entry.name} = {entry.value}\n"
        )
        registered.extend(Distribution.at(dist_info).entry_points)
    return InstalledEntryPoints(registered)
