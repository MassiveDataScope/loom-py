"""LoomSource: the parsed modules of src/loom and what their names hold."""

from __future__ import annotations

from pathlib import Path

import pytest

from loom_devtools.index_build.source import LoomSource

MINIPKG = Path(__file__).resolve().parents[1] / "fixtures" / "codegraph" / "minipkg"


@pytest.fixture(scope="module")
def source() -> LoomSource:
    """The parsed miniature package."""
    return LoomSource.read(MINIPKG)


class TestLoomSourceModuleDefining:
    @pytest.mark.parametrize(
        ("defined_in", "module"),
        [
            ("loom.start", "loom"),
            ("loom.core.engine.Engine.build", "loom.core.engine"),
            ("loom.core._internal.store.Store", "loom.core._internal.store"),
        ],
        ids=["package", "method", "private package"],
    )
    def test_is_the_longest_module_prefix(
        self, source: LoomSource, defined_in: str, module: str
    ) -> None:
        assert source.module_defining(defined_in) == module

    def test_refuses_a_name_outside_every_module(self, source: LoomSource) -> None:
        with pytest.raises(ValueError, match="no module of src/loom defines other.thing"):
            source.module_defining("other.thing")
