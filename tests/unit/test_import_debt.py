"""The accepted wrong-direction imports may only shrink."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from scripts.import_debt import main

_LAYERS = "Layers"
_FACADE = "Facade"
_OLD = "loom.etl.a -> loom.etl.b"
_NEW = "loom.etl.c -> loom.etl.d"


@dataclass(frozen=True, slots=True)
class PyprojectFiles:
    """Writes pyproject files that declare only import-linter contracts and their debt."""

    folder: Path

    def write(self, name: str, debt: dict[str, list[str]] | None) -> str:
        contracts = "".join(
            f'[[tool.importlinter.contracts]]\nname = "{contract}"\nignored_imports = {lines!r}\n'
            for contract, lines in (debt or {}).items()
        )
        path = self.folder / f"{name}.toml"
        path.write_text(f'[project]\nname = "x"\n{contracts}')
        return str(path)


@pytest.fixture
def files(tmp_path: Path) -> PyprojectFiles:
    return PyprojectFiles(tmp_path)


class TestImportDebt:
    @pytest.mark.parametrize(
        ("base", "candidate"),
        [
            pytest.param(None, {_LAYERS: [_OLD, _NEW]}, id="first-record"),
            pytest.param({_LAYERS: [_OLD, _NEW]}, {_LAYERS: [_OLD]}, id="shrinks"),
            pytest.param({_LAYERS: [_OLD]}, {_LAYERS: [_OLD]}, id="unchanged"),
            pytest.param(None, None, id="no-contracts-yet"),
        ],
    )
    def test_debt_that_does_not_grow_passes(
        self,
        files: PyprojectFiles,
        base: dict[str, list[str]] | None,
        candidate: dict[str, list[str]] | None,
    ) -> None:
        main([files.write("base", base), files.write("new", candidate)])

    @pytest.mark.parametrize(
        ("candidate", "named"),
        [
            pytest.param({_LAYERS: [_OLD, _NEW]}, f"{_LAYERS}: {_NEW}", id="new-import"),
            pytest.param({_LAYERS: [_OLD], _FACADE: [_OLD]}, f"{_FACADE}: {_OLD}", id="copied"),
            pytest.param(None, "contracts were removed", id="contracts-removed"),
        ],
    )
    def test_growing_or_dropped_debt_fails_naming_the_cause(
        self, files: PyprojectFiles, candidate: dict[str, list[str]] | None, named: str
    ) -> None:
        base = files.write("base", {_LAYERS: [_OLD]})
        candidate_path = files.write("new", candidate)

        with pytest.raises(SystemExit, match=named):
            main([base, candidate_path])
