"""Hold the accepted wrong-direction imports to a list that may only shrink.

``python -m scripts.import_debt BASE CANDIDATE`` fails when the pyproject file
*CANDIDATE* accepts an import, in some import-linter contract, that the contract of
the same name in *BASE* does not accept.
"""

from __future__ import annotations

import sys
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True, slots=True)
class ImportDebt:
    """The ignored imports of the import-linter contracts of one pyproject file.

    Attributes:
        entries: One ``(contract name, ignored import)`` pair per accepted import.
    """

    entries: frozenset[tuple[str, str]]

    @classmethod
    def from_pyproject(cls, path: Path) -> ImportDebt | None:
        """Read the debt of *path*, or ``None`` when it declares no import contracts."""
        linter = tomllib.loads(path.read_text()).get("tool", {}).get("importlinter")
        if linter is None:
            return None
        return cls(
            frozenset(
                (contract["name"], line)
                for contract in linter["contracts"]
                for line in contract.get("ignored_imports", [])
            )
        )

    def added_since(self, base: ImportDebt | None) -> frozenset[tuple[str, str]]:
        """The entries *base* lacks; none when *base* had no contracts: this is the first record."""
        if base is None:
            return frozenset()
        return self.entries - base.entries


def main(argv: Sequence[str] = sys.argv[1:]) -> None:
    """Exit when the candidate file accepts more than the base file or drops its contracts."""
    base, candidate = (ImportDebt.from_pyproject(Path(arg)) for arg in argv)
    if base is not None and candidate is None:
        raise SystemExit("the import contracts were removed; restore [tool.importlinter]")
    added = candidate.added_since(base) if candidate is not None else frozenset()
    if added:
        raise SystemExit(
            "fix these imports instead of accepting them:\n"
            + "\n".join(f"  {name}: {line}" for name, line in sorted(added))
        )


if __name__ == "__main__":
    main()
