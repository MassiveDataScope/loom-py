"""What each start-up path binds, and how many executors it constructs, on today's code.

Each snapshot ``bindings/<path>.json`` holds, per bound key, its scope and
provider qualname, the resolved type of an ``APPLICATION`` binding, the
container's model-to-repository mapping, the number of ``UseCaseExecutor``
constructions and which of them the container serves.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from loom.core.di.container import LoomContainer
from loom.core.engine.executor import UseCaseExecutor
from tests.unit.composition.phases import paths
from tests.unit.composition.phases.components import AcmeLedgerEntry, AcmeRecord
from tests.unit.composition.phases.snapshot import describe_container, matches_snapshot

_TWO_STORES = paths.Composition(
    models=(AcmeRecord, AcmeLedgerEntry),
    config={"stores": {"ledger": paths.SQLITE}},
)
_EVERY_PATH = {**paths.COMPOSED, "harness": paths.Composition.harness, **paths.STANDALONE}


class TestPathBindings:
    def _recorded(
        self, container: LoomContainer, executors: list[UseCaseExecutor]
    ) -> dict[str, Any]:
        served = container.resolve(UseCaseExecutor)
        return {
            **describe_container(container),
            "executors": {
                "constructed": len(executors),
                "served": [index for index, built in enumerate(executors) if built is served],
            },
        }

    @pytest.mark.parametrize("name", list(_EVERY_PATH))
    def test_each_path_binds_what_it_bound_before_the_pipeline(
        self,
        name: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        executors: list[UseCaseExecutor],
    ) -> None:
        composition = (
            paths.Composition(use_cases=()) if name == "create_kernel" else paths.Composition()
        )
        container = _EVERY_PATH[name](composition, tmp_path, monkeypatch)

        matches_snapshot(f"bindings/{name}", self._recorded(container, executors))

    @pytest.mark.parametrize("name", list(paths.COMPOSED))
    def test_each_composed_path_binds_a_second_store_as_before(
        self,
        name: str,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        executors: list[UseCaseExecutor],
    ) -> None:
        container = paths.COMPOSED[name](_TWO_STORES, tmp_path, monkeypatch)

        matches_snapshot(f"bindings/{name}-two-stores", self._recorded(container, executors))
