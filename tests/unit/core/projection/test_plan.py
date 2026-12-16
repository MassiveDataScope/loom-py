from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from graphlib import CycleError
from typing import Any

import msgspec
import pytest

from loom.core.errors import InternalError, InvalidType
from loom.core.model.projection import Projection
from loom.core.projection.plan import ProjectionPlan, ProjectionStep
from loom.testing import make

_SCORE = "score"
_ID = "id"
_BASE = "base"
_DERIVED = "derived"


@dataclass(frozen=True, slots=True)
class _Obj:
    id: int
    rel: list[int]


class _StructObj(msgspec.Struct):
    id: int
    rel: list[int]


class _BackendLoader:
    async def load_many(
        self, backend_context: dict[object, Any], parent_ids: Sequence[object]
    ) -> dict[object, Any]:
        return {key: backend_context[key] for key in parent_ids if key in backend_context}


class _MemoryDependsOnBackend:
    def load_from_object(self, obj: _Obj, context: Mapping[str, Any]) -> int:
        return int(context[_BASE]) + len(obj.rel)


class _HybridLoader(_BackendLoader):
    def load_from_object(self, obj: _Obj | _StructObj, _context: Mapping[str, Any]) -> int:
        return 10 + len(obj.rel)


class TestProjectionPlan:
    @pytest.mark.parametrize("dependency", ["projection:base", "base"], ids=["prefixed", "bare"])
    @pytest.mark.asyncio
    async def test_memory_reads_backend_values(self, dependency: str) -> None:
        plan = ProjectionPlan.from_projections(
            {
                _DERIVED: make(
                    Projection, loader=_MemoryDependsOnBackend(), depends_on=(dependency,)
                ),
                _BASE: make(Projection, loader=_BackendLoader()),
            }
        )
        objs = [make(_Obj, id=1, rel=[1, 2]), make(_Obj, id=2, rel=[1])]

        values = await plan.execute(objs, id_attr=_ID, backend_context={1: 2, 2: 4})

        assert values == {0: {_BASE: 2, _DERIVED: 4}, 1: {_BASE: 4, _DERIVED: 5}}

    @pytest.mark.asyncio
    async def test_backend_runs_before_memory_in_the_same_level(self) -> None:
        plan = ProjectionPlan.from_projections(
            {
                _DERIVED: make(Projection, loader=_MemoryDependsOnBackend()),
                _BASE: make(Projection, loader=_BackendLoader()),
            }
        )

        values = await plan.execute(
            [make(_Obj, id=1, rel=[])],
            id_attr=_ID,
            backend_context={1: 2},
        )

        assert values == {0: {_BASE: 2, _DERIVED: 2}}

    @pytest.mark.parametrize(
        ("projection_fields", "rows", "expected"),
        [
            ({}, {}, {}),
            ({"default": 3}, {}, {_SCORE: 3}),
            ({"default": 3}, {1: None}, {_SCORE: None}),
        ],
        ids=["omit", "default", "explicit-null"],
    )
    @pytest.mark.asyncio
    async def test_backend_merges_missing_and_returned_values(
        self,
        projection_fields: dict[str, Any],
        rows: dict[int, Any],
        expected: dict[str, Any],
    ) -> None:
        plan = ProjectionPlan.from_projections(
            {_SCORE: make(Projection, loader=_BackendLoader(), **projection_fields)}
        )

        values = await plan.execute([make(_Obj, id=1)], id_attr=_ID, backend_context=rows)

        assert values[0] == expected

    @pytest.mark.parametrize(
        ("loader_type", "error", "message"),
        [
            (_HybridLoader, CycleError, "cycle"),
            (object, InvalidType, "Projection 'a': loader must implement"),
        ],
        ids=["cycle", "invalid-loader"],
    )
    def test_build_reports_invalid_loader_before_cycle(
        self,
        loader_type: type,
        error: type[Exception],
        message: str,
    ) -> None:
        projections = {
            "a": make(Projection, loader=loader_type(), depends_on=("projection:b",)),
            "b": make(Projection, loader=_HybridLoader(), depends_on=("projection:a",)),
        }
        with pytest.raises(error, match=message):
            ProjectionPlan.from_projections(projections)

    def test_acyclic_plan_reports_first_invalid_loader_in_dependency_order(self) -> None:
        projections = {
            "a": make(Projection, loader=object(), depends_on=("b",)),
            "b": make(Projection, loader=object()),
        }

        with pytest.raises(InvalidType, match="Projection 'b': loader must implement"):
            ProjectionPlan.from_projections(projections)

    def test_prebuilt_steps_use_mapping_keys_as_dependency_names(self) -> None:
        projection = make(Projection, depends_on=("b",))
        steps = {
            "a": make(ProjectionStep, name="b", projection=projection),
            "b": ProjectionStep.from_projection("c", make(Projection, loader=_HybridLoader())),
        }

        plan = ProjectionPlan.from_steps(steps)

        assert plan.levels == ((steps["b"],), (steps["a"],))

    @pytest.mark.asyncio
    async def test_backend_requires_context_before_running_memory(self) -> None:
        plan = ProjectionPlan.from_projections(
            {
                _DERIVED: make(Projection, loader=_MemoryDependsOnBackend()),
                _BASE: make(Projection, loader=_BackendLoader()),
            }
        )
        objs = [make(_Obj, id=1)]

        with pytest.raises(InternalError, match="Projection 'base' requires backend context"):
            await plan.execute(objs, id_attr=_ID, backend_context=None)

    @pytest.mark.parametrize("obj_type", [_Obj, _StructObj], ids=["dataclass", "struct"])
    @pytest.mark.asyncio
    async def test_hybrid_loader_prefers_memory(
        self, obj_type: type[_Obj] | type[_StructObj]
    ) -> None:
        plan = ProjectionPlan.from_projections({_SCORE: make(Projection, loader=_HybridLoader())})

        values = await plan.execute(
            [make(obj_type, id=1, rel=[1, 2])],
            id_attr=_ID,
            backend_context={1: 101},
        )

        assert values == {0: {_SCORE: 12}}
