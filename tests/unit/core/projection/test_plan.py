from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from graphlib import CycleError
from typing import Any

import msgspec
import pytest

from loom.core.errors import InternalError, InvalidType
from loom.core.model.projection import PROJECTION_DEFAULT_MISSING, Projection
from loom.core.projection.plan import ProjectionPlan, ProjectionStep
from loom.testing import make


@dataclass
class _Row:
    id: int
    rel: list[int]


class _StructRow(msgspec.Struct):
    id: int
    rel: list[int]


class _Backend:
    async def load_many(
        self, context: Mapping[object, Any], parent_ids: Sequence[object]
    ) -> dict[object, Any]:
        return {key: context[key] for key in parent_ids if key in context}


class _Memory:
    def load_from_object(self, obj: _Row, context: Mapping[str, Any]) -> int:
        return int(context["base"]) + len(obj.rel)


class _Hybrid(_Backend):
    def load_from_object(self, obj: _Row | _StructRow, _context: Mapping[str, Any]) -> int:
        return 10 + len(obj.rel)


class TestProjectionPlan:
    @pytest.mark.parametrize("dependency", ["projection:base", "base"], ids=["prefixed", "bare"])
    def test_orders_levels_by_dependency(self, dependency: str) -> None:
        plan = ProjectionPlan.from_projections(
            {
                "derived": make(Projection, loader=_Memory(), depends_on=(dependency,)),
                "base": make(Projection, loader=_Backend()),
            }
        )
        assert [[step.name for step in level] for level in plan.levels] == [["base"], ["derived"]]

    async def test_backend_runs_before_memory_in_the_same_level(self) -> None:
        plan = ProjectionPlan.from_projections(
            {
                "derived": make(Projection, loader=_Memory()),
                "base": make(Projection, loader=_Backend()),
            }
        )
        rows = [make(_Row, id=1, rel=[1, 2]), make(_Row, id=2, rel=[1])]
        assert await plan.execute(rows, id_attr="id", backend_context={1: 2, 2: 4}) == {
            0: {"base": 2, "derived": 4},
            1: {"base": 4, "derived": 5},
        }

    @pytest.mark.parametrize(
        ("default", "rows", "expected"),
        [
            (PROJECTION_DEFAULT_MISSING, {}, {}),
            (3, {}, {"score": 3}),
            (3, {1: None}, {"score": None}),
        ],
        ids=["omit", "default", "explicit-null"],
    )
    async def test_backend_merges_missing_and_returned_values(
        self, default, rows, expected
    ) -> None:
        plan = ProjectionPlan.from_projections(
            {"score": make(Projection, loader=_Backend(), default=default)}
        )
        assert await plan.execute([make(_Row, id=1)], id_attr="id", backend_context=rows) == {
            0: expected
        }

    @pytest.mark.parametrize(
        ("loader", "depends_on", "error", "match"),
        [
            pytest.param(_Memory(), ("a",), CycleError, "cycle", id="cycle"),
            pytest.param(object(), ("a",), CycleError, "cycle", id="cycle-and-invalid-loader"),
            pytest.param(
                object(),
                (),
                InvalidType,
                "Projection 'b': loader must implement",
                id="invalid-loader",
            ),
        ],
    )
    def test_construction_error_precedence(self, loader, depends_on, error, match) -> None:
        projections = {
            "a": make(Projection, loader=loader, depends_on=("b",)),
            "b": make(Projection, loader=loader, depends_on=depends_on),
        }
        with pytest.raises(error, match=match):
            ProjectionPlan.from_projections(projections)

    def test_prebuilt_steps_use_mapping_keys_as_dependency_names(self) -> None:
        steps = {
            "a": make(ProjectionStep, name="b", projection=make(Projection, depends_on=("b",))),
            "b": ProjectionStep.from_projection("c", make(Projection, loader=_Hybrid())),
        }
        assert ProjectionPlan.from_steps(steps).levels == ((steps["b"],), (steps["a"],))

    async def test_backend_requires_context_before_running_memory(self) -> None:
        plan = ProjectionPlan.from_projections(
            {
                "derived": make(Projection, loader=_Memory()),
                "base": make(Projection, loader=_Backend()),
            }
        )
        rows = [make(_Row, id=1)]

        with pytest.raises(InternalError, match="Projection 'base' requires backend context"):
            await plan.execute(rows, id_attr="id", backend_context=None)

    @pytest.mark.parametrize("row_type", [_Row, _StructRow], ids=["dataclass", "struct"])
    async def test_hybrid_loader_prefers_memory(
        self, row_type: type[_Row] | type[_StructRow]
    ) -> None:
        plan = ProjectionPlan.from_projections({"score": make(Projection, loader=_Hybrid())})
        rows = [make(row_type, id=1, rel=[1, 2])]
        assert await plan.execute(rows, id_attr="id", backend_context={1: 101}) == {
            0: {"score": 12}
        }
