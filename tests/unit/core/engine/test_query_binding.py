"""The ``Query()`` marker: one declared, strict query struct per ``execute``."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.engine.executor import ParameterBindingError, UseCaseExecutor
from loom.core.engine.plan import ParamBinding, QueryBinding
from loom.core.errors import UnsupportedBoundaryType
from loom.core.job.job import Job
from loom.core.use_case.markers import Query
from loom.core.use_case.use_case import UseCase


class OrderQuery(msgspec.Struct, frozen=True, forbid_unknown_fields=True):
    limit: int = 50


class LaxQuery(msgspec.Struct, frozen=True):
    limit: int = 50


class ListOrders(UseCase[Any, int]):
    async def execute(self, query: OrderQuery = Query()) -> int:
        return query.limit


class ListOrdersJob(Job[int]):
    async def execute(self, query: OrderQuery = Query()) -> int:  # type: ignore[override]
        return query.limit


class TwoQueries(UseCase[Any, int]):
    async def execute(self, first: OrderQuery = Query(), second: OrderQuery = Query()) -> int:
        return first.limit


class LaxQueryUseCase(UseCase[Any, int]):
    async def execute(self, query: LaxQuery = Query()) -> int:
        return query.limit


class DictQueryUseCase(UseCase[Any, int]):
    async def execute(self, query: dict[str, str] = Query()) -> int:
        return len(query)


class TestQueryBinding:
    def test_query_compiles_to_a_param_binding_and_a_query_binding(self) -> None:
        plan = UseCaseCompiler().compile(ListOrders)

        assert plan.param_bindings == (ParamBinding(name="query", annotation=OrderQuery),)
        assert plan.query_binding == QueryBinding(name="query", query_type=OrderQuery)

    def test_two_query_parameters_are_refused(self) -> None:
        compiler = UseCaseCompiler()

        with pytest.raises(CompilationError, match="only one Query"):
            compiler.compile(TwoQueries)

    @pytest.mark.parametrize("use_case", [LaxQueryUseCase, DictQueryUseCase])
    def test_a_query_type_that_is_not_a_strict_model_is_refused(
        self,
        use_case: type[UseCase[Any, int]],
    ) -> None:
        compiler = UseCaseCompiler()

        with pytest.raises(CompilationError) as excinfo:
            compiler.compile(use_case)
        assert f"{use_case.__qualname__}.execute" in str(excinfo.value)
        assert "'query'" in str(excinfo.value)
        assert isinstance(excinfo.value.__cause__, UnsupportedBoundaryType)

    async def test_a_query_that_is_not_an_instance_of_its_type_is_refused(self) -> None:
        compiler = UseCaseCompiler()
        compiler.compile(ListOrders)
        executor = UseCaseExecutor(compiler)
        use_case = ListOrders()

        with pytest.raises(ParameterBindingError) as excinfo:
            await executor.execute(use_case, params={"query": 424242})
        assert "'query'" in str(excinfo.value)
        assert "OrderQuery" in str(excinfo.value)
        assert "424242" not in str(excinfo.value)

    def test_a_job_that_declares_query_is_refused(self) -> None:
        compiler = UseCaseCompiler()

        with pytest.raises(CompilationError, match=r"ListOrdersJob\.execute: a Job cannot"):
            compiler.compile(ListOrdersJob)
