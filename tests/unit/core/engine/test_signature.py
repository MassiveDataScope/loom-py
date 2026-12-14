"""``ExecuteSignature`` is the one reader of ``execute``, and every composition refuses alike."""

from __future__ import annotations

import sys
from collections.abc import Callable
from importlib import import_module
from typing import TYPE_CHECKING, Any

import pytest

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.engine.plan import ParamBinding
from loom.core.job.job import Job
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase
from loom.rest.model import RestInterface, RestRoute
from loom.rest.selection import RouteSources
from loom.serverless.aws.lambda_.functions import EventTrigger, TriggerIdentity
from loom.serverless.aws.lambda_.trigger_jobs import TriggerJobs
from loom.testing import make

if TYPE_CHECKING:
    from decimal import Decimal


class PayOrder(UseCase[Any, str]):
    async def execute(self, order_id: int, amount: Decimal) -> str:
        raise NotImplementedError


class RefundOrder(UseCase[Any, str]):
    async def execute(self, amount: int | "Decimal") -> str:  # noqa: UP037
        raise NotImplementedError


class SettleOrder(Job[None]):
    async def execute(self, amount: Decimal = Input()) -> None:
        raise NotImplementedError


class TagOrder(UseCase[Any, str]):
    async def execute(self, tag) -> str:
        raise NotImplementedError


class PaymentsInterface(RestInterface[Any]):
    prefix = "/payments"
    routes = (make(RestRoute, use_case=PayOrder, method="POST", path="/", sortable=None),)


_SETTLE_TRIGGER = make(
    EventTrigger, job="SettleOrder", identity=make(TriggerIdentity, subject="svc:test")
)

_REFUSAL = r"^{}\.execute annotations cannot be resolved \("

_DEFERRED = pytest.param(
    lambda: UseCaseCompiler().compile(
        import_module("tests.unit.core.engine._deferred_annotations").DeferredPayOrder
    ),
    "DeferredPayOrder",
    NameError,
    id="deferred-annotations",
    marks=pytest.mark.skipif(
        sys.version_info < (3, 14), reason="annotations are deferred from Python 3.14 (PEP 649)"
    ),
)


class TestExecuteSignature:
    @pytest.mark.parametrize(
        ("read", "use_case", "cause"),
        [
            pytest.param(
                lambda: UseCaseCompiler().compile(PayOrder),
                "PayOrder",
                NameError,
                id="compiler",
            ),
            pytest.param(
                lambda: RouteSources.from_interfaces(python=[PaymentsInterface]).select_routes(),
                "PayOrder",
                NameError,
                id="rest",
            ),
            pytest.param(
                lambda: make(TriggerJobs, by_name={"SettleOrder": SettleOrder}).job_of(
                    "worker", _SETTLE_TRIGGER
                ),
                "SettleOrder",
                NameError,
                id="job-trigger",
            ),
            pytest.param(
                lambda: UseCaseCompiler().compile(RefundOrder),
                "RefundOrder",
                TypeError,
                id="malformed-annotation",
            ),
            _DEFERRED,
        ],
    )
    def test_every_reader_refuses_the_same_way(
        self, read: Callable[[], object], use_case: str, cause: type[Exception]
    ) -> None:
        with pytest.raises(CompilationError, match=_REFUSAL.format(use_case)) as error:
            read()

        assert type(error.value.__cause__) is cause

    def test_an_unannotated_parameter_binds_as_any(self) -> None:
        plan = UseCaseCompiler().compile(TagOrder)

        assert plan.param_bindings == (make(ParamBinding, name="tag", annotation=Any),)
