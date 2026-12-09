"""``ExecuteSignature`` is the one reader of ``execute``, and every composition refuses alike."""

from __future__ import annotations

from collections.abc import Callable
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
from loom.serverless.aws.lambda_.trigger_jobs import trigger_job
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

_UNRESOLVED = (
    "{}.execute annotations cannot be resolved ({}); "
    "import the names they use at runtime, not only under TYPE_CHECKING"
)
_UNDEFINED = "name 'Decimal' is not defined"


class TestExecuteSignature:
    @pytest.mark.parametrize(
        ("read", "use_case", "cause", "cause_type"),
        [
            pytest.param(
                lambda: UseCaseCompiler().compile(PayOrder),
                "PayOrder",
                _UNDEFINED,
                NameError,
                id="compiler",
            ),
            pytest.param(
                lambda: RouteSources.from_interfaces(python=[PaymentsInterface]).select_routes(),
                "PayOrder",
                _UNDEFINED,
                NameError,
                id="rest",
            ),
            pytest.param(
                lambda: trigger_job("worker", _SETTLE_TRIGGER, {"SettleOrder": SettleOrder}),
                "SettleOrder",
                _UNDEFINED,
                NameError,
                id="job-trigger",
            ),
            pytest.param(
                lambda: UseCaseCompiler().compile(RefundOrder),
                "RefundOrder",
                "unsupported operand type(s) for |: 'type' and 'str'",
                TypeError,
                id="malformed-annotation",
            ),
        ],
    )
    def test_every_reader_refuses_the_same_way(
        self, read: Callable[[], object], use_case: str, cause: str, cause_type: type[Exception]
    ) -> None:
        with pytest.raises(CompilationError) as error:
            read()

        assert (str(error.value), type(error.value.__cause__)) == (
            _UNRESOLVED.format(use_case, cause),
            cause_type,
        )

    def test_an_unannotated_parameter_binds_as_any(self) -> None:
        plan = UseCaseCompiler().compile(TagOrder)

        assert plan.param_bindings == (make(ParamBinding, name="tag", annotation=Any),)
