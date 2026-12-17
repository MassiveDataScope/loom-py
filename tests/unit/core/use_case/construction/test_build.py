"""``build(type)`` runs the class's compiled plan, in the execution in progress if any."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.authz import ElevableScope
from loom.core.bootstrap.kernel import KernelRecipe
from loom.core.di.container import LoomContainer
from loom.core.di.graph import DependencyGraphError
from loom.core.di.scope import Scope
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.errors import CompilationError
from loom.core.engine.executor import UseCaseExecutor
from loom.core.execution import ExecutionRequired, ExecutionScope
from loom.core.identity import ANONYMOUS, Identity
from loom.core.stores.repository.registration import classify_key
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.kinds import UseCaseKinds
from loom.core.use_case.markers import Caller, Elevable
from loom.core.use_case.use_case import UseCase
from loom.testing import make
from loom.testing.golden import GoldenHarness


class AcmeBuildSession:
    pass


class AcmeSessionOrders:
    def __init__(self, session: AcmeBuildSession) -> None:
        self.session = session


class AcmeInvoices:
    def __init__(self, session: AcmeBuildSession) -> None:
        self.session = session


class AcmeBilling:
    def __init__(self, orders: AcmeSessionOrders, invoices: AcmeInvoices) -> None:
        self.orders, self.invoices = orders, invoices


class AcmeAsCaller:
    def __init__(self, caller: Identity = Caller()) -> None:
        self.caller = caller


def _factory() -> UseCaseFactory:
    container = LoomContainer(classify_key=classify_key, implicit=main_repository)
    for key in (AcmeBuildSession, AcmeSessionOrders, AcmeInvoices):
        container.register(key, key, scope=Scope.REQUEST)
    return UseCaseFactory(container)


class TestConstructionBuild:
    def test_a_build_outside_an_execution_builds_each_per_execution_dependency_fresh(self) -> None:
        billing = _factory().build(AcmeBilling)

        assert billing.orders.session is not billing.invoices.session

    def test_builds_inside_an_execution_share_its_per_execution_dependencies(self) -> None:
        factory = _factory()

        with ExecutionScope(ANONYMOUS):
            first, second = factory.build(AcmeBilling), factory.build(AcmeBilling)

        assert first.orders.session is first.invoices.session is second.orders.session

    def test_a_constructor_caller_needs_an_execution_to_build(self) -> None:
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        UseCaseKinds(container.kinds).declare()
        factory = UseCaseFactory(container)

        with pytest.raises(ExecutionRequired):
            factory.build(AcmeAsCaller)
        with ExecutionScope(ANONYMOUS):
            built: Any = factory.build(AcmeAsCaller)

        assert built.caller is ANONYMOUS

    def test_a_constructor_caller_reads_the_execution_identity(self) -> None:
        acme = make(Identity, subject="acme-ada", mechanism="test")
        factory = UseCaseFactory(KernelRecipe.container())

        with ExecutionScope(acme):
            built: Any = factory.build(AcmeAsCaller)

        assert built.caller is acme


class EditScopes(UseCase[object, tuple[str, str]]):
    def __init__(
        self, editor: ElevableScope = Elevable("editor"), clerk: ElevableScope = Elevable("clerk")
    ) -> None:
        self.editor, self.clerk = editor, clerk

    async def execute(self) -> tuple[str, str]:
        return self.editor.scope, self.clerk.scope


class ReadOnlyEditScopes(EditScopes):
    read_only = True


class ReviewScope(UseCase[object, str]):
    async def execute(self, reviewer: ElevableScope = Elevable("reviewer")) -> str:
        return reviewer.scope


class TestElevable:
    async def test_each_declared_scope_is_resolved(self) -> None:
        kernel = make(KernelRecipe, use_cases=(EditScopes,)).install(KernelRecipe.container())

        assert await kernel.invoker.invoke(EditScopes) == ("editor", "clerk")

    async def test_standalone_executor_builds_elevable_dependencies_with_its_factory(self) -> None:
        executor = UseCaseExecutor(UseCaseCompiler())
        factory = UseCaseFactory(KernelRecipe.container())

        assert await executor.run(EditScopes, factory=factory) == ("editor", "clerk")

    async def test_golden_harness_builds_elevable_dependencies(self) -> None:
        result = await GoldenHarness().run(EditScopes)

        assert result == ("editor", "clerk")

    def test_execute_cannot_declare_elevation(self) -> None:
        with pytest.raises(CompilationError) as refusal:
            UseCaseCompiler().compile(ReviewScope)

        assert str(refusal.value) == (
            "declare Elevable(...) in the constructor: an elevation is a dependency, not an input"
        )

    @pytest.mark.parametrize("entry", ["register", "build"])
    def test_read_only_use_case_cannot_declare_elevation(self, entry: str) -> None:
        factory = UseCaseFactory(KernelRecipe.container())

        with pytest.raises(DependencyGraphError) as refusal:
            getattr(factory, entry)(ReadOnlyEditScopes)

        assert (
            str(refusal.value)
            == "ReadOnlyEditScopes is read-only and declares elevation for scope 'editor'"
        )
