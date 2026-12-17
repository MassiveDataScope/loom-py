"""Singletons see no execution: a resolver reading the identity fails closed while building one."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.execution import ExecutionContext, ExecutionRequired, ExecutionScope
from loom.core.identity import ANONYMOUS, Identity
from loom.core.use_case import Agent
from loom.core.use_case.kinds import UseCaseKinds


class AcmeTriage:
    """Holds an agent handle; bound as a singleton."""

    def __init__(self, agent: Any = Agent("acme-triage")) -> None:
        self.agent = agent


class AcmeIdentityResolver:
    def resolve(self, declaration: object, annotation: object) -> tuple[str, Identity]:
        return declaration.name, ExecutionContext.identity()


class TestResolutionOutsideAnExecution:
    @staticmethod
    def _bound(scope: Scope) -> LoomContainer:
        container = LoomContainer()
        UseCaseKinds(container.kinds).declare()
        UseCaseExecutor(
            UseCaseCompiler(), resolvers=container.kinds, agent_resolver=AcmeIdentityResolver()
        )
        container.register(AcmeTriage, AcmeTriage, scope=scope)
        return container

    def test_a_singleton_first_resolved_inside_an_execution_through_an_identity_resolver_fails(
        self,
    ) -> None:
        container = self._bound(Scope.APPLICATION)

        with ExecutionScope(ANONYMOUS), pytest.raises(ExecutionRequired):
            container.resolve(AcmeTriage)

    def test_a_per_execution_adapter_resolves_its_handle_as_the_caller(self) -> None:
        container = self._bound(Scope.REQUEST)

        with ExecutionScope(ANONYMOUS):
            triage = container.resolve(AcmeTriage)

        assert triage.agent == ("acme-triage", ANONYMOUS)

    def test_a_per_execution_adapter_resolved_outside_an_execution_fails_closed(self) -> None:
        container = self._bound(Scope.REQUEST)

        with pytest.raises(ExecutionRequired):
            container.resolve(AcmeTriage)
