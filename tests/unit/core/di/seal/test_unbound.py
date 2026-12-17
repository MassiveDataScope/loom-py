"""Refusal 7 (F6): a binding seal builds may not declare a kind no resolver is bound for."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.ai.abc import McpHandle
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.composition import Project
from loom.core.di.container import LoomContainer, ResolutionError
from loom.core.di.errors import ContainerSealed, DependencyWarning
from loom.core.di.graph import ClassNode, DependencyGraphError
from loom.core.di.scope import Scope
from loom.core.execution import ExecutionResolver, Kind
from loom.core.use_case import Mcp, UseCase
from tests.helpers.composition import Serving
from tests.unit.composition.phases.components import AcmeMcpUser, AcmeRecord
from tests.unit.core.di.graph import acme
from tests.unit.core.di.seal.doubles import ACME_CRM, AcmeCrmAdapter, AcmeUsesCrm


class TestUnboundKind:
    @staticmethod
    def _refused(container: LoomContainer, *skip: Kind) -> None:
        graph = container.graph
        rule = graph.refuse_unbound(container.kinds, skip)
        graph.analyse([ClassNode(AcmeUsesCrm)], (rule,))

    def test_a_singleton_declaring_an_unbound_kind_is_refused_with_its_path(
        self, bound_crm: Callable[[Scope], LoomContainer]
    ) -> None:
        container = bound_crm(Scope.APPLICATION)

        with pytest.raises(
            DependencyGraphError,
            match=(
                "AcmeUsesCrm -> adapter: AcmeCrmAdapter: crm: no resolver is bound for 'acme-crm'"
            ),
        ):
            self._refused(container)

    def test_a_skipped_kind_is_not_refused(
        self, bound_crm: Callable[[Scope], LoomContainer]
    ) -> None:
        self._refused(bound_crm(Scope.APPLICATION), ACME_CRM)

    def test_a_per_execution_adapter_is_not_refused(
        self, bound_crm: Callable[[Scope], LoomContainer]
    ) -> None:
        self._refused(bound_crm(Scope.REQUEST))

    def test_a_bound_kind_is_not_refused(
        self, bound_crm: Callable[[Scope], LoomContainer], acme_resolver: ExecutionResolver
    ) -> None:
        container = bound_crm(Scope.APPLICATION)
        container.kinds.register(ACME_CRM, acme_resolver)

        self._refused(container)

    def test_seal_refuses_a_reached_singleton_declaring_an_unbound_kind(
        self, bound_crm: Callable[[Scope], LoomContainer]
    ) -> None:
        container = bound_crm(Scope.APPLICATION)

        analysis = acme.analysed(container, AcmeUsesCrm)

        with pytest.raises(DependencyGraphError, match="crm: no resolver is bound for 'acme-crm'"):
            container.seal(analysis)

    def test_seal_defers_an_unbound_kind_it_is_told_to_and_refuses_a_later_resolver(
        self, bound_crm: Callable[[Scope], LoomContainer], acme_resolver: ExecutionResolver
    ) -> None:
        container = bound_crm(Scope.APPLICATION)

        with pytest.warns(DependencyWarning, match="AcmeCrmAdapter is not built"):
            container.seal(acme.analysed(container, AcmeUsesCrm), deferred=(ACME_CRM,))
        with pytest.raises(ResolutionError, match="no resolver is bound for 'acme-crm'"):
            container.resolve(AcmeCrmAdapter)
        with pytest.raises(ContainerSealed, match="the container is sealed"):
            container.kinds.register(ACME_CRM, acme_resolver)


class AcmeCrmPort:
    """What the use case asks for."""


class AcmeMcpCrm(AcmeCrmPort):
    def __init__(self, crm: McpHandle = Mcp("acme-crm", include=["find_*"])) -> None:
        self.crm = crm


class AcmeUsesCrmPort(UseCase[AcmeRecord, None]):
    def __init__(self, crm: AcmeCrmPort) -> None:
        super().__init__()
        self.crm = crm

    async def execute(self) -> None:
        return None


class TestUnboundMcpAdapter:
    @staticmethod
    def _binds_crm(container: LoomContainer) -> None:
        container.register(AcmeCrmPort, AcmeMcpCrm, scope=Scope.APPLICATION)

    def test_an_agentless_composition_refuses_the_adapter_in_the_ai_phase_before_seal(
        self,
        crm_project: Project,
    ) -> None:
        """No MCP resolver is ever bound without agents: the AI phase refuses first (T11)."""
        adapter = Serving(AcmeRecord, use_cases=(AcmeUsesCrmPort,), overrides=(self._binds_crm,))

        with pytest.raises(AgentCompilationError) as caught:
            crm_project.compose(adapter)

        assert {issue.code for issue in caught.value.issues} == {AgentErrorCode.MCP_MARKER_UNKNOWN}
        assert "AcmeUsesCrmPort -> crm: AcmeCrmPort: crm" in str(caught.value)

    def test_a_lenient_composition_does_not_refuse_an_unbound_mcp_adapter(
        self, crm_project: Project
    ) -> None:
        adapter = Serving(
            AcmeRecord, use_cases=(AcmeUsesCrmPort,), lenient=True, overrides=(self._binds_crm,)
        )

        with pytest.warns(DependencyWarning, match="AcmeCrmPort is not built"):
            application = crm_project.compose(adapter)

        with pytest.raises(ResolutionError, match="no resolver is bound for 'mcp'"):
            application.kernel.container.resolve(AcmeCrmPort)

    def test_an_execute_marker_with_no_resolver_is_not_refused_at_seal(
        self, crm_project: Project
    ) -> None:
        adapter = Serving(AcmeRecord, use_cases=(AcmeMcpUser,), lenient=True)

        application = crm_project.compose(adapter)

        assert application.kernel.compiler.get_plan(AcmeMcpUser) is not None


class TestUnbuiltSingletonWarning:
    def test_the_unbuilt_singleton_warning_points_at_the_caller_of_seal(
        self, bound_crm: Callable[[Scope], LoomContainer]
    ) -> None:
        container = bound_crm(Scope.APPLICATION)

        with pytest.warns(DependencyWarning, match="AcmeCrmAdapter is not built") as caught:
            container.seal(acme.analysed(container, AcmeUsesCrm), deferred=(ACME_CRM,))

        assert caught[0].filename == __file__
