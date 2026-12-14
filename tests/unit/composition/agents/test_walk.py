"""The walk: every constructor, factory and ``execute()`` declaration a root reaches."""

from __future__ import annotations

import asyncio
from functools import partial
from typing import Any

import pytest

from loom.composition._ai import DeclarationWalk
from loom.core.bootstrap import create_kernel
from loom.core.di.container import LoomContainer
from loom.core.di.graph import ClassNode, DependencyGraph
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.execution import Kind
from loom.core.identity import ANONYMOUS
from loom.core.use_case.kinds import AGENT, MCP
from loom.testing import make
from tests.helpers.call_counts import CallCounter
from tests.unit.composition.agents.doubles import (
    AcmeDelegating,
    AcmeGatewayQueries,
    AcmeMarket,
    AcmeQueries,
    AcmeQuiet,
    AcmeValuate,
)
from tests.unit.core.di.graph.acme import CALL


class AcmeMcpResolver:
    def resolve(self, declaration: object, annotation: object) -> object:
        return f"handle:{declaration.server}"


class TestReachedDeclarations:
    @pytest.mark.parametrize(
        ("root", "declared"),
        [
            (
                AcmeMarket,
                [(AGENT, "analyst"), (MCP, "AcmeMarket -> queries: AcmeQueries: gateway")],
            ),
            (AcmeValuate, [(MCP, "gateway"), (AGENT, "valuer")]),
            (
                AcmeDelegating,
                [
                    (CALL, "valuate"),
                    (MCP, "AcmeDelegating -> valuate: AcmeValuate: gateway"),
                    (AGENT, "AcmeDelegating -> valuate: AcmeValuate: valuer"),
                ],
            ),
        ],
        ids=["through-an-adapter", "on-the-root-itself", "through-a-call-edge"],
    )
    def test_lists_each_declaration_where_it_is_declared(
        self,
        container: LoomContainer,
        compiler: UseCaseCompiler,
        root: type[Any],
        declared: list[tuple[Kind, str]],
    ) -> None:
        container.register(AcmeQueries, AcmeGatewayQueries)

        node = ClassNode(root)
        walk = make(DeclarationWalk, graph=container.graph, compiler=compiler)

        assert [(r.binding.kind, r.where) for r in walk.reached([node])[node]] == declared


class TestReachedAtStartupOnly:
    def test_an_execution_reads_no_edge_while_the_startup_walk_does(self) -> None:
        root = ClassNode(AcmeQuiet)
        bind = partial(LoomContainer.register, interface=AcmeQueries, provider=AcmeGatewayQueries)
        with CallCounter(DependencyGraph.edges.__code__) as startup:
            kernel = create_kernel(
                config=object(),
                use_cases=[AcmeQuiet],
                modules=[bind],
                mcp_resolver=AcmeMcpResolver(),
            )
            walk = make(DeclarationWalk, graph=kernel.container.graph, compiler=kernel.compiler)
            walked = walk.reached([root])

        with CallCounter(DependencyGraph.edges.__code__) as execution:
            result = asyncio.run(kernel.executor.run(AcmeQuiet, identity=ANONYMOUS))

        assert result == "quiet"
        assert [r.binding.name for r in walked[root]] == ["gateway"]
        assert startup.receivers
        assert execution.receivers == []
