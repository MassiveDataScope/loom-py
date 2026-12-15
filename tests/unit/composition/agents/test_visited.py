"""The walk keeps a visited set (NB1): a diamond reads each node once."""

from __future__ import annotations

from typing import cast

from loom.composition._ai import DeclarationWalk
from loom.core.di.container import LoomContainer
from loom.core.di.graph import ClassNode, DependencyGraph, KeyNode
from loom.core.engine.compiler import UseCaseCompiler
from loom.testing import make
from tests.unit.composition.agents.conftest import CountingGraph
from tests.unit.composition.agents.doubles import AcmeDiamond, AcmeLeft, AcmeRight, AcmeShared

_ROOT = ClassNode(AcmeDiamond)


class TestVisitedSet:
    def test_a_diamond_reads_the_edges_of_each_node_once(
        self, counting_graph: CountingGraph, compiler: UseCaseCompiler
    ) -> None:
        walk = make(DeclarationWalk, graph=cast(DependencyGraph, counting_graph), compiler=compiler)

        walk.reached([_ROOT])

        assert counting_graph.reads == {
            _ROOT: 1,
            make(KeyNode, key=AcmeLeft): 1,
            make(KeyNode, key=AcmeRight): 1,
            make(KeyNode, key=AcmeShared): 1,
        }

    def test_a_node_reached_twice_yields_its_declaration_once_under_the_first_path(
        self, diamond: LoomContainer, compiler: UseCaseCompiler
    ) -> None:
        walked = make(DeclarationWalk, graph=diamond.graph, compiler=compiler).reached([_ROOT])

        assert [r.where for r in walked[_ROOT]] == [
            "AcmeDiamond -> left: AcmeLeft -> shared: AcmeShared: gateway"
        ]
