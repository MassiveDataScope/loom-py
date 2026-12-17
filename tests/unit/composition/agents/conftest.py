"""A container declaring the AI and Acme kinds, and a compiler holding every plan."""

from __future__ import annotations

from collections import Counter

import pytest

from loom.core.di.container import LoomContainer
from loom.core.di.graph import DependencyGraph, Edge, Node
from loom.core.di.introspection import Constructor
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.use_case.kinds import UseCaseKinds
from tests.unit.composition.agents.doubles import (
    AcmeDelegating,
    AcmeDiamond,
    AcmeLeft,
    AcmeMarket,
    AcmeQuiet,
    AcmeRight,
    AcmeShared,
    AcmeValuate,
)
from tests.unit.core.di.graph import acme


@pytest.fixture
def container() -> LoomContainer:
    container = acme.container()
    UseCaseKinds(container.kinds).declare()
    return container


@pytest.fixture
def diamond(container: LoomContainer) -> LoomContainer:
    for cls in (AcmeLeft, AcmeRight, AcmeShared):
        container.register(cls, cls)
    return container


@pytest.fixture
def compiler() -> UseCaseCompiler:
    compiler = UseCaseCompiler()
    for use_case in (AcmeMarket, AcmeQuiet, AcmeDiamond, AcmeValuate, AcmeDelegating):
        compiler.compile(use_case)
    return compiler


class CountingGraph:
    """Forward graph reads and count edge visits per node."""

    def __init__(self, graph: DependencyGraph) -> None:
        self._graph = graph
        self.reads: Counter[Node] = Counter()

    def edges(self, node: Node) -> tuple[Edge, ...]:
        self.reads[node] += 1
        return self._graph.edges(node)

    def constructor(self, node: Node) -> Constructor:
        return self._graph.constructor(node)


@pytest.fixture
def counting_graph(diamond: LoomContainer) -> CountingGraph:
    return CountingGraph(diamond.graph)
