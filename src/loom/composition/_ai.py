"""Optional AI wiring for the composition root."""

from __future__ import annotations

from collections import deque
from collections.abc import Iterable, Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, ClassVar, get_args

from loom.composition.ai_loader import ai_island
from loom.core.bootstrap import Kernel
from loom.core.config import ConfigSection
from loom.core.config.errors import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.di.graph import ClassNode, DependencyGraph, DependencyPath, GraphAnalysis, Node
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.execution import ExecutionBinding, Kind
from loom.core.identity import Identity
from loom.core.observability.observability import Observability
from loom.core.resources import Resource, ResourceKind
from loom.core.stores.sql import SqlConfig, SqlQueryService
from loom.core.use_case.invoker import AppInvoker
from loom.core.use_case.kinds import AGENT, MCP
from loom.core.use_case.registry import UseCaseRegistry

if TYPE_CHECKING:
    from loom.ai.compiler import AgentPlan
    from loom.ai.config import AiConfig, McpServerConfig
    from loom.ai.errors import AgentCompilationIssue
    from loom.ai.execution import AgentHost, UseCaseMcpGrant
    from loom.composition.project import Project
    from loom.composition.recipe import Recipe


@dataclass(frozen=True)
class AgentDeps:
    """Per-invocation dependency bundle handed to an agent capability call.

    Args:
        container: Application container holding the singleton services.
        invoker: The application's invoker, for the deployment's own tools;
            each use case it invokes acts as the identity acting where it is
            called.
        state: The invocation's state, a mapping normalised against the
            artefact's declared shape, or ``None`` for an artefact that
            declares no state or a call that supplies none.
    """

    container: LoomContainer
    invoker: AppInvoker
    state: Mapping[str, Any] | None = None


class AgentDepsFactory:
    """Builds the per-invocation dependencies of every agent capability call.

    Structural implementation of ``loom.ai.abc.DepsFactory``, depending only on
    ``loom.core``. Every bundle carries the application's invoker.

    Args:
        invoker: The application's invoker.
    """

    def __init__(self, invoker: AppInvoker) -> None:
        self._invoker = invoker

    def build(
        self,
        identity: Identity,
        container: LoomContainer,
        state: Mapping[str, Any] | None = None,
    ) -> object:
        """Return the dependency bundle for one invocation.

        Args:
            identity: The caller of this invocation; not read.
            container: Application container holding the singleton services.
            state: The invocation's state, a mapping normalised against the
                artefact's declared shape, or ``None`` for an artefact that
                declares no state or a call that supplies none.

        Returns:
            The bundle the engine passes to its capability calls.
        """
        del identity
        return AgentDeps(container=container, invoker=self._invoker, state=state)


@dataclass(frozen=True)
class AiWiring:
    """The agent host of a composed application and the ``ai:`` section it was built from.

    Args:
        config: Parsed ``ai:`` section, or ``None`` when absent.
        agent_host: Agent host entered by the app lifespan alongside the SQL
            registry, or ``None`` when no section is configured.
        plans: Compiled agent plans, the agent host's own; empty when there is no
            agent host.
    """

    ABSENT: ClassVar[AiWiring]

    config: AiConfig | None
    agent_host: AgentHost | None
    plans: tuple[AgentPlan, ...] = ()

    @classmethod
    def hosted(cls, config: AiConfig, agent_host: AgentHost) -> AiWiring:
        """The wiring of *agent_host*, built from *config*, with the agent host's own plans."""
        return cls(config=config, agent_host=agent_host, plans=agent_host.plans)

    @classmethod
    def build(
        cls,
        project: Project,
        recipe: Recipe,
        kernel: Kernel,
        analysis: GraphAnalysis,
        sql_config: SqlConfig | None,
    ) -> AiWiring:
        """Build the agent host when the entry point hosts it, else nothing.

        Every ``Agent()`` and ``Mcp()`` declaration the analysed graph reaches
        counts, in a use case's ``execute()`` or on an adapter it is built
        with; the graph is walked once, here. An entry point that does not host
        agents still refuses, at start-up, any such declaration. One that
        serves no agent endpoints builds only the agents a declaration names. A
        lenient recipe that hosts no agents refuses none and walks nothing.

        Args:
            project: What the application composes from.
            recipe: What it composes.
            kernel: The kernel whose executor resolves the markers.
            analysis: The analysed dependency graph.
            sql_config: The ``sql`` section the agent host reads, or ``None``.

        Returns:
            The wiring, :attr:`ABSENT` when no agent host is built.

        Raises:
            ConfigError: When ``app.agents`` is set and there is no
                ``ai:`` section.
            AgentCompilationError: When a declaration cannot be satisfied.
        """
        if not recipe.agents and recipe.lenient:
            return cls.ABSENT
        declared = MarkerDeclarations.from_analysis(analysis, kernel.compiler, kernel.registry)
        if not recipe.agents:
            declared.mcp_grants({})
            declared.verify({})
            return cls.ABSENT
        ai = cls._from_config(project, recipe, kernel, declared, sql_config)
        declared.verify({agent.name: agent for agent in ai.plans})
        ai.bind_resolvers(kernel)
        return ai

    @classmethod
    def _from_config(
        cls,
        project: Project,
        recipe: Recipe,
        kernel: Kernel,
        declared: MarkerDeclarations,
        sql_config: SqlConfig | None,
    ) -> AiWiring:
        """Build the agent host the ``ai:`` section configures, without opening a connection.

        Without the section the AI pillar is never imported. With it, every
        ``Mcp()`` declaration is checked against ``ai.mcp_servers`` and
        granted, the engine ``ai.engine`` names is resolved from the project's
        entry points, once, and the artifacts are compiled offline; the agent
        host's live clients open with the application. A recipe that serves no
        agent endpoints compiles only the agents an ``Agent()`` declaration
        names: an agent left out is never entered, so its MCP servers are
        never opened.

        Args:
            project: What the application composes from; its code directory is
                the root the ``app.agents`` globs are relative to.
            recipe: What it composes.
            kernel: The kernel the agent host serves.
            declared: Every ``Agent()`` and ``Mcp()`` declaration reached.
            sql_config: The ``sql`` section, or ``None``.

        Returns:
            The wiring; :attr:`ABSENT` without the section.

        Raises:
            ConfigError: When ``app.agents`` declares artifacts and there is no
                ``ai:`` section.
            AgentCompilationError: When an ``Mcp()`` declaration names an
                unknown server, the artifact sources conflict or are missing,
                or an artifact does not compile.
        """
        ctx, agent_specs = project.config, recipe.discovered.agent_specs
        if not ctx.has(ConfigSection.AI):
            if agent_specs:
                raise ConfigError(
                    "app.agents declares artifacts but the configuration has no 'ai:' section: "
                    "agent artifacts need an engine and its model bindings to compile. Add the "
                    "'ai:' section, or remove app.agents."
                )
            declared.mcp_grants({})
            return cls.ABSENT
        ai = ai_island()
        ai_cfg = ctx.section(ConfigSection.AI, ai.AiConfig)
        grants = declared.mcp_grants(ai_cfg.mcp_servers)
        provider = ai_cfg.resolve_engine_plugin(installed=project.installed)
        agent_host = ai.build_agent_host(
            ai_cfg,
            root=project.code_path,
            names=(
                None
                if recipe.agent_endpoints
                else frozenset(found.binding.declaration.name for _, found in declared.agents)
            ),
            specs=ai_cfg.artifact_specs(agent_specs, mcp_declared=bool(declared.mcp)),
            engine_plugin=provider,
            registry=kernel.registry,
            container=kernel.container,
            deps=AgentDepsFactory(kernel.invoker),
            sql=sql_config,
            use_case_mcp=grants,
        )
        return cls.hosted(ai_cfg, agent_host)

    @property
    def mcp_servers(self) -> Mapping[str, McpServerConfig]:
        """The configured MCP servers, by name; empty without an ``ai:`` section."""
        return self.config.mcp_servers if self.config is not None else {}

    @property
    def resource(self) -> Resource | None:
        """The agent host as the application's resource; ``None`` without an agent host."""
        agent_host = self.agent_host
        if agent_host is None:
            return None
        return Resource(kind=ResourceKind.AGENTS, name="agents", manager=lambda: agent_host)

    def bind_resolvers(self, kernel: Kernel) -> None:
        """Bind the executor's ``Agent()`` and ``Mcp()`` resolvers over :attr:`agent_host`, if any.

        Args:
            kernel: The kernel whose executor resolves the markers; its
                container serves ``SqlQueryService`` and, optionally,
                ``Observability``.
        """
        if self.agent_host is None:
            return
        ai = ai_island()

        container = kernel.container
        observability = container.resolve_or_none(Observability)
        kernel.executor.bind_agent_resolver(
            ai.AgentMarkerResolver(
                self.agent_host,
                sql_query_service=container.resolve(SqlQueryService),
                observability=observability,
            )
        )
        kernel.executor.bind_mcp_resolver(
            ai.McpMarkerResolver(self.agent_host, observability=observability)
        )


AiWiring.ABSENT = AiWiring(config=None, agent_host=None)


@dataclass(frozen=True, slots=True)
class ReachedDeclaration:
    """One execution declaration a root reaches.

    Attributes:
        binding: The declaring parameter: its name, kind, declaration and annotation.
        where: The parameter name for one the root declares itself, else the
            path from the root to the declaring node then the name, as the
            graph's refusals word it: ``"Market -> queries: Queries: gateway"``.
    """

    binding: ExecutionBinding
    where: str


@dataclass(frozen=True, slots=True)
class DeclarationWalk:
    """Every execution declaration a root reaches through *graph*.

    A node declares the execution kinds of its constructor or factory
    parameters, then those of its plan's ``execute()``.

    Args:
        graph: The analysed dependency graph.
        compiler: Holds the plan of each compiled use case.
    """

    graph: DependencyGraph
    compiler: UseCaseCompiler

    def reached(self, roots: Iterable[Node]) -> dict[Node, tuple[ReachedDeclaration, ...]]:
        """Every declaration each of *roots* reaches, by root, in their order.

        Each root is walked once, breadth first, along every edge of
        :meth:`~loom.core.di.graph.DependencyGraph.edges`, call edges included,
        so a called use case adds its declarations to its caller's. Each node
        is visited once per root, under the first (shortest) path to it, so a
        declaration appears once per parameter and path. A binding with no
        edges, such as an instance or a zero-argument factory, ends the walk
        there.

        Args:
            roots: The nodes to walk from.

        Returns:
            The declarations by root; a root reaching nothing maps to ``()``.
        """
        return {root: tuple(self._walk(root)) for root in roots}

    def _walk(self, root: Node) -> Iterator[ReachedDeclaration]:
        visited = {root}
        pending = deque([(root, DependencyPath(root))])
        while pending:
            node, path = pending.popleft()
            declared = self._declared(node)
            if declared:
                prefix = "" if node == root else f"{path}: "
                yield from (ReachedDeclaration(item, prefix + item.name) for item in declared)
            for edge in self.graph.edges(node):
                if edge.target not in visited:
                    visited.add(edge.target)
                    pending.append((edge.target, path.to(edge)))

    def _declared(self, node: Node) -> list[ExecutionBinding]:
        declared = [
            dependency
            for _, dependency in self.graph.constructor(node)
            if isinstance(dependency, ExecutionBinding)
        ]
        plan = self.compiler.get_plan(node.cls) if isinstance(node, ClassNode) else None
        if plan is not None:
            declared.extend(plan.execution_bindings)
        return declared


@dataclass(frozen=True, slots=True)
class MarkerDeclarations:
    """Every ``Agent()`` and ``Mcp()`` the roots of an analysed graph reach, split by marker.

    Each declaration is paired with the component reaching it: its root's
    registered key, else the root's name. Where it is declared, on the root
    itself or on an adapter, factory or called use case along a path, is
    :attr:`ReachedDeclaration.where`, which every startup message names as
    the parameter.

    Args:
        agents: The ``Agent()`` declarations, by root then path.
        mcp: The ``Mcp()`` declarations, by root then path.
    """

    agents: tuple[tuple[str, ReachedDeclaration], ...]
    mcp: tuple[tuple[str, ReachedDeclaration], ...]

    @classmethod
    def from_analysis(
        cls, analysis: GraphAnalysis, compiler: UseCaseCompiler, registry: UseCaseRegistry
    ) -> MarkerDeclarations:
        """Walk each root of *analysis* once and keep what it reaches of the two AI markers.

        A marker reached only through an adapter is kept like one in
        ``execute()``; one behind an instance binding is never reached.

        Args:
            analysis: The analysed dependency graph and its roots.
            compiler: Holds the plan of each compiled use case.
            registry: Names each root registered as a use case.

        Returns:
            The declarations found.
        """
        by_kind: dict[Kind, list[tuple[str, ReachedDeclaration]]] = {AGENT: [], MCP: []}
        walk = DeclarationWalk(analysis.graph, compiler)
        for root, found in walk.reached(analysis.roots).items():
            component = (isinstance(root, ClassNode) and registry.key_for(root.cls)) or str(root)
            for declaration in found:
                of_kind = by_kind.get(declaration.binding.kind)
                if of_kind is not None:
                    of_kind.append((component, declaration))
        return cls(agents=tuple(by_kind[AGENT]), mcp=tuple(by_kind[MCP]))

    def verify(self, plans: Mapping[str, AgentPlan]) -> None:
        """Refuse every ``Agent()`` declaration start-up cannot satisfy.

        Args:
            plans: Every compiled agent plan, by name; empty when no agent host
                is built, which reports every declared agent as unknown.

        Raises:
            AgentCompilationError: With one issue per unknown agent, then per
                mismatched output type.
        """
        if not self.agents:
            return
        ai = ai_island()

        issues = list(self._agent_issues(plans))
        if issues:
            raise ai.AgentCompilationError(issues)

    def mcp_grants(self, servers: Mapping[str, McpServerConfig]) -> tuple[UseCaseMcpGrant, ...]:
        """Compile every ``Mcp()`` declaration into the agent host's own grants.

        Args:
            servers: Every configured MCP server, by name; empty when no
                ``ai:`` section is present, which reports every declared
                server as unknown.

        Returns:
            One grant per declaration, in order; its parameter is where the
            declaration is.

        Raises:
            AgentCompilationError: With one issue per declaration naming a
                server not in *servers*.
        """
        if not self.mcp:
            return ()
        ai = ai_island()

        available = tuple(servers)
        issues: list[AgentCompilationIssue] = []
        grants: list[UseCaseMcpGrant] = []
        for component, found in self.mcp:
            marker = found.binding.declaration
            capability, _ = ai.compile_mcp_capability(
                marker.server,
                include=marker.include,
                exclude=(),
                servers=servers,
                component=component,
            )
            if capability is None:
                issues.append(
                    ai.AgentErrorCode.MCP_MARKER_UNKNOWN.issue(
                        component=component,
                        parameter=found.where,
                        server=marker.server,
                        available=available,
                    )
                )
                continue
            grants.append(
                ai.UseCaseMcpGrant(capability=capability, usecase=component, parameter=found.where)
            )
        if issues:
            raise ai.AgentCompilationError(issues)
        return tuple(grants)

    def _agent_issues(self, plans: Mapping[str, AgentPlan]) -> Iterator[AgentCompilationIssue]:
        ai = ai_island()

        available = tuple(plans)
        for component, found in self.agents:
            agent = found.binding.declaration.name
            plan = plans.get(agent)
            if plan is None:
                yield ai.AgentErrorCode.AGENT_MARKER_UNKNOWN.issue(
                    component=component, parameter=found.where, agent=agent, available=available
                )
                continue
            expected_args = get_args(found.binding.annotation)
            if not expected_args:
                continue
            expected, declared = expected_args[0], plan.output.loom_type.type
            if expected is declared:
                continue
            yield ai.AgentErrorCode.AGENT_MARKER_OUTPUT_MISMATCH.issue(
                component=component,
                parameter=found.where,
                agent=agent,
                expected=getattr(expected, "__name__", str(expected)),
                declared=getattr(declared, "__name__", str(declared)),
            )
