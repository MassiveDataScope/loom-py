"""The kernel of an application, built once for every transport adapter.

A :class:`Kernel` holds the container, compiler, factory, executor, registry
and invoker. Transport adapters (REST, Celery, CLI) consume the same kernel
without duplicating bootstrap logic.

:meth:`Kernel.create` is the public entry point. :meth:`ContainerRecipe.fill`
and :meth:`KernelRecipe.install` are its steps.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Collection, Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Self, TypeVar, overload

from loom.core.authz.elevation import ElevationSink
from loom.core.authz.policy import AuthzPolicy
from loom.core.bootstrap.bootstrap import BootstrapError
from loom.core.di.container import BindingKey, LoomContainer
from loom.core.engine.compilable import Compilable
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.execution_observer import ExecutionObserver
from loom.core.engine.executor import UseCaseExecutor
from loom.core.environment import Environment
from loom.core.errors.summary import ErrorSummary
from loom.core.execution import ExecutionResolver
from loom.core.log_names import LogEvent, LogField, LogKey
from loom.core.stores.repository.registration import classify_key
from loom.core.stores.uow.coordinator import Coordinator
from loom.core.use_case.factory import UseCaseFactory, main_repository
from loom.core.use_case.invoker import AppInvoker, ApplicationInvoker
from loom.core.use_case.kinds import UseCaseKinds
from loom.core.use_case.registry import UseCaseRegistry

_log = logging.getLogger(__name__)


class BootstrapEvent(LogEvent):
    """What the bootstrap logs while it composes the container and the kernel."""

    CONTAINER_BUILD_STARTED = "loom.bootstrap.container_build_started"
    MODULE_REGISTERED = "loom.bootstrap.module_registered"
    USE_CASES_COMPILED = "loom.bootstrap.use_cases_compiled"
    CONTAINER_VALIDATED = "loom.bootstrap.container_validated"
    KERNEL_COMPLETED = "loom.bootstrap.kernel_completed"


class BootstrapKey(LogKey):
    """The fields of a bootstrap record."""

    MODULE = "loom.bootstrap.module"


KERNEL_KEYS: tuple[BindingKey, ...] = (
    UseCaseFactory,
    UseCaseExecutor,
    UseCaseRegistry,
    ApplicationInvoker,
)
"""The keys the kernel binds itself, which no caller's module may bind."""


@dataclass(frozen=True, kw_only=True)
class Kernel:
    """The compiled core of an application, the same under every runtime.

    Attributes:
        container: Validated DI container with all bindings resolved.
        compiler: Use-case compiler with all plans cached.
        factory: Factory for constructing use-case instances per request.
        executor: Runtime executor shared by transport adapters.
        registry: Read-only use-case registry for name-based resolution.
        invoker: App-level invoker facade, bound to no identity: each use case
            it invokes acts as the identity acting where it is called;
            :meth:`~loom.core.use_case.invoker.AppInvoker.for_identity` binds a
            copy to one caller.
        execution_observer: Optional execution observer the executor reports to.
    """

    container: LoomContainer
    compiler: UseCaseCompiler
    factory: UseCaseFactory
    executor: UseCaseExecutor
    registry: UseCaseRegistry
    invoker: AppInvoker
    execution_observer: ExecutionObserver | None = None

    @classmethod
    def create(
        cls,
        *,
        config: object,
        use_cases: Sequence[type[Compilable]],
        modules: Sequence[Callable[[LoomContainer], None]] = (),
        execution_observer: ExecutionObserver | None = None,
        coordinator: Coordinator | None = None,
        repo_resolver: Callable[[type[Any]], Any] | None = None,
        environment: Environment | str | None = None,
        agent_resolver: ExecutionResolver | None = None,
        mcp_resolver: ExecutionResolver | None = None,
        authz_policy: AuthzPolicy | None = None,
    ) -> Self:
        """Create the kernel of an application: the one way to build its core.

        Registers *config* and the environment in a new container, runs
        *modules*, adds the kernel (:meth:`KernelRecipe.install`), validates
        every ``APPLICATION`` binding and verifies the use cases
        (:meth:`~loom.core.use_case.factory.UseCaseFactory.verify`). A module may
        not bind a key of :data:`KERNEL_KEYS`. The container stays unsealed: a
        key, the kernel's included, can still be registered once this returns.
        The authorization policy is supplied explicitly.

        Args:
            config: Application config object registered in DI at ``APPLICATION``
                scope under its concrete type.
            use_cases: Compilable classes to compile at startup.
            modules: Container registration modules, run in order.
            execution_observer: Optional execution observer.
            coordinator: Coordinator of the application's stores, which runs
                each execution in their units of work; ``None`` runs without one.
            repo_resolver: Optional repository resolver used by marker-based loads.
                Defaults to ``container.resolve_repo``.
            environment: Environment of the application, resolved like
                :meth:`~loom.core.environment.Environment.resolve` when ``None``.
                Registered at ``APPLICATION`` scope before the modules run, so a
                module's service or a use case can inject
                :class:`~loom.core.environment.Environment`.
            agent_resolver: An :class:`~loom.core.execution.ExecutionResolver`
                bound as by :meth:`~loom.core.engine.executor.UseCaseExecutor.bind_agent_resolver`.
            mcp_resolver: An :class:`~loom.core.execution.ExecutionResolver`
                bound as by :meth:`~loom.core.engine.executor.UseCaseExecutor.bind_mcp_resolver`.
            authz_policy: Policy for elevation dependencies, available before modules run.

        Returns:
            Fully built instance of the class this method was called on.

        Raises:
            ConfigError: When *environment* is not an environment; raised as is.
            BootstrapError: Wrapping a module's failure, a use case's
                compilation error, an ``APPLICATION`` binding that cannot be
                built or a use case's dependency the container cannot provide
                (:class:`~loom.core.di.graph.DependencyGraphError`, naming its
                path, or :class:`~loom.core.use_case.errors.UnservedModelError` for a use
                case whose main model has no repository), or an agent or MCP
                resolver without ``resolve(declaration, annotation)``; raised
                directly, naming the module, when a module binds a key of
                :data:`KERNEL_KEYS`.
        """
        seeds: dict[BindingKey, object] = {
            type(config): config,
            Environment: Environment.resolve(environment),
        }
        recipe = KernelRecipe(
            use_cases,
            execution_observer=execution_observer,
            coordinator=coordinator,
            repo_resolver=repo_resolver,
            agent_resolver=agent_resolver,
            mcp_resolver=mcp_resolver,
        )
        filling = ContainerRecipe(
            seeds=seeds, modules=modules, reserved=KERNEL_KEYS, authz_policy=authz_policy
        )
        with filling.fill() as container:
            kernel = recipe.install(container, kernel_type=cls)
            container.validate()
            kernel.factory.verify()
            _log.info(BootstrapEvent.CONTAINER_VALIDATED)
        _log.info(BootstrapEvent.KERNEL_COMPLETED)
        return kernel


@dataclass(frozen=True, slots=True, kw_only=True)
class ContainerRecipe:
    """How the kernel's container is created and filled before kernel installation.

    Attributes:
        seeds: Instances bound under their key before any module runs.
        modules: DI modules run in order.
        reserved: Keys no module may bind or replace.
        error: Builds the error raised for a module and the reserved key it bound.
        authz_policy: Policy for elevation dependencies, declared with the
            kinds before anything is registered.
    """

    seeds: Mapping[BindingKey, object]
    modules: Sequence[Callable[[LoomContainer], None]] = ()
    reserved: Collection[BindingKey] = ()
    error: Callable[[Callable[..., object], BindingKey], BootstrapError] = (
        BootstrapError.for_kernel_key
    )
    authz_policy: AuthzPolicy | None = None

    @contextmanager
    def fill(self) -> Generator[LoomContainer]:
        """Create the container, fill it and yield it for the caller to finish.

        The container is :meth:`KernelRecipe.container` for ``authz_policy``.
        Seeds are bound at ``APPLICATION`` scope before any module runs. Each
        module is checked against the bindings it received before the next
        module runs.

        Raises:
            BootstrapError: Built by ``error`` when a module binds or replaces a
                reserved key. Other exceptions from filling or from the caller's
                block are wrapped with their cause. A ``BootstrapError`` passes
                through.
        """
        container = KernelRecipe.container(self.authz_policy)
        try:
            _log.info(BootstrapEvent.CONTAINER_BUILD_STARTED)
            for key, seed in self.seeds.items():
                container.register_instance(key, seed)
            view = container.bindings()
            for module in self.modules:
                self._run(module, container, view)
            yield container
        except BootstrapError:
            raise
        except Exception as exc:
            raise BootstrapError(f"Bootstrap failed: {ErrorSummary.message_for(exc)}") from exc

    def _run(
        self,
        module: Callable[[LoomContainer], None],
        container: LoomContainer,
        view: Mapping[BindingKey, object],
    ) -> None:
        """Run one module and compare reserved binding identities in the live view."""
        name = getattr(module, "__qualname__", None) or repr(module)
        before = {key: view.get(key) for key in self.reserved}
        try:
            module(container)
        except BootstrapError:
            raise
        except Exception as exc:
            raise BootstrapError(
                f"Bootstrap failed in {name}: {ErrorSummary.message_for(exc)}"
            ) from exc
        for key in self.reserved:
            if view.get(key) is not before[key]:
                raise self.error(module, key)
        _log.info(BootstrapEvent.MODULE_REGISTERED, extra={BootstrapKey.MODULE: name})


_KernelT = TypeVar("_KernelT", bound=Kernel)


@dataclass(frozen=True)
class KernelRecipe:
    """The use cases a kernel compiles and the collaborators its executor runs with.

    Args:
        use_cases: Compilable classes to compile.
        execution_observer: Optional execution observer.
        coordinator: Coordinator of the application's stores; ``None`` runs without one.
        repo_resolver: Repository resolver of marker-based loads; defaults to
            the container's ``resolve_repo``.
        agent_resolver: As :meth:`Kernel.create`'s.
        mcp_resolver: As :meth:`Kernel.create`'s.
    """

    use_cases: Sequence[type[Compilable]]
    execution_observer: ExecutionObserver | None = None
    coordinator: Coordinator | None = None
    repo_resolver: Callable[[type[Any]], Any] | None = None
    agent_resolver: ExecutionResolver | None = None
    mcp_resolver: ExecutionResolver | None = None

    @staticmethod
    def container(policy: AuthzPolicy | None = None) -> LoomContainer:
        """Return a new container that reads constructors as loom builds a use case.

        Annotations are classified with
        :func:`~loom.core.stores.repository.registration.classify_key`, a use case
        built through ``UseCase.__init__`` gets its main repository
        (:func:`~loom.core.use_case.factory.main_repository`), and the kinds
        are declared (:meth:`~loom.core.use_case.kinds.UseCaseKinds.declare`) before
        anything is registered.
        """
        container = LoomContainer(classify_key=classify_key, implicit=main_repository)
        UseCaseKinds(container.kinds).declare(policy)
        return container

    @overload
    def install(self, container: LoomContainer) -> Kernel: ...

    @overload
    def install(self, container: LoomContainer, *, kernel_type: type[_KernelT]) -> _KernelT: ...

    def install(self, container: LoomContainer, *, kernel_type: type[Kernel] = Kernel) -> Kernel:
        """Compile the use cases and register the kernel's keys in the filled *container*.

        Registers :class:`~loom.core.use_case.factory.UseCaseFactory`, one
        :class:`~loom.core.engine.executor.UseCaseExecutor` (whose elevation
        sink is the bound :class:`~loom.core.authz.elevation.ElevationSink`,
        if any), :class:`~loom.core.use_case.registry.UseCaseRegistry` and
        :class:`~loom.core.use_case.invoker.ApplicationInvoker`. Gives the
        executor ``container.kinds``, that registry, the factory's ``build``
        as its builder, and the agent and MCP resolvers, if any. Validates
        nothing.

        Args:
            container: The filled container to install into.
            kernel_type: The kernel class to construct.

        Raises:
            CompilationError: When a use case does not compile.
        """
        compiler, factory = self._install_use_cases(container)
        executor = UseCaseExecutor(
            compiler,
            coordinator=self.coordinator,
            execution_observer=self.execution_observer,
            repo_resolver=self.repo_resolver or container.resolve_repo,
            resolvers=container.kinds,
            builder=factory.build,
            elevation_sink=container.resolve_or_none(ElevationSink),
            agent_resolver=self.agent_resolver,
            mcp_resolver=self.mcp_resolver,
        )
        registry = UseCaseRegistry.build(list(self.use_cases))
        invoker = AppInvoker(factory=factory, executor=executor, registry=registry)
        container.register_instance(UseCaseExecutor, executor)
        container.register_instance(UseCaseRegistry, registry)
        container.register_instance(ApplicationInvoker, invoker)
        return kernel_type(
            container=container,
            compiler=compiler,
            factory=factory,
            executor=executor,
            registry=registry,
            invoker=invoker,
            execution_observer=self.execution_observer,
        )

    def _install_use_cases(
        self, container: LoomContainer
    ) -> tuple[UseCaseCompiler, UseCaseFactory]:
        """Compile the use cases and register their :class:`UseCaseFactory` in *container*.

        Raises:
            CompilationError: When a use case does not compile.
        """
        compiler = UseCaseCompiler(execution_observer=self.execution_observer)
        for use_case in self.use_cases:
            compiler.compile(use_case)
        _log.info(
            BootstrapEvent.USE_CASES_COMPILED,
            extra={LogField.USE_CASE_COUNT: len(self.use_cases)},
        )
        factory = UseCaseFactory(container)
        for use_case in self.use_cases:
            factory.register(use_case)
        container.register_instance(UseCaseFactory, factory)
        return compiler, factory
