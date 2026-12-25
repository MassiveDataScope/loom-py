"""ETL compiler — static validation and plan construction.

The compiler inspects ETL class declarations once at startup and produces
immutable :class:`~loom.etl.compiler._plan.PipelinePlan` /
:class:`~loom.etl.compiler._plan.ProcessPlan` /
:class:`~loom.etl.compiler._plan.StepPlan` objects.  No reflection occurs
after compilation.

Static validation
-----------------
* ``ETLStep[ParamsT]`` generic present
* ``execute()`` first positional param is typed as ``ParamsT``
* every source alias has a matching ``*``-only DataFrame param in ``execute()``
* every ``*``-only param in ``execute()`` has a matching source alias
* every ``FromConfig`` attribute has a matching ``*``-only param in ``execute()``
* ``target`` is declared
* source forms are not mixed (caught earlier in ``__init_subclass__``)
* ``ETLProcess.steps`` entries are valid step types
* ``ETLPipeline.processes`` entries are valid process types
* with a config context, every ``FromConfig`` key resolves and validates
* every ``WithAgent`` has a matching ``*``-only param in ``execute()``
* with a config context or an agent runner, every ``WithAgent`` can be served
* every table routed to a store is one its connector can serve
"""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from typing import Any, cast

from loom.core.config import ConfigContext
from loom.etl.compiler._binding import (
    resolve_agent_bindings,
    resolve_config_bindings,
    resolve_source_bindings,
    resolve_target_binding,
)
from loom.etl.compiler._errors import ETLCompilationError, ETLErrorCode
from loom.etl.compiler._plan import (
    ParallelProcessGroup,
    ParallelStepGroup,
    PipelinePlan,
    PipelineProcessNode,
    ProcessPlan,
    ProcessStepNode,
    StepPlan,
)
from loom.etl.compiler._validators_agents import (
    validate_plan_agents,
    validate_process_agents,
    validate_step_agents,
)
from loom.etl.compiler._validators_plan import CatalogTables, WrittenTemps
from loom.etl.compiler._validators_routes import RoutedTables
from loom.etl.compiler._validators_step import StepCompilationContext, validate_params_compat
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.pipeline._pipeline import ETLPipeline, ETLProcess
from loom.etl.pipeline._step import ETLStep
from loom.etl.ports import AgentBatchRunner, StoreConnector, TableDiscovery
from loom.etl.storage._routing import TableRouting

_log = logging.getLogger(__name__)


class ETLCompiler:
    """Compiles ETL declarations into immutable execution plans.

    Compilation is idempotent per class — results are cached.  Call
    :meth:`compile` with the top-level :class:`~loom.etl.pipeline.ETLPipeline`
    subclass to obtain a :class:`~loom.etl.compiler._plan.PipelinePlan`.

    Args:
        catalog: Optional :class:`~loom.etl._io.TableDiscovery` instance.
                 When provided, all ``TABLE`` sources and ``IntoTable`` targets
                 are validated against the catalog at compile time.
        config_context: Optional config the runner was built from.  When
                 provided, every ``FromConfig`` key is resolved and validated
                 at compile time; values are discarded, never stored on a plan.
        agents:  Optional agent runner.  When provided, or when a config
                 context is, every ``WithAgent`` is validated through it at
                 compile time; without one, a declared agent cannot be served.
        routing: The tables ``storage.tables`` routes to a store; none when omitted.
        store_connectors: The connector the engine of the run has for each store
                 backend.

    Example::

        plan = ETLCompiler().compile(DailyOrdersPipeline)
        plan = ETLCompiler(catalog=HiveCatalog()).compile(DailyOrdersPipeline)
    """

    def __init__(
        self,
        *,
        catalog: TableDiscovery | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
        routing: TableRouting | None = None,
        store_connectors: Mapping[str, type[StoreConnector]] | None = None,
    ) -> None:
        self._routed = RoutedTables(routing, store_connectors or {})
        self._catalog = catalog
        self._config_context = config_context
        self._agents = agents
        self._step_cache: dict[type[Any], StepPlan] = {}
        self._process_cache: dict[type[Any], ProcessPlan] = {}

    def compile(self, pipeline_type: type[ETLPipeline[Any]]) -> PipelinePlan:
        """Compile a pipeline and return its immutable plan.

        Args:
            pipeline_type: Concrete :class:`~loom.etl.pipeline.ETLPipeline` subclass.

        Returns:
            Fully validated :class:`~loom.etl.compiler._plan.PipelinePlan`.

        Raises:
            ETLCompilationError: If any structural constraint is violated, a
                ``FromConfig`` key does not resolve against the config context,
                or a ``WithAgent`` cannot be served.
        """
        params_type = self._declared_params_type(pipeline_type, "ETLPipeline")
        nodes = tuple(
            self._compile_pipeline_item(item, pipeline_type, params_type)
            for item in pipeline_type.processes
        )
        plan = WrittenTemps().add_pipeline(
            PipelinePlan(pipeline_type=pipeline_type, params_type=params_type, nodes=nodes)
        )
        self._routed.check(plan.steps)
        if self._catalog is not None:
            CatalogTables(self._catalog).add_pipeline(plan)
        if self._config_context is not None:
            self._check_config_values(plan.steps, self._config_context)
        if self._validates_agents:
            validate_plan_agents(plan, self._agents)
        _log.debug(ETLEvent.PIPELINE_COMPILED, extra={ETLKey.PIPELINE: pipeline_type.__name__})
        return plan

    def compile_process(self, process_type: type[ETLProcess[Any]]) -> ProcessPlan:
        """Compile a single process.

        Args:
            process_type: Concrete :class:`~loom.etl.pipeline.ETLProcess` subclass.

        Returns:
            Validated :class:`~loom.etl.compiler._plan.ProcessPlan`.

        Raises:
            ETLCompilationError: If any structural constraint is violated, a
                ``FromConfig`` key does not resolve against the config context,
                or a ``WithAgent`` cannot be served.
        """
        plan = self._get_or_build_process(process_type)
        self._routed.check(plan.steps)
        if self._catalog is not None:
            CatalogTables(self._catalog).add_process(plan)
        if self._config_context is not None:
            self._check_config_values(plan.steps, self._config_context)
        if self._validates_agents:
            validate_process_agents(plan, self._agents)
        return plan

    def compile_step(self, step_type: type[ETLStep[Any]]) -> StepPlan:
        """Compile a single step.

        Args:
            step_type: Concrete :class:`~loom.etl.pipeline.ETLStep` subclass.

        Returns:
            Validated :class:`~loom.etl.compiler._plan.StepPlan`.

        Raises:
            ETLCompilationError: If any structural constraint is violated, a
                ``FromConfig`` key does not resolve against the config context,
                or a ``WithAgent`` cannot be served.
        """
        plan = self._get_or_build_step(step_type)
        self._routed.check((plan,))
        if self._catalog is not None:
            CatalogTables(self._catalog).add_step(plan)
        if self._config_context is not None:
            self._check_config_values((plan,), self._config_context)
        if self._validates_agents:
            validate_step_agents(plan, self._agents)
        return plan

    def _check_config_values(self, steps: Iterable[StepPlan], context: ConfigContext) -> None:
        """Refuse the first ``FromConfig`` of *steps* that *context* cannot supply."""
        for step in steps:
            for binding in step.config_bindings:
                failure = binding.failure(context)
                if failure is not None:
                    raise ETLCompilationError.from_issue(
                        ETLErrorCode.UNRESOLVED_CONFIG_VALUE.issue(
                            component=step.step_type, alias=binding.alias, reason=str(failure)
                        )
                    )

    @staticmethod
    def _declared_params_type(component: type[Any], kind: str) -> type[Any]:
        """The params type *component*, a *kind*, declares as its generic argument.

        Raises:
            ETLCompilationError: *component* declares no params type.
        """
        params_type = getattr(component, "_params_type", None)
        if params_type is None:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.MISSING_GENERIC_PARAM.issue(component=component, kind=kind)
            )
        return cast(type[Any], params_type)

    @property
    def _validates_agents(self) -> bool:
        return self._agents is not None or self._config_context is not None

    def _compile_pipeline_item(
        self,
        item: Any,
        pipeline_type: type[Any],
        pipeline_params_type: type[Any],
    ) -> PipelineProcessNode:
        if isinstance(item, list):
            if any(isinstance(sub, list) for sub in item):
                issue = ETLErrorCode.INVALID_PROCESS_ITEM.issue(
                    component=pipeline_type, item=repr(item)
                )
                raise ETLCompilationError.from_issue(issue)
            return ParallelProcessGroup(
                plans=cast(
                    "tuple[ProcessPlan, ...]",
                    tuple(
                        self._compile_pipeline_item(sub, pipeline_type, pipeline_params_type)
                        for sub in item
                    ),
                )
            )
        if not (isinstance(item, type) and issubclass(item, ETLProcess)):
            issue = ETLErrorCode.INVALID_PROCESS_ITEM.issue(
                component=pipeline_type, item=repr(item)
            )
            raise ETLCompilationError.from_issue(issue)
        plan = self._get_or_build_process(item)
        validate_params_compat(item, plan.params_type, pipeline_params_type)
        return plan

    def _build_process_plan(self, process_type: type[ETLProcess[Any]]) -> ProcessPlan:
        params_type = self._declared_params_type(process_type, "ETLProcess")
        nodes = tuple(
            self._compile_process_item(item, process_type, params_type)
            for item in process_type.steps
        )
        return ProcessPlan(process_type=process_type, params_type=params_type, nodes=nodes)

    def _compile_process_item(
        self,
        item: Any,
        process_type: type[Any],
        process_params_type: type[Any],
    ) -> ProcessStepNode:
        if isinstance(item, list):
            if any(isinstance(sub, list) for sub in item):
                issue = ETLErrorCode.INVALID_STEP_ITEM.issue(
                    component=process_type, item=repr(item)
                )
                raise ETLCompilationError.from_issue(issue)
            return ParallelStepGroup(
                plans=cast(
                    "tuple[StepPlan, ...]",
                    tuple(
                        self._compile_process_item(sub, process_type, process_params_type)
                        for sub in item
                    ),
                )
            )
        if not (isinstance(item, type) and issubclass(item, ETLStep)):
            issue = ETLErrorCode.INVALID_STEP_ITEM.issue(component=process_type, item=repr(item))
            raise ETLCompilationError.from_issue(issue)
        plan = self._get_or_build_step(item)
        validate_params_compat(item, plan.params_type, process_params_type)
        return plan

    def _build_step_plan(self, step_type: type[ETLStep[Any]]) -> StepPlan:
        params_type = self._declared_params_type(step_type, "ETLStep")
        source_bindings = resolve_source_bindings(step_type)
        target_binding = resolve_target_binding(step_type)
        config_bindings = resolve_config_bindings(step_type)
        agent_bindings = resolve_agent_bindings(step_type)
        context = StepCompilationContext(
            step_type=step_type,
            params_type=params_type,
            source_bindings=source_bindings,
            target_binding=target_binding,
            config_bindings=config_bindings,
            agent_bindings=agent_bindings,
        )
        context.validate()
        context.warn_append_target()
        _log.debug(ETLEvent.STEP_COMPILED, extra={ETLKey.STEP: step_type.__name__})
        return StepPlan(
            step_type=step_type,
            params_type=params_type,
            source_bindings=source_bindings,
            target_binding=target_binding,
            streaming=step_type.streaming,
            config_bindings=config_bindings,
            agent_bindings=agent_bindings,
        )

    def _get_or_build_process(self, process_type: type[ETLProcess[Any]]) -> ProcessPlan:
        if process_type in self._process_cache:
            _log.debug(ETLEvent.COMPILE_CACHE_HIT, extra={ETLKey.PROCESS: process_type.__name__})
            return self._process_cache[process_type]
        plan = self._build_process_plan(process_type)
        self._process_cache[process_type] = plan
        return plan

    def _get_or_build_step(self, step_type: type[ETLStep[Any]]) -> StepPlan:
        if step_type in self._step_cache:
            _log.debug(ETLEvent.COMPILE_CACHE_HIT, extra={ETLKey.STEP: step_type.__name__})
            return self._step_cache[step_type]
        plan = self._build_step_plan(step_type)
        self._step_cache[step_type] = plan
        return plan
