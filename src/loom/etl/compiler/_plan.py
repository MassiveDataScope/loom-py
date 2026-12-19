"""Immutable ETL compiled plan types.

All plan objects are frozen dataclasses — zero mutation after compilation,
zero reflection at execution time.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import msgspec

from loom.core.config import ConfigContext
from loom.etl.compiler._errors import ConfigValueError, ConfigValueFailure
from loom.etl.declarative._checkpoint_scope import CheckpointScope
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative.source import (
    FileSourceSpec,
    SourceSpec,
    TableSourceSpec,
)
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.schema import FrameType, JsonMismatch


@dataclass(frozen=True)
class SourceBinding:
    """Compiled binding between a source alias and its normalized spec.

    Args:
        alias:  Name matching the ``execute()`` keyword parameter.
        spec:   Normalized source specification.
    """

    alias: str
    spec: SourceSpec


@dataclass(frozen=True)
class ConfigValueBinding:
    """Compiled binding between an ``execute()`` keyword and a config key.

    Carries the declaration only; the value is never stored on a plan.  The
    compiler asks for :meth:`failure` before a run, and the executor calls
    :meth:`resolve` when the step runs.

    Args:
        alias:      Name matching the ``execute()`` keyword parameter.
        key:        Dot-separated config path.
        value_type: Type the resolved value is converted to.
    """

    alias: str
    key: str
    value_type: object

    def resolve(self, context: ConfigContext) -> Any:
        """Return the value of the key in *context*, converted to the declared type.

        Args:
            context: Config the runner was built from.

        Raises:
            ConfigValueError: When the key is absent or null, its interpolation
                cannot be resolved, or the value does not validate.
        """
        value, failure = self._read(context)
        if failure is not None:
            raise ConfigValueError(self.key, self.value_type, failure)
        return value

    def failure(self, context: ConfigContext) -> ConfigValueError | None:
        """Return the error :meth:`resolve` would raise, or ``None``; the value is discarded."""
        failure = self._read(context)[1]
        return None if failure is None else ConfigValueError(self.key, self.value_type, failure)

    def _read(self, context: ConfigContext) -> tuple[Any, ConfigValueFailure | None]:
        """Return ``(value, None)``, or ``(None, failure)`` without the exception.

        Any error of a resolver, of the config library or of the declared type may
        hold the value, so none leaves this method or becomes the ``__context__``
        of the error its caller raises.
        """
        try:
            if not context.has(self.key):
                return None, ConfigValueFailure.MISSING
            raw = context.section(self.key, object)
        except Exception:
            return None, ConfigValueFailure.UNRESOLVED
        try:
            return msgspec.convert(raw, self.value_type, strict=False), None
        except Exception:
            return None, ConfigValueFailure.INVALID


@dataclass(frozen=True)
class AgentBinding:
    """Compiled binding between an ``execute()`` keyword and a declared agent.

    Args:
        alias:       Name matching the ``execute()`` keyword parameter.
        name:        Agent name.
        output_type: Type every answer decodes into.
        max_usd:     Budget of one execution of the step, or ``None``.
    """

    alias: str
    name: str
    output_type: type[Any]
    max_usd: Decimal | None = None


@dataclass(frozen=True)
class TargetBinding:
    """Compiled binding for the step target.

    Args:
        spec: Normalized target specification.
    """

    spec: TargetSpec


@dataclass(frozen=True)
class DeclaredJsonColumn:
    """A column the step reads as JSON text, with the type it declares.

    Args:
        where: Owner and column, such as ``orders.payload``; a target column is prefixed
            with ``target``.
        frame_type: The type the column is decoded into.
        can_refuse: Whether a document that does not fit the type fails the run.
    """

    where: str
    frame_type: FrameType
    can_refuse: bool

    @classmethod
    def of_step(
        cls, source_bindings: tuple[SourceBinding, ...], target_binding: TargetBinding
    ) -> tuple[DeclaredJsonColumn, ...]:
        """The JSON columns the sources parse and the model target stores nested."""
        declared = [
            cls(
                f"{binding.alias}.{json_column.column}",
                json_column.frame_type,
                json_column.on_mismatch is JsonMismatch.FAIL,
            )
            for binding in source_bindings
            if isinstance(binding.spec, TableSourceSpec | FileSourceSpec)
            for json_column in binding.spec.json_columns
        ]
        target = target_binding.spec
        if isinstance(target, ModelBoundSpec) and target.model_table is not None:
            declared.extend(
                cls(f"target {target.table_ref.ref}.{column.name}", column.dtype, True)
                for column in target.model_table.nested_columns
            )
        return tuple(declared)

    def __str__(self) -> str:
        return f"{self.where} as {self.frame_type}"


@dataclass(frozen=True)
class StepPlan:
    """Compiled plan for a single :class:`~loom.etl.ETLStep`.

    Args:
        step_type:       The concrete ``ETLStep`` subclass.
        params_type:     The ``ParamsT`` generic argument.
        source_bindings: Ordered source alias → spec bindings.
        target_binding:  Compiled target.
        streaming:       Whether the step opts into Polars streaming execution.
                         Defaults to ``False``.
        config_bindings: Ordered ``FromConfig`` alias → key bindings.
        agent_bindings:  Ordered ``WithAgent`` alias → agent bindings.
    """

    step_type: type[Any]
    params_type: type[Any]
    source_bindings: tuple[SourceBinding, ...]
    target_binding: TargetBinding
    streaming: bool = False
    config_bindings: tuple[ConfigValueBinding, ...] = ()
    agent_bindings: tuple[AgentBinding, ...] = ()

    @property
    def fallible_json_columns(self) -> tuple[str, ...]:
        """The JSON columns that can refuse a document, each as ``owner.column as type``."""
        return tuple(
            str(declared)
            for declared in DeclaredJsonColumn.of_step(self.source_bindings, self.target_binding)
            if declared.can_refuse
        )


@dataclass(frozen=True)
class ParallelStepGroup:
    """A group of :class:`StepPlan` items that execute concurrently.

    Args:
        plans: Step plans to run in parallel.
    """

    plans: tuple[StepPlan, ...]


ProcessStepNode = StepPlan | ParallelStepGroup


@dataclass(frozen=True)
class ProcessPlan:
    """Compiled plan for an :class:`~loom.etl.ETLProcess`.

    Args:
        process_type: The concrete ``ETLProcess`` subclass.
        params_type:  The ``ParamsT`` generic argument.
        nodes:        Ordered sequence of step nodes (sequential or parallel groups).
    """

    process_type: type[Any]
    params_type: type[Any]
    nodes: tuple[ProcessStepNode, ...]


@dataclass(frozen=True)
class ParallelProcessGroup:
    """A group of :class:`ProcessPlan` items that execute concurrently.

    Args:
        plans: Process plans to run in parallel.
    """

    plans: tuple[ProcessPlan, ...]


PipelineProcessNode = ProcessPlan | ParallelProcessGroup


@dataclass(frozen=True)
class PipelinePlan:
    """Compiled plan for an :class:`~loom.etl.ETLPipeline`.

    Args:
        pipeline_type: The concrete ``ETLPipeline`` subclass.
        params_type:   The ``ParamsT`` generic argument.
        nodes:         Ordered sequence of process nodes.
    """

    pipeline_type: type[Any]
    params_type: type[Any]
    nodes: tuple[PipelineProcessNode, ...]

    @property
    def run_key_temps(self) -> tuple[str, ...]:
        """Names of the temporaries that outlive a failed attempt, so need a run key."""
        specs = (step.target_binding.spec for step in iter_all_steps(self))
        return tuple(
            spec.temp_name
            for spec in specs
            if isinstance(spec, (TempSpec, TempFanInSpec))
            and spec.temp_scope is CheckpointScope.RUN_KEY
        )


def iter_processes(plan: PipelinePlan) -> Iterator[ProcessPlan]:
    """Yield every concrete process plan in pipeline execution order.

    Flattens top-level :class:`ParallelProcessGroup` nodes while preserving
    the declared order within each group.

    Args:
        plan: Compiled pipeline plan.

    Yields:
        Each :class:`ProcessPlan` of *plan*, once.
    """
    for node in plan.nodes:
        match node:
            case ProcessPlan():
                yield node
            case ParallelProcessGroup(plans=plans):
                yield from plans


def iter_steps_in_process(plan: ProcessPlan) -> Iterator[StepPlan]:
    """Yield every concrete step plan in process execution order.

    Flattens :class:`ParallelStepGroup` nodes while preserving the declared
    order within each group.

    Args:
        plan: Compiled process plan, e.g. one yielded by :func:`iter_processes`.

    Yields:
        Each :class:`StepPlan` of *plan*, once.
    """
    for node in plan.nodes:
        match node:
            case StepPlan():
                yield node
            case ParallelStepGroup(plans=plans):
                yield from plans


def iter_all_steps(plan: PipelinePlan) -> Iterator[StepPlan]:
    """Yield every concrete step plan in a pipeline, in execution order.

    Equivalent to :func:`iter_steps_in_process` over each process yielded by
    :func:`iter_processes`.

    Args:
        plan: Compiled pipeline plan.

    Yields:
        Each :class:`StepPlan` of *plan*; a step class listed by two
        processes is yielded once per process.
    """
    for proc in iter_processes(plan):
        yield from iter_steps_in_process(proc)


def visit_pipeline_nodes(
    nodes: tuple[PipelineProcessNode, ...],
    on_process: Callable[[ProcessPlan], None],
    *,
    on_parallel_group: Callable[[tuple[ProcessPlan, ...]], None] | None = None,
) -> None:
    """Visit pipeline nodes with optional custom handling for parallel groups.

    Args:
        nodes: Pipeline-level nodes to visit.
        on_process: Callback for each concrete :class:`ProcessPlan`.
        on_parallel_group: Optional callback for each
            :class:`ParallelProcessGroup`. When omitted, groups are flattened
            and ``on_process`` is called for every process in the group.
    """
    for node in nodes:
        match node:
            case ProcessPlan():
                on_process(node)
            case ParallelProcessGroup(plans=plans):
                if on_parallel_group is None:
                    for proc in plans:
                        on_process(proc)
                else:
                    on_parallel_group(plans)


def visit_process_nodes(
    nodes: tuple[ProcessStepNode, ...],
    on_step: Callable[[StepPlan], None],
    *,
    on_parallel_group: Callable[[tuple[StepPlan, ...]], None] | None = None,
) -> None:
    """Visit process nodes with optional custom handling for parallel groups.

    Args:
        nodes: Process-level nodes to visit.
        on_step: Callback for each concrete :class:`StepPlan`.
        on_parallel_group: Optional callback for each
            :class:`ParallelStepGroup`. When omitted, groups are flattened and
            ``on_step`` is called for every step in the group.
    """
    for node in nodes:
        match node:
            case StepPlan():
                on_step(node)
            case ParallelStepGroup(plans=plans):
                if on_parallel_group is None:
                    for step in plans:
                        on_step(step)
                else:
                    on_parallel_group(plans)


def flatten_step_names(
    plan: PipelinePlan,
    processes: tuple[str, ...] | None = None,
) -> tuple[str, ...]:
    """Flatten a compiled plan into the ordered tuple of step class names.

    Steps are returned in their planned execution order (parallel groups
    are flattened in declaration order). When *processes* is given, only
    processes whose ``ProcessPlan.process_type.__name__`` is in that
    tuple contribute their step names.

    Args:
        plan: The compiled pipeline plan.
        processes: Optional whitelist of process class names. ``None``
            (the default) includes every process.

    Returns:
        Ordered tuple of step class names ready to be passed to
        :class:`~loom.etl.runner.ETLRunner.run` via ``include=``.

    Example::

        >>> from loom.etl.compiler import ETLCompiler, flatten_step_names
        >>> plan = ETLCompiler().compile(MyPipeline)
        >>> flatten_step_names(plan)
        ('ExtractStep', 'TransformStep', 'LoadStep')
    """
    names: list[str] = []

    def _add_process(proc: ProcessPlan) -> None:
        if processes is not None and proc.process_type.__name__ not in processes:
            return

        def _add_step(step: StepPlan) -> None:
            names.append(step.step_type.__name__)

        visit_process_nodes(proc.nodes, _add_step)

    visit_pipeline_nodes(plan.nodes, _add_process)
    return tuple(names)
