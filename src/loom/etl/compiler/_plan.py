"""Immutable ETL compiled plan types.

All plan objects are frozen dataclasses — zero mutation after compilation,
zero reflection at execution time.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Collection, Iterable
from dataclasses import dataclass
from decimal import Decimal
from typing import Any, cast

import msgspec

from loom.core.config import ConfigContext
from loom.core.errors import InvalidType
from loom.etl.compiler._errors import (
    ConfigValueError,
    ConfigValueFailure,
    ETLCompilationError,
    ETLErrorCode,
    InvalidStageError,
)
from loom.etl.declarative._declared_table import ModelBoundSpec
from loom.etl.declarative._temp_scope import TempScope
from loom.etl.declarative.source import (
    FileSourceSpec,
    Sources,
    SourceSet,
    SourceSpec,
    TableSourceSpec,
    TempSourceSpec,
)
from loom.etl.declarative.target import TargetSpec
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.pipeline._step import ETLStep, _SourceForm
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

    @classmethod
    def of_step(cls, step_type: type[ETLStep[Any]]) -> tuple[SourceBinding, ...]:
        """The sources *step_type* declares, in declaration order."""
        if step_type._source_form is _SourceForm.GROUPED:
            grouped = cast(Sources | SourceSet[Any], step_type.sources)
            return tuple(cls(spec.alias, spec) for spec in grouped._to_specs())
        return tuple(
            cls(alias, source._to_spec(alias))
            for alias, source in step_type._inline_sources.items()
        )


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

    @classmethod
    def of_step(cls, step_type: type[ETLStep[Any]]) -> tuple[ConfigValueBinding, ...]:
        """The ``FromConfig`` attributes of *step_type*, in declaration order."""
        return tuple(
            cls(alias, value.key, value.value_type)
            for alias, value in step_type._config_values.items()
        )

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

    @classmethod
    def of_step(cls, step_type: type[ETLStep[Any]]) -> tuple[AgentBinding, ...]:
        """The ``WithAgent`` attributes of *step_type*, in declaration order."""
        return tuple(
            cls(alias, agent.name, agent.output, agent.max_usd)
            for alias, agent in step_type._agents.items()
        )


@dataclass(frozen=True)
class TargetBinding:
    """Compiled binding for the step target.

    Args:
        spec: Normalized target specification.
    """

    spec: TargetSpec

    @classmethod
    def of_step(cls, step_type: type[ETLStep[Any]]) -> TargetBinding:
        """The target *step_type* declares.

        Raises:
            ETLCompilationError: *step_type* declares no target, or one of an invalid type.
        """
        target = step_type.target
        if target is None:
            raise ETLCompilationError.from_issue(
                ETLErrorCode.MISSING_TARGET.issue(component=step_type)
            )
        if not hasattr(target, "_to_spec"):
            raise ETLCompilationError.from_issue(
                ETLErrorCode.INVALID_TARGET_TYPE.issue(component=step_type)
            )
        return cls(spec=target._to_spec())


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
    """Compiled plan for a single :class:`~loom.etl.pipeline.ETLStep`.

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
    def name(self) -> str:
        """Class name of the step, the one ``include=`` takes."""
        return self.step_type.__name__

    @property
    def attempt_inputs(self) -> frozenset[tuple[str, str | None]]:
        """The parts the step reads that are deleted with the attempt: temporary and writer.

        The writer is ``None`` for a temporary that one step writes whole.
        """
        return frozenset(
            (source.temp_name, writer)
            for source in (binding.spec for binding in self.source_bindings)
            if isinstance(source, TempSourceSpec) and source.scope is TempScope.ATTEMPT
            for writer in source.writers or (None,)
        )

    @property
    def temp_part(self) -> tuple[str, str | None] | None:
        """The part of a temporary the step writes, named as in :attr:`attempt_inputs`."""
        match self.target_binding.spec:
            case TempFanInSpec(temp_name=name):
                return name, self.name
            case TempSpec(temp_name=name):
                return name, None
            case _:
                return None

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
    """Compiled plan for an :class:`~loom.etl.pipeline.ETLProcess`.

    Args:
        process_type: The concrete ``ETLProcess`` subclass.
        params_type:  The ``ParamsT`` generic argument.
        nodes:        Ordered sequence of step nodes (sequential or parallel groups).
    """

    process_type: type[Any]
    params_type: type[Any]
    nodes: tuple[ProcessStepNode, ...]

    @property
    def name(self) -> str:
        """Class name of the process, the one ``include=`` takes."""
        return self.process_type.__name__

    @property
    def steps(self) -> tuple[StepPlan, ...]:
        """Every step in declaration order, parallel groups flattened."""
        return tuple(
            step
            for node in self.nodes
            for step in (node.plans if isinstance(node, ParallelStepGroup) else (node,))
        )

    def _keeping(self, include: frozenset[str]) -> ProcessPlan | None:
        if self.name in include:
            return self
        nodes: list[ProcessStepNode] = []
        for node in self.nodes:
            match node:
                case StepPlan():
                    if node.name in include:
                        nodes.append(node)
                case ParallelStepGroup(plans=plans):
                    kept = tuple(step for step in plans if step.name in include)
                    if len(kept) == 1:
                        nodes.append(kept[0])
                    elif kept:
                        nodes.append(ParallelStepGroup(plans=kept))
        if not nodes:
            return None
        return ProcessPlan(
            process_type=self.process_type, params_type=self.params_type, nodes=tuple(nodes)
        )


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
    """Compiled plan for an :class:`~loom.etl.pipeline.ETLPipeline`.

    Args:
        pipeline_type: The concrete ``ETLPipeline`` subclass.
        params_type:   The ``ParamsT`` generic argument.
        nodes:         Ordered sequence of process nodes.
    """

    pipeline_type: type[Any]
    params_type: type[Any]
    nodes: tuple[PipelineProcessNode, ...]

    @property
    def processes(self) -> tuple[ProcessPlan, ...]:
        """Every process in declaration order, parallel groups flattened."""
        return tuple(
            process
            for node in self.nodes
            for process in (node.plans if isinstance(node, ParallelProcessGroup) else (node,))
        )

    @property
    def steps(self) -> tuple[StepPlan, ...]:
        """Every step in declaration order; one listed by two processes appears twice."""
        return tuple(step for process in self.processes for step in process.steps)

    def steps_left(
        self, done: Collection[str], include: Collection[str] | None = None
    ) -> tuple[str, ...]:
        """Names of the steps a later attempt has to run, in declaration order.

        They are the steps *include* selects that are not in *done*, and each finished step, of any
        process, that wrote an ``ATTEMPT`` temporary one of them reads: it was deleted
        with the attempt that wrote it.

        Args:
            done: Names of the steps that finished in earlier attempts.
            include: Names of the processes and steps to run; ``None`` for all.
        """
        left: list[str] = []
        lost: set[tuple[str, str | None]] = set()
        for process in reversed(self.processes):
            whole = include is None or process.name in include
            for step in reversed(process.steps):
                selected = whole or step.name in (include or ())
                if step.temp_part in lost if step.name in done else selected:
                    left.append(step.name)
                    lost |= step.attempt_inputs
        return tuple(reversed(left))

    @property
    def stage_names(self) -> frozenset[str]:
        """Names of every process and step, the ones ``include=`` takes."""
        processes = frozenset(process.name for process in self.processes)
        return processes.union(step.name for step in self.steps)

    def filtered(self, include: Iterable[str]) -> PipelinePlan:
        """Return a new plan keeping only the steps and processes named in *include*.

        This is the selection :meth:`~loom.etl.runner.ETLRunner.run` applies for
        ``include=``. A process name keeps the whole process; a step name keeps
        that step inside its process. A process left with no step is dropped, and
        a parallel group left with one member becomes that member. Execution
        order and the remaining parallel groups are preserved.

        Args:
            include: Class names of steps or processes to keep. A bare string is
                refused rather than read as its characters.

        Returns:
            A new :class:`PipelinePlan`; this plan is not modified.

        Raises:
            InvalidType: When *include* is a ``str``.
            InvalidStageError: When a name in *include* is neither a step nor a
                process of this plan.

        Example::

            from loom.etl.compiler import ETLCompiler

            plan = ETLCompiler().compile(MyPipeline).filtered({"LoadStep"})
            [step.name for step in plan.steps]
        """
        if isinstance(include, str):
            raise InvalidType(
                "PipelinePlan.filtered() takes an iterable of names, not a string; "
                "wrap it in a collection, e.g. include={'name'}."
            )
        names = frozenset(include)
        unknown = names - self.stage_names
        if unknown:
            raise InvalidStageError(unknown)
        nodes: list[PipelineProcessNode] = []
        for node in self.nodes:
            match node:
                case ProcessPlan():
                    if (process := node._keeping(names)) is not None:
                        nodes.append(process)
                case ParallelProcessGroup(plans=plans):
                    candidates = (plan._keeping(names) for plan in plans)
                    kept = tuple(process for process in candidates if process is not None)
                    if len(kept) == 1:
                        nodes.append(kept[0])
                    elif kept:
                        nodes.append(ParallelProcessGroup(plans=kept))
        return PipelinePlan(
            pipeline_type=self.pipeline_type, params_type=self.params_type, nodes=tuple(nodes)
        )

    @property
    def repeated_stage_names(self) -> frozenset[str]:
        """Names that more than one process or step has, so ``include=`` runs all of them."""
        processes = Counter(process.name for process in self.processes)
        names = processes + Counter(step.name for step in self.steps)
        return frozenset(name for name, count in names.items() if count > 1)

    @property
    def temp_names(self) -> frozenset[str]:
        """Names of every temporary a step writes or reads."""
        return frozenset(
            spec.temp_name
            for step in self.steps
            for spec in (step.target_binding.spec, *(b.spec for b in step.source_bindings))
            if isinstance(spec, TempSpec | TempFanInSpec | TempSourceSpec)
        )

    @property
    def run_key_temp_names(self) -> frozenset[str]:
        """Names of the temporaries written to outlive a failed attempt; they need a run key."""
        return frozenset(
            spec.temp_name
            for step in self.steps
            if isinstance(spec := step.target_binding.spec, TempSpec | TempFanInSpec)
            and spec.temp_scope.outlives_failure
        )
