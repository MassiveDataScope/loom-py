"""ETL executor — internal engine; use :class:`~loom.etl.runner.ETLRunner` instead.

Walks a compiled :class:`~loom.etl.compiler._plan.PipelinePlan` and drives
read → execute → write for each step, emitting lifecycle events through the
shared :class:`~loom.core.observability.observability.Observability`.

This class is **not** part of the public API.  It is instantiated exclusively
by :class:`~loom.etl.runner.ETLRunner`, which wires reader, writer, catalog, and the
shared observability from a :data:`~loom.etl.storage.StorageConfig`.

For normal usage::

    from loom.etl.runner import ETLRunner
    from loom.core.observability import Observability

    runner = ETLRunner.from_yaml(
        "loom.yaml",
        observability=Observability.noop(),
    )
    runner.run(DailyOrdersPipeline, DailyOrdersParams(run_date=date.today()))

Parallelism
-----------
Sequential nodes run in order.  Nested lists (``ParallelStepGroup``,
``ParallelProcessGroup``) are dispatched through the injected
:class:`~loom.etl.executor.ParallelDispatcher`, defaulting to
:class:`~loom.etl.executor.ThreadDispatcher`.
"""

from __future__ import annotations

import functools
import logging
from typing import Any

from loom.core.config import ConfigContext
from loom.core.errors import InvalidType, InvalidUse, InvalidValue
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.runner import SupportsFlush
from loom.core.uuid7 import uuid7
from loom.etl._run_attempt import RunAttempt
from loom.etl.compiler._plan import (
    AgentBinding,
    ConfigValueBinding,
    ParallelProcessGroup,
    ParallelStepGroup,
    PipelinePlan,
    PipelineProcessNode,
    ProcessPlan,
    ProcessStepNode,
    StepPlan,
)
from loom.etl.declarative.source import TempSourceSpec
from loom.etl.declarative.target._client import ClientSpec
from loom.etl.declarative.target._temp import TempFanInSpec, TempSpec
from loom.etl.event import ETLEvent, ETLKey
from loom.etl.executor._agents import AgentMapper
from loom.etl.executor._dispatcher import ParallelDispatcher, ThreadDispatcher
from loom.etl.lineage._records import WriteContext
from loom.etl.pipeline._step_sql import StepSQL
from loom.etl.ports import (
    AgentBatchRunner,
    ClientCommandExecutor,
    JsonDecodeFailureRecognizer,
    SourceReader,
    SQLExecutor,
    StreamingSourceReader,
    SupportsRunKeyCheck,
    TargetWriter,
)
from loom.etl.temp import TempStore

_log = logging.getLogger(__name__)


class ETLExecutor:
    """Drives execution of compiled ETL plans.

    Responsibilities:

    * Read each source via the injected :class:`~loom.etl._io.SourceReader`.
    * Resolve the step's ``FromConfig`` values from the injected config context.
    * Bind the step's ``WithAgent`` declarations to the injected agent runner.
    * Invoke the step's ``execute()`` with the resulting frames and values.
    * Write the result via the injected :class:`~loom.etl._io.TargetWriter`.
    * Emit lifecycle events to the shared observability.
    * Dispatch parallel groups through the :class:`~loom.etl.executor.ParallelDispatcher`.

    All collaborators are injected — the executor has no dependency on any
    specific backend, broker, or observability system.

    Internal class — use :class:`~loom.etl.runner.ETLRunner` for production code.
    This class is useful for unit tests with stub readers/writers and for
    custom orchestration adapters (Celery, Prefect, Airflow) that need to
    run individual steps outside a full pipeline.

    Args:
        reader:     Source reader implementation.
        writer:     Target writer implementation.
        observability: Shared observability.  Defaults to a no-op.
        dispatcher: Parallel task dispatcher.  Defaults to
                    :class:`~loom.etl.executor.ThreadDispatcher`.
        config_context: Config the ``FromConfig`` values are resolved from,
                    when a step runs.  Required only by steps that
                    declare one.
        agents:     Runner of the agents a ``WithAgent`` declares.  Required
                    only by steps that declare one.
    """

    def __init__(
        self,
        reader: SourceReader,
        writer: TargetWriter,
        *,
        observability: Observability | None = None,
        dispatcher: ParallelDispatcher | None = None,
        temp_store: TempStore | None = None,
        client_executor: ClientCommandExecutor | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._observability = observability or Observability.noop()
        self._dispatcher: ParallelDispatcher = dispatcher or ThreadDispatcher()
        self._temp_store: TempStore | None = temp_store
        self._client_executor: ClientCommandExecutor | None = client_executor
        self._config_context: ConfigContext | None = config_context
        self._agents: AgentBatchRunner | None = agents

    @property
    def observability(self) -> Observability:
        """Return the shared observability."""
        return self._observability

    def flush(self) -> None:
        """Flush any buffered executor state exposed by observers."""
        for observer in self._observability.observers:
            if isinstance(observer, SupportsFlush):
                observer.flush()

    def run_pipeline(
        self,
        plan: PipelinePlan,
        params: Any,
        attempt: RunAttempt | None = None,
    ) -> None:
        """Execute a full pipeline plan.

        Processes run sequentially unless wrapped in a
        :class:`~loom.etl.compiler.ParallelProcessGroup`.  The temporaries stay:
        :meth:`~loom.etl.runner.ETLRunner.run` deletes them when the attempt ends.

        Args:
            plan:   Compiled :class:`~loom.etl.compiler.PipelinePlan`.
            params: Concrete params instance for this run.
            attempt: The attempt this execution is.  A new run when omitted.

        Raises:
            Exception: First unhandled exception from any step, after all
                       observers have received the ``pipeline_end(FAILED)`` event.
        """
        attempt = attempt or RunAttempt.first()
        _log.info(
            ETLEvent.PIPELINE_STARTED,
            extra={ETLKey.PIPELINE: plan.pipeline_type.__name__, ETLKey.RUN_ID: attempt.run_id},
        )
        with self._observability.span(
            Scope.PIPELINE,
            plan.pipeline_type.__name__,
            trace_id=attempt.run_id,
            id=attempt.attempt_id,
            nodes=len(plan.nodes),
            **attempt.span_fields,
        ):
            for node in plan.nodes:
                self._run_pipeline_node(node, params, attempt)

    def run_process(
        self,
        plan: ProcessPlan,
        params: Any,
        attempt: RunAttempt | None = None,
    ) -> None:
        """Execute a single process plan.

        Steps run sequentially unless wrapped in a
        :class:`~loom.etl.compiler.ParallelStepGroup`.

        Args:
            plan:   Compiled :class:`~loom.etl.compiler.ProcessPlan`.
            params: Concrete params instance for this run.
            attempt: The attempt of the parent pipeline.  A new run when omitted.

        Raises:
            Exception: First unhandled exception from any step.
        """
        attempt = attempt or RunAttempt.first()
        process_run_id = str(uuid7())
        _log.info(
            ETLEvent.PROCESS_STARTED,
            extra={ETLKey.PROCESS: plan.name, ETLKey.RUN_ID: attempt.run_id},
        )
        with self._observability.span(
            Scope.PROCESS,
            plan.name,
            trace_id=attempt.run_id,
            id=process_run_id,
            process_run_id=process_run_id,
            steps=len(plan.nodes),
            **attempt.span_fields,
        ):
            for node in plan.nodes:
                self._run_process_node(node, params, attempt, process_run_id)

    def run_step(
        self,
        plan: StepPlan,
        params: Any,
        attempt: RunAttempt | None = None,
        *,
        process_run_id: str | None = None,
    ) -> None:
        """Execute a single step plan.

        Resolves the step's ``FromConfig`` values, reads all sources, calls
        ``execute()``, writes the target.  Config values are passed to
        ``execute()`` only; they are never logged nor attached to an event.

        Args:
            plan:   Compiled :class:`~loom.etl.compiler.StepPlan`.
            params: Concrete params instance for this run.
            attempt: The attempt of the parent pipeline.  A new run when omitted.
            process_run_id: The process run the step belongs to, if any.

        Raises:
            ConfigValueError: When a ``FromConfig`` value is missing,
                       unresolvable, or of the wrong type.
            Exception: Any unhandled exception from read, execute, or write —
                       after all observers have received ``on_step_error`` and
                       ``on_step_end(FAILED)``.
        """
        self._check_run_key()
        attempt = attempt or RunAttempt.first()
        step_run_id = str(uuid7())
        _log.info(
            ETLEvent.STEP_STARTED,
            extra={ETLKey.STEP: plan.name, ETLKey.RUN_ID: attempt.run_id},
        )
        with self._observability.span(
            Scope.STEP,
            plan.name,
            trace_id=attempt.run_id,
            id=step_run_id,
            process_run_id=process_run_id,
            step_run_id=step_run_id,
            sources=[b.alias for b in plan.source_bindings],
            target=plan.target_binding.spec.location,
            streaming=plan.streaming,
            **attempt.span_fields,
        ):
            values = {**self._resolve_config_values(plan), **self._bind_agents(plan)}
            if isinstance(plan.target_binding.spec, ClientSpec):
                step = plan.step_type()
                client_exec = self._require_client_executor(step)
                client_exec.command(lambda client: step.execute(params, client=client, **values))
                return

            frames = {
                b.alias: self._read_source(b.spec, params, attempt, streaming=plan.streaming)
                for b in plan.source_bindings
            }
            try:
                self._execute_and_write(plan, params, attempt, process_run_id, frames, values)
            except Exception as error:
                if plan.fallible_json_columns and self._is_json_decode_failure(error):
                    raise self._json_decode_error(plan) from error
                raise

    def _execute_and_write(
        self,
        plan: StepPlan,
        params: Any,
        attempt: RunAttempt,
        process_run_id: str | None,
        frames: dict[str, Any],
        values: dict[str, Any],
    ) -> None:
        step = plan.step_type()
        if isinstance(step, StepSQL):
            query: Any = step.render_sql(params)
            if not isinstance(query, str):
                raise InvalidType(
                    f"{type(step).__qualname__}.render_sql() must return str, got {type(query)!r}."
                )
            sql_reader = self._require_sql_executor(step)
            result = sql_reader.execute_sql(frames, query)
        else:
            result = step.execute(params, **frames, **values)
        write_ctx = WriteContext(
            run_id=attempt.run_id,
            step=plan.name,
            attempt=attempt.number,
            process_run_id=process_run_id,
        )
        self._write_target(
            result,
            plan.target_binding.spec,
            params,
            attempt,
            streaming=plan.streaming,
            write_ctx=write_ctx,
        )

    def _is_json_decode_failure(self, error: Exception) -> bool:
        return any(
            isinstance(port, JsonDecodeFailureRecognizer) and port.is_json_decode_failure(error)
            for port in (self._reader, self._writer)
        )

    @staticmethod
    def _json_decode_error(plan: StepPlan) -> InvalidValue:
        declared = ", ".join(plan.fallible_json_columns)
        return InvalidValue(
            f"Step {plan.name!r} failed to decode a JSON column: a document is "
            f"malformed or does not match its declared type. Columns that can refuse a document: "
            f"{declared}. "
            "If the documents vary, read the column with "
            "parse_json(..., on_mismatch=JsonMismatch.NULL), or declare the field as JsonStr "
            "and decode it explicitly in the step."
        )

    def _resolve_config_values(self, plan: StepPlan) -> dict[str, Any]:
        """Resolve the plan's ``FromConfig`` values, keyed by ``execute()`` keyword."""
        if not plan.config_bindings:
            return {}
        context = self._require_config_context(plan.step_type, plan.config_bindings)
        return {b.alias: b.resolve(context) for b in plan.config_bindings}

    def _bind_agents(self, plan: StepPlan) -> dict[str, AgentMapper]:
        """Bind the plan's ``WithAgent`` declarations, keyed by ``execute()`` keyword."""
        if not plan.agent_bindings:
            return {}
        runner = self._require_agents(plan.step_type, plan.agent_bindings)
        return {b.alias: AgentMapper(runner, b) for b in plan.agent_bindings}

    def _require_agents(
        self, step_type: type[Any], bindings: tuple[AgentBinding, ...]
    ) -> AgentBatchRunner:
        """Return the agent runner, or raise if unconfigured."""
        if self._agents is not None:
            return self._agents
        raise InvalidUse(
            f"Step {step_type.__qualname__!r} declares WithAgent values "
            f"{[b.alias for b in bindings]} but no agent runner was configured. "
            "Declare an 'ai:' section and build the runner with ETLRunner.from_yaml(), "
            "or pass agents= to ETLRunner / ETLExecutor."
        )

    def _require_config_context(
        self, step_type: type[Any], bindings: tuple[ConfigValueBinding, ...]
    ) -> ConfigContext:
        """Return the config context, or raise if unconfigured."""
        if self._config_context is not None:
            return self._config_context
        raise InvalidUse(
            f"Step {step_type.__qualname__!r} declares FromConfig values "
            f"{[b.alias for b in bindings]} but no config_context was configured. "
            "Build the runner with ETLRunner.from_yaml(), or pass config_context= "
            "to ETLRunner / ETLExecutor."
        )

    def _require_temp_store(self, name: str) -> TempStore:
        """Return the temp store, or raise if unconfigured."""
        if self._temp_store is None:
            raise InvalidUse(
                f"Step uses temp intermediate {name!r} but no temp store is "
                "configured. Set 'storage.temp' in your storage config."
            )
        return self._temp_store

    def _require_sql_executor(self, step: Any) -> SQLExecutor:
        """Return reader as SQLExecutor, or raise a clear configuration error."""
        if isinstance(self._reader, SQLExecutor):
            return self._reader
        raise InvalidType(
            f"Step {type(step).__qualname__!r} is SQL-based but configured reader "
            f"{type(self._reader).__qualname__!r} does not implement SQLExecutor."
        )

    def _require_client_executor(self, step: Any) -> ClientCommandExecutor:
        """Return the injected ClientCommandExecutor, or raise a clear configuration error."""
        if self._client_executor is not None:
            return self._client_executor
        raise InvalidUse(
            f"Step {type(step).__qualname__!r} is a ClientStep but no "
            "ClientCommandExecutor was configured. "
            "Pass client_executor= to ETLRunner or ETLExecutor. With the Polars engine, "
            "ETLRunner.from_config builds one from storage.clickhouse."
        )

    def _read_source(
        self, spec: Any, params: Any, attempt: RunAttempt, *, streaming: bool = False
    ) -> Any:
        if isinstance(spec, TempSourceSpec):
            _log.info(ETLEvent.TEMP_SOURCE_READ_STARTED, extra={ETLKey.TEMP: spec.temp_name})
            store = self._require_temp_store(spec.temp_name)
            return store.get(
                spec.temp_name, attempt=attempt, writers=spec.writers, scope=spec.scope
            )
        _log.info(
            ETLEvent.SOURCE_READ_STARTED,
            extra={ETLKey.KIND: spec.kind, **spec.location_fields},
        )
        if streaming:
            if not isinstance(self._reader, StreamingSourceReader):
                raise InvalidType(
                    f"Step opts into streaming=True but reader "
                    f"{type(self._reader).__qualname__!r} does not implement "
                    "StreamingSourceReader. Falling back to a non-streaming read "
                    "would risk OOM, so the read is refused."
                )
            return self._reader.read_streaming(spec, params)
        return self._reader.read(spec, params)

    def _check_run_key(self) -> None:
        """Stop an attempt that lost its run key before it starts a step or a write."""
        for observer in self._observability.observers:
            if isinstance(observer, SupportsRunKeyCheck):
                observer.check_run_key()

    def _write_target(
        self,
        result: Any,
        spec: Any,
        params: Any,
        attempt: RunAttempt,
        *,
        streaming: bool,
        write_ctx: WriteContext,
    ) -> None:
        self._check_run_key()
        if isinstance(spec, (TempSpec, TempFanInSpec)):
            _log.info(
                ETLEvent.TEMP_TARGET_WRITE_STARTED,
                extra={ETLKey.TEMP: spec.temp_name, ETLKey.SCOPE: spec.temp_scope},
            )
            self._require_temp_store(spec.temp_name).put(
                spec.temp_name,
                attempt=attempt,
                scope=spec.temp_scope,
                data=result,
                writer=write_ctx.step if isinstance(spec, TempFanInSpec) else None,
            )
        else:
            _log.info(ETLEvent.TARGET_WRITE_STARTED, extra=spec.location_fields)
            self._writer.write(result, spec, params, streaming=streaming, write_ctx=write_ctx)

    def _run_pipeline_node(
        self, node: PipelineProcessNode, params: Any, attempt: RunAttempt
    ) -> None:
        run = functools.partial(self.run_process, params=params, attempt=attempt)
        match node:
            case ParallelProcessGroup(plans=plans):
                self._dispatcher.run_all([functools.partial(run, plan) for plan in plans])
            case ProcessPlan():
                run(node)

    def _run_process_node(
        self, node: ProcessStepNode, params: Any, attempt: RunAttempt, process_run_id: str
    ) -> None:
        run = functools.partial(
            self.run_step, params=params, attempt=attempt, process_run_id=process_run_id
        )
        match node:
            case ParallelStepGroup(plans=plans):
                self._dispatcher.run_all([functools.partial(run, plan) for plan in plans])
            case StepPlan():
                run(node)
