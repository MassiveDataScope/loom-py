"""ETL executor — internal engine; use :class:`~loom.etl.ETLRunner` instead.

Walks a compiled :class:`~loom.etl.compiler._plan.PipelinePlan` and drives
read → execute → write for each step, emitting lifecycle events through the
shared :class:`~loom.core.observability.observability.Observability`.

This class is **not** part of the public API.  It is instantiated exclusively
by :class:`~loom.etl.ETLRunner`, which wires reader, writer, catalog, and the
shared observability from a :data:`~loom.etl.StorageConfig`.

For normal usage::

    from loom.etl import ETLRunner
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
from loom.core.log_names import LogField
from loom.core.observability.event import Scope
from loom.core.observability.observability import Observability
from loom.core.runner import SupportsFlush
from loom.core.uuid7 import uuid7
from loom.etl._run_attempt import RunAttempt
from loom.etl.checkpoint import CheckpointCleanupError, CheckpointStore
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
from loom.etl.event import EtlEvent, EtlKey
from loom.etl.executor._agents import AgentMapper
from loom.etl.executor._dispatcher import ParallelDispatcher, ThreadDispatcher
from loom.etl.lineage._records import RunStatus, WriteContext
from loom.etl.pipeline._step_sql import StepSQL
from loom.etl.ports.contracts import (
    AgentBatchRunner,
    ClientCommandExecutor,
    JsonDecodeFailureRecognizer,
    SourceReader,
    SQLExecutor,
    StreamingSourceReader,
    TargetWriter,
)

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

    Internal class — use :class:`~loom.etl.ETLRunner` for production code.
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
        observability: Observability | None = None,
        dispatcher: ParallelDispatcher | None = None,
        checkpoint_store: CheckpointStore | None = None,
        client_executor: ClientCommandExecutor | None = None,
        config_context: ConfigContext | None = None,
        agents: AgentBatchRunner | None = None,
    ) -> None:
        self._reader = reader
        self._writer = writer
        self._observability = observability or Observability.noop()
        self._dispatcher: ParallelDispatcher = dispatcher or ThreadDispatcher()
        self._checkpoint_store: CheckpointStore | None = checkpoint_store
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
        :class:`~loom.etl.compiler.ParallelProcessGroup`.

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
            EtlEvent.PIPELINE_STARTED,
            extra={EtlKey.PIPELINE: plan.pipeline_type.__name__, EtlKey.RUN_ID: attempt.run_id},
        )
        status = RunStatus.SUCCESS
        try:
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
        except Exception:
            status = RunStatus.FAILED
            raise
        finally:
            self._cleanup_temps(attempt, status)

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
            EtlEvent.PROCESS_STARTED,
            extra={EtlKey.PROCESS: plan.process_type.__name__, EtlKey.RUN_ID: attempt.run_id},
        )
        with self._observability.span(
            Scope.PROCESS,
            plan.process_type.__name__,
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
        attempt = attempt or RunAttempt.first()
        step_run_id = str(uuid7())
        _log.info(
            EtlEvent.STEP_STARTED,
            extra={EtlKey.STEP: plan.step_type.__name__, EtlKey.RUN_ID: attempt.run_id},
        )
        with self._observability.span(
            Scope.STEP,
            plan.step_type.__name__,
            trace_id=attempt.run_id,
            id=step_run_id,
            process_run_id=process_run_id,
            step_run_id=step_run_id,
            sources=[b.alias for b in plan.source_bindings],
            target=_span_target_label(plan.target_binding.spec),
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
            query = _render_sql_query(step, params)
            sql_reader = self._require_sql_executor(step)
            result = sql_reader.execute_sql(frames, query)
        else:
            result = step.execute(params, **frames, **values)
        write_ctx = WriteContext(
            run_id=attempt.run_id,
            step=plan.step_type.__name__,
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
            f"Step {plan.step_type.__name__!r} failed to decode a JSON column: a document is "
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

    def _require_checkpoint_store(self, name: str) -> CheckpointStore:
        """Return the checkpoint store, or raise if unconfigured."""
        if self._checkpoint_store is None:
            raise InvalidUse(
                f"Step uses checkpoint intermediate {name!r} but no checkpoint store is "
                "configured. Set 'checkpoint:' in your storage config."
            )
        return self._checkpoint_store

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
            _log.info(EtlEvent.TEMP_SOURCE_READ_STARTED, extra={EtlKey.CHECKPOINT: spec.temp_name})
            return self._require_checkpoint_store(spec.temp_name).get(
                spec.temp_name,
                run_id=attempt.attempt_id,
                correlation_id=attempt.run_key,
            )
        _log.info(
            EtlEvent.SOURCE_READ_STARTED,
            extra={EtlKey.KIND: spec.kind, **_location_fields(spec)},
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

    def _write_target(
        self,
        result: Any,
        spec: Any,
        params: Any,
        attempt: RunAttempt,
        *,
        streaming: bool = False,
        write_ctx: WriteContext | None = None,
    ) -> None:
        if isinstance(spec, (TempSpec, TempFanInSpec)):
            _log.info(
                EtlEvent.TEMP_TARGET_WRITE_STARTED,
                extra={EtlKey.CHECKPOINT: spec.temp_name, EtlKey.SCOPE: spec.temp_scope},
            )
            self._require_checkpoint_store(spec.temp_name).put(
                spec.temp_name,
                run_id=attempt.attempt_id,
                correlation_id=attempt.run_key,
                scope=spec.temp_scope,
                data=result,
                append=isinstance(spec, TempFanInSpec),
            )
        else:
            _log.info(EtlEvent.TARGET_WRITE_STARTED, extra=_location_fields(spec))
            self._writer.write(result, spec, params, streaming=streaming, write_ctx=write_ctx)

    def _cleanup_temps(self, attempt: RunAttempt, status: RunStatus) -> None:
        if self._checkpoint_store is None:
            return
        try:
            self._checkpoint_store.cleanup_run(attempt.attempt_id)
        except CheckpointCleanupError:
            _log.exception(
                EtlEvent.CHECKPOINT_RUN_CLEANUP_FAILED, extra={EtlKey.RUN_ID: attempt.run_id}
            )
        if attempt.run_key is None or status is not RunStatus.SUCCESS:
            return
        try:
            self._checkpoint_store.cleanup_correlation(attempt.run_key)
        except CheckpointCleanupError:
            _log.exception(
                EtlEvent.CHECKPOINT_CORRELATION_CLEANUP_FAILED,
                extra={LogField.CORRELATION_ID: attempt.run_key},
            )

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


def _location_fields(spec: Any) -> dict[str, str]:
    """The log fields naming where *spec* reads or writes: a table, a path, or nothing."""
    table_ref = getattr(spec, "table_ref", None)
    if table_ref is not None:
        return {EtlKey.TABLE: table_ref.ref}
    path = getattr(spec, "path", None)
    return {} if path is None else {EtlKey.URI: str(path)}


def _span_target_label(spec: Any) -> str:
    """Return a human-readable target label for observability spans."""
    if isinstance(spec, ClientSpec):
        return "client"
    return str(getattr(spec, "table_ref", None) or getattr(spec, "path", None))


def _render_sql_query(step: Any, params: Any) -> str:
    """Render SQL query from a StepSQL-like step instance."""
    render = getattr(step, "render_sql", None)
    if not callable(render):
        raise InvalidType(
            f"{type(step).__qualname__} is marked as SQL step but has no callable render_sql()."
        )
    query = render(params)
    if not isinstance(query, str):
        raise InvalidType(
            f"{type(step).__qualname__}.render_sql() must return str, got {type(query)!r}."
        )
    return query
