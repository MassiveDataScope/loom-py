"""Bytewax handler for IntoSink storage terminal nodes.

Bridges the loom SinkPartition protocol to the Bytewax DynamicSink API.
One _StorageDynamicSink per IntoSink node; one _StorageSinkPartition per
Bytewax worker, built via node.build_partition(config, bridge).

Observability
-------------
A storage partition buffers, so a message dies when the flush that holds it
returns, not when it is handed over. ``_StorageSinkPartition`` emits the N+1
shape of :mod:`loom.streaming.runtime._batch_spans` for the messages each call
made durable: one ``terminal:sink_write`` span per message, in that message's
own trace, plus one ``Scope.WRITE`` span for the call that flushed them, in a
trace of its own, linking back to all of them.  The loom ``SinkPartition``
implementation stays free of framework dependencies — observability lives
entirely in the adapter layer.
"""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Mapping
from time import time_ns
from typing import Any, TypeGuard

from bytewax.operators import output as bw_output
from bytewax.outputs import DynamicSink, StatelessSinkPartition

from loom.core.errors import InternalError, InvalidType, InvalidUse, InvalidValue
from loom.core.observability.event import Scope, TerminalReason
from loom.core.observability.observability import Observability
from loom.core.observability.span import LoomSpan
from loom.streaming.compiler._plan import CompiledStorageSink
from loom.streaming.core._exceptions import MissingBridgeError, UnsupportedNodeError
from loom.streaming.core._message import Message, MessageMeta
from loom.streaming.core._tracing import open_terminal_span
from loom.streaming.event import StreamingEvent, StreamingKey
from loom.streaming.nodes._sink import IntoSink, SinkPartition
from loom.streaming.nodes._table import IntoTable, TableEngine
from loom.streaming.runtime._batch_spans import BatchSpan, BatchWindow, emit_batch_spans
from loom.streaming.runtime._commit_tracker import CommitCompletionPort
from loom.streaming.runtime.handlers._shared import _BuildContextProtocol, _step_id

Stream = Any
logger = logging.getLogger(__name__)


class _StorageSinkPartition(StatelessSinkPartition[Message[Any]]):
    """Bytewax sink partition that delegates writes to a loom SinkPartition.

    Extracts the typed payload from each Loom ``Message`` envelope and forwards
    the batch to the underlying partition. The metadata of every message it has
    not yet reported durable waits here, oldest first; when the partition
    reports how many it made durable, exactly those messages get their terminal
    span and complete their source offset. Storage backends remain free of
    transport and observability concerns.

    Args:
        partition:  Loom SinkPartition built by ``IntoSink.build_partition``.
        node_name:  Human-readable sink identifier used in observability events.
        flow_name:  Name of the enclosing streaming flow.
        flow_run_id: Identifier of the flow run this partition belongs to.
        observer:   Observability runtime that receives WRITE lifecycle events.
        commit_tracker: Completion port under at-least-once delivery, else ``None``.
    """

    def __init__(
        self,
        partition: SinkPartition[Any],
        *,
        node_name: str,
        flow_name: str,
        flow_run_id: str,
        observer: Observability,
        commit_tracker: CommitCompletionPort | None = None,
    ) -> None:
        self._partition = partition
        self._node_name = node_name
        self._flow_name = flow_name
        self._flow_run_id = flow_run_id
        self._observer = observer
        self._commit_tracker = commit_tracker
        self._pending: deque[MessageMeta] = deque()
        self._failed = False

    def write_batch(self, items: list[Message[Any]]) -> None:
        """Forward the payloads, then finish the messages the partition made durable.

        Bytewax 0.21.1 sends no empty batch, so an idle partition gets no tick.
        A call that makes nothing durable emits no span.

        Args:
            items: Loom messages delivered by Bytewax for the current epoch.

        Raises:
            Exception: Whatever the underlying partition raises, after the
                failure has been recorded on the span of every message it held.
        """
        self._pending.extend(item.meta for item in items)
        started_ns = time_ns()
        try:
            durable = self._partition.write_batch([item.payload for item in items])
        except Exception as exc:
            self._failed = True
            self._emit_spans(list(self._pending), BatchWindow.since(started_ns), exc)
            raise
        self._finish(durable, BatchWindow.since(started_ns))

    def _finish(self, durable: object, window: BatchWindow) -> None:
        """Emit the terminal spans of, and complete, the *durable* oldest pending messages.

        After a call to the partition raised, or returned a count that was
        refused, nothing completes: a later count cannot say which of the pending
        messages it covers.

        Raises:
            InvalidType: If the partition did not report an int count.
            InvalidValue: If the count is negative or exceeds the pending items.
        """
        if self._failed:
            self._pending.clear()
            return
        if not isinstance(durable, int) or isinstance(durable, bool):
            self._failed = True
            raise InvalidType(
                f"{self._node_name}: SinkPartition.write_batch and flush must return "
                "an int count of the pending items they made durable."
            )
        if not self._is_durable_count(durable):
            self._failed = True
            raise InvalidValue(
                f"{self._node_name}: SinkPartition.write_batch and flush must return a "
                "count between zero and the number of pending items."
            )
        if not durable:
            return
        metas = [self._pending.popleft() for _ in range(durable)]
        self._emit_spans(metas, window, None)
        if self._commit_tracker is None:
            return
        for meta in metas:
            if meta.topic is not None and meta.partition is not None and meta.offset is not None:
                self._commit_tracker.complete(meta.topic, meta.partition, meta.offset)

    def _emit_spans(
        self,
        metas: list[MessageMeta],
        window: BatchWindow,
        error: BaseException | None,
    ) -> None:
        """Emit the per-message terminal spans and the batch write span."""
        emit_batch_spans(
            self._observer,
            metas,
            batch=BatchSpan(
                scope=Scope.WRITE,
                name=f"{self._flow_name}:{self._node_name}",
                attributes={
                    "flow": self._flow_name,
                    "sink": self._node_name,
                    "batch_size": len(metas),
                    "loom.flow_run_id": self._flow_run_id,
                },
            ),
            open_participation=self._open_terminal,
            window=window,
            error=error,
        )

    def _open_terminal(
        self,
        meta: MessageMeta,
        batch_attributes: Mapping[str, object],
        started_ns: int,
    ) -> LoomSpan:
        return open_terminal_span(
            self._observer,
            meta,
            TerminalReason.SINK_WRITE,
            start_time_ns=started_ns,
            attributes={
                "flow": self._flow_name,
                "sink": self._node_name,
                **batch_attributes,
            },
        )

    def _is_durable_count(self, durable: object) -> TypeGuard[int]:
        """Return whether *durable* counts some of the pending messages."""
        return (
            isinstance(durable, int)
            and not isinstance(durable, bool)
            and 0 <= durable <= len(self._pending)
        )

    def close(self) -> None:
        """Flush unless a write failed, then release the partition.

        Only the adapter knows whether a write failed: after one, whatever is
        buffered is consumed again, so it must not be written.
        """
        try:
            if not self._failed:
                self._finish_last_flush()
        finally:
            self._pending.clear()
            self._partition.close()

    def _finish_last_flush(self) -> None:
        """Flush the partition and finish what that made durable.

        It runs during Bytewax shutdown, so a bad count is logged instead of
        raised, and nothing completes. Events still pending after the count
        were never reported durable; they stay uncompleted and are logged.
        """
        started_ns = time_ns()
        durable = self._partition.flush()
        if not self._is_durable_count(durable):
            logger.error(
                StreamingEvent.STORAGE_SINK_COUNT_INVALID,
                extra={
                    StreamingKey.STEP: self._node_name,
                    StreamingKey.FLOW: self._flow_name,
                    StreamingKey.RECORDS: len(self._pending),
                },
            )
            return
        self._finish(durable, BatchWindow.since(started_ns))
        if self._pending:
            logger.warning(
                StreamingEvent.STORAGE_SINK_CLOSED_PENDING,
                extra={
                    StreamingKey.STEP: self._node_name,
                    StreamingKey.FLOW: self._flow_name,
                    StreamingKey.RECORDS: len(self._pending),
                },
            )


class _StorageDynamicSink(DynamicSink[Message[Any]]):
    """Bytewax DynamicSink that builds one _StorageSinkPartition per worker.

    Args:
        compiled: Pre-resolved storage sink carrying the DSL node and config.
        ctx:      Adapter build context: flow name and run id, observability
                  runtime, async bridge, session managers and commit tracker
                  for each per-worker partition.
    """

    def __init__(
        self,
        compiled: CompiledStorageSink,
        ctx: _BuildContextProtocol,
    ) -> None:
        self._compiled = compiled
        self._ctx = ctx

    def build(
        self,
        step_id: str,
        worker_index: int,
        worker_count: int,
    ) -> _StorageSinkPartition:
        """Build the per-worker partition by delegating to the DSL node.

        Args:
            step_id:      Bytewax step identifier (unused by the partition).
            worker_index: Zero-based index of the calling worker.
            worker_count: Total number of workers in this run.

        Returns:
            A ready-to-write ``_StorageSinkPartition`` with observability wired.
        """
        del step_id
        node = self._compiled.node
        node_name = node.name or type(node).__name__
        if isinstance(node, IntoTable):
            session_manager = None
            if node.engine is TableEngine.SQLALCHEMY:
                if self._ctx.bridge is None:
                    raise MissingBridgeError(
                        "IntoTable engine=sqlalchemy requires an AsyncBridge "
                        "from the Bytewax runtime."
                    )
                if self._compiled.database_config is None:
                    raise InvalidUse(
                        "IntoTable engine=sqlalchemy requires a resolved database config."
                    )
                session_manager = self._ctx.session_manager_for(self._compiled.database_config)
            partition = node.build_partition(
                self._compiled.config,
                bridge=self._ctx.bridge,
                session_manager=session_manager,
            )
        else:
            partition = node.build_partition(
                self._compiled.config,
                bridge=self._ctx.bridge,
            )
        return _StorageSinkPartition(
            partition,
            node_name=node_name,
            flow_name=self._ctx.plan.name,
            flow_run_id=self._ctx.flow_run_id,
            observer=self._ctx.flow_runtime,
            commit_tracker=self._ctx.commit_tracker,
        )


def _apply_into_sink(
    stream: Stream,
    raw: object,
    idx: int,
    ctx: _BuildContextProtocol,
) -> None:
    """Wire an IntoSink terminal node to a Bytewax output operator.

    Looks up the pre-compiled storage sink for the current path and registers
    a ``_StorageDynamicSink`` as the Bytewax output.  The sink is built once
    per worker at dataflow startup via ``IntoSink.build_partition``.

    Observability is threaded from the adapter context into each per-worker
    partition so that every epoch flush appears in the flow's lifecycle events.

    Args:
        stream: Incoming Bytewax stream of ``Message`` items.
        raw:    DSL node, expected to satisfy ``IntoSink``.
        idx:    Position of this node in the process.
        ctx:    Adapter build context.

    Raises:
        UnsupportedNodeError: If *raw* does not satisfy ``IntoSink``.
        InternalError:        If no compiled storage sink exists for the path.
    """
    if not isinstance(raw, IntoSink):
        raise UnsupportedNodeError(f"Expected IntoSink, got {type(raw).__name__}.")
    path = ctx.current_path
    compiled = ctx.plan.terminal_storage_sinks.get(path)
    if compiled is None:
        raise InternalError(
            f"IntoSink '{type(raw).__name__}' at path {path} has no compiled storage sink; "
            "ensure compile_flow ran before building the dataflow."
        )
    sid = _step_id(f"storage_sink_{idx}", ctx)
    bw_output(sid, stream, _StorageDynamicSink(compiled, ctx))
