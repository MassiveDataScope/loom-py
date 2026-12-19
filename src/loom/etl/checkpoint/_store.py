"""Checkpoint store for ETL pipeline intermediates.

:class:`CheckpointStore` handles the physical read/write of intermediate
results materialised by :class:`~loom.etl.IntoTemp` targets and consumed by
:class:`~loom.etl.FromTemp` sources.

Physical formats
----------------
The backend is selected at construction time and injected via the *backend*
parameter:

* **Polars** :class:`polars.LazyFrame` — Arrow IPC written via ``sink_ipc()``
  (streaming, no in-memory collect) and read back via ``scan_ipc()`` (lazy,
  memory-mapped, predicate pushdown).

* **Spark** ``pyspark.sql.DataFrame`` — Parquet directory written via
  ``df.write.parquet()`` and read via ``spark.read.parquet()``.  Cuts the
  lineage DAG; Photon-optimised.  Avoids competing with the shuffle memory
  pool that ``df.cache()`` would enter.

Lifetime
--------
:class:`~loom.etl.CheckpointScope` names how long a result lives, and
``CheckpointRoot`` maps each scope to its folder::

    {root}/attempts/{attempt_id}/   <- ATTEMPT
    {root}/run-keys/{run_key}/      <- RUN_KEY

:meth:`CheckpointStore.close_attempt` deletes what an ended attempt leaves behind.
"""

from __future__ import annotations

import logging
from typing import Any, Protocol, runtime_checkable

from loom.etl._run_attempt import RunAttempt
from loom.etl.checkpoint._cleaners import FsspecTempCleaner, TempCleaner
from loom.etl.checkpoint._paths import CheckpointRoot
from loom.etl.declarative._checkpoint_scope import CheckpointScope
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)


@runtime_checkable
class CheckpointIO(Protocol):
    """Physical I/O contract for one DataFrame backend.

    Each engine implements it for its own frame.  ``CheckpointStore`` holds a
    single ``CheckpointIO`` chosen at construction time, keeping ``put`` /
    ``get`` free of backend branches.
    """

    def probe(self, name: str, base: str) -> Any | None:
        """Return the frame stored at (*name*, *base*), or ``None`` if absent."""
        ...

    def write(self, name: str, base: str, data: Any, *, append: bool) -> None:
        """Materialise *data* at (*name*, *base*)."""
        ...


class CheckpointStore:
    """Physical store for intermediate ETL results.

    The backend (Polars or Spark) is injected at construction time via the
    *backend* parameter.  ``put`` and ``get`` are then backend-agnostic — no
    runtime type switching.

    Args:
        root: Root cloud URI where intermediates are stored.
        backend: Physical I/O backend, the checkpoint I/O of the run's engine.
            Without storage options it writes through the ambient credential
            chain and under the bucket default encryption key.  Declare
            ``storage.temp.storage_options`` in the config to write with an
            explicit endpoint, explicit credentials or a chosen CMK.
        cleaner: Cleaner implementation used to delete checkpoint trees.

    Example::

        store = CheckpointStore(
            root="s3://my-bucket/loom-checkpoints",
            backend=run_backends.checkpoint_io(),
        )
        attempt = RunAttempt.first()
        store.put("orders", attempt=attempt, scope=CheckpointScope.ATTEMPT, data=frame)
        frame = store.get("orders", attempt=attempt)
        store.close_attempt(attempt, succeeded=True)
    """

    def __init__(
        self,
        root: str,
        backend: CheckpointIO,
        cleaner: TempCleaner | None = None,
    ) -> None:
        self._root = CheckpointRoot(root)
        self._cleaner = cleaner if cleaner is not None else FsspecTempCleaner()
        self._backend = backend

    def put(
        self,
        name: str,
        *,
        attempt: RunAttempt,
        scope: CheckpointScope,
        data: Any,
        append: bool = False,
    ) -> None:
        """Materialise *data* as a named intermediate.

        Args:
            name: Logical name matching :class:`~loom.etl.IntoTemp`.
            attempt: The attempt that writes it.
            scope: How long the result lives.
            data: ``polars.LazyFrame`` or ``pyspark.sql.DataFrame``.
            append: When ``True``, writes a new part alongside those already
                written for this name (fan-in). When ``False`` (default), any
                prior content for this name is overwritten.

        Raises:
            InvalidValue: When *scope* is ``RUN_KEY`` and *attempt* has no run key.
            InvalidType: When *data* type does not match the configured backend.
        """
        self._backend.write(name, self._root.folder(scope, attempt), data, append=append)

    def get(self, name: str, *, attempt: RunAttempt) -> Any:
        """Load a previously materialised intermediate.

        Looks in the folder of the attempt first, then in the one of its run
        key, so a :class:`~loom.etl.FromTemp` consumer only declares the name.

        Args:
            name: Logical name matching :class:`~loom.etl.IntoTemp`.
            attempt: The attempt that reads it.

        Returns:
            A :class:`polars.LazyFrame` or a ``pyspark.sql.DataFrame``.

        Raises:
            FileNotFoundError: When no intermediate exists in either folder.
        """
        for folder in self._root.folders(attempt).values():
            frame = self._backend.probe(name, folder)
            if frame is not None:
                return frame
        raise FileNotFoundError(
            f"Intermediate {name!r} not found. "
            f"Check that IntoTemp({name!r}) ran before FromTemp({name!r})."
        )

    def open_attempt(self, attempt: RunAttempt) -> None:
        """Refuse an attempt this store could not keep results for, before it runs.

        Raises:
            InvalidValue: When its run key or its id cannot name a folder.
        """
        self._root.folders(attempt)

    def close_attempt(self, attempt: RunAttempt, *, succeeded: bool) -> None:
        """Delete what *attempt* no longer needs, now that it has ended.

        The results of the attempt always go. Those of its run key go only when
        it succeeded: after a failure, the next attempt reuses them.

        A folder that cannot be deleted is logged and never raised, so cleanup
        does not hide the outcome of the attempt.

        Raises:
            InvalidValue: When an id of *attempt* cannot name a folder, which
                :meth:`open_attempt` refuses before the attempt runs.
        """
        for scope, folder in self._root.folders(attempt).items():
            if succeeded or not scope.outlives_failure:
                self._delete(folder)

    def cleanup_run_key(self, run_key: str) -> None:
        """Delete the results kept for *run_key*, for a run abandoned after a failure.

        As in :meth:`close_attempt`, a failed deletion is logged and never raised.

        Raises:
            InvalidValue: When *run_key* cannot name a folder.
        """
        self._delete(self._root.run_key(run_key))

    def _delete(self, folder: str) -> None:
        try:
            self._cleaner.delete_tree(folder)
        except Exception:
            _log.warning(
                EtlEvent.CHECKPOINT_CLEANUP_FAILED, extra={EtlKey.URI: folder}, exc_info=True
            )
