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

A run that is tried again leaves the same results as one that never failed.
Its first attempt starts without the results of earlier runs of the key, and a
later attempt keeps them. Each fan-in step owns one part of the intermediate, so
a step that runs again replaces its own rows and no others. A reader asks for the
parts of the steps that run before it, and a part that is not there is an error.

The folder of a run key belongs to one run at a time: two live runs of one key
delete each other's results.

:meth:`CheckpointStore.close_attempt` deletes what an ended attempt leaves behind.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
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

    def probe(self, name: str, base: str, *, writer: str | None) -> Any | None:
        """Return the frame *writer* left at (*name*, *base*), or ``None`` if absent."""
        ...

    def write(self, name: str, base: str, data: Any, *, writer: str | None) -> None:
        """Materialise *data* at (*name*, *base*), replacing what *writer* left there.

        With a *writer*, *data* is the part of that fan-in step and the parts of the
        others stay. Without one, *data* is the whole intermediate.
        """
        ...

    def union(self, name: str, parts: Sequence[Any]) -> Any:
        """Every row of *parts* with every column, null in the rows of a part without it.

        Raises:
            InvalidType: When two parts give one column different types.
        """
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
        store.close_attempt(attempt, run_finished=True)
    """

    def __init__(
        self,
        root: str,
        backend: CheckpointIO,
        *,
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
        writer: str | None = None,
    ) -> None:
        """Materialise *data* as a named intermediate.

        Args:
            name: Logical name matching :class:`~loom.etl.IntoTemp`.
            attempt: The attempt that writes it.
            scope: How long the result lives.
            data: ``polars.LazyFrame`` or ``pyspark.sql.DataFrame``.
            writer: Name of the fan-in step that writes *data*: it replaces the
                part that step wrote before and keeps those of the others. When
                ``None`` (default), any prior content for this name is overwritten.

        Raises:
            InvalidValue: When *scope* is ``RUN_KEY`` and *attempt* has no run key.
            InvalidType: When *data* type does not match the configured backend.
        """
        self._backend.write(name, self._root.folder(scope, attempt), data, writer=writer)

    def get(
        self,
        name: str,
        *,
        attempt: RunAttempt,
        writers: tuple[str, ...] = (),
        scope: CheckpointScope | None = None,
    ) -> Any:
        """Load a previously materialised intermediate.

        Args:
            name: Logical name matching :class:`~loom.etl.IntoTemp`.
            attempt: The attempt that reads it.
            writers: The fan-in steps whose parts make the intermediate. Empty when
                one step writes it whole.
            scope: The scope it was written with. Without one, it is looked for in
                the folder of the attempt and then in the one of its run key.

        Returns:
            A :class:`polars.LazyFrame` or a ``pyspark.sql.DataFrame``.

        Raises:
            FileNotFoundError: When the intermediate does not exist, or the
                part of one of *writers* is missing.
            InvalidType: When two *writers* give one column different types.
        """
        folders = self._root.folders(attempt)
        for folder in folders.values() if scope is None else [self._root.folder(scope, attempt)]:
            parts = {
                writer: self._backend.probe(name, folder, writer=writer)
                for writer in writers or (None,)
            }
            missing = [writer for writer, part in parts.items() if part is None]
            if len(missing) == len(parts):
                continue
            if missing:
                raise FileNotFoundError(
                    f"Intermediate {name!r} lacks the rows of {missing}. "
                    "Run those steps too: this run has nothing from them."
                )
            found = list(parts.values())
            return found[0] if len(found) == 1 else self._backend.union(name, found)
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

    def discard_earlier_runs(self, attempt: RunAttempt) -> None:
        """Delete what earlier runs of the key left, when *attempt* is the first of its run.

        A later attempt keeps the results of the run key. A folder that cannot be
        deleted stops the run, because its results would mix with the new ones.
        """
        if attempt.number == 1 and attempt.run_key is not None:
            self._cleaner.delete_tree(self._root.run_key(attempt.run_key))

    def close_attempt(self, attempt: RunAttempt, *, run_finished: bool) -> None:
        """Delete what *attempt* no longer needs, now that it has ended.

        The results of the attempt always go. Those of its run key go only when
        the run has finished: a later attempt reuses them after a failure, or when
        this one left steps undone.

        A folder that cannot be deleted is logged and never raised, so cleanup
        does not hide the outcome of the attempt.

        Raises:
            InvalidValue: When an id of *attempt* cannot name a folder, which
                :meth:`open_attempt` refuses before the attempt runs.
        """
        for scope, folder in self._root.folders(attempt).items():
            if run_finished or not scope.outlives_failure:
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
