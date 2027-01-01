"""Thread-pool execution of parallel step and process groups."""

from __future__ import annotations

import contextvars
from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor


class ThreadDispatcher:
    """Runs a group of independent tasks on a :class:`~concurrent.futures.ThreadPoolExecutor`.

    Each task runs in a copy of the caller's context, so a step keeps the run's
    context variables (its flow run) and OpenTelemetry context (its trace parent).

    Suitable for I/O-bound workloads and Polars steps (Polars releases the GIL
    during Rust operations).  CPU-bound pure-Python steps hold the GIL, so
    their threads do not run at the same time.

    All tasks run to completion, then the exception of the first failed task, in
    the order given, is re-raised — the observer receives error events for each
    failed task individually.

    Args:
        max_workers: Maximum thread pool size.  Defaults to the number of
                     tasks in the group (one thread per task).

    Example::

        dispatcher = ThreadDispatcher(max_workers=4)
        ETLExecutor(reader, writer, dispatcher=dispatcher)
    """

    def __init__(self, max_workers: int | None = None) -> None:
        self._max_workers = max_workers

    def run_all(self, tasks: Sequence[Callable[[], None]]) -> None:
        """Submit all tasks, wait for all to finish, re-raise first exception."""
        if not tasks:
            return
        workers = self._max_workers or len(tasks)
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = [pool.submit(contextvars.copy_context().run, task) for task in tasks]
            first_exc: Exception | None = None
            for future in futures:
                try:
                    future.result()
                except Exception as exc:
                    if first_exc is None:
                        first_exc = exc
        if first_exc is not None:
            raise first_exc
