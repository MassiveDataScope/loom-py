"""A run-progress store in memory, which records how a run uses it."""

from __future__ import annotations

import itertools
import threading
from collections.abc import Callable

from loom.etl.deployment import RunProgress


class InMemoryProgressStore:
    """``RunProgressStore`` in memory: the keys loaded, every progress saved and the copy kept.

    ``before_load`` runs ahead of each read, ``before_save`` ahead of each write and
    ``after_save`` once the write took effect.
    """

    def __init__(self) -> None:
        self.loaded: list[str] = []
        self.saved: list[RunProgress] = []
        self.stored: dict[str, RunProgress] = {}
        self.before_load: Callable[[], None] = lambda: None
        self.before_save: Callable[[], None] = lambda: None
        self.after_save: Callable[[], None] = lambda: None
        self._revisions = itertools.count(1)
        self._swap = threading.Lock()

    def fail_next_save(self, error: Exception, *, written: bool = False) -> None:
        """Raise *error* from the next save, once its write took effect when *written*."""
        hook = "after_save" if written else "before_save"

        def fail() -> None:
            setattr(self, hook, lambda: None)
            raise error

        setattr(self, hook, fail)

    def load(self, run_key: str) -> RunProgress | None:
        self.before_load()
        self.loaded.append(run_key)
        return self.stored.get(run_key)

    def save(self, progress: RunProgress) -> RunProgress | None:
        self.before_save()
        with self._swap:
            stored = self.stored.get(progress.run_key)
            if progress.revision != (None if stored is None else stored.revision):
                return None
            kept = progress.with_revision(str(next(self._revisions)))
            self.stored[progress.run_key] = kept
        self.saved.append(kept)
        self.after_save()
        return kept
