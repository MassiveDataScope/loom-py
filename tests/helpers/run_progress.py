"""A run-progress store that records how a run uses it."""

from __future__ import annotations

from collections.abc import Callable

from loom.etl.deployment import RunProgress


class RecordingProgressStore:
    """Records the run key of the progress a run loads or deletes, and every one saved.

    Its length is what it has saved, so it is false until the first save.
    """

    def __init__(self) -> None:
        self.loaded: list[str] = []
        self.deleted: list[str] = []
        self.saved: list[RunProgress] = []
        self.stored: RunProgress | None = None
        self.before_save: Callable[[], None] = lambda: None

    def __len__(self) -> int:
        return len(self.saved)

    def load(self, run_key: str) -> RunProgress | None:
        self.loaded.append(run_key)
        return self.stored

    def save(self, progress: RunProgress) -> None:
        self.before_save()
        self.saved.append(progress)

    def delete(self, run_key: str) -> None:
        self.deleted.append(run_key)
