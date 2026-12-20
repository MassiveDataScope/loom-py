"""Where the progress of a run is kept between its attempts."""

from __future__ import annotations

from typing import Protocol

from loom.etl.deployment._progress import RunProgress


class RunProgressStore(Protocol):
    """Keeps the progress of each run key. Every write is a compare-and-swap.

    The progress of a finished run stays. Delete old ones with the expiry of the
    store itself, such as an S3 lifecycle rule or a DynamoDB TTL.
    """

    def load(self, run_key: str) -> RunProgress | None:
        """Return the stored progress with its revision, or ``None`` when the key has none.

        Progress that exists and cannot be read is an error, never ``None``.
        """
        ...

    def save(self, progress: RunProgress) -> RunProgress | None:
        """Store *progress* in place of the copy it was read from.

        Progress without a revision is stored only when its key has none.

        Returns:
            The progress with its new revision, or ``None`` when the stored copy is no
            longer the one it was read from, and stays as it is.
        """
        ...


__all__ = ["RunProgressStore"]
