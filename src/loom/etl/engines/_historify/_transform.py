"""Root of the SCD Type 2 transforms: the order of the steps every history mode follows."""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Generic, Self, TypeVar

from loom.etl.declarative.target._history import (
    HistorifyDeleteMarkerError,
    HistorifyKeyConflictError,
    HistorifyRepairReport,
    HistorifySpec,
)
from loom.etl.engines._historify._ops import HistorifyOps

F = TypeVar("F")


class HistoryTransform(ABC, Generic[F]):
    """One SCD Type 2 rebuild of a history, delegating frame operations to the engine.

    Args:
        ops:  Backend-specific frame operations.
        spec: Compiled HistorifySpec.
    """

    def __init__(self, ops: HistorifyOps[F], spec: HistorifySpec) -> None:
        self._ops = ops
        self._spec = spec

    @classmethod
    @abstractmethod
    def from_spec(cls, ops: HistorifyOps[F], spec: HistorifySpec, params_instance: object) -> Self:
        """Build the transform of one run.

        Args:
            ops:             Backend-specific frame operations.
            spec:            Compiled HistorifySpec.
            params_instance: Runtime params of the run.
        """

    def apply(self, frame: F, existing: F | None) -> tuple[F, HistorifyRepairReport | None]:
        """Apply SCD Type 2 logic and return the transformed frame plus repair report.

        Args:
            frame:    Incoming data frame.
            existing: Current target frame, or ``None`` for first run.

        Returns:
            Tuple of the transformed frame ready to be written to Delta and a
            repair report when a temporal rerun rewound strictly-future history
            (SNAPSHOT mode with ``allow_temporal_rerun``), otherwise ``None``.

        Raises:
            HistorifyDeleteMarkerError:     ``delete_marker`` column missing or not boolean.
            HistorifyKeyConflictError:      Duplicate entity state vectors.
            HistorifyDateCollisionError:    Same-date collisions in LOG mode.
            HistorifyTemporalConflictError: Future-open records, re-weave off.
        """
        self._check(frame)
        if existing is None:
            return self._first_run(frame), None
        return self._merge(frame, existing)

    def _check(self, frame: F) -> None:
        """Raise unless the incoming frame is fit to be applied."""
        if self._spec.delete_marker is not None:
            self._check_delete_marker(frame, self._spec.delete_marker)
        unique_key = self._unique_key(frame)
        if self._ops.has_duplicates(frame, unique_key):
            raise HistorifyKeyConflictError(str(unique_key), mode=self._spec.mode)

    def _check_delete_marker(self, frame: F, marker: str) -> None:
        """Raise unless the incoming frame carries ``marker`` as a boolean column."""
        if marker not in self._ops.columns(frame):
            raise HistorifyDeleteMarkerError(marker, "is missing from the incoming frame")
        dtype = self._ops.non_boolean_dtype(frame, marker)
        if dtype is not None:
            raise HistorifyDeleteMarkerError(
                marker,
                f"has dtype {dtype}, not boolean; cast it to Boolean (null = regular event)",
            )

    def _join_key(self, frame: F) -> list[str]:
        """Return the entity key plus the tracked columns of ``frame``."""
        return [*self._spec.keys, *self._track_cols(frame)]

    def _track_cols(self, frame: F) -> tuple[str, ...]:
        """Return tracked columns — explicit or all non-key, non-history columns."""
        spec = self._spec
        if spec.track is not None:
            return spec.track
        excluded = set(spec.keys) | {spec.valid_from, spec.valid_to}
        if spec.delete_marker is not None:
            excluded.add(spec.delete_marker)
        return tuple(c for c in self._ops.columns(frame) if c not in excluded)

    @abstractmethod
    def _unique_key(self, frame: F) -> list[str]:
        """Return the columns whose combination must not repeat in the incoming frame."""

    @abstractmethod
    def _first_run(self, frame: F) -> F:
        """Build the initial history frame when the target table is empty."""

    @abstractmethod
    def _merge(self, frame: F, existing: F) -> tuple[F, HistorifyRepairReport | None]:
        """Merge the incoming frame into the existing history."""
