"""LOG mode SCD Type 2 algorithm."""

from __future__ import annotations

from typing import Final, Self, TypeVar, override

from loom.etl.declarative.target._history import (
    HistorifyDeleteMarkerError,
    HistorifyRepairReport,
    HistorifySpec,
)
from loom.etl.engines._historify._ops import HistorifyOps
from loom.etl.engines._historify._transform import HistoryTransform

F = TypeVar("F")


class LogHistory(HistoryTransform[F]):
    """History rebuilt from dated events, the effective date being a frame column.

    Args:
        ops:  Backend-specific frame operations.
        spec: Compiled HistorifySpec.
    """

    _ORIGIN_COL: Final = "__origin__"

    def __init__(self, ops: HistorifyOps[F], spec: HistorifySpec) -> None:
        super().__init__(ops, spec)
        self._effective_col = str(spec.effective_date)

    @classmethod
    @override
    def from_spec(cls, ops: HistorifyOps[F], spec: HistorifySpec, params_instance: object) -> Self:
        """Build the transform; ``params_instance`` plays no part in LOG mode."""
        return cls(ops, spec)

    @override
    def _check(self, frame: F) -> None:
        if self._spec.delete_marker is not None:
            self._check_delete_marker(frame, self._spec.delete_marker)
        super()._check(frame)
        self._ops.assert_no_date_collisions(
            frame, self._join_key(frame), self._effective_col, self._spec
        )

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

    @override
    def _track_cols(self, frame: F) -> tuple[str, ...]:
        marker = self._spec.delete_marker
        return tuple(c for c in super()._track_cols(frame) if c != marker)

    @override
    def _unique_key(self, frame: F) -> list[str]:
        return [*self._spec.keys, self._effective_col]

    @override
    def _first_run(self, frame: F) -> F:
        return self._build_history(frame)

    @override
    def _merge(self, frame: F, existing: F) -> tuple[F, HistorifyRepairReport | None]:
        return self._rebuild_entities(frame, existing), None

    def _rebuild_entities(self, frame: F, existing: F) -> F:
        """Rebuild history for the entities present in the incoming frame.

        Entities not in ``frame`` are preserved untouched. For affected entities,
        history is rebuilt from the union of existing events and incoming events.
        Incoming events win on same ``(entity key, effective date)`` conflicts, so
        a correction with different tracked values replaces the stored event.
        With ``delete_marker`` set, every stored closure without a successor is
        replayed as a tombstone so the rebuild keeps it closed. Removing the marker
        later would merge those closures back into open history.
        """
        ops, spec = self._ops, self._spec
        eff_col = self._effective_col
        entity_keys = list(spec.keys)

        affected_keys = ops.semi_join(existing, frame, entity_keys)
        untouched = ops.anti_join(existing, frame, entity_keys)

        existing_events = ops.rename(affected_keys, {spec.valid_from: eff_col})
        boundary_cols = [
            c for c in [spec.valid_to, spec.deleted_at] if c in ops.columns(existing_events)
        ]
        existing_events = ops.drop(existing_events, boundary_cols)
        marker = spec.delete_marker
        if marker is not None:
            stored_tombstones = ops.stamp_col(
                ops.closure_events(affected_keys, spec), marker, True, None
            )
            existing_events = ops.union([existing_events, stored_tombstones])

        all_events = ops.union(
            [
                ops.stamp_col(existing_events, self._ORIGIN_COL, 0, None),
                ops.stamp_col(frame, self._ORIGIN_COL, 1, None),
            ]
        )
        deduped = ops.dedup_priority(all_events, entity_keys + [eff_col], self._ORIGIN_COL)
        deduped = ops.drop(deduped, [self._ORIGIN_COL])

        rebuilt = self._build_history(deduped)
        return ops.union([untouched, rebuilt])

    def _build_history(self, events: F) -> F:
        """Build LOG history vectors from an event frame, resolving tombstones.

        Tombstones take part in boundary computation as events of their own, so the
        vector before each one closes a period earlier; the tombstone rows and the
        ``delete_marker`` column are then dropped, leaving the entity without an
        open vector until its next regular event.
        """
        ops, spec = self._ops, self._spec
        marker = spec.delete_marker
        if marker is None:
            return ops.build_log_boundaries(events, spec)
        flagged = ops.fill_null(events, marker, False)
        history = ops.build_log_boundaries(flagged, spec)
        return ops.drop(ops.filter_eq(history, marker, False, None), [marker])
