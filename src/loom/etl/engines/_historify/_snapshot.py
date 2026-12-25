"""SNAPSHOT mode SCD Type 2 algorithm."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Self, TypeVar, cast, override

from loom.etl.declarative.expr._params import ParamExpr
from loom.etl.declarative.target._history import (
    HistorifyRepairReport,
    HistorifySpec,
    HistorifyTemporalConflictError,
)
from loom.etl.engines._historify._common import prev_period_value
from loom.etl.engines._historify._ops import HistorifyOps
from loom.etl.engines._historify._transform import HistoryTransform

if TYPE_CHECKING:
    from _typeshed import SupportsRichComparison

F = TypeVar("F")


class SnapshotHistory(HistoryTransform[F]):
    """History rebuilt from a full snapshot of the entities at one effective date.

    Args:
        ops:            Backend-specific frame operations.
        spec:           Compiled HistorifySpec.
        effective_date: Resolved effective date of the snapshot.
    """

    def __init__(self, ops: HistorifyOps[F], spec: HistorifySpec, effective_date: Any) -> None:
        super().__init__(ops, spec)
        self._effective_date = effective_date

    @classmethod
    @override
    def from_spec(cls, ops: HistorifyOps[F], spec: HistorifySpec, params_instance: object) -> Self:
        """Build the transform, resolving a ``ParamExpr`` effective date from the params."""
        effective_date = spec.effective_date
        if isinstance(effective_date, ParamExpr):
            return cls(ops, spec, effective_date.resolve(params_instance))
        return cls(ops, spec, effective_date)

    @property
    def effective_date(self) -> Any:
        """The resolved effective date of the snapshot."""
        return self._effective_date

    @override
    def _unique_key(self, frame: F) -> list[str]:
        return self._join_key(frame)

    @override
    def _first_run(self, frame: F) -> F:
        return self._ops.ensure_soft_delete_col(self._open_rows(frame), self._spec)

    @override
    def _merge(self, frame: F, existing: F) -> tuple[F, HistorifyRepairReport | None]:
        self._check_temporal_conflict(existing)
        report = self._rewind_report(existing)
        return self._classify(frame, existing), report

    def _open_rows(self, frame: F) -> F:
        """Stamp ``frame`` as vectors opening at the effective date."""
        ops, spec = self._ops, self._spec
        dtype = ops.history_dtype(spec)
        return ops.stamp_col(
            ops.stamp_col(frame, spec.valid_from, self._effective_date, dtype),
            spec.valid_to,
            None,
            dtype,
        )

    def _check_temporal_conflict(self, existing: F) -> None:
        """Raise if future-open records exist and re-weave is disabled."""
        if self._spec.allow_temporal_rerun:
            return
        min_conflict = self._ops.temporal_conflict_min_date(
            existing, self._spec, self._effective_date
        )
        if min_conflict is None:
            return
        raise HistorifyTemporalConflictError(min_conflict, self._effective_date)

    def _rewind_report(self, existing: F) -> HistorifyRepairReport | None:
        """Report the strictly-future rows a temporal rerun rewinds.

        Returns:
            The repair report, or ``None`` when temporal reruns are disabled or
            no row has ``valid_from`` strictly after the effective date.
        """
        if not self._spec.allow_temporal_rerun:
            return None
        future_rows = self._ops.collect_future_rows(existing, self._spec, self._effective_date)
        if not future_rows:
            return None
        date_values = cast("set[SupportsRichComparison]", {row[-1] for row in future_rows})
        dates = tuple(sorted(date_values))
        warning = (
            f"Temporal rerun at {self._effective_date} rewound {len(future_rows)} future row(s) "
            f"with valid_from between {dates[0]} and {dates[-1]}; "
            "downstream loads for those dates require a rerun."
        )
        return HistorifyRepairReport(
            affected_keys=frozenset(row[:-1] for row in future_rows),
            dates_requiring_rerun=dates,
            warnings=(warning,),
        )

    def _classify(self, incoming: F, existing: F) -> F:
        """Apply SNAPSHOT SCD2 classification.

        Partitions open existing rows into four disjoint sets:

        * Unchanged — exact match in incoming by full join key → keep open.
        * Changed   — entity key in incoming, tracked values differ → always close.
        * Absent    — entity key not in incoming at all → apply delete policy.
        * New       — in incoming, not in open existing by join key → insert open.

        The delete policy governs only the **absent** set.  Changed rows are always
        closed regardless of policy: the new snapshot provides explicit replacement
        state for the entity, so the old version is definitively superseded — it
        should not remain open alongside the new one regardless of IGNORE semantics.

        Closed historical rows are always preserved unchanged.
        """
        ops, spec = self._ops, self._spec
        join_key = self._join_key(incoming)
        existing = ops.rewind_to(existing, spec, self._effective_date)

        entity_key = list(spec.keys)
        open_existing = ops.filter_null(existing, spec.valid_to)
        closed_existing = ops.filter_not_null(existing, spec.valid_to)

        dtype = ops.history_dtype(spec)
        prev = prev_period_value(self._effective_date, spec)

        new_rows = self._open_rows(ops.anti_join(incoming, open_existing, join_key))

        unchanged = ops.semi_join(open_existing, incoming, join_key)
        if spec.overwrite:
            unchanged = ops.apply_overwrite_cols(unchanged, incoming, join_key, spec.overwrite)

        present_open = ops.semi_join(open_existing, incoming, entity_key)
        changed_old = ops.anti_join(present_open, incoming, join_key)
        changed_old_closed = ops.stamp_col(changed_old, spec.valid_to, prev, dtype)

        absent = ops.anti_join(open_existing, incoming, entity_key)
        closed_absent = ops.apply_delete_policy(absent, spec, self._effective_date)

        result = ops.union(
            [closed_existing, unchanged, changed_old_closed, closed_absent, new_rows]
        )
        return ops.ensure_soft_delete_col(result, spec)
