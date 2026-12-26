"""What ``IntoTable.upsert`` does, the same on a Delta table and on a Postgres one."""

from __future__ import annotations

from typing import Any

import polars as pl
import pytest

from loom.core.errors import InvalidValue
from loom.core.model import BaseModel
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable, UpsertDeleteFlagError
from tests.unit.etl.models import SubEntity

from .conftest import CONTACT, REQUIRED, TICKET, UpsertStore

_UPSERT = IntoTable("ticket").upsert(keys=("id",))
_FLAGGED = IntoTable("ticket").upsert(keys=("id",), delete_flag="gone")
_SEEDED = (
    {"id": 1, "status": "old", "notes": "first"},
    {"id": 2, "status": "open", "notes": "second"},
)


class _Contact(BaseModel):
    __tablename__ = "contact"
    contact_id: int
    profile: SubEntity


class TestUpsertContract:
    @staticmethod
    def _batch(*rows: tuple[int, str | None, str | None, bool | None]) -> pl.LazyFrame:
        schema = {"id": pl.Int64, "status": pl.String, "notes": pl.String, "gone": pl.Boolean}
        return pl.LazyFrame(rows, schema=schema, orient="row")

    @pytest.mark.parametrize(
        ("target", "batch", "expected"),
        [
            pytest.param(
                _UPSERT,
                pl.LazyFrame({"id": [2, 3], "status": ["done", "new"], "notes": ["b", "c"]}),
                [(1, "old", "first"), (2, "done", "b"), (3, "new", "c")],
                id="updates-matches-inserts-the-rest",
            ),
            pytest.param(
                _UPSERT,
                pl.LazyFrame({"id": [2, 3], "status": ["done", "new"]}),
                [(1, "old", "first"), (2, "done", "second"), (3, "new", None)],
                id="absent-column",
            ),
            pytest.param(
                _FLAGGED,
                pl.LazyFrame({"id": [1, 2], "status": ["x", "done"], "gone": [True, False]}),
                [(2, "done", "second")],
                id="absent-column-with-a-flag",
            ),
            pytest.param(
                IntoTable("ticket").upsert(keys=("id",), never_update=("notes",)),
                pl.LazyFrame({"id": [1], "status": ["done"], "notes": ["changed"]}),
                [(1, "done", "first"), (2, "open", "second")],
                id="never-update",
            ),
            pytest.param(
                IntoTable("ticket").upsert(keys=("id",), update_only=("status",)),
                pl.LazyFrame({"id": [1], "status": ["done"], "notes": ["changed"]}),
                [(1, "done", "first"), (2, "open", "second")],
                id="update-only",
            ),
            pytest.param(
                _FLAGGED,
                _batch((3, "new", "c", False)),
                [(1, "old", "first"), (2, "open", "second"), (3, "new", "c")],
                id="unflagged-unmatched",
            ),
            pytest.param(
                _FLAGGED,
                _batch((2, "ignored", None, True)),
                [(1, "old", "first")],
                id="flagged-match",
            ),
            pytest.param(
                _FLAGGED,
                _batch((9, "nope", None, True)),
                [(1, "old", "first"), (2, "open", "second")],
                id="flagged-unmatched",
            ),
            pytest.param(
                _FLAGGED,
                _batch((1, "edited", "a", None), (3, "created", "c", None)),
                [(1, "edited", "a"), (2, "open", "second"), (3, "created", "c")],
                id="null-flag-is-false",
            ),
            pytest.param(
                _FLAGGED,
                _batch(
                    (1, "edited", "a", False),
                    (2, "x", None, True),
                    (3, "new", "c", False),
                    (4, "x", None, True),
                ),
                [(1, "edited", "a"), (3, "new", "c")],
                id="mixed-batch",
            ),
        ],
    )
    def test_writes_the_rows(
        self,
        store: UpsertStore,
        target: IntoTable,
        batch: pl.LazyFrame,
        expected: list[tuple[Any, ...]],
    ) -> None:
        store.create(TICKET, *_SEEDED)

        store.write(target, batch)

        assert store.rows(FromTable("ticket")).rows() == expected

    def test_a_rerun_of_a_flagged_batch_leaves_the_same_rows(self, store: UpsertStore) -> None:
        store.create(TICKET, *_SEEDED)
        batch = self._batch(
            (1, "edited", "a", False), (2, "x", None, True), (4, "created", "d", False)
        )
        store.write(_FLAGGED, batch)

        store.write(_FLAGGED, batch)

        assert store.rows(FromTable("ticket")).rows() == [
            (1, "edited", "a"),
            (4, "created", "d"),
        ]

    def test_update_only_refuses_a_column_the_frame_lacks(self, store: UpsertStore) -> None:
        store.create(TICKET, *_SEEDED)
        target = IntoTable("ticket").upsert(keys=("id",), update_only=("notes",))
        batch = pl.LazyFrame({"id": [1]})

        with pytest.raises(InvalidValue, match="update_only names notes"):
            store.write(target, batch)

    def test_a_flag_named_like_a_target_column_is_refused(self, store: UpsertStore) -> None:
        store.create(TICKET, *_SEEDED)
        target = IntoTable("ticket").upsert(keys=("id",), delete_flag="notes")

        with pytest.raises(UpsertDeleteFlagError, match="is also a column of the target table"):
            store.write(target, pl.LazyFrame({"id": [1], "notes": [True]}))

        assert store.rows(FromTable("ticket")).rows()[0] == (1, "old", "first")

    def test_a_key_repeated_flagged_and_unflagged_fails_and_changes_nothing(
        self, store: UpsertStore
    ) -> None:
        store.create(TICKET, *_SEEDED)
        batch = self._batch((1, "x", None, True), (1, "y", None, False))

        with pytest.raises(store.repeated_key):
            store.write(_FLAGGED, batch)

        assert store.rows(FromTable("ticket")).rows()[0] == (1, "old", "first")

    def test_a_flagged_row_may_carry_nulls_in_not_null_columns(self, store: UpsertStore) -> None:
        store.create(REQUIRED, {"id": 1, "status": "a"}, {"id": 2, "status": "b"})
        target = IntoTable("required").upsert(keys=("id",), delete_flag="gone")

        store.write(target, self._batch((1, None, None, True), (3, "c", None, False)).drop("notes"))

        assert store.rows(FromTable("required")).rows() == [(2, "b"), (3, "c")]

    def test_strict_never_computes_a_column_the_table_lacks(self, store: UpsertStore) -> None:
        store.create(TICKET, *_SEEDED)
        batch = self._batch((1, "x", None, True), (3, "c", "n", False)).with_columns(
            extra=pl.col("status").cast(pl.Int64)
        )

        store.write(_FLAGGED, batch)

        assert store.rows(FromTable("ticket")).rows() == [
            (2, "open", "second"),
            (3, "c", "n"),
        ]

    def test_json_text_is_decoded_for_a_model_column(self, store: UpsertStore) -> None:
        store.create(CONTACT, {"contact_id": 1, "profile": {"street": "Main", "zip_code": "28001"}})
        target = IntoTable(_Contact).upsert(keys=("contact_id",), delete_flag="gone")
        batch = pl.LazyFrame(
            {"contact_id": [1], "profile": ['{"street": "Side"}'], "gone": [False]}
        )

        store.write(target, batch)

        rows = store.rows(FromTable(_Contact))
        assert rows["profile"].to_list() == [{"street": "Side", "zip_code": None}]
