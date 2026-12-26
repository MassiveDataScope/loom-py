"""Polars Delta UPSERT with an optional delete flag.

Requires polars and deltalake. The module is skipped when either is absent
(see conftest.py).
"""

from __future__ import annotations

import logging
from dataclasses import replace
from typing import Any

import polars as pl
import pyarrow as pa
import pytest
from deltalake import DeltaTable
from deltalake.exceptions import DeltaError
from deltalake.table import TableMerger

from loom.core.model import BaseModel
from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import IntoTable, UpsertDeleteFlagError, UpsertSpec
from loom.etl.event import ETLEvent
from loom.etl.schema._schema import SchemaNotFoundError
from loom.etl.storage._config import MissingTablePolicy
from tests.helpers.loggers import CapturedLog
from tests.unit.etl.doubles import UPSERT
from tests.unit.etl.engines.doubles import LakeFolder
from tests.unit.etl.models import SubEntity

_FLAG = "_deleted"
_REF = "test.orders"


_FLAGGED = replace(UPSERT, table_ref=TableRef(_REF), delete_flag=_FLAG)
"""An upsert into ``test.orders`` that deletes rows flagged in ``_deleted``."""


def _frame(
    ids: list[int],
    status: list[str],
    deleted: list[bool | None],
) -> pl.LazyFrame:
    return pl.DataFrame(
        {"id": ids, "status": status, _FLAG: deleted},
        schema={"id": pl.Int64, "status": pl.String, _FLAG: pl.Boolean},
    ).lazy()


def _sorted(frame: pl.DataFrame) -> pl.DataFrame:
    return frame.sort("id")


class _Contact(BaseModel):
    __tablename__ = "test.contacts"
    contact_id: int
    profile: SubEntity


class TestUpsertWithoutDeleteFlag:
    def _upsert_without_flag(self, lake_folder: LakeFolder) -> None:
        """Upsert ids 2 and 3 into a table holding ids 1 and 2, with no delete flag."""
        lake_folder.seed(_REF, pl.DataFrame({"id": [1, 2], "status": ["pending", "pending"]}))
        batch = pl.LazyFrame({"id": [2, 3], "status": ["done", "new"]})
        lake_folder.writer().write(batch, replace(_FLAGGED, delete_flag=None), None)

    def test_upsert_without_delete_flag_writes_the_upserted_rows(
        self, lake_folder: LakeFolder
    ) -> None:
        self._upsert_without_flag(lake_folder)

        result = _sorted(lake_folder.rows(_REF))
        assert result.rows() == [(1, "pending"), (2, "done"), (3, "new")]

    def test_upsert_without_delete_flag_keeps_merge_clauses(
        self, lake_folder: LakeFolder, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[tuple[str, dict[str, Any]]] = []

        def _wrap(name: str, original: Any) -> Any:
            def _recorded(self: Any, *args: Any, **kwargs: Any) -> Any:
                calls.append((name, kwargs))
                return original(self, *args, **kwargs)

            return _recorded

        monkeypatch.setattr(
            TableMerger,
            "when_matched_update",
            _wrap("when_matched_update", TableMerger.when_matched_update),
        )
        monkeypatch.setattr(
            TableMerger,
            "when_matched_delete",
            _wrap("when_matched_delete", TableMerger.when_matched_delete),
        )
        monkeypatch.setattr(
            TableMerger,
            "when_not_matched_insert",
            _wrap("when_not_matched_insert", TableMerger.when_not_matched_insert),
        )
        original_merge = DeltaTable.merge

        def _recorded_merge(self: DeltaTable, *args: Any, **kwargs: Any) -> Any:
            calls.append(("merge", kwargs))
            return original_merge(self, *args, **kwargs)

        monkeypatch.setattr(DeltaTable, "merge", _recorded_merge)

        self._upsert_without_flag(lake_folder)

        assert [name for name, _ in calls] == [
            "merge",
            "when_matched_update",
            "when_not_matched_insert",
        ]
        assert calls[0][1]["predicate"] == 't."id" = s."id"'
        assert calls[0][1]["source_alias"] == "s"
        assert calls[0][1]["target_alias"] == "t"
        assert calls[1][1] == {"updates": {'"status"': 's."status"'}, "predicate": None}
        assert calls[2][1] == {
            "updates": {'"id"': 's."id"', '"status"': 's."status"'},
            "predicate": None,
        }


class TestUpsertDeleteFlagOnExistingRows:
    def test_upsert_delete_flag_inserts_an_unmatched_row(self, lake_folder: LakeFolder) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1], "status": ["keep"]}))
        lake_folder.writer().write(
            _frame([2], ["fresh"], [False]),
            _FLAGGED,
            None,
        )

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [1, 2]
        assert result["status"].to_list() == ["keep", "fresh"]
        assert result.columns == ["id", "status"]

    def test_upsert_delete_flag_updates_a_matched_row(self, lake_folder: LakeFolder) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1], "status": ["old"]}))
        lake_folder.writer().write(
            _frame([1], ["new"], [False]),
            _FLAGGED,
            None,
        )

        result = lake_folder.rows(_REF)
        assert result["id"].to_list() == [1]
        assert result["status"].to_list() == ["new"]
        assert result.columns == ["id", "status"]

    def test_upsert_delete_flag_deletes_a_matched_flagged_row(
        self, lake_folder: LakeFolder
    ) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1, 2], "status": ["keep", "gone"]}))
        lake_folder.writer().write(
            _frame([2], ["ignored"], [True]),
            _FLAGGED,
            None,
        )

        result = lake_folder.rows(_REF)
        assert result["id"].to_list() == [1]
        assert result["status"].to_list() == ["keep"]

    def test_upsert_delete_flag_does_not_insert_an_unmatched_flagged_row(
        self, lake_folder: LakeFolder
    ) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1], "status": ["keep"]}))
        lake_folder.writer().write(
            _frame([9], ["nope"], [True]),
            _FLAGGED,
            None,
        )

        result = lake_folder.rows(_REF)
        assert result["id"].to_list() == [1]
        assert result["status"].to_list() == ["keep"]
        assert _FLAG not in result.columns

    def test_upsert_delete_flag_treats_null_as_false(self, lake_folder: LakeFolder) -> None:
        """A null flag updates a match and inserts a non-match."""
        lake_folder.seed(_REF, pl.DataFrame({"id": [1], "status": ["old"]}))
        lake_folder.writer().write(
            _frame([1, 2], ["edited", "created"], [None, None]),
            _FLAGGED,
            None,
        )

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [1, 2]
        assert result["status"].to_list() == ["edited", "created"]

    def test_upsert_delete_flag_mixed_batch_applies_insert_update_and_delete(
        self, lake_folder: LakeFolder
    ) -> None:
        lake_folder.seed(
            _REF,
            pl.DataFrame({"id": [1, 2, 3], "status": ["old", "gone", "untouched"]}),
        )
        lake_folder.writer().write(
            _frame(
                [1, 2, 4, 5],
                ["edited", "ignored", "created", "skipped"],
                [False, True, False, True],
            ),
            _FLAGGED,
            None,
        )

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [1, 3, 4]
        assert result["status"].to_list() == ["edited", "untouched", "created"]
        assert result.columns == ["id", "status"]

    def test_upsert_delete_flag_is_idempotent(self, lake_folder: LakeFolder) -> None:
        lake_folder.seed(
            _REF,
            pl.DataFrame({"id": [1, 2], "status": ["old", "gone"]}),
        )
        batch = _frame([1, 2, 4], ["edited", "ignored", "created"], [False, True, False])
        writer = lake_folder.writer()
        writer.write(batch, _FLAGGED, None)
        first = _sorted(lake_folder.rows(_REF))
        writer.write(batch, _FLAGGED, None)
        second = _sorted(lake_folder.rows(_REF))

        assert first.equals(second)
        assert second["id"].to_list() == [1, 4]
        assert second["status"].to_list() == ["edited", "created"]


class TestUpsertDeleteFlagFirstWrite:
    def test_upsert_delete_flag_first_write_omits_flagged_rows_and_the_column(
        self, lake_folder: LakeFolder
    ) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        writer.write(
            _frame([1, 2], ["kept", "skipped"], [False, True]),
            _FLAGGED,
            None,
        )

        result = lake_folder.rows(_REF)
        assert result["id"].to_list() == [1]
        assert result["status"].to_list() == ["kept"]
        assert result.columns == ["id", "status"]

    def test_upsert_delete_flag_is_not_written_under_evolve(self, lake_folder: LakeFolder) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1], "status": ["old"]}))
        lake_folder.writer().write(
            _frame([1], ["new"], [False]),
            replace(_FLAGGED, schema_mode=SchemaMode.EVOLVE),
            None,
        )

        result = lake_folder.rows(_REF)
        assert result.columns == ["id", "status"]
        assert result["status"].to_list() == ["new"]

    def test_upsert_delete_flag_first_write_with_every_row_flagged_creates_an_empty_table(
        self, caplog: pytest.LogCaptureFixture, lake_folder: LakeFolder
    ) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        with caplog.at_level(logging.WARNING):
            writer.write(_frame([1, 2], ["a", "b"], [True, True]), _FLAGGED, None)

        result = lake_folder.rows(_REF)
        assert result.is_empty()
        assert result.columns == ["id", "status"]
        assert ETLEvent.WRITE_PRODUCED_NO_ROWS in CapturedLog(caplog).messages

    def test_upsert_delete_flag_first_write_keeps_rows_whose_flag_is_null(
        self, lake_folder: LakeFolder
    ) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        writer.write(_frame([1, 2], ["a", "b"], [None, None]), _FLAGGED, None)

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [1, 2]
        assert result.columns == ["id", "status"]

    def test_upsert_delete_flag_first_write_partitions_the_created_table(
        self, lake_folder: LakeFolder
    ) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE)
        frame = pl.LazyFrame(
            {
                "p": ["a", "b", "b"],
                "id": [1, 2, 3],
                "status": ["x", "y", "z"],
                _FLAG: [False, True, False],
            }
        )
        writer.write(frame, replace(_FLAGGED, declared_keys=("p", "id"), partitions=("p",)), None)

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [1, 3]
        assert _FLAG not in result.columns
        assert lake_folder.partition_columns(_REF) == ["p"]

    def test_upsert_delete_flag_first_write_under_strict_refuses_to_create(
        self, lake_folder: LakeFolder
    ) -> None:
        writer = lake_folder.writer(missing_table_policy=MissingTablePolicy.SCHEMA_MODE)
        with pytest.raises(SchemaNotFoundError):
            writer.write(_frame([1], ["a"], [False]), _FLAGGED, None)

        assert not lake_folder.table_path(TableRef(_REF)).exists()


class TestUpsertDeleteFlagPartitionMerge:
    def test_upsert_delete_flag_merges_a_partitioned_table(self, lake_folder: LakeFolder) -> None:
        lake_folder.seed(
            _REF,
            pl.DataFrame({"p": ["a", "a", "b"], "id": [1, 2, 3], "status": ["x", "y", "z"]}),
            partition_by=["p"],
        )
        frame = pl.LazyFrame(
            {
                "p": ["a", "a", "b", "b"],
                "id": [1, 2, 3, 4],
                "status": ["X", "gone", "Z", "new"],
                _FLAG: [False, True, None, False],
            }
        )
        lake_folder.writer().write(
            frame, replace(_FLAGGED, declared_keys=("p", "id"), partitions=("p",)), None
        )

        result = _sorted(lake_folder.rows(_REF))
        assert result.select("p", "id", "status").rows() == [
            ("a", 1, "X"),
            ("b", 3, "Z"),
            ("b", 4, "new"),
        ]
        assert lake_folder.partition_columns(_REF) == ["p"]

    def test_upsert_delete_flag_keeps_each_flag_on_its_row_after_a_reordering_plan(
        self, monkeypatch: pytest.MonkeyPatch, lake_folder: LakeFolder
    ) -> None:
        """A plan whose row order changes between runs deletes exactly the flagged keys.

        Common-subplan elimination is disabled, so two evaluations of the same
        plan would come back in different orders.
        """
        original_collect = pl.LazyFrame.collect

        def _collect_without_cse(self: pl.LazyFrame, *args: Any, **kwargs: Any) -> Any:
            kwargs["optimizations"] = pl.QueryOptFlags(comm_subplan_elim=False)
            return original_collect(self, *args, **kwargs)

        monkeypatch.setattr(pl.LazyFrame, "collect", _collect_without_cse)
        ids = list(range(600))
        lake_folder.seed(_REF, pl.DataFrame({"id": ids, "status": ["old"] * len(ids)}))
        names = pl.LazyFrame({"id": ids, "status": ["new"] * len(ids)})
        frame = (
            pl.LazyFrame({"id": ids})
            .map_batches(lambda batch: batch.sample(fraction=1.0, shuffle=True))
            .join(names, on="id")
            .group_by("id")
            .agg(pl.col("status").first())
            .with_columns((pl.col("id") % 3 == 0).alias(_FLAG))
            .with_columns(pl.col("id").cast(pl.Int32))
        )
        lake_folder.writer().write(frame, _FLAGGED, None)

        result = _sorted(lake_folder.rows(_REF))
        assert result["id"].to_list() == [i for i in ids if i % 3 != 0]
        assert set(result["status"].to_list()) == {"new"}


class TestUpsertDeleteFlagGuards:
    def test_upsert_delete_flag_named_like_a_target_column_is_refused(
        self, lake_folder: LakeFolder
    ) -> None:
        initial = pl.DataFrame({"id": [1], _FLAG: [False]})
        lake_folder.seed(_REF, initial)
        frame = pl.LazyFrame({"id": [1], _FLAG: [True]})
        with pytest.raises(UpsertDeleteFlagError, match="is also a column of the target table"):
            lake_folder.writer().write(frame, _FLAGGED, None)

        assert lake_folder.rows(_REF).equals(initial)

    def test_upsert_delete_flag_with_a_repeated_source_key_fails_the_merge(
        self, lake_folder: LakeFolder
    ) -> None:
        """Delta refuses a target row matched by two source rows, flagged or not."""
        initial = pl.DataFrame({"id": [1], "status": ["keep"]})
        lake_folder.seed(_REF, initial)
        with pytest.raises(DeltaError, match="multiple source rows"):
            lake_folder.writer().write(_frame([1, 1], ["x", "y"], [True, False]), _FLAGGED, None)

        assert lake_folder.rows(_REF).equals(initial)

    def test_upsert_delete_flag_tombstone_may_carry_nulls_in_not_null_columns(
        self,
        lake_folder: LakeFolder,
    ) -> None:
        schema = pa.schema(
            [
                pa.field("id", pa.int64(), nullable=False),
                pa.field("status", pa.string(), nullable=False),
            ]
        )
        lake_folder.seed(_REF, pa.table({"id": [1, 2], "status": ["a", "b"]}, schema=schema))
        tombstone = pl.LazyFrame(
            {"id": [1, 3], "status": [None, "c"], _FLAG: [True, False]},
            schema={"id": pl.Int64, "status": pl.String, _FLAG: pl.Boolean},
        )
        lake_folder.writer().write(tombstone, _FLAGGED, None)

        result = _sorted(lake_folder.rows(_REF))
        assert result.rows() == [(2, "b"), (3, "c")]

    @pytest.mark.parametrize("flag", ["", "   "])
    def test_upsert_delete_flag_blank_is_refused(self, flag: str, lake_folder: LakeFolder) -> None:
        initial = pl.DataFrame({"id": [1], "status": ["keep"]})
        lake_folder.seed(_REF, initial)
        with pytest.raises(UpsertDeleteFlagError, match="must name a source column"):
            lake_folder.writer().write(
                _frame([1], ["x"], [True]), replace(_FLAGGED, delete_flag=flag), None
            )

        assert lake_folder.rows(_REF).equals(initial)

    @pytest.mark.parametrize(
        ("frame", "spec", "match"),
        [
            (
                pl.LazyFrame({"id": [1], "status": ["x"]}),
                _FLAGGED,
                "missing from the source frame",
            ),
            (
                pl.LazyFrame({"id": [1], "status": ["x"], _FLAG: ["yes"]}),
                _FLAGGED,
                "must be a boolean column",
            ),
            (
                pl.LazyFrame({"id": [1], "status": ["x"]}),
                replace(_FLAGGED, delete_flag="id"),
                "conflicts with keys",
            ),
            (
                _frame([1], ["x"], [False]),
                replace(_FLAGGED, never_update=(_FLAG,)),
                "conflicts with never_update",
            ),
            (
                _frame([1], ["x"], [False]),
                replace(_FLAGGED, update_only=(_FLAG, "status")),
                "conflicts with update_only",
            ),
            (
                _frame([1], ["x"], [True]),
                replace(_FLAGGED, partitions=(_FLAG,)),
                "conflicts with partitions",
            ),
        ],
    )
    def test_upsert_delete_flag_validation_leaves_the_table_unchanged(
        self,
        frame: pl.LazyFrame,
        spec: UpsertSpec,
        match: str,
        lake_folder: LakeFolder,
    ) -> None:
        initial = pl.DataFrame({"id": [1], "status": ["keep"]})
        lake_folder.seed(_REF, initial)
        with pytest.raises(UpsertDeleteFlagError, match=match):
            lake_folder.writer().write(frame, spec, None)

        assert lake_folder.rows(_REF).equals(initial)

    def test_upsert_delete_flag_aligns_a_null_typed_source_column(
        self, lake_folder: LakeFolder
    ) -> None:
        """A source column of dtype Null is cast to the table type before the write check."""
        lake_folder.seed(_REF, pl.DataFrame({"id": [1, 2], "status": ["a", "b"]}))
        frame = pl.LazyFrame({"id": [1, 3], _FLAG: [True, False]}).with_columns(status=pl.lit(None))
        lake_folder.writer().write(frame, _FLAGGED, None)

        result = _sorted(lake_folder.rows(_REF))
        assert result.rows() == [(2, "b"), (3, None)]

    def test_upsert_delete_flag_under_strict_never_computes_a_dropped_column(
        self, lake_folder: LakeFolder
    ) -> None:
        lake_folder.seed(_REF, pl.DataFrame({"id": [1, 2], "status": ["a", "b"]}))
        frame = _frame([1, 3], ["x", "c"], [True, False]).with_columns(
            extra=pl.col("status").cast(pl.Int64)
        )

        lake_folder.writer().write(frame, _FLAGGED, None)

        assert _sorted(lake_folder.rows(_REF)).rows() == [(2, "b"), (3, "c")]

    def test_upsert_delete_flag_decodes_json_text_for_a_model_column(
        self, lake_folder: LakeFolder
    ) -> None:
        profile = {"street": "Main", "zip_code": "28001"}
        lake_folder.seed("test.contacts", pl.DataFrame({"contact_id": [1], "profile": [profile]}))
        target = IntoTable(_Contact).upsert(keys=(_Contact.c.contact_id,), delete_flag=_FLAG)
        batch = pl.LazyFrame({"contact_id": [1], "profile": ['{"street": "Side"}'], _FLAG: [False]})

        lake_folder.writer().write(batch, target._to_spec(), None)

        streets = lake_folder.rows("test.contacts")["profile"].struct.field("street")
        assert streets.to_list() == ["Side"]
