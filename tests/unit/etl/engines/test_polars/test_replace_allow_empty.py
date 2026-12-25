"""IntoTable(...).replace(allow_empty=False) refuses to wipe a table with an empty frame."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable

from loom.core.schema import SchemaMode
from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import EmptyReplaceError, IntoTable
from loom.etl.schema import SchemaError
from loom.etl.storage._config import MissingTablePolicy
from tests.unit.etl.engines.doubles import LakeFolder

_REF = TableRef("silver.dim_dealer")
_EMPTY = pl.DataFrame({"id": [], "name": []}, schema={"id": pl.Int64, "name": pl.String})


def _rows(path: Path) -> list[dict[str, Any]]:
    return pl.read_delta(str(path)).sort("id").to_dicts()


def _spec(*, allow_empty: bool) -> Any:
    return IntoTable(_REF).replace(allow_empty=allow_empty)._to_spec()


class TestReplaceAllowEmpty:
    def _seed(self, lake_folder: LakeFolder) -> Path:
        return lake_folder.seed(_REF.ref, pl.DataFrame({"id": [1, 2], "name": ["a", "b"]}))

    def test_an_empty_frame_leaves_the_existing_table_untouched(
        self, lake_folder: LakeFolder
    ) -> None:
        path = self._seed(lake_folder)
        version = DeltaTable(str(path)).version()

        with pytest.raises(EmptyReplaceError, match="silver.dim_dealer") as exc_info:
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                _EMPTY.lazy(), _spec(allow_empty=False), None
            )

        assert exc_info.value.table_ref == "silver.dim_dealer"
        assert DeltaTable(str(path)).version() == version
        assert _rows(path) == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]

    def test_an_empty_frame_does_not_create_a_missing_table(self, lake_folder: LakeFolder) -> None:
        with pytest.raises(EmptyReplaceError):
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                _EMPTY.lazy(), _spec(allow_empty=False), None
            )

        assert not lake_folder.table_path(_REF).exists()

    def test_rows_replace_the_table_as_usual(self, lake_folder: LakeFolder) -> None:
        path = self._seed(lake_folder)
        frame = pl.DataFrame({"id": [3], "name": ["c"]}).lazy()

        lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
            frame, _spec(allow_empty=False), None
        )

        assert _rows(path) == [{"id": 3, "name": "c"}]

    def test_by_default_an_empty_frame_still_empties_the_table(
        self, lake_folder: LakeFolder
    ) -> None:
        path = self._seed(lake_folder)

        lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
            _EMPTY.lazy(), _spec(allow_empty=True), None
        )

        assert _rows(path) == []

    def test_the_write_collects_the_frame_once(self, lake_folder: LakeFolder) -> None:
        self._seed(lake_folder)
        batches: list[int] = []

        def _count(frame: pl.DataFrame) -> pl.DataFrame:
            batches.append(frame.height)
            return frame

        counted = _EMPTY.lazy().map_batches(_count, schema=_EMPTY.schema)

        with pytest.raises(EmptyReplaceError):
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                counted, _spec(allow_empty=False), None
            )

        assert batches == [0]

    def test_a_streamed_empty_frame_leaves_the_table_untouched(
        self, lake_folder: LakeFolder
    ) -> None:
        path = self._seed(lake_folder)
        spec = IntoTable(_REF).replace(streaming=True, allow_empty=False)._to_spec()

        with pytest.raises(EmptyReplaceError):
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                _EMPTY.lazy(), spec, None, streaming=True
            )

        assert _rows(path) == [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]

    def test_an_empty_frame_does_not_overwrite_the_schema(self, lake_folder: LakeFolder) -> None:
        path = self._seed(lake_folder)
        version = DeltaTable(str(path)).version()
        spec = (
            IntoTable(_REF).replace(schema_mode=SchemaMode.OVERWRITE, allow_empty=False)._to_spec()
        )
        reshaped = pl.DataFrame({"code": []}, schema={"code": pl.String}).lazy()

        with pytest.raises(EmptyReplaceError):
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                reshaped, spec, None
            )

        assert DeltaTable(str(path)).version() == version
        assert pl.read_delta(str(path)).columns == ["id", "name"]

    def test_a_null_typed_column_is_reported_before_the_empty_frame(
        self, lake_folder: LakeFolder
    ) -> None:
        untyped = pl.DataFrame({"id": [], "name": []}).lazy()
        assert untyped.collect_schema()["name"] == pl.Null

        with pytest.raises(SchemaError, match="Null dtype"):
            lake_folder.writer(missing_table_policy=MissingTablePolicy.CREATE).write(
                untyped, _spec(allow_empty=False), None
            )

        assert not lake_folder.table_path(_REF).exists()
