"""Pin the columns a projected document read delivers to a step."""

import polars as pl
import pytest
from polars.testing import assert_frame_equal

from loom.etl.schema._schema import ColumnSchema, LoomDtype
from loom.testing import make


class TestDocumentReaderProjection:
    def test_declared_read_shapes_only_selected_types_in_selection_order(
        self, projected_document_read
    ) -> None:
        schema = (
            make(ColumnSchema, name="amount", dtype=LoomDtype.INT32),
            make(ColumnSchema, name="status", dtype=LoomDtype.UTF8),
            make(ColumnSchema, name="order_id", dtype=LoomDtype.UTF8),
            make(ColumnSchema, name="*", dtype=LoomDtype.UTF8),
        )
        frame = projected_document_read(
            [{"amount": "7", "order_id": "o1", "*": "x"}], ("*", "order_id", "amount"), schema
        ).collect()

        assert_frame_equal(
            frame,
            pl.DataFrame(
                {"*": ["x"], "order_id": ["o1"], "amount": [7]},
                schema_overrides={"amount": pl.Int32},
            ),
        )

    def test_inferred_schema_uses_selection_order(self, projected_document_read) -> None:
        frame = projected_document_read(
            [{"amount": 7, "bonus": "x", "*": "y", "order_id": "o1"}], ("order_id", "*", "amount")
        ).collect()

        assert_frame_equal(frame, pl.DataFrame({"order_id": ["o1"], "*": ["y"], "amount": [7]}))

    @pytest.mark.parametrize(
        ("rows", "values"),
        [
            pytest.param([{}, {}], [None, None], id="absent"),
            pytest.param([], [], id="empty-source"),
        ],
    )
    def test_missing_inferred_column_is_null_string(
        self, projected_document_read, rows, values
    ) -> None:
        frame = projected_document_read(rows, ("order_id",)).collect()

        assert_frame_equal(
            frame, pl.DataFrame({"order_id": values}, schema={"order_id": pl.String})
        )

    @pytest.mark.parametrize("mode", ["capture", "error", "warn"], ids=["capture", "error", "warn"])
    def test_extra_field_policy_is_inert(self, projected_document_read, mode: str) -> None:
        schema = (make(ColumnSchema, name="order_id", dtype=LoomDtype.UTF8),)
        frame = projected_document_read(
            [{"order_id": "o1", "bonus": "x"}], ("order_id",), schema, mode
        ).collect()

        assert_frame_equal(frame, pl.DataFrame({"order_id": ["o1"]}))
