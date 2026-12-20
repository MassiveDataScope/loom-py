"""Unit tests for the Polars dtype of a frame type."""

from __future__ import annotations

import polars as pl
import pytest

from loom.etl.engines.polars._dtype import frame_type_to_polars
from loom.etl.schema import (
    ArrayType,
    CategoricalType,
    DatetimeType,
    DecimalType,
    DurationType,
    EnumType,
    FrameType,
    ListType,
    LoomDtype,
    StructField,
    StructType,
)
from tests.unit.etl.engines.stored_polars_types import polars_to_frame_type
from tests.unit.etl.models import LAKE_FRAME_TYPES


class TestFrameTypeToPolars:
    def test_frame_type_to_polars_recurses_nested_structures(self) -> None:
        result = frame_type_to_polars(
            StructType(
                fields=(
                    StructField("id", LoomDtype.INT64),
                    StructField("tags", ListType(LoomDtype.UTF8)),
                )
            )
        )

        assert result == pl.Struct(
            [pl.Field("id", pl.Int64()), pl.Field("tags", pl.List(pl.String()))]
        )

    @pytest.mark.parametrize(
        ("frame_type", "polars_dtype"),
        [
            (LoomDtype.INT64, pl.Int64()),
            (LoomDtype.UTF8, pl.String()),
            (LoomDtype.BOOLEAN, pl.Boolean()),
            (ArrayType(LoomDtype.FLOAT64, 2), pl.Array(pl.Float64(), 2)),
            (DecimalType(10), pl.Decimal(10, 0)),
            (DatetimeType("bad", "UTC"), pl.Datetime("us", "UTC")),
            (DurationType("bad"), pl.Duration("us")),
            (CategoricalType(), pl.Categorical()),
            (EnumType(("x", "y")), pl.Enum(["x", "y"])),
        ],
    )
    def test_frame_type_to_polars_handles_leaf_types(
        self,
        frame_type: object,
        polars_dtype: pl.DataType,
    ) -> None:
        assert frame_type_to_polars(frame_type) == polars_dtype  # type: ignore[arg-type]

    @pytest.mark.parametrize("frame_type", [LoomDtype.LIST, LoomDtype.ARRAY, LoomDtype.STRUCT])
    def test_a_coarse_structural_dtype_requires_a_rich_type(self, frame_type: LoomDtype) -> None:
        with pytest.raises(TypeError, match="structural type"):
            frame_type_to_polars(frame_type)

    def test_frame_type_to_polars_rejects_unknown_type(self) -> None:
        with pytest.raises(TypeError, match="Unknown FrameType"):
            frame_type_to_polars(object())  # type: ignore[arg-type]


class TestPolarsRoundTrip:
    @pytest.mark.parametrize("frame_type", LAKE_FRAME_TYPES.values(), ids=list(LAKE_FRAME_TYPES))
    def test_a_frame_type_survives_the_trip_through_polars(self, frame_type: FrameType) -> None:
        assert polars_to_frame_type(frame_type_to_polars(frame_type)) == frame_type
