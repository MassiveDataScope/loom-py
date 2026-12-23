"""Spark decodes JSON into a struct or an array and recognises only a FAILFAST refusal."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

pytest.importorskip("pyspark")

from py4j.protocol import Py4JJavaError  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from loom.core.errors import InvalidType  # noqa: E402
from loom.etl.engines.spark._from_json import json_decoded  # noqa: E402
from loom.etl.engines.spark._reader import SparkSourceReader  # noqa: E402
from loom.etl.schema import JsonMismatch  # noqa: E402

_ANSI = "spark.sql.ansi.enabled"
_EXPRESSIONS = {
    "json-date": ("from_json(o, 'v date', map('mode', 'FAILFAST'))", True),
    "json-malformed": ("from_json(o, 'v int', map('mode', 'FAILFAST'))", True),
    "cast-to-int": ("cast(o as int)", False),
    "cast-to-date": ("cast(o as date)", False),
}
_NOT_DECODABLE = {
    "string": T.StringType(),
    "decimal": T.DecimalType(10, 2),
    "map": T.MapType(T.StringType(), T.StringType()),
}


@pytest.fixture
def ansi_spark(spark: SparkSession) -> Iterator[SparkSession]:
    previous = spark.conf.get(_ANSI)
    spark.conf.set(_ANSI, "true")
    yield spark
    spark.conf.set(_ANSI, previous)


class TestSparkJsonFailure:
    @pytest.mark.parametrize(
        ("expression", "recognised"), _EXPRESSIONS.values(), ids=list(_EXPRESSIONS)
    )
    def test_a_refusal_is_recognised_only_when_from_json_raised_it(
        self,
        ansi_spark: SparkSession,
        spark_reader: SparkSourceReader,
        expression: str,
        recognised: bool,
    ) -> None:
        frame = ansi_spark.createDataFrame([('{"v": "yesterday"}',)], ["o"]).selectExpr(expression)

        with pytest.raises(Py4JJavaError) as refused:
            frame.collect()

        assert spark_reader.is_json_decode_failure(refused.value) is recognised


class TestSparkJsonDecoding:
    @pytest.mark.parametrize("schema", _NOT_DECODABLE.values(), ids=list(_NOT_DECODABLE))
    def test_a_schema_other_than_struct_or_array_is_refused(self, schema: T.DataType) -> None:
        with pytest.raises(InvalidType, match="struct or array"):
            json_decoded("o", schema, JsonMismatch.FAIL)

    def test_an_array_schema_decodes(self, spark: SparkSession) -> None:
        frame = spark.createDataFrame([("[1, 2]",)], ["o"])

        decoded = frame.select(json_decoded("o", T.ArrayType(T.LongType()), JsonMismatch.FAIL))

        assert decoded.first()[0] == [1, 2]
