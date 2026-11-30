"""Spark decodes JSON only into a struct or an array and recognises only a FAILFAST refusal."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

pytest.importorskip("pyspark")

from py4j.protocol import Py4JJavaError  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from loom.core.errors import InvalidType  # noqa: E402
from loom.etl.engines.spark import SparkSourceReader  # noqa: E402
from loom.etl.engines.spark._from_json import json_decoded  # noqa: E402
from loom.etl.schema import JsonMismatch  # noqa: E402

_ANSI = "spark.sql.ansi.enabled"
_EXPRESSIONS = {
    "json-date": ("from_json(o, 'v date', map('mode', 'FAILFAST'))", True),
    "json-malformed": ("from_json(o, 'v int', map('mode', 'FAILFAST'))", True),
    "cast-to-int": ("cast(o as int)", False),
    "cast-to-date": ("cast(o as date)", False),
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
    def test_a_scalar_schema_is_refused_before_spark_sees_it(self) -> None:
        with pytest.raises(InvalidType, match="struct or an array"):
            json_decoded("payload", T.LongType(), JsonMismatch.FAIL)
