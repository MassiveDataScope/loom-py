"""Spark SQL over frames supplied by the step executor."""

from pyspark.sql import DataFrame

from loom.core.errors import InvalidValue


def execute_sql(frames: dict[str, DataFrame], query: str) -> DataFrame:
    """Execute SQL query against temporary views created from Spark frames."""
    first = next(iter(frames.values()), None)
    if first is None:
        raise InvalidValue("StepSQL requires at least one source frame.")

    isolated = first.sparkSession.newSession()
    for name, frame in frames.items():
        isolated.createDataFrame(frame.rdd, frame.schema).createOrReplaceTempView(name)
    return isolated.sql(query)
