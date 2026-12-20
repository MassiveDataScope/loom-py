"""Spark Parquet backend for CheckpointStore.

Internal module — not part of the public API.
"""

from __future__ import annotations

import functools
import logging
from collections.abc import Sequence
from typing import Any

from loom.core.errors import InvalidType
from loom.etl._uri import join_uri
from loom.etl.checkpoint._fan_in import FanInColumns
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)


class SparkCheckpointIO:
    """PySpark Parquet backend for :class:`~loom.etl.checkpoint.CheckpointStore`.

    Writes Spark DataFrames as Parquet directories via ``df.write.parquet()``
    and reads them back via ``spark.read.parquet()``.  Cuts the lineage DAG;
    Photon-optimised.  Avoids competing with the shuffle memory pool that
    ``df.cache()`` would enter.

    Args:
        spark: Active :class:`pyspark.sql.SparkSession`.
    """

    def __init__(self, spark: Any) -> None:
        self._spark = spark

    def probe(self, name: str, base: str, *, writer: str | None) -> Any | None:
        """Return a ``DataFrame`` reading *name* under *base*, or ``None`` if absent.

        Args:
            name: Logical intermediate name.
            base: Scope-level base directory path.
            writer: The fan-in step whose part to read; ``None`` reads the whole.

        Returns:
            Spark DataFrame when found; ``None`` when the path does not exist.
        """
        path = self._path(name, base, writer)
        frame = self._read(path)
        event = EtlEvent.CHECKPOINT_MISSED if frame is None else EtlEvent.CHECKPOINT_HIT
        _log.info(event, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: path})
        return frame

    def write(self, name: str, base: str, data: Any, *, writer: str | None) -> None:
        """Write *data* as a Parquet directory under *base*.

        Args:
            name:   Logical intermediate name.
            base:   Scope-level base directory path.
            data:   ``pyspark.sql.DataFrame`` to materialise.
            writer: The fan-in step whose part this is; it replaces only the
                    part that step left before.  ``None`` replaces everything.

        Raises:
            InvalidType: When *data* is not a ``pyspark.sql.DataFrame``.
        """
        if not self._is_dataframe(data):
            raise InvalidType(
                f"Spark backend expects pyspark.sql.DataFrame, got {type(data).__qualname__!r}. "
                "Verify that CheckpointStore was constructed with a SparkSession."
            )
        path = self._path(name, base, writer)
        data.write.mode("overwrite").parquet(path)
        _log.debug(EtlEvent.CHECKPOINT_WRITTEN, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: path})

    def union(self, name: str, parts: Sequence[Any]) -> Any:
        """Every row of *parts* with every column, null in the rows of a part without it.

        Raises:
            InvalidType: When two parts give one column different types, also ``int``
                and ``bigint``, or Spark reads two of their columns as one, such as
                ``ID`` and ``id``.
        """
        schemas = [{field.name: field.dataType for field in part.schema} for part in parts]
        FanInColumns(name, schemas).require_agreement()
        given = list(dict.fromkeys(column for schema in schemas for column in schema))
        joined = InvalidType(
            f"The writers of IntoTemp({name!r}) give the columns {given}, and Spark reads two "
            "of them as one. Give each column one spelling in every step."
        )
        try:
            rows = functools.reduce(
                lambda rows, part: rows.unionByName(part, allowMissingColumns=True), parts
            )
        except Exception as exc:
            if not self._is_analysis_error(exc):
                raise
            raise joined from exc
        if len(rows.columns) < len(given):
            raise joined
        return rows

    @staticmethod
    def _path(name: str, base: str, writer: str | None) -> str:
        """The folder of the part of *writer*, or of the whole intermediate."""
        return join_uri(base, name) if writer is None else join_uri(base, name, writer)

    @staticmethod
    def _is_dataframe(obj: Any) -> bool:
        """Return ``True`` when *obj* is a ``pyspark.sql.DataFrame``."""
        t = type(obj)
        return "pyspark" in t.__module__ and t.__name__ == "DataFrame"

    def _read(self, path: str) -> Any | None:
        """Read a Parquet path; return ``None`` when the path does not exist.

        Catches ``pyspark.sql.utils.AnalysisException`` only — the specific Spark
        exception for missing paths and unresolvable table references.  Checked by
        module prefix and class name to avoid importing pyspark at module level
        (optional dependency).  Any other exception is re-raised.

        Args:
            path: Parquet directory path to read.

        Returns:
            Spark DataFrame when the path exists; ``None`` on ``AnalysisException``.
        """
        try:
            return self._spark.read.parquet(path)
        except Exception as exc:
            if self._is_analysis_error(exc):
                return None
            raise

    @staticmethod
    def _is_analysis_error(exc: Exception) -> bool:
        """Whether Spark refused the plan; by name, as pyspark is an optional dependency."""
        t = type(exc)
        return t.__module__.startswith("pyspark") and t.__name__ == "AnalysisException"
