"""Spark Parquet backend for CheckpointStore.

Internal module — not part of the public API.
"""

from __future__ import annotations

import logging
from typing import Any

from loom.core.errors import InvalidType
from loom.etl._uri import join_uri
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)

_WRITER = "loom_writer"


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

    def probe(self, name: str, base: str) -> Any | None:
        """Return a ``DataFrame`` reading *name* under *base*, or ``None`` if absent.

        Args:
            name: Logical intermediate name.
            base: Scope-level base directory path.

        Returns:
            Spark DataFrame when found; ``None`` when the path does not exist.
            The parts of several writers come together with every column. Spark
            raises when two parts give one column different types.
        """
        path = join_uri(base, name)
        frame = self._read(path)
        if frame is not None and _WRITER in frame.columns:
            frame = self._spark.read.option("mergeSchema", "true").parquet(path).drop(_WRITER)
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
        path = join_uri(base, name)
        if writer is not None:
            path = join_uri(path, f"{_WRITER}={writer}")
        data.write.mode("overwrite").parquet(path)
        _log.debug(EtlEvent.CHECKPOINT_WRITTEN, extra={EtlKey.CHECKPOINT: name, EtlKey.URI: path})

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
            t = type(exc)
            if t.__module__.startswith("pyspark") and t.__name__ == "AnalysisException":
                return None
            raise
