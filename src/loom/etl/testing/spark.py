"""Spark testing utilities and pytest fixtures for the Loom ETL framework.

Provides :class:`SparkTestSession` — a context manager that handles Spark
configuration, Delta extension setup, and teardown.

Import :mod:`loom.etl.testing.spark` explicitly from Spark-enabled test
projects, or register it via ``pytest_plugins`` / ``pytest -p`` in the
consuming suite. The module keeps Spark-only dependencies out of import time so
non-Spark installations can remain lightweight.

Usage in ``conftest.py``::

    import pytest
    from loom.etl.testing.spark import SparkTestSession, SparkStepRunner

    @pytest.fixture(scope="session")
    def spark():
        with SparkTestSession.start(app="my-tests", parallelism=1) as session:
            yield session

    @pytest.fixture
    def step_runner(spark):
        return SparkStepRunner(spark)

Two environment variables tune where Spark finds its packages:
``LOOM_SPARK_IVY_DIR`` sets the Ivy cache directory, and ``LOOM_SPARK_OFFLINE=1``
resolves the Delta jars already present under ``~/.ivy2/jars`` instead of
fetching them from Maven.
"""

from __future__ import annotations

from collections.abc import Callable, Generator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC
from importlib import metadata
from pathlib import Path
from types import TracebackType
from typing import TYPE_CHECKING, Any

from loom.core.errors import InternalError, InvalidUse

try:
    import pytest
except ModuleNotFoundError as exc:  # pragma: no cover
    raise ModuleNotFoundError(
        "loom.etl.testing.spark defines pytest fixtures: install loom-kernel[testing]"
    ) from exc

from loom.core.config import ConfigContext
from loom.core.environment import process_variables
from loom.core.environment_variables import SPARK_IVY_DIR_VARIABLE, SPARK_OFFLINE_VARIABLE
from loom.etl.compiler import ETLCompiler
from loom.etl.declarative.source import FileSourceSpec, SourceSpec, TableSourceSpec
from loom.etl.declarative.target import TargetSpec
from loom.etl.executor import ETLExecutor
from loom.etl.testing._model_rows import ModelRows
from loom.etl.testing._result import StepResult
from loom.etl.testing._runners import SeedSchema, TempData

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


_DELTA_SPARK_JAR = "io.delta_delta-spark_2.12-"
_DELTA_STORAGE_JAR = "io.delta_delta-storage-"
_ANTLR_JAR = "org.antlr_antlr4-runtime-"


@dataclass(frozen=True, slots=True)
class _DeltaJars:
    """Configure a local session to fetch Delta jars or use Ivy's downloaded jars."""

    ivy_dir: Path | None
    is_offline: bool
    downloaded_dir: Path
    delta_version: str | None

    @classmethod
    def from_environment(cls, ivy_dir: str | Path | None = None) -> _DeltaJars:
        """Read the Ivy settings, local jar directory and installed Delta version."""
        if ivy_dir is None:
            ivy_dir = process_variables.loom_variable(SPARK_IVY_DIR_VARIABLE) or None
        is_offline = process_variables.loom_variable(SPARK_OFFLINE_VARIABLE) == "1"
        try:
            delta_version = metadata.version("delta-spark")
        except metadata.PackageNotFoundError:
            delta_version = None
        return cls(
            ivy_dir=Path(ivy_dir) if ivy_dir is not None else None,
            is_offline=is_offline,
            downloaded_dir=Path.home() / ".ivy2" / "jars",
            delta_version=delta_version,
        )

    def configure(self, builder: SparkSession.Builder) -> SparkSession.Builder:
        """Set the Ivy directory and configure local jars or Maven dependencies."""
        if self.ivy_dir is not None:
            self.ivy_dir.mkdir(parents=True, exist_ok=True)
            builder = builder.config("spark.jars.ivy", str(self.ivy_dir))
        local_jars = self.find_downloaded()
        if self.is_offline and local_jars is not None:
            return builder.config("spark.jars", ",".join(str(jar) for jar in local_jars))

        from delta import configure_spark_with_delta_pip

        return configure_spark_with_delta_pip(builder)

    def find_downloaded(self) -> tuple[Path, ...] | None:
        """Return the Spark, storage and ANTLR jars if all three are present."""
        if not self.downloaded_dir.exists():
            return None

        delta_spark = self._pick(_DELTA_SPARK_JAR, self.delta_version)
        delta_storage = self._pick(_DELTA_STORAGE_JAR, self.delta_version)
        antlr = self._pick(_ANTLR_JAR, None)
        if delta_spark is None or delta_storage is None or antlr is None:
            return None
        return (delta_spark, delta_storage, antlr)

    def _pick(self, prefix: str, version: str | None) -> Path | None:
        if version is not None:
            expected = self.downloaded_dir / f"{prefix}{version}.jar"
            if expected.exists():
                return expected

        candidates = sorted(self.downloaded_dir.glob(f"{prefix}*.jar"))
        if not candidates:
            return None
        return candidates[-1]


class SparkTestSession:
    """Context manager for a local PySpark + Delta test session.

    Handles Delta extension configuration and clean teardown.

    Use as a context manager to guarantee ``spark.stop()`` is always called::

        with SparkTestSession.start(app="etl-tests") as spark:
            df = spark.createDataFrame([(1, "a")], ["id", "label"])

    Args:
        session: Active :class:`pyspark.sql.SparkSession`.
    """

    def __init__(self, session: SparkSession) -> None:
        self._session = session

    @classmethod
    def start(
        cls,
        *,
        app: str = "loom-etl-test",
        parallelism: int = 1,
        memory: str = "1g",
        snapshot_partitions: int = 1,
        ivy_dir: str | Path | None = None,
    ) -> SparkTestSession:
        """Create and return a configured local SparkSession.

        Args:
            app:         Spark application name shown in the UI.
            parallelism: ``spark.sql.shuffle.partitions`` — keep low (1–2) for
                         unit tests to reduce overhead.
            memory:      Driver heap size string (e.g. ``"1g"``).
            snapshot_partitions: ``spark.databricks.delta.snapshotPartitions`` — the
                         number of tasks Delta uses to reconstruct a table's log
                         snapshot. Keep at 1 for test-sized tables; the Delta
                         default of 50 costs a task per partition on every read.
            ivy_dir:     Optional Ivy cache directory for Maven package
                         resolution. When omitted, uses ``LOOM_SPARK_IVY_DIR`` if set.

        Returns:
            A :class:`SparkTestSession` wrapping the active session.
        """
        from pyspark.sql import SparkSession

        builder = (
            SparkSession.builder.master("local[1]")
            .appName(app)
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config(
                "spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog",
            )
            .config("spark.driver.memory", memory)
            .config("spark.sql.shuffle.partitions", str(parallelism))
            .config("spark.databricks.delta.snapshotPartitions", str(snapshot_partitions))
        )
        session = _DeltaJars.from_environment(ivy_dir).configure(builder).getOrCreate()
        session.sparkContext.setLogLevel("ERROR")
        return cls(session)

    def __enter__(self) -> SparkSession:
        return self._session

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self._session.stop()

    @property
    def session(self) -> SparkSession:
        """The underlying :class:`pyspark.sql.SparkSession`."""
        return self._session


class _SparkCapturingWriter:
    def __init__(self) -> None:
        self.result: StepResult | None = None
        self.spec: TargetSpec | None = None

    def write(
        self,
        frame: Any,
        spec: TargetSpec,
        _params_instance: Any,
        *,
        streaming: bool = False,
        write_ctx: Any = None,
    ) -> None:
        import polars as pl

        _ = (streaming, write_ctx)
        self.spec = spec
        if frame is not None:
            records = _UtcInstants.rows_of(frame)
            self.result = StepResult(
                pl.DataFrame(records or {column: [] for column in frame.columns})
            )


class _SparkStubReader:
    def __init__(self, frames: dict[str, Any]) -> None:
        self._frames = frames

    def read(
        self,
        spec: SourceSpec,
        params_instance: Any,
        /,
    ) -> Any:
        table_ref = getattr(spec, "table_ref", None)
        key = table_ref.ref if table_ref is not None else spec.alias
        frame = self._frames[key]
        if isinstance(spec, (TableSourceSpec, FileSourceSpec)):
            from loom.etl.engines.spark._declared_read import SparkDeclaredRead

            return SparkDeclaredRead.of(spec, params_instance).apply(frame)
        return frame

    def execute_sql(self, frames: dict[str, Any], query: str, /) -> Any:
        from loom.etl.engines.spark._sql import execute_sql

        return execute_sql(frames, query)

    def is_json_decode_failure(self, error: Exception) -> bool:
        """Whether Spark rejected a document during FAILFAST JSON decoding."""
        from loom.etl.engines.spark._from_json import is_json_decode_failure

        return is_json_decode_failure(error)


class SparkStepRunner:
    """In-memory test harness for Spark :class:`~loom.etl.pipeline.ETLStep` subclasses.

    Seeds are plain Python tuples — no Spark dependency at definition time.
    Internally, each seed is converted to a ``pyspark.sql.DataFrame`` so
    ``execute()`` receives the same type as in production. Table and file
    seeds are read with their declared filters, columns, casts and JSON decodes.

    No Delta I/O — reads and writes are captured in memory.

    Example::

        def test_aggregate(loom_spark_runner):
            loom_spark_runner.seed("raw.orders", [(1, 10.0)], ["id", "amount"])
            result = loom_spark_runner.run(AggregateStep, NoParams())
            result.assert_count(1)
            result.show()
    """

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._seeds: dict[str, tuple[list[tuple[Any, ...]], Any]] = {}
        self._writer = _SparkCapturingWriter()
        self._config_context: ConfigContext | None = None

    def seed(
        self,
        ref: str,
        data: list[tuple[Any, ...]],
        columns: list[str],
        *,
        schema: SeedSchema | None = None,
    ) -> SparkStepRunner:
        """Register raw rows as stored before filtering, selection, casting and decoding.

        For table and file seeds, include every model or schema column (or the
        ``columns()`` selection), plus any columns used by ``where()``. Provide
        JSON text for ``parse_json()`` columns. Only rows matching ``where()``
        reach the step.

        Args:
            ref:     Logical table reference or the step's source alias for a file.
            data:    Row data as a list of tuples.
            columns: Column names aligned with the tuple positions.
            schema:  Typed seeds are not supported on Spark yet; must be ``None``.

        Returns:
            ``self`` for fluent chaining.

        Raises:
            NotImplementedError: When *schema* is given.
        """
        if schema is not None:
            raise NotImplementedError(
                "SparkStepRunner does not support typed seeds (schema=) yet; use PolarsStepRunner."
            )
        self._seeds[ref] = (list(data), list(columns))
        return self

    def seed_rows(self, *instances: Any) -> SparkStepRunner:
        """Seed the table of each model with its instances, typed by the model.

        Instances are grouped by model class and registered under the model's
        ``__tablename__`` with the model's lake types as Spark types.

        Args:
            *instances: Model instances, usually built with ``loom.testing.make``.

        Returns:
            ``self`` for fluent chaining.

        Raises:
            InvalidValue: When two instances of a model share a conflict key.
        """
        from loom.etl.engines.spark.dtype import frame_type_to_spark

        for seed in ModelRows.seeds_of(instances):
            self._seeds[seed.table.name] = (
                list(seed.values),
                frame_type_to_spark(seed.table.struct_type),
            )
        return self

    def seed_temp(
        self,
        name: str | StepResult,
        data: TempData | None = None,
        columns: Sequence[str] | None = None,
        *,
        schema: SeedSchema | None = None,
    ) -> SparkStepRunner:
        """Not supported on Spark yet: temps are only seeded by :class:`PolarsStepRunner`.

        Raises:
            NotImplementedError: Always.
        """
        _ = (name, data, columns, schema)
        raise NotImplementedError(
            "SparkStepRunner does not support seed_temp() yet; "
            "test FromTemp/IntoTemp steps with PolarsStepRunner."
        )

    def with_config(self, values: Mapping[str, Any]) -> SparkStepRunner:
        """Set the config the step's ``FromConfig`` values resolve from.

        Keys are validated when :meth:`run` compiles the step, exactly as the
        runner does, so a fake token exercises the production path.

        Args:
            values: Config mapping, e.g. ``{"respondio": {"api_token": "fake"}}``.

        Returns:
            ``self`` for fluent chaining.
        """
        self._config_context = ConfigContext.from_dict(values)
        return self

    def run(self, step_cls: type[Any], params: Any) -> StepResult:
        """Compile and execute *step_cls* against the seeded tables.

        Args:
            step_cls: :class:`~loom.etl.pipeline.ETLStep` subclass to execute.
            params:   Concrete params instance for this run.

        Returns:
            :class:`~loom.etl.testing._result.StepResult` for assertions.

        Raises:
            KeyError:     When a source table was not seeded.
            ETLCompilationError: When a ``FromConfig`` key is not in
                :meth:`with_config`.
            InternalError: When the step produced no output.
        """
        frames = {
            ref: self._spark.createDataFrame(data, columns)
            for ref, (data, columns) in self._seeds.items()
        }
        plan = ETLCompiler(config_context=self._config_context).compile_step(step_cls)
        self._writer = _SparkCapturingWriter()
        ETLExecutor(
            _SparkStubReader(frames), self._writer, config_context=self._config_context
        ).run_step(plan, params)
        result = self._writer.result
        if result is None:
            raise InternalError("Step produced no output — check that target is declared.")
        return result

    @property
    def target_spec(self) -> TargetSpec:
        """Target spec from the last :meth:`run` call.

        Raises:
            InvalidUse: When :meth:`run` has not been called yet.
        """
        if self._writer.spec is None:
            raise InvalidUse("No spec — call run() first.")
        return self._writer.spec


@pytest.fixture(scope="session")
def loom_spark_session() -> Generator[SparkSession, None, None]:
    """Local SparkSession with Delta Lake extensions.

    Scoped to the test session to amortise the ~5 s JVM startup cost.
    """
    with SparkTestSession.start(app="loom-etl-tests", parallelism=1) as session:
        yield session


@pytest.fixture
def loom_spark_runner(loom_spark_session: SparkSession) -> SparkStepRunner:
    """Fresh :class:`SparkStepRunner` per test — no Delta I/O, in-memory only.

    Depends on ``loom_spark_session`` — the SparkSession is scoped to the
    test session to amortise the ~5 s JVM startup cost.
    """
    return SparkStepRunner(loom_spark_session)


class _UtcInstants:
    """Reads the values of one Spark column with every ``TimestampType`` leaf as a UTC instant.

    PySpark returns a ``TimestampType`` value as a naive datetime in the process
    zone; ``TimestampNTZType`` values are wall-clock and stay naive. The Spark
    schema tells the two apart at every depth of structs, lists and maps. A column
    whose type holds no timestamp is read as it is, and ``None`` stays ``None``.
    """

    def __init__(self, spark_type: Any) -> None:
        self._convert = self._converter(spark_type)

    def __call__(self, value: Any) -> Any:
        return value if self._convert is None else self._convert(value)

    @classmethod
    def rows_of(cls, frame: Any) -> list[dict[str, Any]]:
        """The rows of the Spark *frame* as dicts, every ``TimestampType`` value a UTC instant."""
        readers = {field.name: cls(field.dataType) for field in frame.schema.fields}
        return [
            {name: readers[name](value) for name, value in row.asDict(recursive=True).items()}
            for row in frame.collect()
        ]

    @classmethod
    def _converter(cls, spark_type: Any) -> Callable[[Any], Any] | None:
        match spark_type.typeName():
            case "timestamp":
                return cls._instant
            case "struct":
                return cls._struct(spark_type)
            case "array":
                return cls._array(spark_type)
            case "map":
                return cls._map(spark_type)
            case _:
                return None

    @staticmethod
    def _instant(value: Any) -> Any:
        return None if value is None else value.astimezone(UTC)

    @classmethod
    def _struct(cls, spark_type: Any) -> Callable[[Any], Any] | None:
        fields = {field.name: cls._converter(field.dataType) for field in spark_type.fields}
        if not any(fields.values()):
            return None
        return lambda value: (
            None
            if value is None
            else {
                name: value[name] if convert is None else convert(value[name])
                for name, convert in fields.items()
            }
        )

    @classmethod
    def _array(cls, spark_type: Any) -> Callable[[Any], Any] | None:
        element = cls._converter(spark_type.elementType)
        if element is None:
            return None
        return lambda value: None if value is None else [element(item) for item in value]

    @classmethod
    def _map(cls, spark_type: Any) -> Callable[[Any], Any] | None:
        entry = cls._converter(spark_type.valueType)
        if entry is None:
            return None
        return lambda value: (
            None if value is None else {key: entry(item) for key, item in value.items()}
        )
