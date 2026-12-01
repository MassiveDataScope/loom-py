# ETL Testing

`loom.etl.testing` provides in-memory harnesses for testing `ETLStep`
subclasses without spinning up a real catalog or writing to Delta Lake.

Test runs are isolated from the host's AWS setup and loom overrides; see
[Host isolation](../rest/testing.md#host-isolation).

## Test a single step with Polars

`PolarsStepRunner` seeds source tables as plain Python tuples, runs one step,
and returns a `StepResult` for assertions.

```python
from loom.etl.testing import PolarsStepRunner


def test_clean_orders():
    runner = PolarsStepRunner()
    runner.seed("raw.orders", [(1, 10.0), (2, -5.0)], ["id", "amount"])
    result = runner.run(CleanOrdersStep, NoParams())

    result.assert_count(1)
    result.assert_schema({"id": "Int64", "amount": "Float64"})
```

`StepResult` methods: `assert_schema`, `assert_count`, `assert_not_empty`,
`show`, `to_polars`.

### Steps that declare `FromConfig` values

`with_config` gives the runner the config a step's `FromConfig` values resolve
from, so a test passes a fake token instead of setting an environment variable.
The keys are checked when the step compiles, as `ETLRunner` does.
`SparkStepRunner` has the same method.

```python
def test_fetch_uses_the_token():
    runner = PolarsStepRunner().with_config({"respondio": {"api_token": "fake"}})
    result = runner.run(FetchMessages, DailyParams(run_date=date(2026, 9, 25)))
    result.assert_not_empty()
```

A step can also be called directly:
`FetchMessages().execute(params, api_token="fake", ...)`.

### Sources that declare `parse_json`

`PolarsStepRunner` reads seeds as the Polars reader does, so a `parse_json`
column is seeded as JSON text and reaches the step decoded. When calling
`execute()` directly, decode the frame with `decode_json_columns`, which runs
the reader's own decoding (including the normalisation of fields whose JSON
type changes between rows) on an eager or lazy frame:

```python
from loom.etl.engines.polars import decode_json_columns

events = decode_json_columns(raw_events, EnrichEvents.events.json_columns)
result = EnrichEvents().execute(params, events=events.lazy())
```

`json_columns` is the tuple of declarations on a `FromTable` or `FromFile`.

### Targets that declare `replace(allow_empty=False)`

`PolarsStepRunner` captures the step's result instead of writing it, and
`InMemoryTargetWriter` stores whatever it receives, so neither applies
`allow_empty`: an empty result passes without `EmptyReplaceError`. Test the
declaration on the compiled spec, and the guard itself with
`PolarsTargetWriter` on a temporary directory if needed:

```python
from loom.etl.compiler import ETLCompiler
from loom.etl.declarative.target import ReplaceSpec


def test_dim_dealer_refuses_an_empty_replace():
    spec = ETLCompiler().compile_step(BuildDimDealer).target_binding.spec
    assert isinstance(spec, ReplaceSpec)
    assert spec.allow_empty is False
```

## Reusable seed datasets with `ETLScenario`

`ETLScenario` stores seed data as plain tuples so the same dataset can be used
with any backend runner.

```python
from loom.etl.testing import ETLScenario

ORDERS = ETLScenario().with_table("raw.orders", [(1, 10.0), (2, 20.0)], ["id", "amount"])


def test_double_amount(loom_polars_runner):
    ORDERS.apply(loom_polars_runner)
    result = loom_polars_runner.run(DoubleAmountStep, NoParams())
    result.assert_count(2)
```

Pytest fixtures: `loom_polars_runner`. Import `loom.etl.testing.spark` or
register it explicitly in Spark-enabled suites to use `loom_spark_runner`.

## Spark integration tests

Use `SparkTestSession` for a real PySpark + Delta session:

```python
from loom.etl.testing.spark import SparkTestSession

with SparkTestSession.start() as spark:
    runner = SparkStepRunner(spark)
    runner.seed("raw.orders", [(1, 10.0)], ["id", "amount"])
    result = runner.run(CleanOrdersStep, NoParams())
    result.assert_count(1)
```

## Compile-time stubs

- `InMemoryCatalog` — in-memory catalog.
- `InMemorySourceReader` / `InMemoryTargetWriter` — in-memory I/O.
- `RecordingRunObserver` — records pipeline lifecycle events.
