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
column is seeded as JSON text and reaches the step decoded, with the reader's
own decoding (including the normalisation of fields whose JSON type changes
between rows). Test a step that reads such a source through the runner:

```python
runner = PolarsStepRunner().seed(
    "raw.events", [(1, '{"event_type": "click"}')], columns=("id", "payload")
)
result = runner.run(EnrichEvents, params)
```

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

## Check every pipeline before a deploy

`loom check --deploy` compiles every `ETLPipeline` it discovers, without
running one or opening a connection. Name the packages that hold them:

```yaml
app:
  name: shop
  packages: [pipelines]
storage:
  defaults: {table_path: {uri: s3://lake}}
```

An `execute()` parameter that matches no source, or a `columns()` name its model
does not declare, fails the check (`loom.etl.E001`) instead of the launch. The
body of `execute()` is not run, so a wrong column inside it needs a test. Each
pipeline reports its first error. A `storage` section with no pipeline
discovered is a warning (`loom.etl.W001`).

A pipeline with no `processes` is taken as a shared base, and not compiled, only
when another pipeline in `app.packages` extends it.

The values of `FromConfig` and the agents of `WithAgent` are validated at
launch. Neither the check nor the launch looks up whether the tables exist: a
missing source table fails when its step reads it.

## Spark integration tests

Use `SparkTestSession` for a real PySpark + Delta session:

```python
from loom.etl.testing.spark import SparkStepRunner, SparkTestSession

with SparkTestSession.start() as spark:
    runner = SparkStepRunner(spark)
    runner.seed("raw.orders", [(1, 10.0)], ["id", "amount"])
    result = runner.run(CleanOrdersStep, NoParams())
    result.assert_count(1)
```

The runner applies read declarations to table and file seeds in production
order. Supply raw rows as stored before filtering, selection, casting and
decoding. Seed JSON text for `parse_json()` columns and every column of the
model or declared schema (or the `columns()` selection), plus any columns used
only by `where()`. Only rows matching `where()` reach the step. ClickHouse and
Mongo seeds bypass these transformations.

Use the logical table reference for a table seed and the step's source name
for a file seed.

## Compile-time stubs

- `InMemoryCatalog` — in-memory catalog.
- `InMemorySourceReader` / `InMemoryTargetWriter` — in-memory I/O.
- `RecordingRunObserver` — records pipeline lifecycle events.
