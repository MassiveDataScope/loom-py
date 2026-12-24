# ETL step recipe

Two Polars pipelines and their tests: one merges a day of a table into another,
the other snapshots a MongoDB collection and replaces days and months. Copy the
one with your write mode, change the names, and replace `tests.docs.examples`
with your own package. loom's tests run this code.

**Needs** the `etl-polars` and `testing` extras, and `pytest`.

**Choose the write mode** of `IntoTable` by what a second run must do:

| The run brings | Write mode | With an empty batch |
|---|---|---|
| The whole table | `replace()` | Empties the table; `replace(allow_empty=False)` refuses |
| Whole partitions, whichever the batch holds | `replace_partitions("year", "month")` | Changes nothing |
| One partition that the params name | `replace_partitions(values={"year": params.run_date.year})` | Empties that partition |
| Whole days or other slices, in a table not partitioned by them | `replace_by("day")` | Changes nothing |
| A range of rows | `replace_where(col("day") >= params.start)` | Deletes that range |
| Some rows, new or changed | `upsert(keys=("id",))` | Changes nothing |
| Changes to rows that exist | `update(keys=("id",))` | Changes nothing |
| Only new rows | `append()`; a second run duplicates them | Changes nothing |

`replace_partitions` creates a missing table partitioned by its columns and
refuses a table that is not. `replace_by` creates it without partitions.

## Merge the changed rows

**The step**, for instance `pipelines/stock.py`:

```{literalinclude} ../../tests/docs/examples/stock.py
:language: python
```

**The test**, for instance `tests/test_stock.py`:

```{literalinclude} ../../tests/docs/examples/test_stock.py
:language: python
```

## Replace partitions and days

**The steps**, for instance `pipelines/sales.py`: a MongoDB snapshot, a join of two
tables and a monthly total.

```{literalinclude} ../../tests/docs/examples/sales.py
:language: python
```

**The test**, for instance `tests/test_sales.py`:

```{literalinclude} ../../tests/docs/examples/test_sales.py
:language: python
```

## Project setup

Once per project. In `pyproject.toml`:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
```

In `tests/conftest.py`:

```{literalinclude} ../../tests/docs/examples/conftest.py
:language: python
```

## What usually goes wrong

- The parameter of `execute` has the name of the source attribute (`counts`) and
  is keyword-only.
- An upsert needs one row per key: remove duplicates in the step, as here.
- Without `delta_root` the runner captures the output and writes no table, so
  neither `result.merged` nor `runner.table(...)` applies.
- `where` filters with loom's `col`, not with `pl.col`.

- A table seeded with `delta_root` has no partitions, so `replace_partitions`
  refuses it: let a first run of the step create the table.
- The runner seeds a `FromMongo` source by its attribute name, without
  `delta_root`, and applies neither its `where` nor its schema.

To run the pipeline with its storage configuration, see the
[minimal pipeline](../getting-started/etl.md#minimal-pipeline). Every option of the
write modes is in the [pipelines guide](../etl/pipelines.md).
