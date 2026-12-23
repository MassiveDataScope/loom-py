# ETL step recipe

A Polars step that reads one day of a table and merges it into another, the
pipeline that runs it and its test. Copy it, change the names, and replace
`tests.docs.examples` with your own package. loom's tests run this code.

**Needs** the `etl-polars` and `testing` extras, and `pytest`.

**The step**, for instance `pipelines/stock.py`:

```{literalinclude} ../../tests/docs/examples/stock.py
:language: python
```

**The test**, for instance `tests/test_stock.py`:

```{literalinclude} ../../tests/docs/examples/test_stock.py
:language: python
```

Project setup, once per project. In `pyproject.toml`:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
```

In `tests/conftest.py`:

```{literalinclude} ../../tests/docs/examples/conftest.py
:language: python
```

**What usually goes wrong**

- The parameter of `execute` has the name of the source attribute (`counts`) and
  is keyword-only.
- An upsert needs one row per key: remove duplicates in the step, as here.
- Without `delta_root` the runner captures the output and writes no table, so
  neither `result.merged` nor `runner.table(...)` applies.
- `where` filters with loom's `col`, not with `pl.col`.

**Other write modes**: `append`, `replace`, `replace_partitions`, `replace_by`,
`replace_where` and `update`; see
[basic write modes](../getting-started/etl.md#basic-write-modes). To run the
pipeline with its storage configuration, see the
[minimal pipeline](../getting-started/etl.md#minimal-pipeline).
