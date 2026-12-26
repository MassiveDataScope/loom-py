# ETL

`loom.etl` is a declarative ETL subsystem with compile-time validation,
backend-agnostic declarations, and a single runtime entrypoint (`ETLRunner`).

Declare tables as loom models instead of strings with
[Loom models as ETL tables](etl-models.md).

## Install

Choose one backend:

```bash
pip install "loom-kernel[etl-polars]"
# or
pip install "loom-kernel[etl-spark]"
# and, to read and upsert Postgres tables with Polars
pip install "loom-kernel[etl-polars,etl-postgres]"
```

The `etl-spark` and `pyspark` extras install PySpark and delta-spark only on
Python < 3.13, because PySpark 3.5 supports Python up to 3.12. The Spark runtime
that runs the job (EMR, Glue, Databricks) fixes the PySpark version, and with it
the Python version; on Python 3.13 or later these extras resolve without Spark.

## Minimal pipeline

```python
from datetime import date

import polars as pl
from loom.etl.declarative.source import FromTable
from loom.etl.declarative.target import IntoTable
from loom.etl.pipeline import ETLParams, ETLStep, ETLProcess, ETLPipeline
from loom.etl.runner import ETLRunner


class DailyParams(ETLParams):
    run_date: date


class CleanOrders(ETLStep[DailyParams]):
    orders = FromTable("raw.orders").columns("id", "amount", "run_date")
    target = IntoTable("staging.orders").replace()

    def execute(self, params: DailyParams, *, orders: pl.LazyFrame) -> pl.LazyFrame:
        return orders.filter(pl.col("amount") > 0)


class DailyProcess(ETLProcess[DailyParams]):
    steps = [CleanOrders]


class DailyPipeline(ETLPipeline[DailyParams]):
    processes = [DailyProcess]


runner = ETLRunner.from_dict(
    storage={
        "engine": "polars",
        "defaults": {"table_path": {"uri": "/var/lib/loom/lake"}},
    }
)
runner.run(DailyPipeline, DailyParams(run_date=date(2026, 3, 30)))
```

## File source with JSON payload + final CSV report

```python
import polars as pl
from loom.etl.declarative import Format
from loom.etl.declarative.source import FromFile, FromTable
from loom.etl.declarative.target import IntoFile, IntoTable
from loom.etl.pipeline import ETLStep, ETLProcess, ETLPipeline


class Payload:
    store: str
    amount: float
    items: int


class LoadEvents(ETLStep[DailyParams]):
    events = FromFile("/data/raw/events.csv", format=Format.CSV).parse_json("payload", Payload)
    target = IntoTable("staging.events").replace()

    def execute(self, params: DailyParams, *, events: pl.LazyFrame) -> pl.LazyFrame:
        return events.select(
            pl.col("payload").struct.field("store").alias("store"),
            pl.col("payload").struct.field("amount").alias("amount"),
            pl.col("payload").struct.field("items").alias("items"),
        )


class BuildReport(ETLStep[DailyParams]):
    events = FromTable("staging.events")
    target = IntoFile("/data/exports/daily_report.csv", format=Format.CSV)

    def execute(self, params: DailyParams, *, events: pl.LazyFrame) -> pl.LazyFrame:
        return events.group_by("store").agg(
            pl.col("amount").sum().alias("gross_amount"),
            pl.col("items").sum().alias("item_count"),
        )


class ReportProcess(ETLProcess[DailyParams]):
    steps = [LoadEvents, BuildReport]


class ReportPipeline(ETLPipeline[DailyParams]):
    processes = [ReportProcess]
```

## Where a table lives

`StorageLocator` reads `storage:` once and places each logical table:

1. its `storage.tables` entry: a `path:` is the table's URI; a `ref:` is a
   catalog table; a `store:` is a table of a database (see
   [Tables in Postgres](#tables-in-postgres) and [Tables in MongoDB](#tables-in-mongodb)),
   which has no Delta location;
2. else its path under `storage.defaults.table_path` (`raw.orders` is
   `<uri>/raw/orders`);
3. else the catalog table named by the ref.

A catalog ref is `schema.table` or `catalog.schema.table`: two or three
non-empty names, with no spaces around them. The engine that reads the table
names it:

| Ref | Spark | Polars |
|---|---|---|
| `catalog.schema.table` | as is | `uc://catalog.schema.table`, with that catalog's credentials |
| `schema.table`, route with `catalog:` | `catalog.schema.table` | `uc://catalog.schema.table` |
| `schema.table`, `default` declared | as is, in the session's current catalog | `uc://default.schema.table` |
| any other name | as is, in the session's current catalog | `UnplacedTableError` |

A route whose `catalog:` differs from the first part of its 3-part ref is a
`ConfigError`. Polars needs the catalog it opens a table in declared in
`storage.catalogs` with a `workspace` and a `token`. The lineage `database:`
is a Spark destination: its tables are read by name, and Polars refuses it.
Every route is checked when the config is validated, for the engine of the
run: Spark when the runner is given a Spark session, else `storage.engine`.

Maintenance opens path tables with delta-rs. A table Spark reads from a catalog
by name is skipped under `missing_table_policy="skip"` and refused under
`"error"`.

## Tables in Postgres

A `storage.tables` entry with `store:` names the `stores.<name>` section that
holds the table. A step reads it with the same `FromTable`, and `.where()` and
`.columns()` run in Postgres:

```yaml
secrets:
  shop_url: ...
stores:
  default: { backend: sqlalchemy, url: "${secrets:shop_url}" }  # postgresql+asyncpg://...
storage:
  tables:
    - { name: order, store: default }   # without `store`, Delta
```

```python
orders = FromTable(Order).where(col("total") > params.minimum).columns("id", "total")
```

- Polars only. The one write is `upsert`; every other write mode, a Spark run,
  or a `RowScoped` model is refused when the pipeline is compiled, so `loom check`
  reports it without opening a connection.
- The table is the model's `__tablename__`, or the reference, resolved by the
  `search_path` of the store's login role, as the repository resolves it. A
  dotted reference, `sales.order`, names the schema and the table.
- With a model or a schema, its columns are read; else every column, or the
  ones `.columns()` names.
- Each read is one read-only transaction with `row_security = off`: it fails
  rather than returning the rows a row-level security policy leaves.
- `numeric(p, s)` is a `Decimal`; an unbounded `numeric` stays text. `uuid`,
  `json`, `jsonb`, `inet` and the other types Arrow lacks are read as text, and
  `jsonb` is decoded into the struct or list the model declares. An `interval`
  column is refused.
- `where` compares text by code point, as Polars does, and refuses a nested field.
- The connection takes the section's `url`, `username`, `password`,
  `connect_timeout` and `read_timeout`, and the `connect_args` libpq also has
  (`ssl` as `sslmode`); any other key is refused.
- With `rds_iam` in the section each transaction logs in with an RDS IAM token;
  it needs the `aws` extra and the RDS certificate, as
  [Postgres on RDS with an IAM token](../getting-started/rest.md#postgres-on-rds-with-an-iam-token)
  describes.

### Upsert into Postgres

`IntoTable(...).upsert(...)` takes `keys`, `never_update`, `update_only` and
`delete_flag` as on Delta:

```python
target = IntoTable(Order).upsert(delete_flag="cancelled")
```

- One write transaction, opened once the step's rows are computed: they are staged in a temporary table, the flagged matches
  are deleted and the rest merged with `INSERT ... ON CONFLICT`. A failure leaves
  the table as it was. The role needs the `TEMP` privilege on the database.
- The ETL never creates or alters the table: a missing one fails, and
  `schema_mode` other than `STRICT` is refused at compile time.
- The keys must be the columns of a primary key or unique constraint, and each
  key may appear once in the frame. A null key matches no row, as on Delta, so
  a rerun inserts it again.
- A column of the table that the frame lacks keeps its value on update and takes
  its default on insert. Postgres checks `NOT NULL` before it looks for the match,
  so a `NOT NULL` column without a default must be in the frame.
- A column of the frame that the table lacks is dropped, and a generated column
  is never written.
- Only rows that change are updated, so a rerun changes none. The model's
  `server_onupdate=NOW` columns are set on the rows that change.
- `partitions` is refused at compile time: Postgres routes the rows itself.
- JSON has no `NaN` or infinity: inside a struct or list written to a `json` or
  `jsonb` column they become null.
- An `Audited` model is refused at compile time, and an `interval` column in the
  frame at run time. No ETL audit column is added.

## Tables in MongoDB

A route to a `backend: mongo` store reads a collection with the same `FromTable`.
`FromMongo` is deprecated and removed in 13.0.0.

```yaml
stores:
  erp: { backend: mongo, url: "${secrets:erp_url}", database: claims }
storage:
  tables:
    - { name: incidences, store: erp }
```

```python
# before: a class with the stored names, renamed later in the step
incidences = FromMongo("incidences").with_schema(StoredIncidence).normalize_extended_json()

# after: the model has the names of the step
from loom.stores.mongo import MongoCollection

class IncidenceDocument(BaseModel):
    __tablename__ = "incidences"
    __table__ = MongoCollection(
        rename="camel",
        field_names={"vehicle_year": ("year", "model_year"), "version": "__v"},
        normalize_extended_json=True,
    )
    id: str = ColumnField(primary_key=True)
    car_license: str = ColumnField()
    vehicle_year: int | None = ColumnField()
    version: int = ColumnField()

incidences = FromTable(IncidenceDocument).where(col("vehicle_year") > 2020)
```

- `rename` takes a msgspec value (`"camel"`, `"pascal"`, `"kebab"`...) and applies to
  the top-level fields; `field_names` wins over it, and a tuple reads the first
  non-null name. The primary key is always `_id`.
- `where`, `columns` and `parse_json` use the model's names. A filter keeps the rows
  it keeps on a Delta table (a null never satisfies `!=` or `not`), and a 24-digit
  hex operand also matches that `ObjectId`. A nested field is not filtered.
- A value stored in another type (`"2021"` in an `int` field) is filtered as it is read.
  A filter fetches every document that stores its field so, and Polars decides.
- A field no document holds is warned; a read holding none of the requested ones fails.
- The collection is the table name, or the store's `collections` entry of the model.
- Without a model or a schema, `FromTable("incidences")` infers the schema from the
  first documents, keeps the stored names and filters in MongoDB only, with the same
  null semantics: `!=` and `not` keep no null or missing value.
- Polars only and read-only. The Mongo repository does not apply `rename` or
  `field_names` and refuses a model that declares them.

## File aliases (FileLocator)

Hard-coding file paths in pipelines couples the logic to the infrastructure.
Use `FromFile.from_alias()` / `IntoFile.from_alias()` to declare a **logical name** and
resolve it at runtime through the storage config.

Declare aliases in the `storage.files` block:

```yaml
storage:
  engine: polars
  files:
    - name: events_raw
      path:
        uri: s3://raw-bucket/events/
        storage_options:
          AWS_REGION: eu-west-1
    - name: exports_daily
      path:
        uri: s3://exports-bucket/daily/
```

Reference them in pipelines using the alias API:

```python
from loom.etl.declarative import Format
from loom.etl.declarative.source import FromFile
from loom.etl.declarative.target import IntoFile
from loom.etl.pipeline import ETLStep


class LoadEvents(ETLStep[DailyParams]):
    events = FromFile.from_alias("events_raw", format=Format.CSV)
    target = IntoFile.from_alias("exports_daily", format=Format.PARQUET)

    def execute(self, params: DailyParams, *, events: pl.LazyFrame) -> pl.LazyFrame:
        return events
```

The runner resolves aliases to physical URIs at job startup —
pipelines never hard-code storage paths or credentials.

You can also implement `FileLocator` directly for custom routing strategies:

```python
from loom.etl.storage import FileLocator, FileLocation


class MyFileLocator:
    def locate(self, name: str) -> FileLocation:
        return FileLocation(uri_template=f"s3://my-bucket/{name}/")
```

---

## YAML config (Polars path)

```yaml
storage:
  engine: polars

  defaults:
    table_path:
      uri: s3://my-lake
      storage_options:
        AWS_REGION: ${oc.env:AWS_REGION}
        AWS_ACCESS_KEY_ID: ${oc.env:AWS_ACCESS_KEY_ID}
        AWS_SECRET_ACCESS_KEY: ${oc.env:AWS_SECRET_ACCESS_KEY}

  tmp_root: /var/lib/loom/lake/_tmp

  temp:
    root: s3://my-lake/_temp
    storage_options:
      aws_server_side_encryption: aws:kms
      aws_sse_kms_key_id: alias/loom-temp

observability:
  log:
    enabled: true
  otel:
    enabled: false
  prometheus:
    enabled: true
    pushgateway_url: ${oc.env:PUSHGATEWAY_URL,http://127.0.0.1:9091}
  lineage:
    enabled: true
    root: /var/lib/loom/lake/_runs
```

Choose exactly one destination. The alternative is `database: ops`.

Server-side encryption declared in `storage.temp.storage_options` is honoured by
the Polars engine only; with `engine: spark` the temp write goes through
Hadoop's S3A, which takes it from `fs.s3a.server-side-encryption-*` on the
session instead.

```python
from loom.etl.runner import ETLRunner

runner = ETLRunner.from_yaml("config/etl.yaml")
```

## Write modes

Every `IntoTable` target declares exactly one write mode by chaining a method.

### append

Adds rows to the table. Creates the table on first write.

```python
target = IntoTable("staging.orders").append()
```

### replace

Full overwrite. Replaces all data in the table.

```python
target = IntoTable("staging.orders").replace()
# Overwrite schema too:
target = IntoTable("staging.orders").replace(schema_mode=SchemaMode.OVERWRITE)
```

### replace\_partitions

Replaces whole **physical partitions**. The table must be partitioned by every
named column: the write refuses otherwise. A missing table is created partitioned by
the model's `__partition_by__`, else by the named columns. It takes one of two forms.

With column names, it replaces the partitions **present in the batch**: the
writer collects the distinct partition values from the frame at write time — no
params required.

```python
target = IntoTable("staging.orders").replace_partitions("year", "month")
```

A target declared with a model that declares `__partition_by__` may leave the columns
out, `IntoTable(Orders).replace_partitions()`, or name some of them (see
[partition columns](etl-models.md#partition-columns)).

With `values={column: param}`, it replaces **every partition matching those values**,
which come from run params: naming only the year of a table partitioned by year and
month replaces the whole year. The equality predicate is resolved at runtime without
collecting from the frame.

```python
from loom.etl.declarative.expr import params

target = IntoTable("staging.orders").replace_partitions(
    values={"year": params.run_date.year, "month": params.run_date.month},
)
```

| | `replace_partitions("year")` | `replace_partitions(values={"year": ...})` |
|---|---|---|
| Partition values | Collected from frame | Resolved from params |
| Collect step | Yes (distinct) | No |
| Use case | Batch carries its partition | Reprocessing a known partition |

### replace\_by

Replaces the rows whose values of the named columns **appear in the batch**.
The writer collects the distinct values from the frame and replaces exactly
those rows; the table need not be partitioned by the columns, and a missing
table is created with the partitions of its model, if any.

```python
target = IntoTable("mart.fact_daily_orders").replace_by("day")
```

Use this for a table built slice by slice (a fact keyed by day) that is not
physically partitioned by the slice column.

### replace\_where

Replaces rows matching an arbitrary predicate. Accepts the full predicate DSL.

```python
target = IntoTable("staging.orders").replace_where(
    col("date").between(params.start_date, params.end_date)
)
```

### upsert

MERGE on key columns. Inserts new rows and updates existing ones.

```python
target = IntoTable("events.orders").upsert(
    keys=("order_id",),
    partitions=("year", "month"),  # strongly recommended for large tables
    never_update=("created_at",),  # columns never updated on match
    delete_flag="_deleted",  # optional boolean column; omit to keep update+insert
)
```

`partitions` is optional but strongly recommended — without it every MERGE
forces a full table scan.

A column of the table that the frame lacks keeps its value on the rows that match,
and is null on the inserted ones. To clear it, send it as null. Once
the table exists, a column `update_only` names must be in the frame. `update` follows
the same rules.

`delete_flag` is optional. It names a boolean column of the source frame.
Rows where the column is true delete the matched target row and are not
inserted when they match nothing. A false or null value keeps the normal
update or insert: null is read as false, via `coalesce(s.<flag>, false)` on
the delete clause and `NOT coalesce(s.<flag>, false)` on the update and
insert clauses. The column is removed before schema alignment, including
`SchemaMode.STRICT`, so it is never written to the target and never appears
in the update or insert maps. It must exist on the source frame, be boolean,
must not be a key, a partition column, or listed in `never_update` or `update_only`,
and must not name a column of the target table. A blank name, or a column
that breaks one of these rules, raises `UpsertDeleteFlagError` before
anything is written. A conflict with a key, a partition column, `never_update` or
`update_only` declared in a step is caught earlier, when the pipeline compiles,
as `ETLCompilationError` with code `UPSERT_DELETE_FLAG_CONFLICT`. The Polars
writer applies it. Any other writer, including Spark,
raises `UnsupportedUpsertDeleteFlagError` and does not write. Omitting `delete_flag` (or passing `None`) leaves the MERGE as it is
today: matched rows are updated and unmatched rows are inserted, with no
delete clause.

- First write: the table is created from the rows whose flag is false or
  null. A batch where every row is flagged creates an empty table and logs
  `write_produced_no_rows`.
- Each key may appear once in the source batch. A key carried by a flagged
  row and an unflagged row in the same batch fails the MERGE and leaves the
  table unchanged; deduplicate upstream.
- With `SchemaMode.EVOLVE` the MERGE does not add new source columns to an
  existing table. This is the same with or without `delete_flag`.

On the Polars backend MERGE writes with the route's `writer` and `commit`
settings. delta-rs MERGE takes no target file size: rewritten files follow
`delta.targetFileSize`, not the route's `target_file_size`.

### update

Matched-only MERGE. Rows whose keys match are updated; source rows without a
match are ignored — nothing is ever inserted. Use it when an insert would be
a bug, e.g. repairing columns of an existing table. The target table must
already exist: a missing table is a write error, not a create.

```python
target = IntoTable("events.orders").update(
    keys=("order_id",),
    partitions=("year", "month"),  # strongly recommended for large tables
    update_only=("status",),  # only these columns are updated
)
```

### historify

For SCD Type 2 history tracking use `IntoHistory` instead of `IntoTable`.
See the dedicated [Historify](#historify) section below for full examples,
SNAPSHOT vs LOG mode, and configuration of boundary columns.

| Target | Use case | Details |
|---|---|---|
| `IntoTable(...).append()` | Add rows | Above |
| `IntoTable(...).replace()` | Full overwrite | Above |
| `IntoTable(...).replace_partitions(...)` | Replace physical partitions | Above |
| `IntoTable(...).replace_by(...)` | Replace rows by batch column values | Above |
| `IntoTable(...).replace_where(...)` | Predicate-based overwrite | Above |
| `IntoTable(...).upsert(...)` | Merge by key | Above |
| `IntoTable(...).update(...)` | Update matches only, never insert | Above |
| `IntoHistory(...)` | SCD Type 2 historification | [Below](#historify) |

---

## Historify

SCD Type 2 historification tracks how entity states change over time by creating
a new row for every meaningful change and closing the previous open row.

```python
from loom.etl.declarative.expr import params
from loom.etl.declarative.target import IntoHistory

target = IntoHistory(
    "wh.dim_players",
    keys=("player_id",),
    track=("team_id",),
    effective_date=params.run_date,
)
```

### Configuration

| Parameter | Default | Description |
|---|---|---|
| `ref` | — | Logical Delta table reference |
| `keys` | — | Entity identity columns (e.g. `("player_id",)`) |
| `track` | `None` | Columns whose change triggers a new history row. `None` means all non-key columns |
| `effective_date` | — | `ParamExpr` for SNAPSHOT mode, or column name for LOG mode |
| `mode` | `"snapshot"` | `"snapshot"` (full state) or `"log"` (event stream) |
| `valid_from` | `"valid_from"` | Period-start boundary column |
| `valid_to` | `"valid_to"` | Period-end boundary column (`NULL` = open) |
| `deleted_at` | `"deleted_at"` | Soft-delete audit column (only written when `delete_policy="soft_delete"`) |
| `delete_policy` | `"close"` | `"ignore"` / `"close"` / `"soft_delete"` (SNAPSHOT mode only) |
| `delete_marker` | `None` | LOG mode only: boolean column flagging tombstone events; never written to the table |
| `partition_scope` | `None` | Partition columns for read/write pruning; each must be one of `keys` |
| `allow_temporal_rerun` | `False` | Allow backfills with past `effective_date` |

A run with `partition_scope` reads only the partitions of the incoming rows. An
entity that moved to another partition would keep its earlier rows open, so a
`partition_scope` column outside `keys` fails at compile time. Add a column to
`keys` only if it identifies the entity; otherwise remove it from
`partition_scope`. A `partition_scope` column cannot hold a date and time, with or
without time zone: the run fails before writing, so partition by a date column.

### SNAPSHOT mode example

In SNAPSHOT mode the incoming frame represents the full current state of the
dimension. The engine compares it against the existing open vectors and inserts
new rows only for changed states.

**Day 1 incoming snapshot**

| player_id | team_id |
|---|---|
| 1 | RM |

**Result after historify**

| player_id | team_id | valid_from | valid_to |
|---|---|---|---|
| 1 | RM | 2024-01-01 | `NULL` |

**Day 2 incoming snapshot (player changed team)**

| player_id | team_id |
|---|---|
| 1 | BCA |

**Result after historify**

| player_id | team_id | valid_from | valid_to |
|---|---|---|---|
| 1 | RM | 2024-01-01 | 2024-01-01 |
| 1 | BCA | 2024-01-02 | `NULL` |

The old row was closed (`valid_to = effective_date - 1`) and the new row was
opened.

### LOG mode example

In LOG mode the incoming frame is an event stream. Each event carries its own
`effective_date` column.

```python
target = IntoHistory(
    "wh.dim_subscriptions",
    keys=("subscription_id",),
    track=("plan",),
    effective_date="event_date",
    mode="log",
)
```

**Incoming event log**

| subscription_id | plan | event_date |
|---|---|---|
| 1 | basic | 2024-01-01 |
| 1 | pro | 2024-06-01 |

**Result after historify**

| subscription_id | plan | valid_from | valid_to |
|---|---|---|---|
| 1 | basic | 2024-01-01 | 2024-05-31 |
| 1 | pro | 2024-06-01 | `NULL` |

The first event is automatically closed by the second one. The last event
remains open.

### Deletions in LOG mode

`delete_policy` does not apply to LOG mode. To record that an entity was
deleted, name a boolean column of the event frame with `delete_marker`:

```python
target = IntoHistory(
    "wh.dim_subscriptions",
    keys=("subscription_id",),
    track=("plan",),
    effective_date="event_date",
    mode="log",
    delete_marker="is_deleted",
)
```

**Incoming event log**

| subscription_id | plan | event_date | is_deleted |
|---|---|---|---|
| 1 | basic | 2024-01-01 | false |
| 1 | `NULL` | 2024-03-01 | true |

**Result after historify**

| subscription_id | plan | valid_from | valid_to |
|---|---|---|---|
| 1 | basic | 2024-01-01 | 2024-02-29 |

A tombstone (`is_deleted = true`) closes the vector open before it one period
earlier (one day, or one microsecond with `date_type="timestamp"`) and opens
none, so the entity has no open row. The next regular event reopens it.
Consecutive tombstones collapse to the first one, and a tombstone for an entity
without an open vector writes nothing.

- Every incoming frame must carry the marker as a boolean column; a missing or
  non-boolean marker raises `HistorifyDeleteMarkerError`. `false` and `NULL`
  mark regular events, and the column is never written to the table.
- `track` values on tombstone rows are ignored.
- A tombstone and a regular event for the same `(keys, effective_date)` raise
  `HistorifyKeyConflictError`.
- A tombstone at a stored vector's `valid_from` replaces that vector (incoming
  wins), and the previous vector closes one period before it. That row is
  removed, so downstream copies of the table must be synced by full or
  partition replace, not by a keyed upsert on `(keys, valid_from)`.
- With `partition_scope`, tombstone rows must carry the entity's partition
  values, like any other event.

**Gaps are deletions.** LOG history has no gaps except those left by
tombstones, so with `delete_marker` set every gap in the stored history is read
as a deletion and kept when the entity is rebuilt: replaying an event dated
before a closure does not reopen the entity. Gaps from other origins — manual
repairs, former SNAPSHOT loads — are read as deletions too. Once enabled,
`delete_marker` must stay set: removing it merges stored closures back into
open history.

### Custom boundary column names

If your data warehouse uses different naming conventions, the three generated
columns are fully configurable:

```python
target = IntoHistory(
    "wh.dim_players",
    keys=("player_id",),
    track=("team_id",),
    effective_date=params.run_date,
    valid_from="vf",
    valid_to="vt",
    deleted_at="removed_at",
)
```

---

## Running only selected stages

Use `include` with process or step class names:

```python
runner.run(
    DailyPipeline,
    DailyParams(run_date=date(2026, 3, 30)),
    include=["DailyProcess", "CleanOrders"],
)
```

If no name matches, `InvalidStageError` is raised.

## Spark runtime

For Databricks/Unity Catalog runtime:

```python
from loom.etl.runner import ETLRunner

runner = ETLRunner.from_spark(spark)
```

This wires Spark reader/writer/catalog automatically.

To get the engine dtype of a loom frame type, call
`loom.etl.engines.polars.dtype.frame_type_to_polars` or
`loom.etl.engines.spark.dtype.frame_type_to_spark`.

## Table maintenance

A `MaintenanceStep` declares vacuum, compaction, Z-Order and log upkeep per
table or per schema, and `MaintenanceRunner` runs them through delta-rs, in the
order declared:

```python
from loom.etl.maintenance import MaintainSchema, MaintenanceRunner, MaintenanceStep


class NightlyMaintenance(MaintenanceStep[None]):
    operations = [
        MaintainSchema("raw")
        .vacuum(retention_hours=168, dry_run=False)
        .compact()
        .checkpoint()
        .clean_log()
    ]


report = MaintenanceRunner.from_config(config).run(NightlyMaintenance)
report.raise_if_errors()
```

`vacuum()` deletes, by default, the files the Delta log records as removed and
older than the retention. `vacuum(full=True)` also deletes the files under the
table directory that the log does not reference at all, such as the output of
an aborted write or files whose remove entries the log no longer holds after
`delta.logRetentionDuration`; it lists the whole table directory on each run.

```{warning}
`vacuum(full=True)` deletes every file under the table directory that the
Delta log does not reference and that is older than the retention, whoever
wrote it: data another tool or table keeps under that directory is deleted
too. Only names starting with an underscore are kept. Keep nothing but the
table's own files under a table directory you vacuum with `full=True`.
```

The config-driven block takes the same flag as `maintenance.vacuum.full`:

```yaml
maintenance:
  schemas: [raw]
  vacuum:
    retention_hours: 168
    dry_run: false
    full: true
```

Run it once with `dry_run: true` first: the result lists the files a full
vacuum would delete.

### Checkpoints and log cleanup

Every commit adds a JSON entry to the table's `_delta_log`, and vacuum,
compaction and Z-Order commit too. delta-rs writes a checkpoint on its own only
every `delta.checkpointInterval` commits (100 by default), and readers replay
every JSON entry since the last one. `checkpoint()` writes one at the current
version, so a table maintained every night starts the day with no entries to
replay.

After each commit, delta-rs also deletes the entries older than the table's
`delta.logRetentionDuration` (30 days by default) that the last checkpoint
covers, JSON commits and older checkpoints alike. A table nobody writes to any
more never gets that commit, so its log stays as it is. `clean_log()` deletes
those entries during maintenance, without waiting for a write. Declaring it
before `checkpoint()` raises `InvalidValue`; on its own it deletes nothing newer
than the last checkpoint. A table with `delta.enableExpiredLogCleanup = false`
keeps its log: `clean_log()` skips it and logs
`loom.etl.table_log_cleanup_disabled`. Time travel to a version whose entries
were deleted is no longer possible.

The config-driven block runs them last, in that order:

```yaml
maintenance:
  schemas: [raw]
  vacuum:
    dry_run: false
  compact: true
  checkpoint: true
  clean_log: true
```

### Custom operations

An operation is any class implementing `OpSpec`: a `name` class variable, which
keys its result in `TableMaintenanceResult.op_results`, and
`execute(maintainer, location)`, which receives the table's `PathLocation` and returns a `VacuumResult`, an
`OptimizeResult` or a `LogResult`, or a subclass of one that carries what the op
reports (`OpResult`). Each `OperationDeclaration` resolves to one
`MaintenanceSpec(table_ref, ops)` per table, so a declaration that wraps
another and appends the op to every spec runs it after the declared ones,
`clean_log()` included: a new log retention applies from the next run.

```python
from dataclasses import dataclass, replace
from typing import ClassVar

from deltalake import DeltaTable

from loom.etl.maintenance import (
    DeltaTableMaintainer,
    LogResult,
    MaintainSchema,
    MaintenanceSpec,
    MaintenanceStep,
    OperationDeclaration,
)
from loom.etl.storage import PathLocation, StorageConfig


@dataclass
class RetentionResult(LogResult):
    retention: str = ""


@dataclass(frozen=True)
class LogRetentionSpec:
    name: ClassVar[str] = "log_retention"
    retention: str = "interval 7 days"

    def execute(self, maintainer: DeltaTableMaintainer, location: PathLocation) -> RetentionResult:
        options = location.driver_storage_options()
        table = DeltaTable(location.uri, storage_options=options)
        table.alter.set_table_properties({"delta.logRetentionDuration": self.retention})
        return RetentionResult(version=table.version(), retention=self.retention)


class WithLogRetention:
    def __init__(self, inner: OperationDeclaration) -> None:
        self._inner = inner

    def resolve(self, config: StorageConfig) -> list[MaintenanceSpec]:
        return [
            replace(spec, ops=(*spec.ops, LogRetentionSpec()))
            for spec in self._inner.resolve(config)
        ]


class NightlyMaintenance(MaintenanceStep[None]):
    operations = [WithLogRetention(MaintainSchema("raw").vacuum(dry_run=False).compact())]
```

An op that fails is recorded as the table's `error`, like a built-in one, and
the remaining ops of that table are skipped. `VacuumSpec`, `CompactSpec`,
`ZOrderSpec`, `CheckpointSpec` and `CleanLogSpec`, the specs of the built-in ops, are exported too, for a custom
`DeltaTableMaintainer` backend.

## Testing ETL steps

Use the built-in test harnesses:

- `loom.etl.testing.PolarsStepRunner`
- `loom.etl.testing.spark.SparkStepRunner`
- `loom.etl.testing.ETLScenario`

These let you seed source tables, run one step in isolation, and assert output
without wiring full storage infrastructure.

## File aliases (FileLocator)

Hard-coding file paths in pipelines couples the logic to the infrastructure.
Use `FromFile.from_alias()` / `IntoFile.from_alias()` to declare a **logical name** and
resolve it at runtime through the storage config.

Declare aliases in the `storage.files` block:

```yaml
storage:
  engine: polars
  files:
    - name: events_raw
      path:
        uri: s3://raw-bucket/events/
        storage_options:
          AWS_REGION: eu-west-1
    - name: exports_daily
      path:
        uri: s3://exports-bucket/daily/
```

Reference them in pipelines:

```python
from loom.etl.declarative import Format
from loom.etl.declarative.source import FromFile
from loom.etl.declarative.target import IntoFile
from loom.etl.pipeline import ETLStep


class LoadEvents(ETLStep[DailyParams]):
    events = FromFile.from_alias("events_raw", format=Format.CSV)
    target = IntoFile.from_alias("exports_daily", format=Format.PARQUET)

    def execute(self, params: DailyParams, *, events: pl.LazyFrame) -> pl.LazyFrame:
        return events
```

The runner resolves aliases to physical URIs at job startup — pipelines never
hard-code storage paths or credentials.

You can also implement the `FileLocator` protocol directly for custom routing:

```python
from loom.etl.storage import FileLocator, FileLocation


class MyFileLocator:
    def locate(self, name: str) -> FileLocation:
        return FileLocation(uri_template=f"s3://my-bucket/{name}/")
```

---

## Loading config from cloud storage

`ETLRunner.from_yaml()` accepts cloud URIs (`s3://`, `gs://`, `abfss://`, `r2://`, …)
in addition to local paths. Files are fetched via `fsspec` at startup:

```python
runner = ETLRunner.from_yaml("s3://my-bucket/config/etl.yaml")
```

`fsspec` is an extra and is only imported for cloud paths; a configuration kept on
local disk, includes and globs included, loads without it.

### Composing files with `includes`

A file may declare a top-level `includes` list. Entries load first, in order, and
the declaring file's own keys merge on top. Includes work on any scheme:

In `s3://my-bucket/config/etl.yaml`:

```yaml
includes:
  - common.yaml
  - tables/*.yaml
  - /etc/loom/site.yaml
```

| Key | Meaning |
|---|---|
| `common.yaml` | relative to the including file, on any scheme |
| `tables/*.yaml` | glob, matches merged in lexicographic order |
| `/etc/loom/site.yaml` | absolute local path; schemes may be mixed |

- Relative entries resolve against the including file; entries with a scheme or an
  absolute path are used as is, so local and cloud files may include each other.
- Globs expand through the standard library locally and through `fsspec` on cloud
  URIs; only regular `.yaml` / `.yml` files match, sorted by resolved path.
- An entry (plain or glob) that matches no file raises `ConfigError` naming the
  entry and the declaring file. Circular includes raise `ConfigError` too.

`ETLRunner.from_yaml()` takes one file; explicit layering of several files
(`ConfigContext.from_yaml("base.yaml", "prod.yaml")`, later overriding earlier)
is also available.

---

## Splitting the storage config across files

`storage.tables` and `storage.files` are lists in the examples above. A list cannot
be split across files: OmegaConf replaces a list wholesale when it merges, so only
the last included file's tables would survive. Three YAML additions make a split
layout safe.

### Tables and files as a mapping keyed by name

Both collections also accept a **mapping keyed by logical name**. The key becomes
the route's `name`; the value holds the remaining fields (`ref` / `catalog` or
`path`). Mapping form and list form bind to the same `TableRoute` / `FileRoute`
values:

```yaml
storage:
  tables:
    orders.header:
      path:
        uri: s3://lake/orders/header
    orders.line:
      ref: sales.orders_line
      catalog: main
  files:
    orders.export:
      path:
        uri: s3://exports/orders/
        storage_options:
          AWS_REGION: eu-west-1
```

Within an `includes` composition mappings merge **by key**, so `tables/orders.yaml`
and `tables/billing.yaml` contribute to one collection. The loader guards the merge:

- the same name declared in two included files is a `ConfigError` naming the key and
  both files (`storage.tables['orders.header'] is declared in '.../billing.yaml' and
  in '.../orders.yaml'`); a duplicate is never resolved by "last wins";
- list form in one file and mapping form in another is a `ConfigError`; use one form
  within a composition;
- files passed explicitly as layers (`ConfigContext.from_yaml("base.yaml", "prod.yaml")`) still
  override by key, as explicit layering always has;
- the list form is unchanged, including its duplicate-name validation.

### Storage profiles

YAML anchors do not cross file boundaries. `storage.profiles` declares named,
partial `path:` settings once, in any file of the composition, and each route
refers to one with `profile:` inside its `path:` block:

```yaml
storage:
  profiles:
    standard:
      writer:
        compression: ZSTD
      target_file_size: 134217728
      commit:
        custom_metadata:
          team: billing
    large:
      writer:
        compression: ZSTD
      target_file_size: 536870912
      delta_config:
        delta.logRetentionDuration: interval 30 days
      storage_options:
        AWS_REGION: eu-west-1

  defaults:
    table_path:
      uri: s3://lake
      profile: standard

  tables:
    billing.invoice:
      path:
        uri: s3://lake/billing/invoice
        profile: large
    billing.ledger:
      path:
        uri: s3://lake/billing/ledger
        profile: large
        target_file_size: 268435456

  files:
    billing.statement:
      path:
        uri: s3://exports/billing/statements/
        profile: large
```

`billing.ledger`'s `target_file_size` is its own field and wins over the profile's. File routes take `storage_options` only.

How a profile is applied:

- A profile may set `storage_options`, `writer`, `target_file_size`, `delta_config`
  and `commit`. It never carries `uri`; a profile with `uri` or any other field is
  rejected naming the field.
- `profile:` is accepted in the `path:` block of a table route, a file route and
  `storage.defaults.table_path`. It is consumed while the YAML is normalised and
  never reaches `TablePathConfig` / `FilePathConfig`.
- Resolution is **per field, replace not merge**: a field the route sets itself
  replaces the profile's field entirely (there is no key-level merge inside
  `writer`, `commit`, `delta_config` or `storage_options`); every other field
  comes from the profile.
- A file route takes only `storage_options` from its profile; the other fields are
  ignored, never rejected.
- An unknown profile name is a `ValueError` naming the route
  (`storage.tables['billing.invoice'].path.profile='huge' is not defined in
  storage.profiles`).

Profiles resolve when the `StorageConfig` is built through `ETLRunner.from_yaml` or
`ETLRunner.from_dict`; building the structs directly in Python does not apply them.

### Split layout example

```text
config/
├── storage.yaml          # entry point
├── common.yaml           # engine, defaults, profiles, catalogs
└── tables/
    ├── billing.yaml
    └── orders.yaml
```

In `config/storage.yaml`:

```yaml
includes:
  - common.yaml
  - tables/*.yaml

observability:
  log:
    enabled: true
```

In `config/common.yaml`:

```yaml
storage:
  engine: polars
  profiles:
    standard:
      writer:
        compression: ZSTD
      target_file_size: 134217728
  defaults:
    table_path:
      uri: s3://lake
      profile: standard
      storage_options:
        AWS_REGION: ${oc.env:AWS_REGION}
```

In `config/tables/orders.yaml`:

```yaml
storage:
  tables:
    orders.header:
      path:
        uri: s3://lake/orders/header
        profile: standard
    orders.line:
      path:
        uri: s3://lake/orders/line
        profile: standard
```

In `config/tables/billing.yaml`:

```yaml
storage:
  tables:
    billing.invoice:
      path:
        uri: s3://lake/billing/invoice
        profile: standard
  files:
    billing.statement:
      path:
        uri: s3://exports/billing/statements/
```

```python
from loom.etl.runner import ETLRunner

runner = ETLRunner.from_yaml("config/storage.yaml")
# or, once uploaded: ETLRunner.from_yaml("s3://my-bucket/config/storage.yaml")
```

Removing `orders.line` from `orders.yaml` removes exactly that table; declaring it
again in `billing.yaml` fails at load with both file names in the message.

### Which entry points check duplicates

The by-key merge and its duplicate check are driven by the `keyed_collections=` parameter of
`ConfigContext.from_yaml`. `ETLRunner.from_yaml()` passes
`loom.etl.storage.STORAGE_KEYED_COLLECTIONS`
(`"storage.tables"`, `"storage.files"`, `"storage.profiles"`). Other consumers that
want the same guarantees must pass it themselves:

```python
from loom.core.config import ConfigContext
from loom.etl.storage import STORAGE_KEYED_COLLECTIONS

ctx = ConfigContext.from_yaml("config/storage.yaml", keyed_collections=STORAGE_KEYED_COLLECTIONS)
```

An entry point that loads the same file **without** `keyed_collections=` (today, a REST or
Celery app built with `create_app`) merges `storage.tables` and friends with
OmegaConf's default deep merge: the last included file wins silently and no
duplicate is reported. Keep this in mind when one YAML tree is shared between an
ETL and an application.

---

## Pluggable config resolvers

`${prefix:key}` placeholders in YAML are filled in at parse time by *resolvers*.
loom ships `secrets`, which reads a secret declared under `secrets` from
Secrets Manager or SSM Parameter Store (see
[Secrets by service](../rest/secrets.md)). `ETLRunner.from_yaml` registers it by
default, so a project booted through the factory reads a secret with no code
beyond the factory call:

In `config/etl.yaml`:

```yaml
secrets:
  lakehouse_token: {secretsmanager: /prod/lakehouse/token}
  lakehouse_workspace: {ssm: /prod/lakehouse/workspace}

storage:
  catalogs:
    main:
      token: ${secrets:lakehouse_token}
      workspace: ${secrets:lakehouse_workspace}
```

```python
from loom.etl.runner import ETLRunner

runner = ETLRunner.from_yaml("config/etl.yaml")
```

The built-in resolvers use boto3's default region and credential chain (the
environment, an instance or task role, `~/.aws/config`). Nothing talks to AWS
until a placeholder actually resolves: a YAML without `${secrets:<name>}`
never creates a client and boots without boto3 installed. When a
placeholder does resolve and boto3 is missing, the error names the extra to
install, `loom-kernel[aws]`.

Resolvers run at job startup — secret rotation takes effect on the next run
without redeployment. Values are fetched once per loaded config object
(OmegaConf caches resolver results), so a rotated secret is seen on the next
boot, not mid-run.

### Your own resolvers

Pass `resolvers=` to add custom prefixes (Azure Key Vault, HashiCorp Vault, …).
A resolver is any object with a `name` and a `resolve(key) -> object`:

```python
from loom.etl.runner import ETLRunner


class VaultResolver:
    name = "vault"

    def __init__(self, url: str) -> None:
        self._url = url

    def resolve(self, key: str) -> str:
        return read_vault_secret(self._url, key)


runner = ETLRunner.from_yaml(
    "config/etl.yaml",
    resolvers=[VaultResolver("https://vault.internal")],
)
```

```yaml
storage:
  catalogs:
    main:
      token: ${vault:kv/prod/lakehouse/token}
```

A secret read by a resolver of your own is not closed by service: every
service that reads the key reads the secret, and the deploy manifest does not
list it (see [Secrets by service](../rest/secrets.md)).

Resolvers passed to a factory or to `ConfigContext.from_yaml` replace an
earlier registration of the same name. `secrets` is loom's own: every load
registers it, and a resolver of yours named `secrets` is refused. A secret
kept in SSM or Secrets Manager is fetched, when it is revealed, by the secret
reader loom's entry points pass, `loom.connections.aws.AwsSecretReader`. When
you load YAML by hand, pass one to reveal such secrets, pinning a region if
you need to:

```python
from loom.connections.aws import AwsSecretReader, SsmParameterReader
from loom.core.config import ConfigContext

config = ConfigContext.from_yaml(
    "config/etl.yaml", secret_reader=AwsSecretReader(ssm=SsmParameterReader(region="eu-west-1"))
)
```

The same `resolvers=` parameter is on
the REST and Celery `create_app` and on `StreamingRunner.from_yaml`.

---

## Deploying ETLs to Prefect

`discover_and_deploy_etls` registers one Prefect deployment per ETL. The ETLs
come from one of two sources, and exactly one must be given (both or neither is
a `ValueError`):

- `flows_package=`: a dotted Python package with one module per ETL, each
  calling `etl_flow(...)` at import time. Every flow found goes through the
  checks of [`deploy_flow`](#deploying-one-flow) before the first deployment
  is registered: a work pool for `env`, and a source file that can be
  imported and exposes the flow under its attribute name. When one flow
  fails them, `discover_and_deploy_etls` raises `ValueError` and registers
  nothing.
- `config=`: YAML declarations, with no Python module per ETL. `config` is a
  local path, a cloud URI (`s3://`, `gs://`, …) or a glob on either:

```python
from loom.prefect.deploy import discover_and_deploy_etls

deployment_ids = discover_and_deploy_etls(
    config="config/etls/*.yaml",
    work_pool="loom-fargate",  # default; "loom-docker" for local dev
    env="production",  # picks environments.<env>; default: LOOM_ENV, else production
)
```

`env` and the keys of `environments` are loom environments: `production`,
`staging`, `development`, `local` or `test`, or an
[abbreviation](../getting-started/environments.md); any other value fails. Each deployment
records its environment as the flow's `env` parameter. A run takes its
environment from the worker's `LOOM_ENV` (else production), and `env` only
confirms it: a run whose `env` differs fails before any step, so set
`LOOM_ENV` on each worker to the environment of its deployments. The runner
takes its logger defaults from that environment and, in a deployed
one, runs the [deploy checks](../getting-started/environments.md).

Globs follow the rules of [`includes`](#composing-files-with-includes): only
regular `.yaml` / `.yml` files match, sorted by resolved path, and a pattern
that matches nothing is a `ConfigError`.

### Deploying one flow

`deploy_flow` registers the deployment of a single flow returned by
`etl_flow`, `backfill_flow` or `maintenance_flow`, exactly as
`flows_package=` would register it. Use it when flows are built on demand
(for instance by a module `__getattr__`) rather than kept as one module
attribute per ETL, or to deploy one ETL by name:

```python
from flows import daily_orders  # an etl_flow(...), built eagerly or by __getattr__

from loom.prefect import deploy_flow

deployment_id = deploy_flow(
    daily_orders,
    env="production",  # keyword only; default: LOOM_ENV, else production
    work_pool="loom-fargate",  # used when the YAML sets no work_pool for env
)
```

With no `work_pool` in the call nor in `environments.<env>` of the YAML,
`deploy_flow` raises `ValueError`. Any object not built by a loom factory is
a `TypeError`, and so is a flow built from a YAML declaration, as
[`config=`](#deploying-etls-to-prefect) builds them: the `TypeError` names
`discover_and_deploy_etls(config=...)`, which deploys it.

The entrypoint is `<source_file>:<attribute>`, relative to the `working_dir`
job variable (`/app/src` by default), where `attribute` is the flow name with
`-` replaced by `_` (`daily-orders` → `daily_orders`), or, for a deployment
not named after its flow, `<flow>__<deployment>` with `-` replaced
(`orders-ledger`/`daily` → `orders_ledger__daily`, see
[several deployments of one flow](#several-deployments-of-one-flow)). The worker rebuilds the
flow by importing that attribute from that file, so the module must expose
it, as a plain attribute or through a module `__getattr__`; a flow assigned
to another name cannot be rebuilt. `deploy_flow` checks this before
registering and raises `ValueError` when the attribute is missing or holds
another flow. It reads the attribute from the module already imported from
`source_file`. Only when that module is not imported yet does it import the
file, through Prefect's script loader with the file's directory and the
current directory on `sys.path`, as the worker does; its top level then runs
on the deploy host, and an error there raises `ValueError`.

### Declaring ETLs in YAML

A declaration file has one of two shapes. The first is a **per-ETL document**:
the YAML `etl_flow` already reads (`schedule`, `params`, `tags`, `environments`,
`retry`, `notifications`, `run_key_field`, `trigger`) plus the keys that replace the
Python module:

In `config/etls/daily-orders.yaml`:

```yaml
etl: daily-orders
pipeline: orders.pipelines.DailyOrdersPipeline
params_type: orders.pipelines.DailyOrdersParams
storage_config_path: /app/config.yaml
run_key_field: run_date
schedule:
  cron: "0 6 * * *"
  timezone: Europe/Madrid
params:
  run_date: ${today-1d}
tags: [orders, daily]
environments:
  production:
    work_pool: loom-fargate
    job_variables:
      cpu: 1024
      image: registry.example.com/orders:latest
retry:
  max_attempts: 3
  delay_seconds: 300
```

- `pipeline` (required): dotted path `package.module.Class` to an `ETLPipeline`
  subclass.
- `params_type` (optional): dotted path to the `msgspec.Struct` whose fields
  become the flow's typed parameters. When omitted it is inferred from the
  pipeline's generic binding, `class DailyOrdersPipeline(ETLPipeline[DailyOrdersParams])`.
  An explicit `params_type` always wins; a pipeline that leaves the parameter
  unbound and omits the key is a `ConfigError` naming the ETL.
- `storage_config_path` (optional): the loom storage YAML the runner reads at
  flow-run time inside the container. Defaults to `/app/config.yaml`, as with
  `etl_flow`; `LOOM_STORAGE_CONFIG_PATH` still overrides it at run time.
- `retry` (optional): `max_attempts` counts every attempt, the first one
  included, and defaults to 3; `max_attempts: 1` never retries. `delay_seconds`
  is the wait between two attempts and defaults to 60.
- The ETL name is `etl:` when present, otherwise the file stem
  (`daily-orders.yaml` → `daily-orders`). It is the Prefect flow name and the
  deployment name, verbatim, unless the body sets `flow:` and `deployment:`
  (see [several deployments of one flow](#several-deployments-of-one-flow)).

The second shape is one file with an **`etls:` mapping** of name to the same
body:

In `config/etls/billing.yaml`:

```yaml
etls:
  monthly-close:
    pipeline: billing.pipelines.MonthlyClosePipeline
    schedule:
      cron: "0 3 1 * *"
    params:
      run_date: ${today-1d}
    tags: [billing]
  invoice-sync:
    pipeline: billing.pipelines.InvoiceSyncPipeline
    params:
      run_date: ${today}
```

Both shapes may appear across the files of one glob. A matched file that
declares neither `etls:` nor `pipeline` is a `ConfigError` naming the file, so
keep ETL declarations in their own directory (`config/etls/`) or in one `etls:`
file rather than next to the storage YAML.

### The run key of a Prefect run

`run_key_field` names the parameter whose value identifies the unit of work: with
`run_key_field: run_date`, the runs of one day share a run key. If the flow has a
`progress_store`, the next run of the key resumes what a failed one left undone. To choose
the key yourself, launch the run with the `run_key` parameter,
which comes before the field and is used as given:

```bash
prefect deployment run 'daily-orders/daily-orders' -p run_key=daily-orders-again
```

Without either, the run key is that of the flow run. `env`, `run_key` and `processes` are
parameters of every ETL flow, so your params type cannot have fields with those names. Nor
can it have `env` in a maintenance flow, or `env` and `start_from` in a backfill.

### One run of a deployment at a time

loom registers every Prefect deployment with a concurrency limit of 1. A run that
arrives while another works, or waits inside its process for a retry, stays queued until
that one ends. The limit is of the deployment, not of the flow: two deployments of one flow
run at once. It needs Prefect 3.8.5, the first version that keeps the place of a run while it waits
for a retry.

### Several deployments of one flow

By default a flow has one deployment of the same name. Several deployments
may instead group under one flow, for instance a daily run and a replay of
the same concept, each with its own YAML, schedule and even pipeline class.
In Python, pass `deployment=` to `etl_flow`, `maintenance_flow` or
`backfill_flow`; `name` stays the flow name:

```python
daily = etl_flow(name="orders-ledger", deployment="daily", ...)
replay = backfill_flow(name="orders-ledger", deployment="replay-model-by-day", ...)
```

In a YAML declaration, set `flow:` and `deployment:` in the body, as a
per-ETL document or as `etls:` entries, each keyed by its deployment or by
`<flow>/<deployment>`; any other key is a `ConfigError`, since it would
vanish from every name:

```yaml
etls:
  daily:
    flow: orders-ledger
    deployment: daily
    pipeline: ads.pipelines.MarketAdsPipeline
  orders-ledger/replay-model-by-day:
    flow: orders-ledger
    deployment: replay-model-by-day
    pipeline: ads.pipelines.MarketAdsReplayPipeline
```

- `etl:` keeps naming both the flow and the deployment. It cannot be combined
  with `flow:` or `deployment:`; a document with both is a `ConfigError`.
- `flow:` alone names both, like `etl:`, and must repeat the file name or
  the `etls:` key; a different value without `deployment:` is a
  `ConfigError`, since that name would otherwise vanish from every Prefect
  name.
- `deployment:` requires `flow:`; without it the declaration is a
  `ConfigError`.
- Names stay free-form (kebab-case is fine), may not be empty and may not
  contain `/`, which separates `<flow>/<deployment>`. Two declarations with
  the same flow and deployment are rejected as duplicates.

The YAML that `etl_flow(config_path=...)` reads does not name the flow: its
`flow:` and `deployment:` keys are ignored, and the names come from the
call.

A deployment not named after its flow changes every derived name:

| | Same name (or none) | `orders-ledger` / `daily` |
|---|---|---|
| Prefect flow | `orders-ledger` | `orders-ledger` |
| Prefect deployment | `orders-ledger` | `daily` |
| Tags | `[orders-ledger, *tags]` | `[orders-ledger, deployment:orders-ledger/daily, *tags]` |
| Entrypoint attribute | `orders_ledger` | `orders_ledger__daily` |
| Run key | `orders-ledger-<value>` | `orders-ledger__daily-<value>` |
| Backfill chunk ids | `orders-ledger-<chunk>` | `orders-ledger__daily-<chunk>` |
| Slack header and SNS subject | `orders-ledger` | `orders-ledger/daily` |

So the daily run and the replay of the same day never share their progress, and
one never skips the steps the other completed. A deployment named after its
flow, or left unnamed, takes the flow name alone. When the name or the value
has other characters than lower-case letters, digits, `-` and `_`, or the value
has a `-`, the run key is written in those characters and ends in a digest.
A run key given as it is, to `RunAttempt.first`, `DeploymentRunRequest` or a
run-progress store, keeps the same rule: 1 to 255 lower-case ASCII letters,
digits, `-` and `_`, or it is refused with `InvalidValue`.

The names of a grouped deployment are words of letters and digits joined by
single hyphens (`replay-model-by-day`), and the flow name must yield a Python
identifier (`2024-close` does not); anything else, `_`, `--` or a trailing
hyphen included, is a `ValueError` when the flow is built (a `ConfigError`
for a YAML declaration). So no grouped name contains `__`, and the attribute
maps back to one identity: two grouped deployments never share a key. A classic name keeps its looser rules, which
leaves one trap: a classic `orders-ledger__daily` and the grouped
`orders-ledger`/`daily` share the entrypoint attribute, though not the run key
or the run progress. A YAML declaration refuses the pair, as two declarations
mapping to one attribute; `flows_package=` and `deploy_flow` do not. Keep `_`
out of classic names to rule it out.

A `trigger.after` naming such a deployment uses `<flow>/<deployment>`. It is
checked when the trigger is read, by Prefect's rules only, since the upstream
may not be loom's (`dbt_nightly/prod` is fine): names may not be empty, the
text may not have surrounding spaces, and it holds at most one `/`
(`orders-ledger/` and `a/b/c` are refused).

### Placeholders count from the run's scheduled start

A parameter may hold a placeholder: `${today}`, `${today±Nd}`, `${yesterday}`,
`${now}` or `${now±N}` with `d`, `h` or `m`. Inside a flow run it counts from
the run's scheduled start, read in UTC, not from the moment the run executes:

- a scheduled run resolves against its slot, even when it starts late or
  after midnight;
- a retry, by the engine or through "Retry" in the UI, resolves against the
  same slot;
- a manual run resolves against the time it was created.

A late run's `${now}` therefore covers up to its scheduled time. The run name
follows the same rule.

Once resolved, the flow writes the values back to its own run: the
parameters the API stored for it, with each placeholder replaced by its value
(dates and datetimes in ISO 8601, a backfill's `start_from` included). Nothing
else is added or changed. The run then shows the window it processed, and a
run resubmitted from the UI ("Retry") or copied reproduces it exactly: its
parameters are concrete, so it makes no call. A retry inside the same process
(`retries`) still holds the placeholders it started with, resolves them to the
same values and repeats the call, which is harmless.

The update is a single attempt with a 10-second timeout. If it fails, the flow
logs it at `ERROR`, in the run's logs, and runs anyway; the run then keeps
showing the placeholders.

Because every attempt of a run resolves the same values, the run key,
and therefore the progress a retry resumes from, is stable across attempts.

### Running a deployment after another one

A per-flow YAML may name the deployment whose completed runs start this one,
and the parameters it copies from them:

```yaml
trigger:
  after: orders_ingest_daily
  inherit_params: [updated_at_from, updated_at_to]
```

`after` is the upstream deployment as `<flow>/<deployment>`, or a single name
when the flow and the deployment share it, as a loom ETL's do unless it sets
a [deployment of its own](#several-deployments-of-one-flow). The
deployer registers a Prefect `DeploymentEventTrigger` that fires on
`prefect.flow-run.Completed` of a run related to both that flow and that
deployment; a deployment name alone is only unique within its flow.

Each name in `inherit_params` is copied from the completed run's stored
parameters. Since the run records its placeholders resolved, the downstream
run receives the same concrete window. The name must therefore be stored on the
upstream run, which means declared under the upstream YAML's `params` (or
submitted with the run): a value the upstream flow only took from its
signature default is not stored, so it renders as empty text, which a `str`
field accepts as `""` and a `date` or `datetime` field fails to decode. The trigger passes each value as text,
so only a field declared exactly `str`, `date` or `datetime` can be inherited;
an optional field is refused because a null would arrive as the text `"None"`.

- Parameters not inherited take this deployment's defaults; a placeholder
  among them resolves against the downstream run's own creation time.
- If the upstream run could not record its parameters, the downstream run
  inherits the placeholder text and resolves it against its own creation
  time, which may not be the upstream slot.
- `trigger` and `schedule` may both be set, and the ETL then runs on both: on
  its schedule and after each completed upstream run.
- The upstream name is not checked against the deployments that exist: a
  trigger naming no deployment never fires.

The block is decoded strictly: `after` and `inherit_params` are its only keys,
`after` must name a deployment, without surrounding spaces in either part, and
each inherited name must be a field of the flow's params type.

The block decodes into `FlowTrigger` (`from loom.prefect import FlowTrigger`,
also in `loom.prefect.flow`). Building the flow runs
`FlowSettings.check_trigger` on it; a CI check can run the same
validation on a YAML file without building the flow:

```python
from datetime import date

import msgspec
import yaml

from loom.prefect.flow import FlowSettings


class MyParams(msgspec.Struct):
    run_date: date
    updated_at_from: str
    updated_at_to: str


settings = FlowSettings.from_mapping(
    yaml.safe_load(
        """
        trigger:
          after: orders_ingest_daily
          inherit_params: [updated_at_from, updated_at_to]
        """
    )
)
settings.check_trigger(MyParams, name="orders_report")
```

In CI, load the flow's YAML file instead of the inline document and pass the
flow's own params type.

It raises `ValueError` for a name that is not a field of the params type, or
whose field is not declared exactly `str`, `date` or `datetime`, and does
nothing when the trigger is `None`.

### Notifying on terminal states

The `notifications` list sends each terminal state of a run to one or more
sinks. Every entry names its `kind`; `on_failure` (default `true`) reports
`Failed` runs, `on_crashed` (default: the value of `on_failure`) reports
`Crashed` runs, and `on_completion` (default `false`) reports `Completed`
runs. Set `on_crashed: false` when a Prefect server automation already reports
crashes, so each crash arrives once. A crash notifies through Prefect's `on_crashed` hook; it does
not pause the deployment's schedules, as a failure does, since a crash is
usually the infrastructure's and the next run may succeed. An entry whose target is empty is skipped, so an environment
variable that is unset disables it:

```yaml
notifications:
  - kind: slack
    webhook_url: ${oc.env:SLACK_WEBHOOK_URL,""}
    channel: "#data-alerts"
    on_failure: true
    on_completion: true
  - kind: sns
    topic_arn: ${oc.env:ETL_FAILURES_TOPIC_ARN,""}
    on_failure: true
```

`channel` is optional; the webhook's channel otherwise.

`slack` posts to an incoming webhook. `sns` publishes to the topic through
boto3 (`prefect` extra) in the topic's region, with the default credential
chain, so the run's role needs `sns:Publish` on the topic. The subject is
`[<state>] <flow>`; the message carries the run details, loom's summary of the
run and the Prefect link, never the text of the error. A notifier that fails to
deliver logs a warning and never fails the run.

`${oc.env:...}` is resolved when the YAML is loaded, on the deploy host and
again on the worker, so the variable must be set in both environments.

The hooks run inside the flow's own process. A crash that kills it (out of
memory, an ECS `SIGKILL`) or happens before the flow is loaded notifies
nothing; to catch those, add a Prefect server automation on
`prefect.flow-run.Crashed` on your side.

For a deployment grouped under its flow, the Slack header and the SNS subject
read `<flow>/<deployment>`; a classic flow's read as before. The
`on_failure`, `on_completion` and `on_crashed` flags take a boolean or its
text (`"true"`, `"false"`, `"1"`, `"0"`), as an `${oc.env:...}` value
arrives; anything else is a `ValueError`.

### Validation before any deployment

Every declaration is read and checked, and its flow built, before the first deployment
is registered, so a broken file fails the whole run instead of leaving a partial
set of deployments behind. Each error is a `ConfigError` naming the ETL and the
offending value:

- `pipeline` and `params_type` must import and have the right kind: an
  `ETLPipeline` subclass and a `msgspec.Struct` subclass respectively.
- The params type must have no field named `env`, `run_key` or `processes`, the
  parameters of the flow itself.
- The pipeline must compile, `run_key_field` must name a field of the params type, and
  the `schedule` must hold a valid cron.
- The same ETL name (or flow and deployment) declared in two files, or twice
  across `etls:` entries, is rejected; the message names both files.
- Names stay free-form, but each must map to a Python identifier once hyphens
  are replaced by underscores (the same rule `etl_flow` applies to its flow
  body): `daily-orders` → `daily_orders` is fine; `sales.daily` or
  `2024-close` are rejected. Two names that collapse to one identifier
  (`daily-orders` and `daily_orders`) are rejected as well.

Deployment metadata (name, tags, parameters, schedule, work-pool job variables,
retry policy, run key field, notifications) is derived exactly as
`etl_flow` derives it, through the same loader.

### What the worker runs

A YAML-declared ETL has no module of its own, so the deployment's entrypoint is
a module loom owns, `loom.prefect.deploy.entrypoint.<attribute>`, where
`<attribute>` is the identifier derived above (`daily-orders` →
`loom.prefect.deploy.entrypoint.daily_orders`). That module rebuilds the flow
from the declaration file named by the `LOOM_ETL_CONFIG` environment variable.

The deployer fills that variable in two places: it exports it in its own
process for the duration of each deployment call (Prefect imports the
entrypoint on the deploy host too) and records it in the deployment's
`job_variables.env` as `LOOM_ETL_CONFIG=<uri of the declaring file>` so the
worker sees the same value. Keys you set under
`environments.<env>.job_variables.env` are merged with it; a declaration
that sets `LOOM_ETL_CONFIG` itself is a `ConfigError` naming the ETL, so the
recorded value is always the validated one.

Two consequences for the worker image:

- loom must be installed, since the entrypoint module lives in it.
- The declaration file must be reachable at the recorded URI from inside the
  container: bake `config/etls/` into the image at the same path, or point
  `config=` at a cloud URI the task role can read. The recorded value is the
  resolved path of the file (never the glob), so each deployment names exactly
  one file.

`LOOM_ETL_CONFIG` unset, or naming a file with no ETL for the requested
attribute, is a `ConfigError` at import time listing the known attributes.
The worker imports and validates only the requested ETL; sibling declarations
in the same file are checked at deploy time.

YAML-declared ETLs have no progress store; use `flows_package=` when an ETL
needs one, such as `S3RunProgressStore` (`loom.etl.deployment`).

### Trust boundary

A declaration file is executed configuration: its dotted paths are imported on
the deploy host and inside the worker, and the worker reads the file at every
run. Write access to it, and to anything it `includes`, therefore equals
deploy rights. Keep it in the image, or in a bucket whose write ACL matches the
image registry. Never embed credentials in the URI: it is stored in the
deployment's job variables in clear text. Anyone who can override job variables
in Prefect can override `LOOM_ETL_CONFIG`, and a declaration may not set
`LOOM_ETL_CONFIG` itself.

### Duplicates inside one file versus across files

A duplicate ETL name is always rejected as a `ConfigError`, and nothing is
deployed. Inside a single YAML document a repeated key (two `etls:` entries
with the same name) is refused while the file is parsed, and the error names
the file. Across files (two matched files, or a file and one it `includes`)
the error names both files.

---

## Running a deployment from another launcher

`DeploymentRunCoordinator` runs a deployment without Prefect, for example from a
Lambda handler:

```python
from loom.etl.deployment import (
    DeploymentIdentity,
    DeploymentRunCoordinator,
    DeploymentRunRequest,
    S3RunProgressStore,
)

coordinator = DeploymentRunCoordinator(
    identity=DeploymentIdentity.named("orders-daily"),
    pipeline=DailyOrders,
    params_type=DailyOrdersParams,
    run_key_field="business_date",
    storage_config_path="config/storage.yaml",
    progress_store=S3RunProgressStore(bucket="acme-etl-state"),
)


def handler(event, context):
    request = DeploymentRunRequest(params=event["params"], launch=context.aws_request_id)
    result = coordinator.run(request)
    return {"run_id": result.attempt.run_id, "attempt": result.attempt.number}
```

- The run key is the deployment's name and the value of `run_key_field`. Without that
  field it is the `launch` of the request: pass the launcher's own execution id, the same
  on every retry.
- A failed run raises its error and keeps its progress. The next launch of the same run
  key is the next attempt: same `run_id`, and the steps that succeeded are skipped.
- A launch after a success is a new run, and so is every launch without a
  `progress_store`. When a launch that worked on the completed run is delivered again, with
  the same `launch` value, nothing runs.
- A selection that leaves steps undone does not end the run: the next launch of the run
  key runs the steps that are left, and reads the `RUN_KEY` temporaries of the earlier ones.
- `include` names the processes or steps to run; an empty one runs none. `anchor` is the
  instant the placeholders count from.
- With retries and no `progress_store`, each retry repeats the steps that succeeded.

### One attempt at a time

With a `progress_store`, an attempt holds its run key while it runs. A second launch of that
key raises `RunKeyBusy` and runs nothing. Let the launcher try it again.

- An attempt that fails frees the key at once. One that is killed frees it when its hold runs
  out, at most 60 seconds later; change it with `lease=`. Wait at least that long between
  retries. The clocks of the hosts must differ by less than a third of the lease.
- An attempt that is frozen for longer than the lease can lose its key to the next one. It then
  ends with `RunKeyTakenOver` and logs `loom.etl.run_key_taken_over`. It checks the key before
  each step and each write, and stops there. A write that was already under way still finishes,
  and so does a step with a client target: those tables may be written twice. While the progress
  store cannot answer, the check only logs `loom.etl.run_progress_save_failed`. If it froze just before it deleted
  the `RUN_KEY` temporaries of a run it had completed, it deletes those of the next run. When
  that run cannot find them, delete its progress object to start it from its first step.
- An attempt killed right after its last step can leave `RUN_KEY` temporaries behind. The next
  run of the key deletes them when it starts.
- Progress that cannot be read stops the launch before any step. Delete the object to start the
  run from its first step.
- Nothing keeps these apart: launches without a `progress_store`, `ETLRunner` used directly, and
  two run keys or two deployments that write one table.

### The bucket of `S3RunProgressStore`

It needs the `aws` extra and an S3 that supports conditional writes. The role needs
`s3:GetObject` and `s3:PutObject` on the prefix, and `s3:ListBucket` on the bucket. Pass
`config=AwsClientConfig(region=..., url=...)` for another region or endpoint.

loom keeps the object of a finished run and never deletes one. Let an S3 lifecycle rule expire
them:

```json
{
  "Rules": [
    {
      "ID": "expire-loom-run-progress",
      "Filter": {"Prefix": "loom/run-progress/"},
      "Status": "Enabled",
      "Expiration": {"Days": 7}
    }
  ]
}
```

With 7 days, a failed run that nobody launches again in that time starts from its first step,
and a launch delivered again after that time runs as a new one.

## End-to-end example

A full working example with Polars and Spark pipelines, Delta Lake, and observability is
available in the companion repository:
[`dummy-loom-etl`](https://github.com/the-reacher-data/dummy-loom-etl).

---

## API reference

The ETL API reference is generated from public docstrings:

- [ETL API reference](../reference/api/etl)
- Schema types: `loom.etl.schema.LakeTranslator.annotation_type(ann)` returns the `FrameType` a
  contract field annotation declares.
