# Row-level security recipe

A table where Postgres itself keeps each tenant to its own rows, a use case that
writes it and the test that proves it. Copy it, change the names, and replace
`tests.docs.examples` with your own package. loom's tests run this code.

**Needs** the `sqlalchemy` and `testing` extras, `asyncpg`, and `pytest` with
`pytest-asyncio`. It works on Postgres 14 or later only.

**The model and the use case**, for instance `app/billing.py`:

```{literalinclude} ../../tests/docs/examples/billing.py
:language: python
```

**The test**, for instance `tests/test_billing.py`. `ScopedPostgres` creates a
database with its roles and tables, connects as the application does and drops
everything afterwards. `scopes` says where the tenant comes from, here the caller's
verified `tenant` attribute:

```{literalinclude} ../../tests/docs/examples/test_billing.py
:language: python
```

It needs the URL of a superuser on a Postgres for tests:

```bash
docker run -d -p 5432:5432 -e POSTGRES_PASSWORD=test postgres:17-alpine
export LOOM_PG_IT_URI=postgresql+asyncpg://postgres:test@localhost:5432/postgres
```

Declare the `integration` marker in `pyproject.toml`:

```toml
[tool.pytest.ini_options]
testpaths = ["tests"]
pythonpath = ["."]
asyncio_mode = "auto"
markers = ["integration: needs Postgres"]
```

Then run `pytest tests/test_billing.py`. Without the URL, the tests are skipped.

**Your own configuration** needs the same `scopes`, `mode: external` and the names
of the schema, its roles and its users: copy the block in
[Configuration](../rest/postgres-rls.md#configuration) and replace its `scopes`
with `tenant: identity.tenant`.

**What usually goes wrong**

- Queries need no `WHERE tenant_id = ...`, but a row still needs its tenant. Take
  it from `Caller()`, never from the command.
- With no caller, a query returns no rows and a write is refused.
- The primary key and every unique key of the table contain `tenant_id`. Otherwise
  the application does not start.
- The application does not start as a superuser or with a `BYPASSRLS` user, which
  the policies do not restrain.
- In production the application never creates the tables: the migrator does.

**To go further**: scopes that only limit writes
([marking a model](../rest/postgres-rls.md#marking-a-model)), the
[bootstrap](../rest/postgres-rls.md#the-guards-bootstrap) and
[migrations](../rest/postgres-rls.md#ci-and-production-with-alembic).
