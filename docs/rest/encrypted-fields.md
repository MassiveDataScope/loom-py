# Encrypted fields

A field declared with `EncryptedField()` is stored encrypted with AES-256-GCM.
The application reads and writes it as `str`; the database holds bytes that
only the application's keys open.

The examples use `shop`, an invented web shop that keeps the bank account of
its invoices.

## Declare and configure

Install the `encryption` extra, which brings `cryptography`, next to the
backend's own. Secrets kept in AWS also need the `aws` extra, and a local run on
SQLite needs `aiosqlite`:

```bash
pip install "loom-kernel[sqlalchemy,encryption]"
```

The `api` service below serves HTTP from Lambda, which needs the `lambda` extra.

The model, with the repository that [re-seals the rows](#re-seal-the-rows) after
a key change. Only `str` and `str | None` can be encrypted.

```{literalinclude} ../../tests/docs/examples/sealed_invoices.py
:language: python
```

The configuration. `stores.settings.encryption` names the keys and which one
seals; `secrets` says where each key is kept. A service lists the key secrets
under `secrets`, because `stores.settings` opens none
([Secrets by service](secrets.md)).

```{literalinclude} ../../tests/docs/examples/sealed_invoices.yaml
:language: yaml
```

`app.packages` names the package that holds the models and interfaces; replace
`tests.docs.examples.sealed_invoices` with yours.

The example has no authentication, and its route returns the account number to any
caller: encryption does not decide who may read a field. Protect yours with
[Authorization](authorization.md).

For a local run, `local.yaml` replaces where each secret is kept:

```{literalinclude} ../../tests/docs/examples/sealed_invoices_local.yaml
:language: yaml
```

Create each real key once per environment, and write its id in quotes:

```bash
openssl rand -base64 32
```

A key is exactly 32 bytes, in standard base64. A key id has 1 to 64 of
`A-Z a-z 0-9 . _ -`. `current_key_id` must be one of `keys`, and two ids cannot
hold the same key.

loom builds the keyring at start-up, only for a store that has a model with an
encrypted field, and keeps the keys in memory. A deployed service still opens
every secret it lists when it starts, used or not. Generating or applying a
migration needs no key.

`TestApp.running` writes its own `stores.settings`, without `encryption`. To
test a model with an encrypted field, start the service from its configuration
files:

```python
handler = create_app("base.yaml", "local.yaml", runtime=LambdaRuntime(service="api"))
with LambdaTestClient(handler) as client:
    response = client.get("/invoices/1")
handler.close()
```

## What it protects

It protects a database that is **read or stolen**: a direct query, a replica, a
dump or a backup without the key shows bytes. A value that was altered, or
copied to another table or column, does not open.

It does **not** protect a database that the attacker can **write**. A sealed
value is bound to its table and column, not to its row nor its database schema.
Whoever can already write to the database can:

- move a sealed value to another row of the same column, and it opens there;
- move it to a table of the same name in another database schema, and it opens
  there.

Nor does it protect against a compromised application, which holds the keys, or
against a caller who may already read the field through the API. Row-level
security and the application decide that.

## What loom refuses

| What | When |
|---|---|
| A type other than `str` or `str \| None` | The model is declared |
| An encrypted column that is also a primary key, scope, foreign key, unique, indexed, derived or filled by a server default | The model is declared |
| An encrypted column named in `__unique__`, `__indexes__` or a partial index | The tables are compiled |
| An encrypted column named in `__business_key__` | The model is declared, or later if its annotations do not resolve yet |
| A JSON column whose type holds a model with an encrypted field | The tables are compiled |
| A REST filter or sort field | The route is compiled |
| A filter or sort in a repository query, also through a relation (`IS NULL` works) | The query is built |
| A model with an encrypted field and no `stores.settings.encryption`, or an invalid keyring | Start-up |
| A service that does not open the secret of a key | Start-up |
| Such a model, or one that holds it, in MongoDB or DynamoDB | Start-up |
| An ETL contract that reaches an encrypted field | The contract is translated |
| A streaming `IntoSink` whose payload reaches one, ClickHouse and Delta included | The flow is compiled |
| A `@cached` repository that reaches one through its model, a relation, a projection or the return type of a `@cache_query`, also with the cache off | Start-up |
| A stored value that was altered, comes from another column or names an unknown key | It is read: `InternalError`, answered as a generic 500. The message names the table and the column, never the value |

loom does not see these, so check them yourself:

- `==` between two encrypted columns in a SQLAlchemy query you write is **not**
  refused, since SQLAlchemy needs it, and never matches: each value has its own
  nonce.
- `__checks__` and the `where` of a partial index are SQL text and may name the
  column.
- The cache check does not follow `Opaque` JSON, a nested model whose
  annotations cannot be resolved, a `ProjectionLoader` of your own, or a
  `@cache_query` that returns a plain `str`.
- SQL written as text receives the stored bytes, and writing with it does not
  encrypt. If the database accepts the value, it stays in clear and reading it
  fails.

## Migrations

The column is `sa.LargeBinary()`, `bytea` in Postgres, and that is what a
generated revision writes.

Changing an existing text column into an encrypted one is not a type change.
Postgres refuses the automatic cast. Never add `USING iban::bytea` to force it:
the column then holds the clear text as bytes, which loom cannot read.

The advised path, which loom does not test:

1. Add a new encrypted column.
2. Copy each value through the application, which encrypts it.
3. Drop the old column, and remember that backups and replicas taken before
   still hold the clear text.

**Renaming a table or a column makes its sealed values unreadable.** The
migration succeeds and reading fails. Treat it as the path above: a new name is
a new column that the application fills.

## Keys in AWS

- Keep them in **Secrets Manager**. Losing a key is losing the data, and a
  secret scheduled for deletion can be recovered for 7 to 30 days (a forced
  deletion has no such window).
- Encrypt the secrets with a **KMS key of your own**, one per environment.
  Rotating the KMS key does not change the application's key and re-encrypts
  nothing.
- **One secret per key, never overwritten.** The same id with another value
  makes everything sealed before unreadable. Give the deployment role no write
  access to them.
- **No automatic rotation**: it makes a new current version, so a service that
  restarts reads another key under the same id.
- An administrator writes each value once. It never goes through the YAML, the
  repository or the state of your infrastructure tool.
- Keep **copies outside the account**. Without them, the backups of a lost
  account are useless.
- Give each service **read access to the secrets it lists**, and `kms:Decrypt`
  on their KMS key. `loom deploy manifest` lists those secrets per service.

## Change a key

A key change takes two deployments, so that no running instance meets a value
it cannot open.

1. **Add the new key** to `keys`, and its secret to each service that holds
   the keys. `current_key_id` does not change. This must reach every service and
   worker.
2. **Point `current_key_id` to the new key.**

From step 2 you can go back to step 1: every instance holds both keys. Once
values are sealed under the new key, you cannot go back to before step 1. In a
single deployment, the old instances cannot read what the new ones write.

## Retire a key

A former key is needed while anything sealed with it remains.

### Re-seal the rows

Reading a row and saving it again is not enough: a change made in between would
be overwritten. `reseal_batch`, in the repository [above](#declare-and-configure),
locks a batch of rows with `SELECT ... FOR UPDATE` and rewrites them in the same
transaction, through the repository's own `update`. A `NULL` stays `NULL`. The
locks are Postgres's: SQLite ignores `FOR UPDATE`, so there no other writer may
run meanwhile.

Once every instance runs step 2, run it from a script of the application:

```python
invoices = app.repositories[Invoice]
await invoices.reseal(batch_size=500)
```

Call it outside a use case or job, so that each batch is a transaction of its
own. A batch holds its row locks until it ends, so keep it modest. After a
failure, such as a deadlock, run it again.

- Each rewritten row is a change like any other: an `UpdatedAtField` moves, and
  where the store audits the table (an `Audited` model, `schema.audit.enabled`)
  each encrypted column that changed is recorded, its value redacted. A `NULL`
  stays unchanged and is not recorded.
- Name every encrypted column of the model in the query and in the `update`.
- Batches follow the whole primary key, single or composite, such as the one of
  a row-level-security table, whose key holds the boundary column.
- With row-level security, run it under identities that together may **update**
  every row, inside `with IdentityContext.as_transport_caller(identity):` (from
  `loom.core.identity`). Without an identity it sees no row and ends with no
  error: only the count below proves it is complete.
- That identity expires after `identity.max_delegation_seconds` (3600 by
  default): the next batch raises `DelegationExpired`, and `reseal` would start
  again from the first row. For a longer scope, call
  `reseal_batch(after, batch_size)` yourself, over several `with` blocks.

### Count what is left

A sealed value carries its key id. Count with SQL, as a role that sees every
row ([Jobs that cross boundaries](postgres-rls.md#jobs-that-cross-boundaries)):

```sql
SELECT convert_from(substring(iban from 3 for get_byte(iban, 1)), 'UTF8') AS key_id,
       count(*)
FROM invoices
GROUP BY key_id;
```

The keyring is shared, so repeat it for each encrypted column (`notes` here) of
each table of each store; `NULL` is the rows without a value.

### Remove it

1. Every instance and pending transaction that seals with the former key is
   gone.
2. Re-seal.
3. The count is zero in every encrypted column of every table in every store.
4. Deploy without the key, both in `keys` and in the services' `secrets`, while
   the secret can still be read.
5. Revoke access to the secret, or archive it, only when no version that lists
   it can start again, a rollback included.

Keep a copy outside the application for as long as a backup needs the key.

## Key policy

Copy this, one per key, and keep it with the application:

| Item | Value |
|---|---|
| Key id and environment | |
| Owner | |
| Services that hold the key | |
| Created on | |
| Planned change on | |
| Where the backup copy is | |
| Limit | 2^32 values sealed with one key, over all instances together (NIST SP 800-38D). loom does not count them |
| If the key leaks | Change it **and** re-seal every row. Old backups, and anything already copied, stay readable with it |

## OWASP ASVS 5.0

The aim is level 2 for what concerns field encryption. The application meets it
with loom, not loom alone.

| Requirement | Who covers it |
|---|---|
| 11.2.1 validated library, 11.3.2 approved cipher, 11.3.3 integrity | loom: AES-256-GCM from `cryptography` |
| 11.2.2 change algorithm and keys, and re-encrypt | loom: replaces keys; the version byte leaves room for another algorithm, not implemented. Application: re-seal |
| 11.3.4 nonces never repeat (level 3) | loom: 96 random bits. Application: stay under 2^32 values per key |
| 14.2.1 nothing sensitive in the URL, 14.2.2 nor in caches | loom: refuses REST filters and the cache cases it sees. The rest is the application's |
| 16.2.5 logs follow the sensitivity of the data | loom: its own records. What the application logs is its own |
| 13.3.1 secret manager, 13.3.2 least privilege | Deployment: Secrets Manager, access per service |
| 11.1.1 key policy, 11.1.2 key inventory | Application: the [policy](#key-policy) above |
| 14.2.4 controls as documented for each kind of data | Both: loom encrypts; the application documents and checks |
| 16.5.1 generic message to the client | loom: a decryption failure is an internal error |
| 14.1.1 and 14.1.2 classify the data | Application |

**It is not level 3**: 13.3.3 asks for the key to stay inside an isolated module
(KMS or HSM), and here it is in the memory of the application. Wrapping a data
key with KMS (envelope encryption) is not done either.

## What to expect

- Losing the key is losing the data.
- Saving the same value again gives other bytes, so it counts as a change.
- The length of the stored bytes reveals the length of the value.
- The value is in clear in the API response, in the body of a job, in a Kafka
  message (`IntoTopic`), in what the application caches with `@cache_call` and
  in any log the application writes with the value itself.
- The `repr` of a model shows `***`; the `repr` of an input command, such as a
  `NewInvoice`, shows the value.
- loom's errors do not carry the value. But when another column of the same
  statement fails to convert, the SQLAlchemy error can keep every value, in
  clear, in its `.params`: do not log that attribute, and do not set
  `hide_parameters: false`.
- Do not lower `sqlalchemy.engine` to `DEBUG`: it writes the rows already
  decrypted, which `hide_parameters` does not prevent. loom leaves it at
  `WARNING`.
- One value that cannot be opened fails the whole page of a list, the `delete`
  of its row and any `update` that leaves it in place. An `update` that writes
  the column repairs it; otherwise repair or delete the row with SQL.
- Passwords are not encrypted: hash them with Argon2id in the application.
