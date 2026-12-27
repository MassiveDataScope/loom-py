# Secrets by service

The configuration is one for every service of an application, so a secret
written in a shared section would be read, and granted, to every service.
Every secret has a name instead: it is declared once under `secrets`, with
where it is kept, and read anywhere else by its name, `${secrets:<name>}`. A
service opens the secrets it lists and those the stores it opens read, no
other, and a deployment gives it read access to those alone, as it does with
[stores](stores.md).

The examples use `shop`, an invented web shop: its `storefront` service
charges orders through a payment gateway, and its `orders` service never
calls the gateway. Both use the `default` store.

```yaml
# config/base.yaml
secrets:
  db_url:          {ssm: /shop/production/db-url}
  payment_api_key: {secretsmanager: shop/production/payment-api-key}

stores:
  default:
    backend: sqlalchemy
    url: ${secrets:db_url}

payments:
  api_key: ${secrets:payment_api_key}
  timeout_s: 5

services:
  storefront:
    runtime: {kind: lambda}
    trigger: {source: http, interfaces: [CheckoutInterface]}
    stores: [default]
    secrets: [payment_api_key]
  orders:
    runtime: {kind: lambda}
    trigger: {source: jobs, queue: {name: jobs}}
    stores: [default]
```

```yaml
# config/local.yaml
secrets:
  payment_api_key: {value: test-key}
```

```python
class PaymentsConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]  # a secret goes in a Secret[...], Dsn or RedactedMap field, never str
    timeout_s: PositiveSeconds
```

`storefront` opens `payment_api_key`, which it lists, and `db_url`, which its
store reads; `orders` opens `db_url` alone.

## Where a secret is kept

Each entry of `secrets` writes exactly one key:

| Key | The secret |
|---|---|
| `ssm` | An SSM parameter, by its name. A `SecureString` is decrypted. |
| `secretsmanager` | A Secrets Manager secret, by its name or short ARN. |
| `file` | The text of a local file or a cloud object (`s3://`, `gs://`, `abfss://`), such as a PEM key, read as stored. A service that opens an `s3://` one is given read access to that object in the manifest (`s3_objects`). |
| `value` | The text itself, for `local.yaml` and tests. `loom check --deploy` refuses it in a deployed environment (`loom.secrets.E004`). |

Each key is written as it is: it holds no `${...}` placeholder and is never
resolved. Write the whole name in the file of each environment, such as
`/shop/production/payment-api-key` in `production.yaml`, or a `%VAR%`
variable: `/shop/%LOOM_ENV%/payment-api-key`. A dotted JSON tail works too in
`ssm` and `secretsmanager`: `/shop/db.host` fetches `/shop/db` and reads its
`host`. A secret is named by
letters, digits and underscores, not starting with a digit. No
`config.overridable` entry may open `secrets` or `services.*.secrets`.

## Reading a secret

Outside `secrets`, a value reads a secret only by its name. Every file is
held to this as it is written, before any of its values resolves, in every
environment and by every loom entry point (an API, a Lambda, `loom serve`,
Celery, ETL, Prefect, Kafka, Bytewax, Alembic), which all load through
`loom.core.config`. Loading a file fails, naming the file and the key, when a
value:

- fetches by a path: `${ssm:...}`, `${secretsmanager:...}`, `${file:...}`, or
  a `${secrets:...}` that does not hold a single name, such as loom 11's
  `${secrets:/shop/jwt}`. The message says how to move it: declare
  `secrets.<name>: {ssm: /path}` (or `secretsmanager`, or `file`) and read
  `${secrets:<name>}`;
- names its resolver with a placeholder, `${${which}:...}`, which no reading
  as written can know;
- is an `includes` entry that copies a key or calls a resolver other than
  `${oc.env:VAR}`: includes load before any service's secrets open, so an
  entry is a path, with variables at most;
- writes `${secrets:<name>}` inside a longer text, such as
  `https://pay.example/?key=${secrets:payment_api_key}`: a secret is the whole
  value of its key. Keep the whole text in the secret, or split it into keys
  of their own.

`secrets` is loom's own resolver: a resolver of yours named `secrets` is
refused.

A later file replaces the whole entry of a secret it declares again: a
`value` in `local.yaml` replaces the `ssm` of `base.yaml`, never joins it.

A name is letters, digits and underscores, not starting with a digit; anything
else in `${secrets:...}`, a slash, a dot, a hyphen, a nested placeholder or a
second argument, is read as a loom 11 path and refused. A name `secrets` does
not declare fails when its section is read, and in `loom check --deploy`.

## A reference until `reveal()`

`${secrets:<name>}` never fetches anything and never puts the value in the
configuration: it resolves to a reference to the secret, by its name, shown as
`***`. Loading the configuration, reading a section, copying what it decodes
and composing an application read no secret and call no AWS API. Only
`reveal()` reads the value, and it is the one place the grant is checked:

- for a secret the service opens, the value is read from where `secrets`
  keeps it the first time it is revealed and kept for the process;
- for any other, `reveal()` fails with `SecretNotGranted`, naming the secret,
  before anything is read.

Components reveal their secrets when they are built: the database engine, the
JWT verifier and issuer, the clients. A few sections check a secret when they
are read, such as a database URL's driver options; they read it through
`reveal()` too, under the same grant.

A reference may sit in a field of type `Secret[...]`, `Dsn`, `RedactedMap`
(`connect_args`, `storage_options`, Kafka's `extra`, ...) or `Any`/`object`,
which keeps it closed. `RedactedMap.reveal()` reveals every reference it
nests. In a field of any other type, such as `str` or a list of `str`, reading
the section fails with `SecretFieldError`, naming the key, whether or not the
service opens the secret: a secret read as text ends up in logs.

Two references to the same secret are equal and hash alike; comparing,
hashing or copying one never reads the value. A reference is not pickled: a
secret never leaves the process that opens it.

Copying a key of `secrets`, as `${secrets.payment_api_key.ssm}`, gives the
path where the secret is kept, never the secret: it opens nothing.

## Who opens a secret

- A service, the one `LambdaRuntime(service=...)` serves or else the one
  `app.entry` names (as a deployment sets it with `LOOM__APP__ENTRY`), opens the
  secrets it lists under `services.<service>.secrets` and those that a store it
  opens reads directly in `stores.<store>`. `stores.settings`, shared by every
  store, opens nothing, and neither does a value a store copies from another
  key. A service therefore lists the keys of its [encrypted fields](encrypted-fields.md).
  The service is fixed when the configuration loads, before any section
  is read, and never changes.
- A secret the service does not open is never read. Its section still reads,
  so `orders` can load `payments` for `timeout_s`; only `reveal()`, or any part
  of a `Dsn`, fails with `SecretNotGranted`, naming the secret.
- A process that serves no service (the `loom` commands, a FastAPI entry point,
  tests) opens every secret.
- Starting a service in a deployed environment opens every secret it opens at
  once, so a missing IAM permission fails the start, naming the secret, not
  the first request.
- Composing another service from the same project, as `loom deploy verify`
  does, reads the same configuration under that service's grant; `app` and
  `observability` are decoded again and the observers built again under it.
  The project and every application composed before keep their own grant.

Starting a service that lists a secret `secrets` does not declare fails.

### What the grant is for

IAM is the security boundary: in AWS each Lambda reads only the secrets the
manifest gives it. The grant inside loom checks that the declaration is
right, so a forgotten secret fails in the start-up tests instead of as an
`AccessDenied` in AWS. Several services composed in one process, as
`loom deploy verify` or a test does, share the values read and the components
already built; isolating them from each other inside one process is not a
goal.

## What `loom check --deploy` reports

| Id | Finding |
|---|---|
| `loom.secrets.E002` | A `${secrets:<name>}` that `secrets` does not declare. |
| `loom.secrets.E003` | A service listing a secret that `secrets` does not declare. |
| `loom.secrets.E004` | A secret written as a `value` in a deployed environment. |
| `loom.secrets.W001` | A secret no service opens: no deployed service can read it, though a local command may. |

## Limits

- When services are declared, `app.entry` decides which secrets open before
  any section is read. It is written as it is, or set with `LOOM__APP__ENTRY`:
  a placeholder fails, and a name that is no declared service opens none.
  Without `app.entry`, as a local command or a test runs, and with
  `app.entry: fastapi`, which serves no service, every secret opens.
- A secret written as a `value` is plain text in a local file, so it is not
  closed to a service that does not open it: `raw`, `document` and a dump of
  the configuration show it. Only a local command or a test reads one, since
  `loom.secrets.E004` refuses a `value` in every deployed environment.
- When the configuration serves a deployed environment (the one its entry
  point is given, else `LOOM_ENV`, else production), a secret is read only
  by its name. A value written straight into a `Secret[...]` field, such as
  `api_key: live-inline-key`, or an address written with its password into a
  `Dsn` field, fails to decode with a `ConfigError` naming the key: declare
  `secrets.<name>` and read `${secrets:<name>}`. An address with no password,
  such as `redis://cache:6379/0` or an IAM-auth Postgres URL, still decodes, and
  so does any literal in `local` and `test`.
- `create_app` learns a service pinned in code from the runtime: a
  `LambdaRuntime(service=...)`, or any runtime with a `service` property (see
  `loom.composition.ServiceRuntime`). `Project.load(service=...)` takes it
  directly.
- The SSM and Secrets Manager clients are configured from `aws:`. loom's entry
  points read through `loom.connections.aws.AwsSecretReader`. To set a region
  or clients of your own, pass
  `secret_reader=AwsSecretReader(ssm=SsmParameterReader(region), secrets_manager=SecretsManagerReader(region))`
  to `ConfigContext.from_yaml` or `LoadedConfig.from_sources`. A configuration
  loaded without a reader reveals `value` and `file` secrets and fails on
  `ssm` and `secretsmanager` ones.
- The values read are kept by the configuration that loaded them, for the
  process; a rotated secret takes a restart.
- Environment variables (`${oc.env:...}`, `credentials_ref`) are outside this
  rule: a deployment sets them per service.
- The rule knows loom's own resolvers. A resolver of your own that fetches a
  secret by its path is not refused, and every service it reaches reads it.
