# Secrets by service

The configuration is one for every service of an application, so a secret
written in a shared section would be read, and granted, to every service.
A secret has a name instead: it is declared once under `secrets`, read with
`${secret:<name>}`, and listed by the services that read it. A service opens
the secrets it lists and no other, and a deployment gives it read access to
those alone, as it does with [stores](stores.md).

The examples use `shop`, an invented web shop: its `storefront` service
charges orders through a payment gateway, and its `orders` service never
calls the gateway.

```yaml
# config/base.yaml
secrets:
  payment_api_key:
    ssm: /shop/production/storefront/payment-api-key

payments:
  api_key: ${secret:payment_api_key}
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

```python
class PaymentsConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    api_key: Secret[str]
    timeout_s: PositiveSeconds
```

## Where a secret is kept

Each entry of `secrets` writes exactly one key:

| Key | The secret |
|---|---|
| `ssm` | An SSM parameter, by its name. A `SecureString` is decrypted. |
| `secretsmanager` | A Secrets Manager secret, by its name or short ARN. |
| `value` | The text itself, for `local.yaml` and tests. `loom check --deploy` refuses it in a deployed environment (`loom.secrets.E004`). |

Each key is written as it is: it holds no `${...}` placeholder, neither a key
reference nor a resolver, and is never resolved. Write the whole name in the
file of each environment, such as `/shop/production/payment-api-key` in
`production.yaml`, or a `%VAR%` variable, as `${ssm:...}` and `${secrets:...}`
take it: `/shop/%LOOM_ENV%/payment-api-key`. A dotted JSON tail works too:
`/shop/db.host` fetches `/shop/db` and reads its `host`. No `config.overridable`
entry may open `secrets` or `services.*.secrets`.

## Who opens a secret

- A service, the one `LambdaRuntime(service=...)` serves or else the one
  `app.entry` names (as a deployment sets it with `LOOM__APP__ENTRY`), opens the
  secrets it lists. The service is fixed when the configuration loads, before
  any section is read, and never changes, so `app` and `observability` are
  read under it too. Each secret is fetched the first time it is read, once
  per configuration, by the same SSM and Secrets Manager clients the
  `${ssm:...}` and `${secrets:...}` resolvers use.
- A secret the service does not list is never fetched. In a `Secret[...]` or
  `Dsn` field it stays closed: the section reads, so `orders` can load
  `payments` for `timeout_s`, and only `reveal()`, or any part of a `Dsn`, fails
  with `SecretNotGranted`, naming the secret. In a field of any other type, the
  section read fails with `SecretNotGranted`, naming the key: a secret read as
  `str` ends up in logs.
- A process that serves no service (the `loom` commands, a FastAPI entry point,
  tests) opens every secret.
- Composing another service from the same project, as `loom deploy verify`
  does, gives its application a copy of the configuration that opens that
  service's secrets; the project and every application composed before keep
  their own.

Starting a service that lists a secret `secrets` does not declare fails.

## Stores keep their own placeholders

A store's credentials stay in its section, with `${ssm:...}` or
`${secrets:...}`: opening the store already grants them, so they are not
declared twice. Anywhere else, `loom check --deploy` refuses a `${ssm:...}` or
`${secrets:...}` placeholder (`loom.secrets.E001`), and the deploy manifest
will not list it for every service: declare it under `secrets` instead.

## No copy

`${secrets.payment_api_key.ssm}`, and the same key read through `oc.select` or
`oc.deprecated`, fail at startup and in `loom check`: a copy would carry where
a secret is kept to a key no service lists. Read the secret by its name. As
with stores, the rule reads the configuration as written, so a placeholder
that names the section copied from, or the resolver called, is refused too. It
does not see a copy made by a resolver of your own.

## What `loom check --deploy` reports

| Id | Finding |
|---|---|
| `loom.secrets.E001` | A `${ssm:...}` or `${secrets:...}` placeholder outside a store. |
| `loom.secrets.E002` | A `${secret:<name>}` that `secrets` does not declare. |
| `loom.secrets.E003` | A service listing a secret that `secrets` does not declare. |
| `loom.secrets.E004` | A secret written as a `value` in a deployed environment. |
| `loom.secrets.W001` | A secret no service lists: no deployed service can read it, though a local command may. |

## Limits

- When services are declared, `app.entry` decides which secrets open before
  any section is read. It is written as it is, or set with `LOOM__APP__ENTRY`:
  a placeholder fails, and a name that is no declared service opens none.
  Without `app.entry`, as a local command or a test runs, and with
  `app.entry: fastapi`, which serves no service, every secret opens.
- A secret written as a `value` is plain text in a local file, so it is not
  closed to a service that does not list it: `raw`, `document` and a dump of
  the configuration show it. Only a local command or a test reads one, since
  `loom.secrets.E004` refuses a `value` in every deployed environment.
- A `${secret:<name>}` is the whole value of its key. Written inside a longer
  text, a secret the service does not list fails the read of its section with a
  `ConfigError` naming it, since the text cannot be built without it.
- `create_app` learns a service pinned in code from the runtime: a
  `LambdaRuntime(service=...)`, or any runtime with a `service` property (see
  `loom.composition.ServiceRuntime`). `Project.load(service=...)` takes it
  directly.
- `${secret:<name>}` fetches through loom's own SSM and Secrets Manager
  resolvers, configured from `aws:`; an `ssm` or `secrets` resolver passed to
  `create_app` does not change it.
