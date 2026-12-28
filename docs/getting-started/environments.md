# Environments, configuration and deploy checks

A loom application runs in one of five environments: `production`, `staging`,
`development`, `local` or `test`. One selector picks it, and the environment
then picks the configuration overlay, the logger defaults and whether the deploy checks
run. The pattern is the one Django, Spring and Rails use: secure defaults live
in code, configuration files override them, and nothing guesses the
environment on its own.

`LOOM_ENV` is the only variable loom requires.

| Environment | Abbreviation | Where it runs | Deployed |
|---|---|---|---|
| `production` | `prod` | live infrastructure | yes |
| `staging` | `stg` | shared infrastructure | yes |
| `development` | `dev`, `develop` | shared infrastructure, such as the development account | yes |
| `local` | | a developer's machine | no |
| `test` | | the test suite | no |

A deployed environment runs the deploy checks, refuses the insecure options and
limits the `LOOM__*` overrides. An abbreviation is accepted wherever an
environment is named; loom always reports the full name.

## Selecting the environment

The environment comes from, in order:

1. the `environment=` argument of the entry point: REST and Celery
   `create_app`, `bootstrap_worker`, `ETLRunner`, `StreamingRunner` (a
   Prefect flow's `env` parameter is not a selector: it only confirms the
   worker's `LOOM_ENV`, see below);
2. the `LOOM_ENV` variable;
3. `production`, when neither is given.

An unknown value, an empty `LOOM_ENV` included, stops startup with an error
listing the valid ones. It never falls back to another environment.

Production is the default so that a container started without the variable
runs with the secure defaults. Locally, the same default makes a forgotten
variable visible: the deploy checks run, and an error among them stops startup
with a message saying to set `LOOM_ENV=local`.

The application factories resolve the environment once and register it in the
container, so a use case that needs it injects it:

```python
from loom.core.environment import Environment


class DescribeDeployment(UseCase[Deployment, str]):
    def __init__(self, environment: Environment) -> None:
        super().__init__()
        self._environment = environment
```

Only `loom.core.environment_variables` names, and only `loom.core.environment`
reads, `LOOM_ENV`, the `LOOM__*` variables or any other `LOOM_*` variable; an
architecture test enforces it.

### Prefect flows

The `env` parameter of every loom flow and the keys of a flow YAML's
`environments` block are environments too: `production`, `staging`,
`development`, `local` or `test`, or an abbreviation. Any other key or value
fails, and so do two keys naming the same environment. `deploy_flow` and
`discover_and_deploy_etls` resolve `env` like the factories (default:
`LOOM_ENV`, else production), pick `environments.<env>`, and record the
environment as the deployment's `env` parameter.

A run takes its environment from the worker (`LOOM_ENV`, else production);
`env` only confirms it. A run whose `env` differs fails before anything runs,
so a deployment run on a worker of another environment fails loudly, and a
custom run cannot turn a production worker into a local one. Set
`LOOM_ENV` on each worker to the environment of its deployments.

## Configuration sources

From lowest to highest precedence:

1. defaults in code (the secure ones);
2. `base.yaml`, or the first explicit file;
3. `<LOOM_ENV>.yaml`, or each later explicit file in order;
4. the `LOOM__SECTION__KEY` variables.

Within any file, its own values win over the files it `includes`. Every entry
point loads its configuration this way (the REST and Celery factories, the
worker, `ETLRunner`, `StreamingRunner`, the Prefect flows, the migration
locator and `loom check --deploy`), and the deploy checks run on the final,
merged result.

### Files per environment

Keep one directory with a base and one overlay per environment:

```text
config/
  base.yaml          # everything shared
  local.yaml         # a developer's machine
  development.yaml   # deployed overrides of the development account
  test.yaml          # test-suite overrides
  production.yaml    # deployed overrides
.env                 # LOOM_ENV=local, for local runs (see below)
```

```bash
uvicorn --lifespan on --factory loom.http.fastapi.app:create_app
```

The factory reads `./config`, or the directory `LOOM_CONFIG_DIR` names. It
loads `base.yaml`, then `<environment>.yaml` when it exists. An overlay takes
the full name: `dev.yaml` is a startup error when the environment is
`development`. An environment without an overlay runs on the base alone; a
directory without `base.yaml` is a startup error. The Celery
`create_app(config_dir=...)` and `bootstrap_worker(config_dir=...)` do the
same, and so do `ETLRunner.from_yaml`, `StreamingRunner.from_yaml`, the
storage configuration of a Prefect flow run (`LOOM_STORAGE_CONFIG_PATH`) and
the migration locator when given a directory instead of a
file.

loom does not read `.env`: your runner does, for example
`uv run --env-file .env ...` or `env_file:` in docker compose.

Explicit files remain the other form, for layouts that do not fit a
directory:

```python
app = create_app("config/base.yaml", "config/eu.yaml", environment="production")
```

A factory takes one form or the other, never both.

An example layout:

In `config/base.yaml`:

```yaml
app:
  name: my_store
  code_path: src
  packages: [app]
stores:
  default:
    backend: sqlalchemy
    url: ${oc.env:DATABASE_URL}
```

In `config/local.yaml`:

```yaml
stores:
  settings:
    cursors:
      signing: ephemeral
  default:
    backend: sqlalchemy
    url: sqlite+aiosqlite:///store.db
```

`signing: ephemeral` is a random key per process; see the persistence guide.

In `config/test.yaml`:

```yaml
stores:
  settings:
    cursors:
      signing: unsigned
  default:
    backend: sqlalchemy
    url: sqlite+aiosqlite:///
```

In `config/production.yaml`:

```yaml
secrets:
  jwt: {file: /run/secrets/jwt}
  cursor_2026_10: {file: /run/secrets/cursor-2026-10}
app:
  rest:
    docs_url: null
    redoc_url: null
    openapi_url: null
    auth:
      jwt:
        secret: ${secrets:jwt}
        algorithms: [HS256]
        audience: my-store
        issuer: https://idp.example.com
stores:
  settings:
    cursors:
      current_key_id: "2026-10"
      keys:
        "2026-10": ${secrets:cursor_2026_10}
```

```bash
# .env
LOOM_ENV=local
```

The logger section refuses a key it does not declare, a removed one included
(`observability.log.environment`), and an `observability` section that
fails validation stops startup: a stale setting fails loudly instead of being
silently ignored.

### Where the configuration is found

Called with no path, every entry point loads the same directory: the one
`LOOM_CONFIG_DIR` names, else `./config`. This covers `create_app()`,
`bootstrap_worker()` and `Project.load()`, the Lambda handler, `loom check
--deploy`, `loom deploy manifest`, `loom schema bootstrap` and `verify`, the
Alembic `env.py` and `StoreSchema.from_config()`, and `LambdaTestClient()`.

```bash
LOOM_CONFIG_DIR=/srv/acme/config loom check --deploy
loom check --deploy            # ./config
loom check --deploy config/base.yaml config/eu.yaml
```

Every entry point loads its sources the same way: files and directories merge
left to right, a later one winning, and a directory stands for its `base.yaml`
then the overlay of the environment (`loom check --deploy config/ deploy/eu.yaml`).
An explicit path or `config_dir=` always wins over both. loom does not read
the project's `pyproject.toml`: it is absent at runtime, so the CLI and the
running application could disagree silently. A missing directory is a
`ConfigError` naming `LOOM_CONFIG_DIR`, `./config` and the path it tried.
`LOOM_CONFIG_DIR` takes a directory, not a file.

### `LOOM__*` overrides

A configuration key can be overridden from a variable named `LOOM__` plus
its path, with a double underscore between levels, as in ASP.NET Core and
pydantic-settings. In local and test any leaf can; in a deployed environment
only an allowlisted key can (below):

```bash
LOOM__OBSERVABILITY__LOG__LEVEL=DEBUG     # observability.log.level
LOOM__SQL__CONNECTIONS__ANALYTICS__POOL__SIZE=20  # sql.connections.analytics.pool.size
LOOM__STORES__DEFAULT__POOL__SIZE=1               # stores.default.pool.size
LOOM__CELERY__WORKER_CONCURRENCY=8                # celery.worker_concurrency
```

- A level is letters, digits and underscores; a `.` or `[` in a level stops
  startup. Each level matches the key the configuration declares at that
  place, whatever its case. A level the configuration does not declare is
  added in lower case; the section types that refuse unknown keys
  (`app.rest`, the `observability` sub-sections, `sql`, `celery`, `jobs`,
  `storage`, `kafka`, the bytewax runtime, `dynamodb`) then refuse a typo.
  The keys of `app`, a `sqlalchemy` store, `stores.settings` and the top of
  `observability`, which several readers share, are not checked.
- The first level must name a section the configuration declares or loom
  knows. Anything else (`LOOM__APPP__NAME`) stops startup with an error naming
  the variable. Two variables for the same key, or for a key and one of its
  parents, stop startup naming both.
- An override sets one leaf value. A value that is or holds a mapping
  (`{a: 1}`, `[1, {a: 2}]`) is refused, and so is a target the files declare
  as a mapping or a list holding mappings, whether the new value is null, a
  scalar or a list: an override cannot replace a structure. A list of
  scalars is a leaf.
- In a deployed environment an override may set only an allowlisted key:
  the operational keys loom ships (log levels, Celery and streaming worker
  counts and timeouts, SQL and store pool sizes, driver and DynamoDB
  timeouts; the full list and
  the reason for each are in ADR 0005, whose `database.*` and
  `persistence.dynamodb.*` entries are now `stores.*.<key>` for every store;
  `app.job_service` never takes a `module:Class` reference there),
  plus the keys your reviewed files
  list:

  In `config/base.yaml`:

  ```yaml
  config:
    overridable:
      - app.rest.version
      - sql.connections.*.default_limit
  ```

  `*` stands for one level.

  `config` is a reserved top-level section: loom reads it, so do not put
  your own keys under it.

  Any other key stops startup naming the variable; that includes the
  authentication settings, the deploy checks, the documentation and metrics
  paths and the per-query time limit (`max_execution_time`). `config` itself
  can never be overridden. An entry cannot start with `*`, and an entry
  that can match a key inside `checks`, `config`, `stores.settings.cursors`,
  `aws`, `sqs.queues`, `app.packages`, `services.defaults.lambda.handler` or a
  service's `trigger` or `stores`
  (`stores.settings.*.signing` and `services.*.trigger.job` included)
  stops startup naming the entry; the entries
  are checked at every load, in every environment. Any other key you list
  is a reviewed choice, much like setting it from `${oc.env:...}` in the
  files; the deploy checks still judge the merged value.
- An allowlisted key also changes every `${...}` placeholder in the files
  that references it: overriding `shared.timeout` changes each key set to
  `${shared.timeout}`. loom does not trace those references, so review them
  with the list. A key your files set from `${oc.env:...}` is controlled by
  the process environment because the files chose so.
- Values are literals. The value is parsed first and any string in it
  holding `${` is refused, however it is written (quoted, escaped as `\x24`,
  inside a list), so an override cannot reach another variable or a secret.
  A variable reaching inside a key whose value is an interpolation is
  refused too.
- Values parse as an OmegaConf dotlist (YAML 1.1), then the section types
  validate them:
  `5` is an integer, `false` a boolean and `[a, b]` a list. A list is
  replaced whole; its items cannot be set one by one. YAML 1.1 rules apply:
  `yes`, `no`, `on` and `off` are booleans, `1.10` becomes `1.1`, `0755` is
  octal, an empty value is null, ` #` starts a comment and `a: b` is a
  mapping, and so refused. A value that does not parse, a YAML tag that fails
  to construct included, stops startup naming the variable, never the
  value. Quote a value to keep it a string: with `app.rest.version` listed
  under `config.overridable`, `LOOM__APP__REST__VERSION='"1.10"'` sets the
  API version published in the OpenAPI document to the string `1.10`.
- At startup one WARNING line names the keys that came from variables. Their
  values are never logged.
- A log level on a parent cannot hide the deploy checks: the
  `loom.core.checks` logger sets its own WARNING level, so
  `LOOM__OBSERVABILITY__LOG__LEVEL=CRITICAL` still shows a check's
  warning and the silenced ids. To quiet them on purpose, name the logger:
  `named_levels: {loom.core.checks: ERROR}`.

What belongs in `LOOM__*`: operational tuning that changes per deployment
without changing the application: loom's allowlist, and what you add to it
for your own operational keys.

What does not: secrets, and the structure of the application (discovery,
routes, authentication mechanism), which belongs in the reviewed files. Do
not pass secrets through `LOOM__*`: the override line names every key it
sets.

The allowlist guards against careless per-deploy overrides, not against an
attacker. Whoever controls the process environment also controls `LOOM_ENV`,
`LOOM_CONFIG_DIR`, `LOOM_STORAGE_CONFIG_PATH`, `LOOM_ETL_CONFIG` and
`PYTHONPATH`, and so which files load and which code runs; protect the
environment itself (the task definition, its IAM permissions) for that.

The overrides apply to an application's configuration only. A per-flow
Prefect YAML defines a flow, not the process's configuration, and is read
without them.

### Secrets

On ECS, put secrets in the task definition's `secrets`. ECS reads them from
Secrets Manager or SSM Parameter Store with the task's execution role and
injects them as variables, and the YAML references them with
`${oc.env:...}`:

```json
{
  "containerDefinitions": [
    {
      "name": "api",
      "environment": [
        {"name": "LOOM_ENV", "value": "production"},
        {"name": "LOOM__OBSERVABILITY__LOG__LEVEL", "value": "INFO"},
        {"name": "LOOM__CELERY__WORKER_CONCURRENCY", "value": "8"}
      ],
      "secrets": [
        {
          "name": "DATABASE_URL",
          "valueFrom": "arn:aws:secretsmanager:eu-west-1:123456789012:secret:store/database-url"
        },
        {
          "name": "PAYMENTS_API_KEY",
          "valueFrom": "arn:aws:ssm:eu-west-1:123456789012:parameter/store/payments-api-key"
        }
      ]
    }
  ]
}
```

In `config/base.yaml`:

```yaml
secrets:
  cursor_2026_10: {secretsmanager: store/cursor-2026-10}
stores:
  settings:
    cursors:
      current_key_id: "2026-10"
      keys:
        "2026-10": ${secrets:cursor_2026_10}
  default:
    backend: sqlalchemy
    url: ${oc.env:DATABASE_URL}
payments:
  api_key: ${oc.env:PAYMENTS_API_KEY}
```

The variable is named, never interpolated.

On other platforms, declare each secret once under `secrets`, with the SSM
parameter or Secrets Manager secret that keeps it, and read it everywhere
else, stores included, by its name, `${secrets:<name>}`: each service opens
only the secrets it lists and those its stores read (see
[Secrets by service](../rest/secrets.md)). Every environment loads a file that
reads a secret any other way, such as loom 11's `${ssm:/path}`, as an error
that says how to declare it. A secret kept in a mounted file or a cloud object
(`s3://`, `gs://`, `abfss://`, the same paths `ConfigContext.from_yaml` reads) is
declared as `secrets.<name>: {file: <path>}`. A field typed `Secret` keeps the
value out of reprs, logs and dumps. `secrets` is loom's built-in resolver; a new
source of values is one more `ConfigResolver` passed to `create_app` or
`ConfigContext.from_yaml`.

loom has no check for secrets written into the configuration. Scan the
repository with [gitleaks](https://github.com/gitleaks/gitleaks), in
pre-commit and in CI:

In `.pre-commit-config.yaml`:

```yaml
repos:
  - repo: https://github.com/gitleaks/gitleaks
    rev: vX.Y.Z
    hooks:
      - id: gitleaks
```

Pin the latest gitleaks release.

In `.github/workflows/ci.yml` (a step):

```yaml
- uses: gitleaks/gitleaks-action@v2
  env:
    GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}
```

## Logger defaults

The log format follows the environment unless `observability.log.format` sets it
(see the [logging guide](../guides/logging.md)):

| Environment | Format |
|---|---|
| inside AWS Lambda | `lambda` (the runtime's own JSON) |
| `production`, `staging`, `development` | `json` |
| `local`, `test` | `text` |

## Deploy checks

In a deployed environment, every entry point runs the deploy checks on
its final configuration before any resource of the application or the runner
is built (for `create_app` and the worker, right after discovery, so
`checks.modules` may name the application's modules), in the spirit of Django's
`manage.py check --deploy`: REST and Celery `create_app`, `bootstrap_worker`,
`ETLRunner` and `StreamingRunner` built from a configuration, and the Prefect
flows through them. Each check has a stable id `<area>.<E|W><nnn>`: an `E`
check fails startup, a `W` check logs a warning.

| Id | What it finds |
|---|---|
| `loom.rest.E001` | The API authenticates no caller: none of a literal `app.rest.auth.jwt` or `app.rest.auth.api_gateway` mapping and the literal `app.rest.auth.custom: true` is set, or the trigger `auth` of an http service, which replaces it for that service, sets none. A `jwt` or `api_gateway` given by a placeholder fails, since it may resolve to null. |
| `loom.rest.W001` | The API publishes its documentation or schema: one of `app.rest.docs_url`, `redoc_url`, `openapi_url` is not `null`. |
| `loom.rest.W002` | A served route is `public` and changes state (`POST`, `PUT`, `PATCH`, `DELETE`): every served API's at `loom check`, the starting process's at startup. |
| `loom.rest.W003` | A FastAPI API serves Prometheus metrics without credentials. As written, `observability.prometheus.enabled` is set and is not the boolean `false`, and `observability.prometheus.public` is omitted or is not the boolean `false`. |
| `loom.rest.W004` | No deployed API serves a declared interface. The deploy commands report the names, including Python class names and YAML interface keys. A deployed FastAPI API counts as serving every interface. |
| `loom.rest.W005` | A FastAPI configuration exposes an enabled SQL endpoint over a writable connection. An omitted `readonly` or the literal `true` makes the connection read-only for the check. An omitted `sql_endpoint.enabled` or the literal `false` disables the endpoint for the check. The finding names each affected `sql.connections.<name>`. The check skips sections written as non-mapping values, including whole-section placeholders. |
| `loom.config.W002` | An OTLP exporter is set insecure for an endpoint that is not local: `observability.otel.enabled` and `observability.otel.config.insecure` are each neither absent nor the literal `false`, and `observability.otel.config.endpoint` is present and non-null and is not a literal URL whose host is `localhost`, `127.0.0.1` or `::1`. An endpoint holding a placeholder, or one that does not parse, counts as not local. The finding never shows the endpoint. |
| `loom.logger.E001` | `observability.log.format` is not `lambda`, `json` or `text`. |
| `loom.logger.E002` | `observability.log.level` or `named_levels` values are not a log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`, in capitals); one finding names every one. |
| `loom.discovery.W001` | A required group of `app.entry_points` has no installed entry point: it adds nothing to the scan. A typo in the name shows here; declare a legitimately empty group as `{group: <name>, optional: true}` to leave it out of the check. |
| `loom.cursors.E001` | `stores.settings.cursors` is configured and pagination cursors are not signed with a configured key (without that section no cursor is issued and nothing is checked): `stores.settings.cursors.signing` is set to anything but the literal `signed`, or `current_key_id` names no entry of `keys`. |
| `loom.cursors.E002` | Cursors are signed and a service that opens a store does not list, under `services.<service>.secrets`, the secret of every key of `stores.settings.cursors.keys`. `stores.settings` gives no service a secret. |

Processes that serve no HTTP (the worker and the runners) skip the
`loom.rest` checks. A runner built from a whole configuration (a file, a
directory, or the mapping `StreamingRunner.from_dict` takes) runs them;
`ETLRunner.from_dict` and `from_spark`, which receive only the storage and
observability sections, run none.

### Authentication bound by an installer

Configure `app.rest.auth.jwt` to use the built-in JWT verifier. For a custom
mechanism, list the package with your installer in `app.packages` and select
`app.rest.auth.custom: true`. The [custom authenticator example](../rest/identity.md#a-mechanism-of-your-own)
shows the installer and its startup resource check.

```yaml
app:
  packages: [shop.orders, shop.auth]
  rest:
    auth:
      custom: true
```

Start either configuration with the normal factory, for example
`uvicorn --lifespan on --factory loom.http.fastapi.app:create_app`. A Lambda HTTP function
can select its own mechanism with `trigger.auth`. Each section allows one
selector. `loom check --deploy` checks the written selectors and installer
settings without resolving placeholders. Composition resolves a selected custom
binding after sealing the container.

### Accepting a finding on purpose

List the id under `checks.silenced`, in the file of the environment that
accepts it:

In `config/production.yaml`:

```yaml
checks:
  silenced:
    - loom.rest.E001
```

The gateway in front authenticates every request.

A silenced check does not run, and every startup in a deployed environment
logs a warning naming the silenced ids, so the exception stays visible.

### Checks of your own

An application registers its own checks under its own area:

```python
# src/store/checks.py
from loom.core.checks import Finding, deploy_check
from loom.core.config import ConfigContext


@deploy_check("billing.gateway.E001")
def _no_sandbox_gateway(config: ConfigContext) -> Finding | None:
    if config.section_or_default("billing.gateway", str, "") != "sandbox":
        return None
    return Finding(
        message="billing.gateway is the sandbox in a deployed environment.",
        hint="set billing.gateway to the live gateway.",
    )
```

and lists the module in the configuration:

```yaml
checks:
  modules:
    - store.checks
```

Every run of the checks imports `checks.modules` first, at startup and in
`loom check --deploy` alike. `create_app` and the CLI put `app.code_path` on
the import path first; the worker and the runners import from the process's
own path, as they do their discovery modules. An unknown key under `checks`,
or a module that cannot be imported, is a configuration error.

### Running the checks in CI

`loom check --deploy` (in the `cli` extra) runs the checks without starting
the application, whatever the environment, and exits `1` when an error
remains:

```bash
loom check --deploy --env production config/
loom check --deploy config/base.yaml config/production.yaml
```

`--env` picks the overlay of a directory and defaults to `LOOM_ENV`. The
`LOOM__*` variables of the shell apply as at startup; those of the deployed
task do not, so keep security settings in the files. A set of checks runs when
the configuration declares the path it validates (`observability.log`,
`stores`, `stores.settings.cursors`, `app.rest`; `app.rest` also when
`app.entry` is `fastapi`), and the report lists `checked:` and `skipped:` paths.
The command cannot tell which process a configuration is for, so pass
`--skip app.rest` (repeatable, a configuration path) for a worker, ETL or
streaming configuration, as those processes leave the REST checks out at startup.
The configuration loads with loom's default resolvers, and the checks read
keys as written, so a `${secrets:<name>}` value no check reads needs no access. `app.code_path` (`src`
by default, relative to the first file) joins the import path as `create_app`
adds it, so `checks.modules` import here as well. The checks read
configuration keys only, so no secret needs to be reachable. A check
set whose path is used but whose third-party dependency is not installed (the
REST checks without FastAPI) is a configuration error naming the path, the
module and the extras, not a finding, so it cannot be silenced: install the
extra, or pass `--skip <path>` for a process that does not use it.

When `app.rest` is used, every command that loads the checked project
(`loom check`, `loom deploy manifest`, `loom deploy verify`) also reads the REST
declarations as startup reads them, once for `app.rest` and once per http
service. A declaration startup would refuse fails the
command, silenced or not, as `<where> cannot be composed: <startup text>`. The
REST declarations and the scan are read before any check is called, so a
refused declaration or a package of `app.packages` that cannot be scanned is
reported instead of a check that raises; an invalid `checks` section, a check
set that does not import and one id in two sets are still reported first.

## Tests

loom's own suite runs with `LOOM_ENV=test`. Do the same in yours, so the
applications your tests build skip the deploy checks and log to the console:

```python
# conftest.py
import pytest


@pytest.fixture(scope="session", autouse=True)
def _test_environment():
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("LOOM_ENV", "test")
        yield
```

A test about the production path passes `environment="production"` to the
entry point.
