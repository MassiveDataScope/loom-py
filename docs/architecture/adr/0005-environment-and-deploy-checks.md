# ADR 0005: One environment selector, layered configuration and deploy checks

- Status: Accepted
- Branch: `hotfix/central-environment`
- Applies to: the release after loom-kernel 2.22.0

## Context

Before this decision loom had three notions of "environment", each with its
own values and default, and none connected to the configuration files:

- `loom.core.logger.config.Environment` (`dev`, `prod`). Unknown values mapped
  to `dev`, an empty value meant `dev`, and `LoggerConfig.environment`,
  `LogConfig.environment` and `configure_logging_from_values(environment=...)`
  carried it. The renderer and colours followed it: `prod` rendered JSON,
  anything else coloured console lines.
- `loom.prefect.FlowCtx.environment: str = "prod"`, set from the flow's `env`
  parameter and read by nothing.
- The Prefect flow parameter `env` (default `"prod"`) and the free-form keys
  of a flow YAML's `environments` block, which picked the work pool.

`create_app(*config_paths)` already merged several YAML files, and callers
listed `config/base.yaml`, `config/production.yaml` by hand. No variable could
override a key. Nothing checked that a deployed configuration was safe: an API
with no authentication and its OpenAPI schema published started in production
exactly as it did on a laptop. A malformed `observability` section silently
fell back to defaults, and an unknown logger key was ignored.

## Decision

Follow the pattern of Django, Spring and Rails: **secure defaults with explicit
escape hatches**, and **one place that tells the code which environment it is
in**. Insecure options stay available for local work and tests; they are
never the silent default, and in a deployed environment they warn or fail at
startup.

### One selector

`loom.core.environment` is the only module that names or reads loom's process
variables: the selector, the `LOOM__*` overrides and every other `LOOM_*`
variable (`LOOM_CONFIG_DIR`, `LOOM_STORAGE_CONFIG_PATH`, `LOOM_ETL_CONFIG`,
`LOOM_SPOOL_DIR`, the Spark test ones), which the rest of loom reads through
`loom_variable` and sets for a block through `scoped_loom_variable`.

- `Environment(StrEnum)`: `production`, `staging`, `development`, `local`,
  `test`. `is_deployed` is false for local and test only. Until loom 12,
  `development` was the developer's machine; `local` takes that role, so a
  development account runs the same checks as production.
- `parse` accepts the abbreviations `prod`, `stg`, `dev` and `develop`. The
  member, the overlay file and every report keep the full name, and an overlay
  named by an abbreviation is refused: it would be skipped in silence.
- `Environment.resolve(explicit=None)`: the explicit argument, else `LOOM_ENV`,
  else `production`. An unknown value, an empty `LOOM_ENV` included, raises
  `ConfigError` naming the valid values. It never falls back.
  `Environment.parse(raw, source=...)` applies the same rules to a value that
  names an environment without selecting the running one.
- Every entry point resolves it once and passes it on: to the logger, to the
  deploy checks, and into the container (`Kernel.create` registers it at
  `APPLICATION` scope with the configuration, before the modules run). The
  entry points are REST and Celery `create_app`, `bootstrap_worker`,
  `ETLRunner`, `StreamingRunner` and the Prefect flows. The public factories
  (`Kernel.create`, `ObservabilityRuntime.from_config`,
  `configure_logging*`) take `environment=None` and resolve it the same way.
  No module holds it in a global.
- Prefect: the flow parameter `env` and the keys of `environments` are
  `Environment` values; an unknown key or value fails. A run resolves the
  process environment (`LOOM_ENV`, else production) and `env` only confirms
  it (`Environment.confirm`): a run whose `env` differs fails before anything
  runs, so a run parameter cannot turn a production worker into a
  local one. `deploy_flow` and `discover_and_deploy_etls` resolve `env`
  like the factories, pick `environments.<env>`, and record the environment
  as the deployment's `env` parameter, so a run on a worker of another
  environment fails loudly.
- `tests/unit/test_environment_containment.py` fails when any other module
  names `LOOM_ENV`, `ENVIRONMENT`, a similar variable, a `LOOM_*` variable or
  the `LOOM__` prefix as a string literal; when, outside the environment
  module, any access to `os.environ`, `environ`, `os.getenv` or `getenv` is
  anything but a read of one variable named by a string literal that does not
  start with `LOOM_` (closed world: a dynamic key, iteration, `.copy()`,
  `dict(os.environ)`, a write or membership on a name fails, except in two
  allowlisted dynamic readers with their reason); and when src, the docs or
  the README name a `LOOM_*` variable loom does not own. Each failure class
  of the closed-world rule has one self-test, and one fixture shows the
  allowed shape;
  `tests/unit/test_domain_containment.py` fails when any other module of loom
  names an environment, in full or abbreviated (`test` aside), with one exemption keyed by file and literal for a literal
  that is not one.

Precedents: Rails' `RAILS_ENV` and Spring's active profile select the
configuration; ASP.NET Core treats an unset `ASPNETCORE_ENVIRONMENT` as
`Production`; Django and Flask ship with debug off unless a setting turns it
on.

### The default is production

A forgotten variable in a container fails safe: the application runs with the
production defaults and the deploy checks. A forgotten variable on a laptop
fails loudly: the deploy checks run there too, and their error says to set
`LOOM_ENV=local`. The opposite default would let a container missing one
variable serve as a local build without a word.

### Configuration sources

`LOOM_ENV` is the only required variable. Precedence, lowest first:

1. defaults in code;
2. `base.yaml`, or the first explicit file;
3. `<LOOM_ENV>.yaml`, or each later explicit file;
4. `LOOM__SECTION__KEY` variables.

Within any file, its own values win over its `includes`.

- `create_app(config_dir=...)`, the Celery `create_app(config_dir=...)` and
  `bootstrap_worker(config_dir=...)` load `base.yaml`, then
  `<environment>.yaml` when it exists. Explicit file lists keep working: they
  are the explicit form, not a legacy one. A factory takes exactly one form.
  `ETLRunner.from_yaml`, `StreamingRunner.from_yaml`, the Prefect storage
  configuration and the migration locator take a file or a directory, which
  `config_source_paths` layers the same way.
- Migrations: Alembic has no application entry point, so the locator still
  falls back to the default config directory (`LOOM_CONFIG_DIR`, else `./config`)
  when given no path; an explicit path may name a file or a directory, layered by `LOOM_ENV` like the application. `app.code_path` is
  put on `sys.path` by one function, `loom.core.locator.add_code_path`, for
  `create_app`, the CLI and the locator alike: relative to the first file's
  directory, once, and only when the directory exists.
- `loom.core.config.ConfigContext.for_application` is the one constructor
  every application load goes through: REST and Celery `create_app`,
  `bootstrap_worker`, `loom check --deploy`, `ETLRunner.from_yaml` (and so
  the Prefect flows), `StreamingRunner.from_yaml`, the migration locator and
  `load_kafka_settings`. A per-flow Prefect YAML defines a flow, not the
  process's application configuration, and is read without overrides.
  `ConfigContext.from_yaml` is the raw loader and applies none.
  `Kernel.create` loads no configuration, so it takes only `environment=`.
- `LOOM__*` variables are built on OmegaConf: they become a dotlist
  (`OmegaConf.from_dotlist`) merged as the last layer. A double underscore
  separates levels, as in ASP.NET Core and pydantic-settings. Each level
  is letters, digits and underscores, and matches the declared key
  case-insensitively, walking the configuration as written so no placeholder
  is resolved; an undeclared level is added in lower case. The first level
  must name a section the configuration declares or `ConfigSection` lists;
  anything else is a startup error naming the variable. Two variables for the
  same key, or for a key and one of its parents, are refused naming both, and
  the merge follows the resolved keys. Deeper typos are refused by the section
  structs that forbid unknown fields, which are those with a single reader:
  `app.rest` and below, the `observability` sub-sections, `sql`, `celery`,
  `jobs`, every `storage` struct, `kafka`, the bytewax runtime, `dynamodb`
  and the flow config. `app`, `database`, `persistence` and the top of
  `observability` are
  decoded in part by several readers and accept keys another reader owns;
  `ai` keeps its own validation.
- An override sets one leaf value. A value that is a mapping, or a list
  holding one at any depth, is refused, and so is a target the files declare
  that way (`app.rest.disable_routes`), whatever the new value: an override
  cannot replace a structure. Lists of scalars are leaves.
- In a deployed environment an override may set only an allowlisted key.
  A denylist of reviewed keys kept missing paths (`prometheus.enabled`, the
  REST interfaces, `code_path`); an allowlist names the keys opened instead
  of the keys forgotten. loom ships `loom.core.config.overrides.OVERRIDABLE`,
  below, and an application extends it only in its reviewed files, under
  `config.overridable`: a literal list of dotted keys, `*` standing for one
  level but never the first. An entry inside `checks` or `config` is a
  startup error naming the entry: both are read as written, so the files
  could not route them to the environment any other way. Most other keys
  (`app.rest.auth.jwt.audience`, say) the files could already set from
  `${oc.env:...}`, so listing them is the same reviewed choice; a deploy
  check still judges the merged value. The entries are
  checked at every load, in every environment and with or without a
  variable, so a bad entry fails locally first. `config` can never be
  overridden, in any environment. Keys match case-insensitively and exactly;
  an entry covers no sibling or child. In local and test any leaf may
  be overridden. The `checks` section is also read as written, and a
  placeholder anywhere in it is a `ConfigError`.
- An allowlisted key also changes every `${...}` placeholder in the files
  that references it: overriding `shared.timeout` changes each key set to
  `${shared.timeout}`. loom does not trace those references; the files are
  reviewed for them, as for `config.overridable` itself. A key the files set
  from `${oc.env:...}` is controlled by the process environment because the
  files chose so.

| Key | Why it is safe to change per deploy |
|---|---|
| `observability.log.level` | Verbosity only; what is logged does not change, how much does. |
| `observability.log.named_levels.*` | The same, per stdlib logger (a noisy library). |
| `celery.worker_concurrency` | Capacity of a worker; tasks and their routing do not change. |
| `celery.worker_max_tasks_per_child` | Process recycling; a resource limit. |
| `celery.worker_prefetch_multiplier` | Queue fairness against throughput; a capacity knob. |
| `celery.runtime.shutdown_timeout_ms` | How long shutdown waits for in-flight work. |
| `streaming.runtime.workers_per_process` | Capacity of a streaming process. |
| `streaming.runtime.epoch_interval_ms` | Snapshot cadence; a throughput and recovery trade-off. |
| `streaming.runtime.force_shutdown_timeout_ms` | How long shutdown waits for in-flight work. |
| `sql.connections.*.pool.size` | Connection pool capacity. |
| `sql.connections.*.executor_threads` | Executor capacity. |
| `sql.connections.*.connect_timeout` | Network timeout. |
| `sql.connections.*.read_timeout` | Network timeout. |
| `database.pool.{size,max_overflow,timeout,recycle}` | Connection pool capacity, checkout wait and connection age. |
| `persistence.dynamodb.pool.size` | Connection and thread capacity. |
| `persistence.dynamodb.{connect_timeout,read_timeout,max_attempts}` | Network timeouts and retry budget. |

The SQL timeouts, `pool.size` and `executor_threads` must be above zero; a
`0` fails when the section decodes. So must `database.pool.size`, `timeout`
and `recycle` and the DynamoDB timeouts and attempts; `max_overflow` may be
`0`. `database.url`, `database.connect_args` and `database.pool.pre_ping` stay
off the list: the first two say where and how to connect, the last is a
safety check. The Celery and streaming worker counts
and `worker_prefetch_multiplier` are not constrained.

Left off on purpose: anything that changes where data goes or who may reach
it (broker and result URLs, the OTel endpoint, CORS origins, documentation
and metrics paths, authentication, `checks`), the structure of the
application (discovery, interfaces, routes, `code_path`) and
`sql.connections.*.max_execution_time`, a security limit on every query.

The allowlist guards against careless per-deploy overrides, not against an
attacker. Whoever controls the process environment also controls `LOOM_ENV`,
`LOOM_CONFIG_DIR`, `LOOM_STORAGE_CONFIG_PATH`, `LOOM_ETL_CONFIG` and
`PYTHONPATH`, and so which files load and which code runs; the allowlist is
no boundary against that access.

- Values are literals: each value is parsed first and any string in it
  holding `${` is refused, so a quoted, `\x24`-escaped or nested placeholder
  cannot slip through; a variable reaching inside an interpolated key is
  refused too. Values parse as a YAML 1.1 dotlist (`5`, `false`, `no`,
  `[a, b]`, empty is null, ` #` starts a comment) and the msgspec structs
  validate them; a list is replaced whole. Any parse failure, a YAML tag that
  fails to construct included, becomes a `ConfigError` naming the variable;
  this module never logs or raises with an override's value.
- One WARNING line names the keys that came from variables, never their
  values. WARNING because it is written before the logger is configured.
- What belongs in `LOOM__*`: per-deployment tuning, the allowlist above and
  whatever the application adds to it. What does not: secrets and
  application structure.
- Secrets: on ECS, the task definition's `secrets` (`valueFrom` with a
  Secrets Manager or SSM ARN) inject them as variables, and the YAML reads
  them with `${oc.env:...}`. On other platforms each secret is declared under
  `secrets` and read by its name, `${secrets:<name>}`, at load. Do not pass secrets through `LOOM__*`:
  the override line names every key, and a `${...}` value is refused. loom
  builds no literal-secret check; the docs recommend gitleaks in pre-commit
  and CI.

Example on ECS (one container definition of the task definition):

```json
{
  "environment": [
    {"name": "LOOM_ENV", "value": "production"},
    {"name": "LOOM__OBSERVABILITY__LOG__LEVEL", "value": "INFO"},
    {"name": "LOOM__CELERY__WORKER_CONCURRENCY", "value": "8"}
  ],
  "secrets": [
    {
      "name": "DATABASE_URL",
      "valueFrom": "arn:aws:secretsmanager:eu-west-1:123456789012:secret:store/database-url"
    }
  ]
}
```

In `config/base.yaml`:

```yaml
database:
  url: ${oc.env:DATABASE_URL}
```

Stale keys fail where the section struct forbids unknown fields (above), and
an `observability` section that fails validation stops startup instead of
falling back to defaults.

### Deploy checks

`loom.core.checks` is one module, after Django's system check framework and
`manage.py check --deploy`:

- `@deploy_check("<area>.<E|W><nnn>")` registers a function of the loaded
  `ConfigContext` returning a `Finding(message, hint)` or `None`. The runner
  reports a `CheckResult(id, message, hint)` whose level is the letter of the
  id: `E` fails startup, `W` logs a warning.
- Ids are stable. loom's areas start with `loom.` (`loom.rest.E001`); an
  application registers under its own (`billing.gateway.E001`). A duplicate or
  malformed id is refused at registration.
- `CheckRun.enforce(scope)` runs only when the
  environment is deployed, on the final merged configuration; otherwise it
  logs one WARNING that the checks were skipped, naming the environment and
  `LOOM_ENV`, and reads no entry point. `scope` is a `CheckScope(required,
  excluded)` of configuration paths: processes serving no HTTP (the worker,
  the ETL and streaming runners, the maintenance flow) exclude `app.rest`,
  and the FastAPI recipe requires it. Runners run them before building any
  backend or agent runner.
- `checks.silenced: [ids]` silences by id, like Django's
  `SILENCED_SYSTEM_CHECKS`. The list is visible in the file of the environment
  that accepts the exception, and every deployed startup logs a warning naming
  the silenced ids.
- The `loom.core.checks` logger, a stdlib logger, sets its own WARNING level,
  and a parent at `CRITICAL`
  (the top-level level or `named_levels.loom`) cannot hide a check's warning
  or the silenced ids, in any environment; a named level on
  `loom.core.checks` itself is the explicit way to quiet them. A level on the
  logger rather than running the checks before logging is configured,
  because every entry point then writes them through the configured handlers
  whatever order it builds things in.
- `checks.modules: [dotted.module]` names the modules registering the
  application's own checks. Every run imports them first, so they run at
  startup and in CI alike. `create_app` and the CLI run the checks once
  `app.code_path` is importable; the worker and runners import from their own
  path, as for discovery. An unknown key under `checks` or a module failing
  at import is a `ConfigError`.
- Checks live in a `CheckSet`. Each entry point of the `loom.deploy_checks`
  group targets a `CHECKS` set and is named by the dotted configuration path
  its checks validate: `"observability.log"`, `stores`,
  `"stores.settings.cursors"`, `"app.rest"` and `"app.entry_points"` for loom's own.
  Config checks register with `CheckSet.register`. A check that needs the
  installed entry points, such as `loom.discovery.W001`, registers with
  `CheckSet.register_run_check` and receives the same `CheckRun` that runs it. A set is
  imported only when the process uses its path: the configuration declares
  it or the scope requires it, and the scope does not exclude it. A
  third-party module a used set needs that is missing is a `ConfigError`
  naming the path, the module and the extras the distribution metadata
  gives, never a finding, so `checks.silenced` cannot hide it; a missing
  module of loom itself propagates. The report lists the paths it `checked`
  and `skipped`, each skipped one with its reason (`not declared`, `left out
  by the process`). One cached read of the entry-point metadata plus the
  loom check modules is the whole production cost; non-deployed
  environments read none.

There is no plugin framework beyond that group: no tags and no dependency
ordering. Backends carry no checks of their own.

### Initial checks

Only settings loom already had, plus the one declaration that lets the
configuration select a mechanism bound by an installer.

| Id | Finding |
|---|---|
| `loom.rest.E001` | Neither a literal `app.rest.auth.jwt` mapping nor the literal `app.rest.auth.custom: true` is set: the API authenticates nobody. A placeholder `jwt` fails, since it may resolve to null. |
| `loom.rest.W001` | `app.rest.docs_url`, `redoc_url` or `openapi_url` is not `null`: the schema is published. |
| `loom.rest.W003` | A FastAPI API serves Prometheus metrics without credentials. As written, `observability.prometheus.enabled` is set and is not the boolean `false`, and `observability.prometheus.public` is omitted or is not the boolean `false`. |
| `loom.rest.W004` | No deployed API serves a declared interface. The deploy commands report the names, including Python class names and YAML interface keys. A deployed FastAPI API counts as serving every interface. |
| `loom.rest.W005` | A FastAPI configuration exposes an enabled SQL endpoint over a writable connection. An omitted `readonly` or the literal `true` makes the connection read-only for the check. An omitted `sql_endpoint.enabled` or the literal `false` disables the endpoint for the check. The finding names each affected `sql.connections.<name>`. The check skips sections written as non-mapping values, including whole-section placeholders. |
| `loom.config.W002` | `observability.otel.enabled` and `observability.otel.config.insecure` are each neither absent nor the literal `false`, and `observability.otel.config.endpoint` is present and non-null and is not a literal URL whose host is `localhost`, `127.0.0.1` or `::1`: the OTLP exporter is insecure for an endpoint that is not local. A placeholder in the endpoint counts as not local. |
| `loom.logger.E001` | `observability.log.format` is not `lambda`, `json` or `text`. |
| `loom.logger.E002` | `observability.log.level` or `named_levels` values are not a log level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`, in capitals); one finding names every one. |
| `loom.schema.E001` | A `sqlalchemy` store with `schema.roles` and no `schema.guard` serves an unscoped model that neither declares nor inherits `__privileges__`; one finding names every table. Judged where `app.packages` is scanned. |
| `loom.schema.E002` | A `sqlalchemy` store with `schema.migrations` serves a model that no group's `models` holds, or two do; one finding names every table. Judged where `app.packages` is scanned. |
| `loom.schema.E003` | In a `sqlalchemy` store where a user of `schema.database_users` names a `service`, the services that list the store in `services.<name>.stores` and the services its users name are not the same; one finding names both differences. Read as written. |
| `loom.etl.E001` | An `ETLPipeline` discovered in `app.packages` does not compile; one finding names every one. Only `loom check` judges it: start-up compiles the pipeline it launches. |
| `loom.etl.W001` | `storage` is declared and `app.packages` finds no `ETLPipeline`, so none was checked. Only `loom check` judges it. |

`app.rest.auth.custom: true` selects the `Authenticator` bound by an
installer discovered in `app.packages`. Startup resolves the binding after
sealing the container and validates its coroutine method and challenge.
`jwt` selects the built-in verifier independently of any binding. With neither
selector the API authenticates no caller. `loom.rest.E004` and configuration
decoding refuse sections selecting both mechanisms.

`create_app` registers the in-process job service when the `celery` section is
absent (with a warning) or the Celery extra is missing. A `celery` section
that fails validation stops startup.

The checks read keys as written (`ConfigContext.raw`) and resolve no
placeholder, so they run in CI without the application's secrets; a value
given by a placeholder is judged as written. The section of a
`ConfiguredInstaller` follows the same rule through `check_config`: decoded in
full when it holds no placeholder, judged on its shape (existence, forbidden
keys, required fields) when it does.

### CLI

`loom check --deploy [--env X] [--skip PATH]... <config>` runs the checks of
every path the configuration declares without starting the application, whatever the environment, prints each
finding with its id and hint, lists the silenced ids, and exits `1` when an
error remains. `<config>` is a directory (layered by `--env`, which defaults
to `LOOM_ENV`) or explicit files; it loads with loom's default resolvers, and
the `LOOM__*` variables of the shell apply (those of a deployed task do not,
which is why security settings belong in the files). A configuration does
not say which process it is for (a REST app may declare `celery`, a worker
may share `app.rest`), so the CLI does not guess: `--skip app.rest` checks a
worker, ETL or streaming configuration as those processes do at startup,
and the command prints a `checked:` and a `skipped:` line. `app.rest` is
also required when `app.entry` is `fastapi`.
`app.code_path` joins the import path as `create_app` adds it, so
`checks.modules` import. A used path whose check set needs a third-party
module that is not installed (the REST checks without FastAPI) fails with a
`ConfigError`, so run it with the same extras you deploy.

### Migration, no shims

loom has no external legacy, so the duplicates are removed outright:

- the logger's `Environment`, `LoggerConfig.environment` and
  `LogConfig.environment` are gone; `configure_logging(config, environment=...)`
  and `configure_logging_from_values(environment=...)` take the central
  `Environment`, resolved when `None`;
- `ObservabilityRuntime.from_config(config, environment=...)` hands it to the
  logger;
- `FlowCtx.environment` is gone, and the Prefect `"prod"` defaults with it.

## Coordination

`hotfix/strict-signed-cursors` adds `stores.settings.cursors.signing` (`signed` by
default, `ephemeral`, `unsigned`). Its check is not part of this decision.
After this branch merges, that branch registers `loom.cursors.E001` with
`@deploy_check` in a module its package already imports, and adds the package
to `_load_check_packages` in `loom.cli.check` so `loom check --deploy` sees
it. `loom.cursors.E001` applies only when a repository backend is
configured. The local fixture in `tests/unit/rest/test_deploy_checks.py`
that builds a REST app from its own YAML already sets
`stores.settings.cursors.signing: ephemeral`. The tests that will break are the
ones that start an application with a repository backend in a deployed
environment and expect it to start:

- `tests/unit/rest/test_deploy_checks.py`:
  `test_an_authenticator_declared_as_custom_starts_in_production`,
  `test_a_warning_is_logged_and_the_app_starts` and
  `test_a_silenced_error_lets_the_app_start_and_is_logged` (their projects
  declare a SQLite `database`);
- `tests/integration/celery_bootstrap/test_bootstrap_worker.py`:
  `test_bootstrap_worker_uses_top_level_observability_section`, which starts
  a staging worker with a `database`.

The deployed tests that expect a `DeployCheckError` or a `ConfigError` keep
passing, the error then listing the cursor finding too, and the
`loom check --deploy` tests declare no repository backend.

The four need the cursor setting in their configurations, or the id under
`checks.silenced`. The guide's overlay examples need the same setting.

When #371 rebases on this branch it must also:

- rename the cursor key example variables, which carry the `LOOM_` prefix
  in `docs/rest/stores.md` and
  `src/loom/core/stores/repository/cursor.py`, to `CURSOR_KEY_...`. `LOOM_`
  names belong to `loom.core.environment`, and the containment test fails on
  a `LOOM_*` name loom does not own;
- route the `os.environ` default of the cursor key sources (`environ=` in
  `abc/cursor.py`) through `loom.core.environment`, or add that file to the
  containment test's dynamic readers with its reason: the closed-world rule
  refuses a bare `os.environ` outside the environment module;
- keep `stores.settings.cursors.*` off the override allowlist. In a deployed
  environment `LOOM__STORES__SETTINGS__CURSORS__SIGNING=unsigned` then fails at
  startup as a key off the allowlist, before any deploy check runs;
- make its cursor configuration struct forbid unknown fields if
  `stores.settings.cursors` has a single reader, like the other single-reader
  sections.

**Resolved by ADR 0004 / #371.** The items above are done: `loom.cursors.E001`
is registered in `loom.core.stores.repository.checks` and `loom check --deploy`
imports that package; the four tests sign their cursors with a configured
key; the cursor key variables are `CURSOR_KEY_*` and are read through
`loom.core.environment.configured_variable`, which the AI providers'
`credentials_ref` now uses too, so the containment test lists one dynamic
reader; `stores.settings.cursors` stays off the allowlist and is protected like
`config` and `checks` against `config.overridable`; `CursorConfig` forbids
unknown fields.

## Consequences

- An application that sets no `LOOM_ENV` starts as production: JSON logs and
  the deploy checks. One without authentication fails at startup until it
  configures it, sets `LOOM_ENV=local`, or silences `loom.rest.E001`.
- Installers own custom authenticator registration and resource checks. The same
  entry point starts JWT and custom configurations.
- Flow YAML `environments` keys must be environment names or their
  abbreviations; two keys that name one environment are refused.
- An unknown key under a single-reader section, a malformed `observability`
  section, or a `LOOM__` variable that names no known section, sets a
  mapping, replaces a declared structure, names `config`, names a key off
  the allowlist in a deployed environment, or holds `${`
  stops startup, as does a `config.overridable` entry that is malformed,
  starts with `*`, or lies inside `checks` or `config`.
- The SQL timeouts, `pool.size` and `executor_threads`, the Celery
  `runtime.shutdown_timeout_ms` and the streaming runtime's
  `epoch_interval_ms` and `force_shutdown_timeout_ms` must be above zero.
- A named level below the top-level level takes effect for every logger,
  loom's own included: they are all stdlib loggers.
- A consumer's test suite must set `LOOM_ENV=test`, or every application it
  builds starts as production and runs the deploy checks.
- The migration locator resolves `LOOM_ENV`, applies the `LOOM__*` variables
  and puts `app.code_path` on `sys.path` (when the directory exists), as the
  application does.
- A Prefect worker must run with `LOOM_ENV` set to the environment of its
  deployments; a run whose `env` differs fails.

> Renamed in 12.0.0: ObservabilityRuntime → Observability.
