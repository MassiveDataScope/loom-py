---
name: loom-kernel
description: Judgement and house rules for writing, reviewing and migrating code that uses loom-kernel (use cases, rules, computes, repositories, jobs, installers, ETL pipelines, tests). Use it whenever the project depends on loom-kernel (in pyproject.toml or requirements) or its code imports `loom`, together with the `loom-devtools` MCP server for the API of the installed version.
---

# loom-kernel

This skill holds the criteria for writing loom code: which primitive fits
which problem, and what not to do. It does not describe the API. The API of
the version installed in the project comes from the `loom-devtools` MCP
server, which answers for that exact version and works offline.

## The `loom-devtools` tools

| Tool | Use it to |
|---|---|
| `info` | Read the installed loom-kernel and loom-devtools versions, the installed and missing extras, and whether the answers describe the installed loom-kernel (`version_mismatch`). |
| `api_search` | Find a public symbol by name or text. |
| `api_get` | Read a symbol's signature, docstring, module, the extra it needs and its relations; one that is not listed may still exist. A class comes with the signature of each member it defines. |
| `docs_search` | Search the documentation of the installed version (configuration keys, guides). |
| `docs_get` | Read a section with those below it, by the slug `docs_search` or `upgrade_notes` gives. When they are too long together, `subsections` lists the ones to read apart. |
| `check` | Run `loom check --deploy --format json` and get its findings. |
| `explain_check` | Read what a check id means and how to fix it. |
| `upgrade_notes` | List the breaking changes between two versions, and the migration guides that say how to apply them. |

If `version_mismatch` is true, the index was built from another loom-kernel
version than the installed one: align both packages (`loom-devtools` is pinned to
the same version as `loom-kernel`) before trusting `api_get`,
`docs_search` or `docs_get`.

## Recipes

Before you write one of these, read its recipe with `docs_get`. It is a whole
example, code, test and project setup, that loom's own tests run. Adapt it, and
look up only what it does not cover.

| To write | Read |
|---|---|
| A use case, with computes and rules, or one that loads and changes an entity | `recipes/use-case.md#use-case-recipe` |
| An ETL step or pipeline, and its test | `recipes/etl-step.md#etl-step-recipe` |
| A job that reads a queue, and its test | `recipes/job.md#job-recipe` |
| A client or adapter with its settings, bound by an installer | `recipes/installer.md#installer-recipe` |
| A table each tenant sees only its rows of (row-level security), and its test | `recipes/row-level-security.md#row-level-security-recipe` |

## Workflow

1. Read the recipe of what you are about to write, if there is one.
2. Call `info` when an import fails or an extra may be missing: an API that needs
   a missing extra is not available until the project installs it.
3. Before using a loom symbol that neither the recipe nor this project shows,
   look it up with `api_search` and read it with `api_get`. Names change between
   major versions; do not write an import from memory.
4. Before writing a configuration key that neither shows, find it with
   `docs_search`. Do not invent keys or sections.
5. Write the code, following the criteria below.
6. Run `loom check --deploy --format json` (the `check` tool) and fix what it
   reports, repeating until no error remains. Read a finding with
   `explain_check` before changing anything. A worker, ETL or streaming
   configuration passes `--skip app.rest`. A job in `jobs_without_service` is
   one that no declared service runs: add it to a service unless another
   deployment runs it. The command needs the `cli` extra.
7. When the project moves to another loom version, read `upgrade_notes`
   between the two versions first, then read each of its `guides` with
   `docs_get`, following `subsections` for the areas the project uses.

## Use cases, rules and computes

- **`UseCase`** holds one business operation. Its `execute()` contains the
  business decision; inputs arrive already loaded, derived and validated.
- **`Compute`** derives or normalises a command field (trim a name, derive a
  subtotal). Computes run after the declared entities are loaded, in
  declaration order.
- **`Rule`** validates before `execute()` runs: `Rule.check` passes one or
  more fields to a validator, `Rule.forbid` refuses when a condition holds,
  `.when_present` is for a `Patch` field that may not have been sent. A failing
  rule raises a rule violation and `execute()` never runs.
- The order is fixed: loading, then computes, then rules, then `execute()`. Do
  not repeat a rule's validation inside `execute()`.
- Prefer the input markers to manual loading: `LoadById` and `Load` fetch an
  entity before `execute()`, `Exists` checks one without loading it. Their
  `on_missing` policy decides what a miss gives: `OnMissing.RAISE` raises
  `NotFound` (404 over HTTP), `RETURN_NONE` makes a load inject `None`,
  `RETURN_FALSE` makes `Exists` inject `False`. Defaults differ by marker; read them with `api_get`.
- Inputs are a `Command`; use `Patch[T]` for fields of a partial update.
- To call another use case, inject `ApplicationInvoker`; do not import and
  instantiate the other use case.
- A short, local `if` can be clearer than a `Rule`. Use the DSL when the
  validation is reusable, declarative or must run before `execute()`.
- Set `read_only = True` on a use case that never writes, so no transaction
  is opened.

## Repositories by capability

- A use case states the repository capabilities it needs in its third type
  parameter, for example `UseCase[Order, Order, Creatable[Order]]`. The
  capabilities are `Readable`, `FieldReadable`, `Creatable`, `BulkCreatable`,
  `Updatable`, `Deletable`, `Listable` and `Countable`; `RepoFor` is the full
  CRUD surface. Ask for the narrowest one that works.
- The use case reaches its model's repository through `self.main_repo`. It
  never builds infrastructure; other dependencies arrive through its
  constructor and the container resolves them.
- A repository returns domain models, not ORM rows or driver documents. A
  custom repository declares its capabilities by inheriting the protocols and
  is registered with `repository_for`.

## Jobs

- A `Job` is a unit of work that runs outside the request. It is not a
  `UseCase`, but it declares `computes`, `rules` and `execute()` the same
  way, and it takes primitive parameters.
- Dispatch from a use case through an injected `JobService`. Prefer
  `dispatch_after_commit`: the job is sent only if the transaction commits,
  and a rollback discards it.
- A job that touches data goes through an injected repository, as a use case
  does.
- Consider `Job` before adding another task library; loom runs jobs inline,
  on Celery or on a queue from the same declaration.

## Composition through installers

- An application is composed from configuration: discovery finds the use
  cases, jobs, callbacks and installers. Use cases, jobs and callbacks need no
  installer.
- An `Installer` binds what the container cannot build on its own (a client,
  a gateway, a port's adapter). Write one installer per area or configuration
  section, never one per class.
- An installer with settings of its own extends `ConfiguredInstaller`, naming
  its `section` and `settings_type`; a wrong section, or a missing one whose
  settings have a required field, is a `ConfigError` at start-up and in
  `loom check --deploy`.
- A resource that opens and closes (a pool, a client) is declared in
  `Installer.resources`, so the application opens and closes it in order.
- Test doubles replace dependencies through `loom.testing.Override`, never by
  binding a repository capability key in an installer. Production
  dependencies always belong in an installer.

## Configuration and environment

- The environment comes from the entry point's `environment=` argument or
  `LOOM_ENV`, and defaults to `production`. Inject `Environment` where code
  needs it; never read `LOOM_ENV` or `LOOM__*` variables with `os.environ`.
- Keep security settings in the configuration files, not in deploy-time
  environment variables, so `loom check --deploy` sees them.
- To accept a finding on purpose, list its id under `checks.silenced` in the
  file of the environment that accepts it, with the reason next to it. Do not
  work around a check by other means.
- Tests run with `LOOM_ENV=test` (an autouse fixture in `conftest.py`).

## Data types

Decide the base by one question: does the object cross a process boundary
(decoded or encoded: configuration, a message, a payload, a stored row)?

| Object | Base |
|---|---|
| A contract the application owns (closed, keyword-only, immutable) | `StrictStruct` |
| An open contract that crosses a boundary (configuration, a wire envelope) | `LoomFrozenStruct` |
| A persisted model | `BaseModel` |
| A value that only lives in memory (a spec, a plan, a result) | `@dataclass(frozen=True, slots=True)` |

Do not use plain `msgspec.Struct` for these roles, and do not give a struct
base to an object that holds types or functions: it would look serialisable
without being so.

## Testing with `loom.testing`

- Unit-test a use case with `UseCaseTest`, which runs the real execution
  plan (computes, rules, loading) without HTTP. Give it an
  `InMemoryRepository` as the main repository.
- Build test data with `make(Model, field=...)`. It needs the `testing`
  extra. Pass only the fields the test needs, and pass explicitly every value
  the test asserts on: generated values are valid but not stable. A rule that
  spans fields gets a `SampleFactory` next to the type.
- At HTTP level, use `HttpTestHarness` and swap dependencies with
  `Override.repository(Model, double)` or `Override.instance(Key, value)`.
- To check what a dependency received, prefer `RecordingRepository` to mocks.

## ETL pipelines

- Each transformation is an `ETLStep` with explicit sources (`FromTable`,
  `FromFile`) and target (`IntoTable`, `IntoFile`). Steps group into an
  `ETLProcess`, processes into an `ETLPipeline`, and `ETLRunner` runs it.
- Parameters are a typed `ETLParams`. Filters and partitions refer to them
  through the `params` proxy, never to hard-coded values.
- The write mode is declared on the target (`append`, `replace`,
  `replace_partitions`, `replace_by`, `replace_where`, `upsert`, `update`) and
  validated when the pipeline compiles.
- Configuration values and secrets a step needs come through `FromConfig`,
  not environment variables read in the step.
- Test a step through its `execute`, with `PolarsStepRunner` from
  `loom.etl.testing`: seed the sources, run, and assert on the `StepResult`
  (`assert_schema`, `assert_count`). Compare the schema with the project's
  own declaration and build fixtures from the same declaration production
  uses.

## MCP at runtime

The `loom-devtools` server above is a development tool for the coding agent.
It is unrelated to MCP inside a running loom application:

- In an application, MCP is an outbound call from an agent to someone else's
  service. An MCP server is never a gateway in front of your API; the API's
  front door is its authenticated HTTP surface.
- An agent reaches the application's own operations through a `usecase`
  grant, which keeps the caller's identity, the unit of work and the rules.
  Use an `mcp` grant only to cross an ownership boundary.

## Anti-patterns

- Business logic in an HTTP endpoint, a route handler or a repository. It
  belongs in a use case (or in the model's own invariants).
- A use case that imports FastAPI or any delivery framework.
- Loading an entity by hand and checking for `None` in `execute()` where
  `LoadById`, `Load` or `Exists` would do it.
- A repository that returns ORM objects instead of domain models.
- A use case or job that instantiates its own infrastructure.
- One installer per class, or production wiring placed in test overrides.
- Configuration keys written from memory, or `LOOM_ENV` read by hand.
- A check silenced without a reason, or a security setting kept only in a
  deploy-time variable.
- Imports or signatures recalled from another loom version instead of read
  with `api_get`.
- Tests that assert on generated values, or that rebuild a step's private
  parts instead of calling its `execute`.

## Reviewing loom code

1. Look for what loom already solves: validation inside `execute()`, manual
   fetches, hand-written routes where a `RestInterface` fits, ad-hoc task
   queues where a `Job` fits.
2. Confirm with `api_get` each recommended API that no recipe shows.
3. Propose the smallest rewrite with loom's primitives, showing before and
   after.
4. A long or multi-purpose `execute()` is a reason to split by
   responsibility, not by a line count.
