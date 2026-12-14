# Unreleased

## 💥 Breaking

### security

- **security:** JWT hardening aligned with ISO/IEC 27001:2022 A.8.5 and A.8.24.
  `loom.rest.E002` and `loom.rest.E003` refuse a deployed JWT authenticator
  without `audience` or `issuer`; `leeway_seconds` above 300 is a
  `ConfigError`; an HS secret shorter than the hash (32, 48 or 64 bytes) is
  refused by the verifier and the issuer, and a secret signs with exactly one
  algorithm. A blank `audience` or `issuer` is refused, and a deployed start
  refuses one that resolves to nothing. `JwtAuthConfig.accepted_types` opts in
  to `typ` checking (for example `at+jwt`), `JwtIssuerConfig.typ` stamps it,
  and
  `loom.testing.jwt_test_auth` builds a compliant test configuration.
  `JwtAuthConfig.for_issuer(issuer, previous_keys=...)` replaces
  `from_signing_key`: the verifier of a service that also issues reads its key,
  algorithm, audience, issuer, roles claim and `typ` from the issuer settings
  instead of thirteen loose arguments that could disagree with them.
  `JwtIssuerConfig.signing_key` is the key itself as a `Secret` (a PEM private
  key, or an HS secret), resolved by any placeholder, replacing
  `private_key_path`, `private_key_ref`, `key_ref_region`, `secret_path` and
  `allow_symmetric_signing`: choosing an HS `algorithm` is now the whole
  opt-in to symmetric issuing, with no separate flag. `load_signing_key()` and
  `KEY_REF_RESOLVERS` are gone. `JwtAuthConfig.verification_key()` is replaced by `keyring()`. A
  private key in `public_keys` is refused.
- An RSA key below 2048 bits, a whitespace-only HS secret and an asymmetric
  key (a PEM block, an OpenSSH key line, a JWK or a base64 DER key) used as an HS secret are
  refused, on both the verifier and the issuer. A public key that does not
  parse as PEM or OpenSSH, or whose type or EC curve fits none of its
  algorithms, is refused when the configuration is built instead of failing
  every request; with a shared `algorithms` list each key keeps only the
  algorithms of its own type. The issuer's private key must fit its
  algorithm the same way (an ES256 key is P-256, an RS256 key is RSA), so it
  cannot mint tokens a verifier refuses.
  `JwtIssuerConfig` requires `algorithm`, `audience`, `issuer` and
  `roles_claim` instead of defaulting them to `""`. `jwt_test_auth()` takes no
  directory: its secret stays in memory.

### lambda

- **lambda:** `identity` is required on `eventbridge`, `s3`, `sns` and
  `schedule` triggers: a trigger without one fails to load, so no automatic
  change runs without an actor. An `identity.attributes` key under the
  reserved `loom:` prefix fails to load too.

- **lambda:** the deploy manifest reuses the loader: `served_routes(source,
  select_interfaces=None)` reads and validates `app.rest.interfaces` and
  `app.rest.disable_routes` itself, the placeholders are read by OmegaConf's
  grammar (`loom.core.config.resolver.referenced`; an escaped `\${secrets:...}`
  is no longer listed, `${secrets:a,b}` names `a`), the resolvers' `.reference()`
  methods are gone and `FunctionManifest.event` is a `dict` with the same keys
  the removed `Route`, `HttpEvent`, `QueueEvent`, `OnFailure` and `DirectEvent`
  structs encoded. The JSON does not change. `omegaconf` is bound to `<2.4`:
  the manifest reads its generated grammar (`loom.core.config._interpolations`).

- **lambda:** one adapter, `LambdaAdapter`, serves every Lambda function: it
  binds the handler of the trigger the deployed function declares. Nothing
  of the previous surface remains:

  | Before | Now |
  |---|---|
  | `LambdaHTTPAdapter()` | `LambdaAdapter()` |
  | `LambdaSQSAdapter(jobs=...)` | `LambdaAdapter(jobs=...)` on a function with `trigger: {source: jobs}` |
  | `app.entry: lambda_http` | `app.entry: lambda` |
  | `app.entry: lambda_sqs` | `app.entry: <function>` with `trigger: {source: jobs}` |
  | `lambda.functions.<f>.http: [...]` | `lambda.functions.<f>.trigger: {source: http, interfaces: [...]}` |
  | `lambda.functions.<f>.auth` | `lambda.functions.<f>.trigger.auth` |
  | `lambda.functions.<f>.sqs: true` | `lambda.functions.<f>.trigger: {source: jobs, queue: {name: ...}}` |
  | `lambda.functions.<f>.queue`, `batch_size`, `batching_window_s`, `max_concurrency`, `report_batch_item_failures` | The same keys under `trigger.queue` (`queue` becomes `queue.name`) |
  | `loom.serverless.aws.lambda_.http` | `loom.serverless.aws.lambda_.triggers.http` |
  | `loom.serverless.aws.lambda_.sqs.SQSBatchFailedError` | `loom.serverless.aws.lambda_.SQSBatchFailedError` |
  | `loom.serverless.aws.lambda_.sqs.SQSHandler` | `loom.serverless.aws.lambda_.LambdaHandler` |
  | `loom.serverless.aws.lambda_.LambdaHTTPHandler` | `LambdaHandler`; the class is internal |
  | `loom.serverless.aws.lambda_.sqs.DuplicateJobName` | `loom.core.discovery.worker.DuplicateJobName` |
  | `loom.serverless.aws.lambda_.sqs.MALFORMED_JOB`, `TIMEOUT_SAFETY_MARGIN_MS` | Internal |
  | `loom.testing.sqs_record(Job, payload, ...)` | `loom.testing.LambdaEvent.jobs(Job, payload, ...)` |
  | `loom.testing.sqs_raw_record(body, ...)` | `loom.testing.LambdaEvent.sqs_record(body, ...)["Records"][0]` |
  | Deploy manifest `manifest_version: 1`, event `type` (`http`, `sqs`) | `manifest_version: 2`: each function's `source` and `via` |

  `loom.serverless.aws.lambda_` exports `LambdaAdapter`, `LambdaHandler`,
  `LambdaUnservedConfigError`, `S3Object` and `SQSBatchFailedError` only.

### config

- **config:** a `config.overridable` entry reaching `lambda.handler`,
  `app.discovery` or `lambda.functions.*.trigger` stops every load, as one
  reaching `aws` or `sqs.queues` does; `app.*` is such an entry.

## ✨ Features

### model

- **model:** `StrictStruct` (`loom.core.model`): base for contracts the
  application owns. Frozen, keyword-only, refuses unknown fields, no `rename`,
  same secret redaction. A subclass may pass `forbid_unknown_fields=False` or
  `kw_only=False`.
- **model:** type checkers (ty, pyright, mypy) now see that a `LoomFrozenStruct`
  subclass inherits `frozen`; no need to repeat `frozen=True`. No run-time change.

### rest

- **rest:** a `LoomError` subclass declares its own HTTP answer, so domain code no
  longer raises `HTTPException`:
  - `http_status` is a registered 4xx or 5xx `HTTPStatus`, or its int. Without
    it, the lookup by `code` applies as before.
  - `public_detail()` returns extra fields that are merged into `detail`. A field
    may not override the fields loom writes.
  - A 5xx keeps the fixed message unless the class or the instance sets
    `public_message = True`.

  A misdeclaration answers the fixed JSON 500 (`code`, message, `trace_id`, no
  extra fields) and is logged at `ERROR` without the declared values. It covers
  an unregistered status, a colliding field, and a `public_detail()` that raises
  or does not return a mapping. FastAPI and the Lambda HTTP adapter give the
  same answer. Existing errors are unchanged.

### security

- **security:** each JWT public key verifies only its own algorithm (RFC 8725
  §3.1): `public_keys: {kid: {alg: RS256, pem: ...}}` with `JwtPublicKey`,
  and no `algorithms` list, so a token cannot choose the algorithm and a
  rotation can change the key type under a new `kid`. PEM-text entries with a
  shared `algorithms` list still load; one configuration uses one form.
  `JwtAuthConfig.secret` takes the HS secret as a `Secret`. `algorithms` and
  `alg` are typed with `JwtAlgorithm`, so an unknown value fails when the
  configuration is decoded.

### audit

- **audit:** a model marked `Audited` records every insert, delete and
  value-changing update in its store's `audit_log`: the person
  (`subject`, `mechanism`, `on_behalf_of`), the request (`trace_id`), the
  changed columns, the row's scopes and the connection. Written by a trigger
  of guard revision 3 in the same transaction, append-only for everyone,
  readable only by the `<schema>_auditor` role, partitioned by month.
  Excluded and secret columns are recorded as redacted. Configured under
  `stores.<name>.schema.audit` (`enabled`, `retention_months`, `reader`).
  Run `loom schema bootstrap` from this release before marking a table:
  revision 3 is one-way, and an application with audited tables refuses to
  start on an older guard. See "Audit" in the Postgres RLS guide and ADR 0009.
- **audit:** every transaction on an external Postgres store sets
  `loom.actor.subject`, `loom.actor.mechanism`, `loom.actor.on_behalf_of`
  and `loom.trace_id`, scoped store or not. A product `SessionSettings` may
  not set any `loom.` key.
- **audit:** the identity of an event trigger acts on behalf of the caller
  AWS recorded: an S3 record's `userIdentity.principalId`, or the
  `detail.userIdentity.arn` of an EventBridge event from an `aws.` source.
  `loom:on_behalf_of` is reserved: JWT claims under `loom:` are dropped.
- **cli:** `loom schema bootstrap` (as the superuser, sets the migrator's and
  each login's password from `LOOM_DB_PASSWORD_<USER>`), `loom schema verify`
  (exit 1 on drift, lists expired audit partitions) and
  `loom schema audit drop-expired` (one partition past the retention per run).
- **audit:** the log's partitions are UTC months kept twelve months ahead by
  every deploy and by `loom schema audit ensure-partitions`, meant for a
  scheduler; `verify` fails and startup warns with fewer than three months left.
- **check:** `loom check --deploy` warns (`loom.audit.W001`) about a store
  whose audit is disabled.

### jobs

- **jobs:** `app.job_service` (`inline`, `celery` or `module:Class` built with
  a `JobBackendContext`) names the job backend; queues listed in
  `celery.queues`, but Celery's default queue, go to Celery through the new
  `JobRouter`. Use cases keep
  injecting `JobService`.
- **jobs:** `app.job_service: sqs` (extra `loom[sqs]`) sends each job to the
  SQS queue `sqs.queues` maps its queue to, after the commit, as the
  `JobEnvelope` a Lambda `jobs` function runs. `sqs:` inherits `aws:`.
  FIFO queues take the SHA-256 of the new `Job.__group_by__` payload field as
  `MessageGroupId`. Callbacks, priorities, delays SQS cannot honour and bodies
  over 256 KiB raise `SQSDispatchError`; unmapped queues stop startup.
- **jobs:** an execution's SQS jobs leave after the commit in
  `SendMessageBatch` calls per queue, in dispatch order (`sqs.batch`,
  `sqs.batch_size`, `sqs.max_concurrent_sends`); a standard queue resends the
  entries SQS refuses once, a FIFO queue stops at its first failure. A
  Lambda `jobs` trigger's `queue` block declares `batch_size`,
  `batching_window_s`, `max_concurrency` and `report_batch_item_failures`;
  `false` makes the SQS handler fail the whole batch.

### lambda

- **lambda:** event triggers: `trigger: {source: eventbridge | s3 | sns |
  schedule, job, identity}` runs the job for each event, directly or through
  a `queue:` block, as the configured identity only. A failed job fails the
  event, which Lambda retries, then sends to its on-failure destination;
  through a queue it is reported, then dead-lettered. See "Event triggers" in
  the composition guide.
- **lambda:** `loom deploy manifest <config> [--function x]` prints a
  versioned JSON manifest (`manifest_version: 2`) of each function of
  `lambda.functions` for a deployment tool: the handler, code path and
  queues once, then per function its trigger's `source` and `via`, what its
  event needs deployed (http routes and `auth`, the queue and its event
  source mapping, or a direct trigger's job, identity and `on_failure`), and
  the secret and SSM parameter names it resolves (never values; no resolver
  runs). It runs the deploy checks of `loom check --deploy` first, prints
  their findings to stderr and no manifest when one fails. `lambda.handler`
  and a trigger's `queue` (a key of `sqs.queues`) are required by the
  manifest only.
- **rest:** `loom.rest.E001` also fails a `lambda.functions.<name>.trigger.auth`
  that names no mechanism (`{}`, `jwt: null`, `custom: false`): it replaces
  `app.rest.auth` for that function.
- **lambda:** a Lambda function hosts the `ai` section and manifest `AGENTS`
  on every trigger (`http`, `jobs`, `eventbridge`, `s3`, `sns`, `schedule`). The agent runtime and every reachable MCP
  server's session open once at Init and stay open across warm invocations.
  Only the agents an `Agent()` marker names are compiled, and only their
  servers and the `Mcp()` servers are opened. `transport: stdio` is refused
  with `LambdaUnservedConfigError` naming the key, before discovery and again
  on the resolved configuration. `ai.endpoints.<name>.enabled` and
  `ai.a2a.expose` are logged as ignored. `Recipe.agent_endpoints` (default
  `True`) tells the composition root whether the entry point serves agents
  over HTTP. See "MCP on AWS Lambda" in the MCP guide and ADR 0011.
- **ai:** one MCP session per server is shared by `Mcp()` markers,
  `handle.mcp()`, a python factory's `remote()` and the model's own calls, so
  a renewal any of them makes serves them all, and agent runs now recover
  from a dead session too. A call the server answered "Session not found" is
  renewed and sent once more. A streamable-HTTP pool replaces its idle
  connections after a wall-clock gap of more than 5 seconds, keeping the
  session, so the first call after a Lambda thaw does not hit a dead
  connection. Behind a configured proxy the stock transport is kept, with no
  eviction.

### testing

- **testing:** Lambda functions are tested in process, without AWS:
  `LambdaTestClient`, an `httpx.Client` like FastAPI's `TestClient`, sends API
  Gateway HTTP API or REST events to the real handler;
  `LambdaEvent` builds the event AWS delivers, one typed constructor per
  trigger source (`LambdaEvent.s3([...])`, `.sns({...})`, `.jobs(Job, ...)`)
  and `.via_sqs()` for the queue in between; `RecordingJobService`
  (`app.job_service: loom.testing:RecordingJobService`) records each dispatch
  after the commit. The `testing` extra now includes `httpx`.

### stores

- **stores:** an application composes `stores.default` and every store that
  holds a model (`__store__`). Each store gets its own backend, engine,
  repositories, unit of work and readiness probe; its `SessionManager` or
  `MongoSessions` is injected by type for `default` and as
  `(SessionManager, "<store>")` for the others. One invocation enlists the
  stores it uses and commits them one after another (ADR 0008); nothing is
  atomic across stores. When they do not all end the same way the execution
  raises `StoresNotCommitted` (`stores_not_committed`, HTTP 500) with each
  store's outcome.
- **stores:** `Joined[...]` (`loom.core.use_case`) wraps a repository a use
  case or job injects, such as `Joined[RepoFor[AuditEntry]]`, to declare that
  it writes to that repository's store as well as to its primary store, the
  `__store__` of its main model. Composition refuses `Joined` on a store that
  cannot roll back (`UseCaseErrorCode.JOINED_AUTOCOMMIT_STORE`).
- **stores:** a use case or job without a main model declares its primary
  store with `__store__ = "<store>"`, as a model does; without it the primary
  store stays `default`. A store it names that is not declared fails
  composition, and so does `__store__` beside a main model.
- **stores:** `load_application(path, store="audit")` loads one store's models
  and schema section, so `create_schema` and `verify` prepare and check a
  second Postgres store. `Application.path` (`loom.core.locator`) is derived
  from the new `Application.store` and is no longer a constructor argument. Migrations still cover `default` only and log
  `StoresNotLoaded` naming the stores they leave out.
- **stores:** `persistence.rollback_timeout` (seconds, default 30) bounds the
  rollbacks of one invocation together.
- **stores:** the errors a caller catches have public import paths:
  `StoresNotCommitted`, `ScopeOwnershipError`, `UnitOfWorkInsideScope`,
  `UndeclaredStoreWrite` and `NestedElevation` from `loom.core.uow`,
  `ForeignSessionError` from `loom.core.errors`, and `ReadOnlyElevation` from
  `loom.core.repository.sqlalchemy.rls`, next to `elevate`.
- **stores:** `async with session_manager.operation_session(write=...)`
  gives raw SQL the session its operation runs in, as a repository's: the
  invocation's when the store is enlisted, else a transaction of its own.
  Repositories now run through it.

### config

- **config:** a built-in `file` resolver: `${file:/run/secrets/jwt.pem}` or
  `${file:s3://bucket/key.pem}` reads a local file or a cloud object with the
  reader `load_config` uses. Its errors name the error type only, never the
  path (it says where secret material lives) nor the file's bytes. The JWT
  verifier's `secret_path` reads through the same resolver, so it also takes
  a cloud URI.
- **config:** a top-level `aws:` section (`region`, `url`, `profile`, `pool`,
  timeouts and retries; no credentials) sets the AWS client defaults every
  AWS product inherits: `dynamodb` stores, `storage.dynamodb`, the `secrets`
  and `ssm` resolvers (which read it as written and refuse a placeholder in
  it) and the SNS notifier (from the flow's YAML; the topic's region wins).
  A product's own keys override it key by key; without `aws:` nothing changes.
  No `config.overridable` entry may open `aws` or `sqs.queues`.

### etl

- **etl:** `IntoTable(...).upsert(..., delete_flag=...)` deletes matched rows
  whose boolean source column is true and does not insert unmatched rows with
  that flag. A false or null flag keeps the normal update or insert; null is
  read as false (`coalesce(s.<flag>, false)`). The column is removed before
  schema alignment, including `SchemaMode.STRICT`, so it is never written and
  never appears in the update or insert maps. It must exist on the source
  frame, be boolean, must not be a key, a partition column, or listed in
  `exclude` or `include`, and must not name a column of the target table;
  otherwise `UpsertDeleteFlagError` is raised before anything is written. The
  Polars writer applies it. Any other writer, including Spark, raises
  `UnsupportedUpsertDeleteFlagError` and does not write. On first write the
  table is created from the unflagged rows, so a batch where every row is
  flagged creates an empty table. A key repeated in the source batch (for
  example a tombstone and a live row) fails the MERGE. With
  `SchemaMode.EVOLVE` the MERGE does not add new source columns, as before.
  Omitting `delete_flag` leaves the MERGE byte-for-byte as it was: matched
  update and unmatched insert, with no delete clause. `UpsertSpec` gains
  `delete_flag`; `UpsertDeleteFlagError` and
  `UnsupportedUpsertDeleteFlagError` are exported from `loom.etl`.
- **etl:** `PolarsStepRunner` tests steps that use temps and real Delta
  targets. `FromTemp`/`IntoTemp` work through an in-memory `CheckpointStore`
  that keeps the production checks (an `IntoTemp` step returning a
  `pl.DataFrame` raises `TypeError`, fan-in aligns to the first schema,
  RUN then CORRELATION lookup); temps persist across `run()` calls of one
  runner, which keeps a fixed run context. `seed_temp(name, data, columns,
  *, schema=)` seeds a temp by `temp_name` from row tuples or a Polars frame;
  `seed_temp(result)` seeds the `StepResult` of an `IntoTemp` step under the
  name it wrote. A seeded temp lives in RUN scope, which `FromTemp` reads
  before CORRELATION scope. A step whose target is `IntoTemp` returns, as its
  `StepResult`, the temp read from the scope the step wrote (the accumulated
  temp for fan-in) instead of raising "Step produced no output". `seed` and
  `ETLScenario.with_table` accept `schema=` (loom types) so empty and all-null
  columns keep their dtype. `PolarsStepRunner(*scenarios, delta_root=)`
  applies scenarios at construction; with `delta_root` the real
  `PolarsSourceReader`/`PolarsTargetWriter` run on that directory, seeds are
  written as Delta tables (a column left without dtype raises `SchemaError`
  asking for `schema=`), missing targets are created, and `table(ref)`
  returns the final state. `StepResult` keeps the step's `target` spec and
  derives `temp_name` and `delete_flag` from it. `StepResult.deletes` counts
  the rows the step emitted with its upsert `delete_flag` set, and raises
  `UpsertDeleteFlagError` when the output lacks the flag column or it is not
  boolean; `StepResult.merged` returns the `MergeMetrics(inserted, updated,
  deleted)` the Delta MERGE applied, only with `delta_root` and an upsert or
  update that merged into an existing table. `ETLScenario` gains `with_temp`,
  `after(step, params)` and `+`. `after()` runs the `IntoTemp` step once, on
  a fresh in-memory runner seeded only with the scenario entries before it
  (not the runner's config or other seeds), and seeds the memoized output on
  every application. The scenario `repr` lists `tables`, `temps` and
  `after` separately.
  `SparkStepRunner.seed_temp` and `SparkStepRunner.seed(..., schema=...)`
  raise `NotImplementedError`. Cache scenarios and frames, not runners: tests
  that mutate state need a function-scoped runner on their own `tmp_path`.

## 💥 Breaking

### errors

- **errors:** `loom.core.errors` is a package split by area (`base`, `domain`,
  `auth`, `model`, `jobs`, `stores`, `codes`) and re-exports every error, so
  `from loom.core.errors import X` is unchanged. The errors below are
  importable only from `loom.core.errors`; their old paths, and the package
  re-exports that pointed at them, are gone:

  | Old path | New path |
  |---|---|
  | every class of the removed `errors` submodule of `loom.core.errors` | `loom.core.errors` |
  | `loom.core.uow.scope.ScopeOwnershipError`, `UnitOfWorkInsideScope`, `UndeclaredStoreWrite`, `NestedIdentityMismatch`, `NestedElevation`, `StoresNotCommitted` (also `loom.core.uow.*`) | `loom.core.errors` |
  | `loom.core.uow.coordinator.UncomposedStore` | `loom.core.errors` |
  | `loom.core.job.handle.JobTimeoutError`, `JobFailedError` (also `loom.core.job.*`) | `loom.core.errors` |
  | `loom.core.job.router.MixedJobBackendsError` (also `loom.core.job.*`) | `loom.core.errors` |
  | `loom.core.engine.post_commit.PostCommitError` (also `loom.core.engine.*`) | `loom.core.errors` |
  | `loom.core.model._loom_type.BoundaryValidationError`, `UnsupportedBoundaryType` (also `loom.core.model.*`) | `loom.core.errors` |
  | `loom.core.repository.abc.errors.UnsupportedQuery` (also `loom.core.repository.abc.*`; the module is removed) | `loom.core.errors` |
  | `loom.jobs.aws.sqs.SQSDispatchError` | `loom.jobs.aws.errors` |
  | `loom.serverless.aws.lambda_.triggers.sqs.SQSBatchFailedError` | `loom.serverless.aws.lambda_.errors` (also `loom.serverless.aws.lambda_`) |
  | `loom.rest.auth.abc.AuthenticationUnavailable` | `loom.rest.auth.errors` (also `loom.rest.auth`) |
  | `loom.etl.backends._format_registry.UnsupportedFormatError` | `loom.etl.runner.errors` (also `loom.etl`) |

- **errors:** a `LoomError` code is a catalogue member, never a literal
  string: `LoomError(message, code=)` is typed `StrEnum`, `ErrorCode` gains
  `JOB_TIMEOUT`, `JOB_FAILED`, `JOB_BACKENDS_MIXED` and
  `BOUNDARY_TYPE_UNSUPPORTED` (same string values, mapped to 500 explicitly),
  and the SQS adapters' `sqs_*` codes are the members of
  `loom.jobs.aws.errors.SQSErrorCode`, which `SQSDispatchError(message, code=)`
  now requires. An application catalogue is its own `StrEnum`.
  `AuthenticationUnavailable` is a `SystemError`, so the generic retry and
  circuit-breaker handlers see the outage it reports.

- **errors:** every error belongs to a family. `BoundaryValidationError` and
  `UnsupportedFormatError` are `DomainError`s (still `ValueError`s);
  `JobTimeoutError`, `JobFailedError`, `MixedJobBackendsError`,
  `PostCommitError`, `UnsupportedBoundaryType`, `SQSDispatchError` and
  `SQSBatchFailedError` are `SystemError`s. HTTP statuses do not change. A
  `DomainError` is never retryable: Celery and the SQS consumers consume a
  job that raises one instead of requeuing it, and the streaming boundary
  files a `BoundaryValidationError` as a business error. `UnsupportedQuery`
  takes `(reason, *, backend=None, model=None)` and its message names the
  model and the reason, never the backend.

## ⚠ Behaviour changes

### ai

- **ai:** an MCP call that may have run on the server and failed (a cut
  connection, the client's own timeout, any client-made JSON-RPC code even
  when a server sent it) raises the new `MCP_CALL_INTERRUPTED`, on every path:
  `Mcp()`, `handle.mcp()`, `remote()` and the model's own call. It is not
  retriable (`is_retriable` is `False`): an agent endpoint answers `500` with
  the code, a REST use case that lets it through answers `500`
  `internal_error` with the code in the log. The call is never
  repeated; the next call renews the session. A call refused before it was
  sent carries the same code and says "was not sent". Before, a marker call
  raised the transport's own exception.
- **ai:** an agent run whose MCP call is interrupted now fails with
  `MCP_CALL_INTERRUPTED` instead of handing the model a refusal it could act
  on by calling again; the run is not replayed. A client-made code sent by a
  server (for example `-32603`) now fails the run the same way instead of
  reaching the model; a server-sent `-32600` "Session not found" or "Session
  terminated" is renewed and retried once.
- **ai:** an agent granted a server that did not connect at start-up
  (`ai.remote_clients: optional`) connects on each listing or tool call,
  instead of once per run. While it is down, a run fails at the listing with
  `PROVIDER_UNAVAILABLE`, and a tool call through the session with
  `MCP_CALL_INTERRUPTED`.
- **ai:** the `ai-harness` extra requires `pydantic-ai-harness>=0.66`, which
  fixes a tool-call limit bypass in nested CodeMode calls
  (GHSA-3589-pxp7-3gj8). The harness pins its own `pydantic-ai-slim` release,
  so installing the extra brings `pydantic-ai-slim` 2.66 or newer.
- **ai:** a `skills` grant reads its library through a read-only workspace of
  its own, rooted at the library directory and never attached to the run: no
  run tool reaches it, and nothing in it can be written or executed. Harness
  0.66 refuses to run `Skills` without a workspace.
- **ai:** with `pydantic-ai-slim` 2.66, MCP servers declaring `auth: bearer`,
  `auth: static` or a deployment's own callable strategy received no
  credentials, because `MCPToolset` reads a callable `auth` as a function of
  the run context. The MCP boundary now hands the strategy over as an
  `httpx2.Auth`, and building a toolset fails with `MCP_AUTH_STRATEGY_INVALID`
  when a declared strategy does not reach the transport.
- **ai:** a tool call whose engine outcome is `retried`, `failed`, `denied` or
  `interrupted` streams as `tool_result` with `ok: false` and a fixed summary;
  with `pydantic-ai-slim` 2.66 such calls streamed as `ok: true`.
- **ai:** from `pydantic-ai-slim` 2.66, a Bedrock request to a Claude model
  with no `max_tokens` is streamed behind the scenes (`ConverseStream`), even
  for a role with `streaming: false`. Set `max_tokens` in the role's `options`
  to keep one-piece requests; an IAM policy for a streamed request needs
  `bedrock:InvokeModelWithResponseStream`.
- **ai:** a `UsageLimitUnavailableWarning` (a token or cost limit is set but a
  response carries no usage) is classified `COST_NOT_MEASURABLE`, like the
  other unmeasured-spend warnings, instead of a retriable
  `PROVIDER_UNAVAILABLE`.

### jobs

- **jobs:** the composition applies `jobs.<Job>.*` once for every entry point,
  so the API process now honours them too; before, only the Celery and Lambda
  SQS workers did.
- **jobs:** without `app.job_service` the job service is still chosen from the
  `celery` section, now with a `DeprecationWarning` when Celery is installed or
  configured. Set `app.job_service` to keep the choice explicit.
- **jobs:** the Lambda SQS adapter logs the type of its job service instead
  of assuming Celery for anything that is not inline.
- **jobs:** job settings belong to the application:
  `MyJob.__queue__`, `__retries__`, `__countdown__`, `__timeout__` and
  `__priority__` no longer reflect `jobs.<Job>`; read
  `application.job_settings.of(MyJob)`. `apply_job_config`,
  `apply_job_overrides`, `read_job_config`, `resolve_binding` and
  `validate_bindings` are removed, and an invalid or unknown `jobs.<Job>` key
  fails composition.

### stores

- **stores:** a repository read, a `@with_session_scope(write=False)` method
  or `operation_session(write=False)` on a store the invocation did not
  enlist (a read-only execution such as a REST `GET`, or no invocation)
  runs in a transaction of its own that is never committed: a write in it
  persists nothing. On an enlisted store a `write=False` block still runs,
  unrecorded, in the invocation's transaction and commits with it; declare
  writes as `write=True`.
- **stores:** a failed transaction of its own logs `OperationSessionRollback`
  with `store=` and the exception type only, where it logged
  `RepositorySessionRollback` with `repository=` and the exception text.
- **stores:** a write to a store the running use case did not declare raises
  `UndeclaredStoreWrite` (`undeclared_store_write`, HTTP 500) before the
  driver is called, where it raised `ForeignSessionError`. So does a
  `@transactional` call inside an invocation that did not enlist its store.
- **stores:** `with_session_scope` takes the method's write intent:
  `@with_session_scope(write=True)` or `@with_session_scope(write=False)`; a
  bare `@with_session_scope` fails at import. A repository subclass calling
  `self._session_scope()` passes `write=` too. A custom write is now refused
  or joins the invocation like a built-in one, instead of committing on its
  own when its store was not enlisted.
- **stores:** post-commit actions run by the outcome of the stores they
  depend on: a job dispatch or publish on every store of the execution that
  queued it, a cache invalidation on its repository's store. With one store
  two outcomes change. A commit whose result is unknown (a lost
  acknowledgement, a cancellation during the commit) now runs the cache
  invalidations it queued, and still sends no job. A store without
  transactions whose use case raised, or whose invocation was poisoned, now
  runs its cache invalidations too, and sends no job; a poisoned invocation
  over such stores alone now fails with the poison's cause instead of
  succeeding.
- **stores:** `loom.core.transaction` is removed (`in_atomic_transaction`,
  `open_atomic_transaction`, `close_atomic_transaction`). A cache
  invalidation asks the invocation scope instead
  (`InvocationScope.owners_of`): it waits for the commit only while the
  model's store is enlisted and its unit of work declares both
  `transactional = True` and `phased = True`, which is all a third-party unit
  of work now needs. A write already durable (a store not enlisted, a unit of
  work driven in a single phase, DynamoDB, Mongo without transactions) bumps
  at once, so a later failure of the invocation no longer discards it.
  `set_active_mutations`, `reset_active_mutations` and
  `get_pending_mutations` are removed: `record_mutation` records on
  `InvocationScope.mutations` while an outermost `@transactional` collects
  them.
- **stores:** `clear_pending_dispatches()` drops the job dispatches and
  publishes of every store of the running invocation, and never a cache
  invalidation.
- **stores:** a read-only execution (`read_only = True`, every REST GET) runs
  in an invocation that writes to no store: a write raises
  `UndeclaredStoreWrite` instead of committing on its own, and so does a
  `@transactional` method it calls; `async with uow:` in it raises
  `UnitOfWorkInsideScope`, with or without a configured unit of work. A
  use case or job that writes, run from it (a `gather` child or the invoker
  included), raises `UndeclaredStoreWrite` instead of opening and committing
  an invocation of its own, and so does one run from a read-only execution
  nested in a writer. Move the write to a use case that is not read-only. A
  job it dispatches, with any job service, raises `UndeclaredStoreWrite` too.
  An
  invocation that enlists no store closes without an outcome and logs no
  `InvocationOutcome`.
- **stores:** `async with uow:` and an outermost `@transactional` run through
  the coordinator; `async with uow:` inside a running invocation raises
  `UnitOfWorkInsideScope`. Even with one store, a write from a `gather` child
  or from a task that outlived its use case raises `ScopeOwnershipError`. A
  write in an open invocation with no execution running raises
  `UndeclaredStoreWrite`.
  SQLAlchemy flushes before it commits, a rollback interrupted by a second
  cancellation is still awaited (bounded by `persistence.rollback_timeout`),
  and Mongo never aborts after an attempted commit. The post-commit actions
  queued inside, a nested use case's job dispatches and cache invalidations
  included, run once the store has ended and by its outcome, as in an
  execution; before, a nested use case sent them before the outer commit, and
  a cache invalidation ran inline. A failed action raises `PostCommitError`
  from `async with uow:` too. A job dispatched in the block is sent after the
  commit instead of waiting for `flush_pending_dispatches()`, which raises
  `RuntimeError` inside the block, as inside `@transactional`.
- **stores:** an unknown commit result is `Uncertain`, not a rollback:
  SQLAlchemy `OperationalError`, `InterfaceError`, an invalidated connection
  or a transport timeout during `COMMIT`, and Mongo
  `UnknownTransactionCommitResult`. The connection is invalidated and only the
  cache invalidations run. The caller gets `StoresNotCommitted`, even with
  one store, caused by the driver error; job runners never retry it, and REST
  still answers 500, now with the code `stores_not_committed`.
- **stores:** `SessionManager.active_session` and
  `MongoSessions.active_session` (properties) are the only public way to read
  a store's session; `get_active_session()`, `session_to_join()`,
  `has_caller_scoped_session()` and Mongo `active_session()` are gone. A Mongo
  `session_provider` is called with the write intent
  (`Callable[[bool], AsyncClientSession | None]`); one without arguments no
  longer works.
- **stores:** a SQLAlchemy repository refuses a `session=` that is not the
  invocation's session for its store (`ForeignSessionError`), and
  `CachedRepository` requires a repository with `model`.
- **stores:** DynamoDB writes go through the same checks
  (`UndeclaredStoreWrite`, `ScopeOwnershipError`) before any call to AWS and
  report `NonTransactional(wrote=True)`; `delete` is conditional. Its thread
  pool starts when the store is built, shuts down when the application closes
  and starts again when it reopens.
- **stores:** wiring API. `RuntimeExecutor(uow_factory=)` and
  `create_kernel(uow_factory=)` become `coordinator=` (`OrderedCommits`);
  `Recipe.backend` becomes `Recipe.default_backend`, and
  `CompositionSource.backend(key, *, default=)` takes the store;
  `Application.persistence` and `require_single_store` are removed. `store`
  is required by `StoreCatalog.served_by`, `BackendRuntime`, `SessionManager`,
  `build_session_manager`, `MongoSessions`, `MongoUnitOfWork` and
  `MongoUnitOfWorkFactory.transactional`;
  `build_repository_registration_module` takes `default_builder=` and
  `store=`. `StoreCatalog.models_by_store` always includes `default`. Binding
  `MongoSessions` unkeyed, or a session manager keyed by store, is refused.
  An invalid `stores` section fails in `compose_application`.
  `_ROLLBACK_TIMEOUT_S` is now `ROLLBACK_TIMEOUT_S`.

### rls

- **rls:** a Postgres role that is a superuser or has `BYPASSRLS` is refused
  at startup in every mode, `create_all` included; local setups running as
  `postgres` need a plain role.
- **rls:** elevation is routed per store. `SQLAlchemyElevationSink` becomes
  `SQLAlchemyStoreElevation`; a hand-built kernel registers
  `ScopedElevationSink({store: SQLAlchemyStoreElevation(session_manager)})`.
  `validate_elevations(product, Mapping[StoreKey, ScopedTables])` runs in the
  composition, and a backend plugin may expose `PersistenceWiring.elevation`.
  A scope that is elevable or listed in `AuthzProduct.elevations` and
  declared by two stores fails at startup
  (`ELEVABLE_SCOPE_IN_SEVERAL_STORES`).
- **rls:** `elevate()` in a read-only execution, REST GET routes included,
  raises `ReadOnlyElevation`. A failed elevation step rolls back every store
  of the invocation, even when a parent use case catches the error.
- **rls:** scope sources are bound when the application is composed: every
  `schema.scopes` binding is validated at startup, and a source registered
  after composition does not reach that application.

### rest

- **rest:** a `5xx` body no longer carries the error's message, which could
  name hosts, databases, stores or classes: it keeps `code`, `trace_id` and
  `committed`, with the fixed message `An unexpected error occurred` (`503`:
  `The service is temporarily unavailable`), also for an `HTTPException`
  whose detail is a string. The message is logged at `ERROR` under the same
  `trace_id`. FastAPI and Lambda answer the same; `4xx` bodies are unchanged.

### ai

- **ai:** a `5xx` `/run` body carries the same fixed message instead of the
  run error's, `HOOK_FAILED` and `CONVERSATION_LOAD_FAILED` included; `code`
  and `interaction_id` stay, and the error is logged at `ERROR`.


### identity

- **identity:** the executor binds the identity it is given for the whole
  execution, so `Caller()` and row-level security always agree. A nested
  execution joining the caller's unit of work as another identity raises
  `NestedIdentityMismatch`; any nested execution under an active elevation
  raises `NestedElevation`.

### etl

- **etl:** the `PolarsStepRunner` reader applies what a `FromTable` or
  `FromFile` declares, as `PolarsSourceReader` does: `.where()` filters,
  `.columns()` projects (an unknown column raises
  `polars.exceptions.ColumnNotFoundError`), `with_schema` casts and
  `parse_json` decodes. Before, the seeded frame reached the step unchanged;
  a seed that was already decoded for a `parse_json` column must now hold the
  JSON text.
- **etl:** `ETLScenario` is immutable: `with_table` returns a new scenario
  and no longer changes the one it is called on. Chained calls work as before;
  code that called `scenario.with_table(...)` without using the result must
  use it.
- **etl:** `StepRunnerProto` requires `seed(..., *, schema=None)`,
  `seed_temp` and `run`. `ETLScenario.apply` still calls `seed(ref, data,
  columns)` positionally when no schema is declared.

