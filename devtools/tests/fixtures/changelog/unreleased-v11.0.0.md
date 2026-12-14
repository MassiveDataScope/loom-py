# Unreleased

## 💥 Breaking

- **core:** `create_kernel` now runs `kernel.factory.verify()` before returning.
  Before: a use case with a missing binding, a dependency cycle or a main
  model with no repository failed at its first invocation. Now: it fails at
  start-up with `BootstrapError`, caused by `DependencyGraphError` (naming the
  path) or `UnservedModelError`. **Migration:** register
  required ports in a module passed to `create_kernel`; handle start-up failure
  where the kernel is created rather than waiting for the first invocation.
- **core:** `RuntimeExecutor.bind_agent_resolver`, `bind_mcp_resolver`, their
  constructor arguments, and `create_kernel(agent_resolver=, mcp_resolver=)`
  require an `ExecutionResolver` with `resolve(declaration, annotation)`.
  Before: positional `(name, identity)` or `(server, include, identity)`
  callables emitted `DeprecationWarning`. Now: they raise `TypeError`.
  **Migration:** wrap the resolver in an object implementing `resolve` and
  read the execution identity when the returned handle is called.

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
  **Migration:** add an `identity` block to each such trigger, and rename
  any `identity.attributes` key that starts with `loom:`.

- **lambda:** the deploy manifest reuses the loader: `served_routes(source,
  select_interfaces=None)` reads and validates `app.rest.interfaces` and
  `app.rest.disable_routes` itself, the placeholders are read by OmegaConf's
  grammar (`loom.core.config.resolver.referenced`; an escaped `\${secrets:...}`
  is no longer listed, `${secrets:a,b}` names `a`), the resolvers' `.reference()`
  methods are gone and `FunctionManifest.event` is a `dict` with the same keys
  the removed `Route`, `HttpEvent`, `QueueEvent`, `OnFailure` and `DirectEvent`
  structs encoded. The JSON does not change. `omegaconf` is bound to `<2.4`:
  the manifest reads its generated grammar (`loom.core.config._interpolations`).
  **Migration:** call `served_routes(source)` without building the interface
  list first, and read `FunctionManifest.event` as a `dict` with the keys of
  the removed structs.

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
  **Migration:** remove such an entry from `config.overridable` and set the
  key in the deployed configuration.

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
  **Migration:** `LoomError(message, code="my_code")` →
  `LoomError(message, code=MyCodes.MY_CODE)` with `class MyCodes(StrEnum)`;
  `SQSDispatchError(message)` takes `code=SQSErrorCode.<member>`.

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

### rest

- **rest:** `LoomRestAdapter.handle(use_case, request)` and the
  `loom.core.transport.LoomAdapter` protocol take the use case **class** and
  build it inside its execution, as every other entry point does:
  `LoomRestAdapter(executor, *, factory, error_mapper=None)` runs
  `executor.run(use_case, factory=factory, params=..., payload=...,
  identity=current_identity())`, so constructor ports, `Caller()` and
  per-execution adapters are injected by the container, as the request's
  caller. `AdapterRequest.dependencies` is removed: repositories for
  `LoadById` / `Load` / `Exists` come from the executor's repository resolver
  (the kernel's executor resolves them from the container). **Migration**, one
  line per route: `LoomRestAdapter(executor)` →
  `LoomRestAdapter(kernel.executor, factory=kernel.factory)`, and
  `await adapter.handle(CreateUser(repo=users), AdapterRequest(params=p,
  dependencies={User: users}))` → `await adapter.handle(CreateUser,
  AdapterRequest(params=p))`, with `users` bound in the container.

### di

- **di:** a sealed container refuses every change. A composed application's
  container is sealed once it has started; `register`, `register_default`,
  `register_instance` and `register_repo` on it (through
  `Application.kernel.container`, `WorkerBootstrapResult.container` or any
  container after `seal()`), and a `UseCaseFactory` over a sealed container
  that does not read constructors as loom builds a use case, raise
  `loom.core.di.ContainerSealed` (a `ResolutionError`) naming
  the key and change nothing. `register_default` raises even when the key is
  already bound, and its check and binding are now one locked step.
  **Migration:** move a `register*` made after start-up
  (`application.kernel.container.register(Port, Impl)`,
  `worker.container.register(...)`) into a module passed to the application
  (`create_app(..., modules=[...])`, `compose_application(...,
  modules=...)`); to reconfigure, build a new container (in tests, a new
  application).
- **di:** sealing a container freezes its execution kinds. Before: a resolver
  could be bound after start-up. Now: after `seal()`,
  declaring a kind on `container.kinds` (`declare_type`, `declare_origin`,
  `refuse`) or binding its resolver (`container.kinds.bind`,
  `RuntimeExecutor.bind_agent_resolver`, `bind_mcp_resolver`) raises
  `ContainerSealed` and changes nothing. A singleton a lenient composition
  left unbuilt for an unbound `Agent()` or `Mcp()` kind therefore fails at
  every resolve; no resolver can be bound for it later.
  **Migration:** bind a resolver made after start-up
  (`application.kernel.executor.bind_agent_resolver(resolver)`) before the
  container is sealed: pass it to `create_kernel(agent_resolver=...,
  mcp_resolver=...)`, or let the composed application's AI phase bind it.
- **core:** `create_kernel` refuses a module that binds a key the kernel binds
  itself (`loom.core.bootstrap.kernel.KERNEL_KEYS`: `UseCaseFactory`,
  `RuntimeExecutor`, `UseCaseRegistry`, `ApplicationInvoker`): it raises
  `BootstrapError` naming the module and the key, where the kernel used to
  replace that binding without a word. A composed application also refuses a
  module binding `UseCaseFactory`, with `ReservedBindingError`, as it already
  did for the other three. The container `create_kernel` returns stays
  unsealed, so a key can still be registered after it returns.
  **Migration:** drop the binding from the module; the kernel's own instance
  is the one served.

### execution

- **engine (execution plan bindings):** `ExecutionPlan.agent_bindings` and
  `ExecutionPlan.mcp_bindings` are read-only properties derived from
  `ExecutionPlan.execution_bindings`; they are no longer constructor fields.
  **Migration:** `ExecutionPlan(agent_bindings=..., mcp_bindings=...)` →
  `ExecutionPlan(execution_bindings=...)` with
  `loom.core.execution.ExecutionBinding` entries for the `agent` and `mcp`
  kinds; reading the two properties is unchanged.
- **execution, identity (one acting identity):** the identity a request runs
  as governs everything that request causes, for its whole life: nested
  executions, the tasks it starts (even those that outlive it), the jobs and
  callbacks it dispatches, row-level security and audit. `loom.core.identity`
  holds the one carrier: the caller, the deadline of its delegation, and the
  work (the execution) that fixed it. `current_caller()` (new) returns the
  caller, `None` for no caller, and `current_identity()` still returns
  `ANONYMOUS` for none. The new `loom.core.execution` package holds the
  execution's resources: an execution opens with
  `ExecutionContext.entered(identity, what="execution")` (`what` names the
  work in a switch report) and ends with its `close()`; `ended` says whether
  it was closed, and `execution_ended()` whether the current one was.
  - `set_identity` inside an execution, or in a task it started, raises
    `loom.core.identity.IdentityFixed`. A transport installing a caller (the
    HTTP middleware, the job worker) never fixes it, so transports may nest.
    The only way to act as someone else is an explicit switch, which opens
    work of its own: `executor.run(UseCase, identity=X)`,
    `invoker.for_identity(X)` or `ExecutionScope(X)`, inside work or under a
    transport's caller alike. Outside work, a transport replacing a different
    caller (`set_identity`, e.g. from a FastAPI dependency) is logged as one,
    with `use_case="transport"`. A switch to the same subject with other
    roles or attributes keeps the delegation's deadline; another subject
    starts a delegation of its own.
    Each is logged at `WARNING` as `identity_switched` (`from_subject`,
    `to_subject`, `from_roles`, `to_roles`, `attributes_changed`,
    `use_case`, `trace_id`; never attribute values or credentials), with
    `from_subject=None` for a switch inside work that had no caller, and
    recorded on the current span (`loom.identity.switched_from`,
    `loom.identity.switched_to`). A switched identity never joins its
    parent's unit of work (`NestedIdentityMismatch`). **Migration:** replace
    `set_identity(X)` followed by a call inside a use case with
    `executor.run(UseCase, identity=X)` or `invoker.for_identity(X).invoke(...)`.
  - An execution given no `identity` acts as the identity acting: the
    enclosing execution's, the transport's, or the one a task inherited; with
    nothing acting it has no caller (`current_identity()` reads `ANONYMOUS`,
    a `Caller()` raises `Unauthenticated`). A bare `ApplicationInvoker`, and
    `InlineJobService.run` / `CeleryJobService.run`, called from a route act
    as the request's caller; called with nothing acting they have no caller
    (they used to pass `ANONYMOUS`). **Migration:** where a nested use case
    must not run as the caller, replace `invoker.invoke(UseCase, ...)` with
    `invoker.for_identity(system_identity).invoke(UseCase, ...)`.
  - A task that outlives its execution keeps acting as its caller
    (`execution_identity()`, `Caller()`, `current_identity()`, row-level
    security), but the execution's resources are gone: a `REQUEST` binding or
    `ExecutionContext.get` / `store` raises
    `loom.core.execution.ExecutionClosed` (an `ExecutionRequired`) and logs an
    `execution_closed` warning with the guidance. `executor.run(UseCase)`
    from such a task acts as the same caller in an execution, unit of work,
    post-commit channel and `REQUEST` instances of its own, and
    `JobService.dispatch` from it goes out at once, detached, carrying the
    caller. Work awaited inside the execution (`gather`, `TaskGroup`,
    `asyncio.to_thread`) is unaffected.
    **Migration:** a background task that needs `REQUEST` bindings runs its
    work through `executor.run(UseCase)`, which opens an execution of its
    own.
  - Delegation window: work a request causes acts as its caller for at most
    `identity.max_delegation_seconds` (default 3600) from the request's
    start. The composition reads it with `ConfigContext.positive_seconds`
    (new; `persistence.rollback_timeout` is read the same way, both checked
    against `loom.core.model.types.PositiveSeconds`): a value that is not a
    finite number above zero is a `ConfigError`. It sets it for the process
    with `loom.core.identity.configure_delegation(seconds)`, which refuses
    the same values (`inf`, `nan`, zero, negative) with a `ConfigError`
    naming `identity.max_delegation_seconds`.
    No constructor takes it, two kernels in one process share it, and a kernel
    built with `create_kernel` outside the composition uses the default. A caller always has a
    deadline: `set_identity(identity)` starts one (`now + window`, the HTTP
    request), `set_identity(identity, until=...)` resumes one (a job
    envelope, a queued dispatch), clamped to `now + window`, so a tampered or
    skewed deadline never extends past one window. Expiry is checked where work starts (an
    execution, a job, a callback, `ExecutionScope`, a queued dispatch's job:
    `loom.core.errors.DelegationExpired`, an `Unauthenticated`;
    `delegation_expired` warning), once at the start of
    every SQLAlchemy transaction (any store, row-level security or not), and
    by `execution_identity()` read from a task whose execution ended (an
    Agent or MCP handle); never by `current_identity()`, so work started
    before the deadline may finish. A queued inline dispatch run past its
    deadline fails as a job whose execution is refused, and its failure
    callback, acting as the same caller, is refused too. **Migration:** run
    long background work as a system identity, switching explicitly with
    `executor.run(UseCase, identity=...)`; a custom transport calls
    `set_identity(identity)`, which starts the delegation.
  - Wire: the encoded identity in a job envelope gains `until`, the deadline
    of the caller's delegation (a Unix time), so a deadline never travels
    without a caller (the new `loom.core.identity.Delegation(caller, until)`
    value: `.encoded()` writes it, `Delegation.decoded(payload)` reads it;
    `encode_identity(identity)` keeps its shape and writes no `until`). Celery callback links carry `identity` too. A caller
    without `until` (a message queued by an earlier version, or built with
    `LambdaEvent.jobs`) gets `now + window` at the worker, so in-flight
    messages keep running after a deploy; an infinite, `nan`, `null`,
    non-numeric or out-of-range `until` has expired
    (`loom.core.identity.wire.EXPIRED`), and a non-finite deadline is encoded
    as `EXPIRED`, never as `null`. Links from earlier versions decode to no caller, so
    a callback declaring `Caller()` fails closed.
    **Migration:** nothing for loom's own job backends; a custom producer
    writes the identity with `Delegation.of(caller, until).encoded()`.
  - Signatures: `encode_job_message(..., identity=)` also takes a
    `Delegation`, whose deadline it writes; `job_context(trace_id, identity)`
    reads it from the encoded identity.
    `loom.core.job.callback.notify(factory, callback_type, outcome,
    **arguments)` builds a callback and calls its hook for a
    `CallbackOutcome` (`SUCCESS`, `FAILURE`): the callback acts as the
    caller acting where it runs, which the inline dispatch and the Celery
    link install. `ExecutionScope(identity, what=...)` names what runs in
    the switch report.
    `loom.core.identity` adds `Acting` (the value behind the tokens of
    `set_identity` and `ExecutionContext.entered`;
    `Acting.resumed(delegation)` returns what queued work installs to resume
    a dispatcher's delegation, its deadline the sooner of the captured one
    and the caller's; `Acting.current().refuse_expired()` refuses
    a caller past its deadline), `Delegation` (`Delegation.of(caller,
    until)` keeps only an authenticated caller), `NO_DELEGATION`,
    `current_caller`,
    `configure_delegation`, `captured_delegation`, `IdentityFixed` (also in
    `loom.core.errors`) and `DEFAULT_MAX_DELEGATION_SECONDS`;
    `loom.core.identity.wire` adds `Delegation` and `EXPIRED`.
  - A dispatched job captures the authenticated caller acting and its
    deadline (`loom.core.identity.captured_delegation()`) in every backend (inline,
    Celery, SQS); an anonymous caller is captured as no caller, as the wire
    always carried it. `RecordingJobService` records the same capture:
    `DispatchedJob.identity` is `Identity | None`, `None` for an anonymous
    caller. A dispatch with no caller
    runs the job with no caller inline as on Celery. A queued inline
    dispatch drained inside work acting as anyone but its dispatcher is
    refused (`IdentityFixed`).
    **Migration:** a test asserting `DispatchedJob.identity == ANONYMOUS`
    asserts `DispatchedJob.identity is None`.
  - `NoExecution` (singleton construction) acts as no one, fixed: a
    singleton built lazily inside a request reads `ANONYMOUS`, never that
    request's caller, and cannot install one.
    **Migration:** a singleton that needs the caller becomes a `REQUEST`
    binding, or the use case declares `Caller()`.
  - Known limits: a caller revoked after its request started keeps acting for
    the work it caused until the window ends (no revocation check); the
    identity and deadline in a job envelope are not signed; deadlines compare
    wall clocks across processes; the transaction check covers SQLAlchemy ORM
    sessions, not `manager.engine` or Core connections.

### ai

- **ai (call-time handles):** an `Agent()` or `Mcp()` handle, and the `mcp()`
  and `sql()` grant views an agent handle returns, hold no identity. Every
  call acts as the execution identity of that moment
  (`execution_identity()`), so one handle serves each caller as itself.
  - A handle kept by a task that outlives its request keeps acting as that
    request's caller until the delegation deadline. After it, every call
    raises `Unauthenticated` (`delegation_expired`) before reaching the
    model, the MCP server or the database. Called outside any execution, a
    handle raises `ExecutionRequired`. **Migration:** call a handle only
    inside an execution (a use case, job, callback or agent run); a script
    that drove one outside wraps the calls in `with ExecutionScope(identity):`.
  - An adapter or factory may declare `Agent()` or `Mcp()` as a constructor
    default; a singleton one is built at start-up, and by a standalone
    `create_kernel(agent_resolver=..., mcp_resolver=...)` given
    `ExecutionResolver`s.
  - Each declaration resolves to one handle, built on its first resolve; the
    `Mcp()` handle looks its server's grant up on every call. A server that
    no `Mcp()` declaration reached at start-up raises the new
    `AgentRunErrorCode.MCP_SERVER_NOT_GRANTED` (authorization class), and so
    does `AgentRuntime.use_case_mcp_grant(server)`, which returned `None`
    for it before. It still returns `None` for a server tolerated as
    unreachable, whose calls keep raising `TOOL_UNAVAILABLE`. A caller with
    no subject keeps `UNAUTHORIZED`, on the `Mcp()` handle too (its
    `tools()` included), before the grant is looked up, so it never learns
    whether a server is granted or reachable, and no call is made.
    **Migration:** code testing `use_case_mcp_grant(server) is None` for a
    server no declaration reached catches `AgentRunError` with
    `MCP_SERVER_NOT_GRANTED` instead.
  - An agent run (`run`, `run_stream`) is an execution acting as the run's
    caller: tools, hooks and marker handles inside it read that caller from
    `execution_identity()`. The guard of a hand-driven `native()` run opens
    no execution: it acts as the identity acting where it is entered, no
    longer the caller of `native()`. Entered outside any execution it raises
    `ExecutionRequired`; entered past the caller's deadline it raises
    `DelegationExpired`, so a retained carrier never re-pins its builder.
    A run for another subject than the one acting is logged as an
    `identity_switched`, like `ExecutionScope`. The agent HTTP and A2A
    endpoints open no execution of their own. The A2A
    `message/stream` response sends heartbeats from when the run starts, as
    the HTTP stream does, so none is sent while the run loads its
    conversation (admission refuses at once and never waits).
    **Migration:** drive a `native()` carrier inside an execution, for
    example `with ExecutionScope(identity):` around the run.
  - Every agent tool checks the identity acting where it runs
    (`execution_identity()`), not the caller its dependency bundle was built
    for. A `NativeAgent` kept past its caller's delegation raises
    `Unauthenticated` at the first tool call and runs no tool. Driven
    outside any execution it raises `ExecutionRequired`, and driven by an
    execution acting as no one it is refused with `UNAUTHORIZED`. The
    tools of a carrier driven inside another caller's execution act as that
    caller: the tool span's subject, the `sql` roles and the use case a
    `usecase` tool invokes. The check is
    `loom.ai.errors.require_authenticated(who)`: the identity of the
    execution in progress, refused outside one (`ExecutionRequired`), past
    its deadline (`DelegationExpired`) or unauthenticated (`UNAUTHORIZED`).
    `loom.core.execution.live_execution_identity()` returns that identity
    with the deadline checked in the same read.
  - The AI dependency bundle needs only `container`. `usecase` tools, the
    output hook and the conversation loader resolve the container's
    `ApplicationInvoker` and act as the identity acting in the run's
    execution. `AgentDeps` drops `identity`; an `identity` or `invoker` on a
    custom bundle is not read. Start-up refuses an agent declaring a hook
    (`ON_OUTPUT_INVOKER_MISSING`) or a loader
    (`CONVERSATION_INVOKER_MISSING`) when the container holds no
    `ApplicationInvoker`.
    **Migration:** drop `identity=` from `AgentDeps(...)`; a custom bundle
    or tool reads the caller with `execution_identity()`.
  - **Migration (signatures):** `RuntimeExecutor.bind_agent_resolver`,
    `bind_mcp_resolver` and the `agent_resolver=` and `mcp_resolver=`
    arguments of `RuntimeExecutor` and `create_kernel` now require a
    `loom.core.execution.ExecutionResolver`, as described in the breaking
    change above. In the private `loom.ai.runtime._handle` module, the
    `agent_marker_resolver(runtime, ...)` and `mcp_marker_resolver(runtime,
    ...)` functions are replaced by the `AgentMarkerResolver` and
    `McpMarkerResolver` classes, which take the same arguments and accept
    both resolver shapes. Inside an execution, an identity passed to the
    legacy shape must be the execution identity, or `IdentityFixed` is
    raised. `_UnavailableMcpHandle` is removed.
    `loom.ai.runtime._grants.McpGrantView` and `SqlGrantView` lose their
    `identity=` argument.

- **ai:** `HealthState` is a `StrEnum` (`OK`, `DEGRADED`, `UNAVAILABLE`)
  instead of a `Literal` alias. Its members compare and encode as the same
  strings, so `status == "ok"` and the `/health` JSON do not change; code
  that annotates a bare string as `HealthState` uses the members for a type
  checker. `HealthState.worst(states)` returns the worst of several states;
  a state that is no member (an engine reporting its own string) ranks as
  `UNAVAILABLE`, as the `/health` aggregate did before, instead of failing
  the probe. **Migration:** for a type checker, replace a string literal typed
  as `HealthState` (`"ok"`) with its member (`HealthState.OK`).
- **ai (private modules):** `loom.ai.runtime._hooks`, `_conversation` and
  `_bounded` merge into `loom.ai.runtime._turn`: `TurnCallbacks(plan,
  identity, interaction_id, conversation_id, invoker)` runs the conversation
  loader (`conversation()`) and the output hook (`events()`, `terminal()`),
  and builds both commands (`command()`, `hook_command()`).
  `CompiledOutputHook.step` and `CompiledConversation.step` name the step in
  logs and errors. The fixed client texts and the denial table live in
  `loom.ai.errors` (`HOOK_FAILED_MESSAGE`, `NO_TERMINAL_MESSAGE`,
  `DENIED_MESSAGE`, `DENIALS`).
  `loom.ai.runtime._health` merges into `_lifecycle` (`AgentHealth` is still
  exported by `loom.ai.runtime`). `loom.ai._roles.bound_query_roles` becomes
  `CompiledSqlCapability.roles_of(identity)`. In the pydantic-ai engine,
  `build_capabilities(plan)` drops `container`, `native_capability(capability)`
  drops `context`, `capability_deps` becomes `bundle_container` (read by the
  `sql` tool only) and `CapabilityDeps` is removed,
  `_failures.classify` becomes `Outcome.of`, and
  `loom.ai.runtime._grants.INTERRUPTED_CALL_CODE` is removed
  (`AgentRunErrorCode.MCP_CALL_INTERRUPTED` is the code). **Migration:** code
  importing these private names (tests patching them included) imports the
  new owner listed above.

## ✨ Features

### ai

- **ai:** `ai.mcp_servers.<name>.allow_private_plaintext` (default `false`)
  admits an `http://` URL whose host only a private network reaches: a
  private, loopback or link-local address, or a name under `.internal`,
  `.local`, `.localdomain`, `.lan` or `.home.arpa`. For an MCP server behind
  an internal load balancer without TLS. A public host is still refused, the
  flag is refused under `transport: stdio`, and start-up warns for every URL
  it admits.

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
- **testing:** `GoldenHarness.register` and `register_instance` bind
  adapters and fake ports, and `with_agent` and `with_mcp` bind `Agent()` and
  `Mcp()` doubles, so a use case whose adapter declares a marker runs under
  the harness; an adapter marker with no double fails closed.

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
- **etl:** `ExtraFieldsMode` (`IGNORE`, `WARN`, `CAPTURE`, `ERROR`) is
  exported from `loom.etl.declarative.source`. `FromMongo.on_extra_fields` and
  `FromDynamoDb.on_extra_fields` accept a member or its string value, as
  before, and the specs they build carry the member; an unknown value raises
  the same `ValueError`.

### docs

- **docs:** a ports and adapters guide (`docs/guides/ports-and-adapters.md`):
  ports in use-case constructors, adapters declaring agents and MCP servers,
  autowiring and start-up refusals, the composition pipeline, call-time
  identity and the delegation window, testing with doubles, and a migration
  table for this release.

## ⚠ Behaviour changes

### composition

- **composition:** a composed application (`create_app`, `build_application`,
  `compose_application`, the Celery worker and every Lambda entry) builds one
  `RuntimeExecutor`, not a throwaway one first. An `APPLICATION` provider that
  resolves `RuntimeExecutor`, `ApplicationInvoker`, `UseCaseRegistry`,
  `ObservabilityRuntime` or `StoreCatalog` while start-up validates the
  container gets the application's own instances.
- **composition:** a composed application logs one structured info event,
  `loom.composition.composed`, through `loom.core.logger` (logger
  `loom.composition.phases`), with `adapter`, `use_cases`, `jobs`, `backends`
  (each store and the backend that built it), `keys`, `modules`, `overrides`,
  `agents`, `mcp_servers`, `phase_ms` (the milliseconds of `plan`,
  `build_stores`, `register`, `analysed`, `wire_ai` and `seal`) and
  `duration_ms` (the total). It keeps the
  `[BOOT]` container and use-case compilation lines of `bootstrap_app`, and
  its `[BOOT] Registering module` line for every module it runs: the
  caller's, the overrides, each store's repository module and the cache
  module. It no longer logs the validation and completion lines.
- **composition (new API):** `CompositionSource.load(*config_paths, ...)`
  loads a source as `load_source` does; `load_source` stays. `AiWiring.ABSENT`
  is the wiring of an application without agents, `AiWiring.hosted(config,
  runtime)` the wiring of a built runtime, `AiWiring.build(...)` builds the
  runtime the `ai:` section configures, `AiWiring.bind_resolvers(kernel)`
  binds the executor's `Agent()` and `Mcp()` resolvers over its runtime, and
  `AiWiring.mcp_servers` / `AiWiring.resources` and `SqlWiring.resources`
  expose the configured servers and the resources each owns.
  `LoomContainer.resolve_or_none(key)` resolves a key or answers `None` when
  nothing is bound. `CacheGateways.named()` yields each gateway once with its
  name. `ExecutionPlan.model_reads()` and
  `ExecutionPlan.refuse_autocommit_joined(transactional)` expose the plan's
  lookup reads and its joined-store rule.
- **composition:** a composed application validates its container when it is
  sealed, after the job service, SQL and AI wiring, instead of right after its
  modules ran. When an `APPLICATION` provider fails and the job backend, the
  `sql` section, the SQS routing or an agent or MCP marker is also wrong, the
  latter's error (`JobBackendError`, `ConfigError`, `SQSQueueConfigError`,
  `AgentCompilationError`) now reaches the caller first; the provider's failure
  is still a `BootstrapError` wrapping the `ResolutionError`.
- **composition:** a composed application analyses its dependency graph at the
  end of registration, from its use cases, jobs and job callbacks
  (`Recipe.callbacks`), and refuses it with the path from the root:
  a key with no binding, a cycle, an `APPLICATION` binding holding a
  `REQUEST` one or a `Caller()`, an input marker (`Input()`, `Query()`,
  `LoadById()`, `Load()`, `Exists()`) as a constructor default, or a required
  constructor parameter of a use case, job or callback that names nothing the
  container serves. Each is a `BootstrapError` wrapping
  `loom.core.di.graph.DependencyGraphError` (a `ResolutionError`). A use case
  injecting an unbound key was refused by the factory's verification, as a
  bare `ResolutionError` reading `X injects p: K, which is not registered`,
  after the AI phase; it is now that `BootstrapError`, reading
  `X -> p: K: no binding is registered for it`, ahead of an agent or MCP
  marker refusal. A job callback injecting an unbound key, or `RepoFor[M]` for
  a model with no repository mapping, now fails start-up instead of its first
  run. `HttpTestHarness` still accepts both. A cycle of constructor parameters
  is refused; a loop through a call to another use case is not.
  A singleton holding `Caller()`, or a class with an input marker as a
  constructor default, used to start with the raw marker stored and only
  misbehaved when used; it now fails at start-up.
  A required parameter of a reached binding's class that names nothing
  servable is refused the same way (it failed at the binding's first build,
  Python leaving the argument out); `HttpTestHarness` only warns with
  `loom.core.di.errors.DependencyUnresolvable`.
- **di (behaviour change):** `Scope.REQUEST` (and `Scope.TRANSACTION`)
  means one instance per execution: everything one execution resolves shares
  it, and so do the tasks it creates while it runs (see the breaking note on
  closed executions); a nested execution (the invoker, an inline job) gets
  its own. Outside any execution each `resolve` still builds a fresh one. The
  executor builds the use case inside its execution, so the use case, its
  adapters and the post-commit drain share them. **Migration:** a `REQUEST`
  binding that relied on a fresh instance per `resolve` inside one execution
  (mutable per-call state) becomes a factory the caller calls, or keeps that
  state in method locals.
- **di:** a class bound with `register(Port, Impl)` gets its required
  constructor parameters from the container (autowiring): a key, a
  `RepoFor[Model]` through the repository mapping, or an execution kind
  (`Caller()`, and `Agent()` / `Mcp()` once their resolvers are bound)
  resolved through its resolver. A class `Impl()` builds today is built as
  today; a parameter with a default is left to Python. An execution kind with
  no resolver bound fails the build naming the parameter and the kind,
  instead of handing the raw marker to the adapter. Resolution follows a
  closure compiled once per binding; a missing binding, an unmapped
  repository, an input marker or a cycle reached while compiling raises
  `loom.core.di.graph.DependencyGraphError` with the path. A singleton is
  built outside any execution (`NoExecution`), so a constructor reading the
  execution identity raises `ExecutionRequired`; a singleton whose provider
  returns `None` is built once. A required parameter annotated with a
  primitive, `typing.Any` (a class since Python 3.11) or a class nothing is
  bound under now raises
  `DependencyGraphError` naming the path instead of `TypeError`, and
  `validate()` re-raises it unwrapped rather than as "Failed to instantiate";
  an unannotated one still gets Python's `TypeError`.
- **di:** each singleton is built once under a lock of its own, and no
  container lock is held while a provider runs, so a provider may wait on
  another thread that resolves from the container. A cycle of providers split
  across two threads waits forever instead of recursing (a bug either way).
  A `REQUEST` binding is built once per execution, even by threads sharing it
  (`asyncio.to_thread`): the others wait for that key's build, while builds of
  other keys proceed, so a provider may wait on a thread that builds another
  per-execution value. Two threads each waiting for the other's build of the
  same key wait forever, as a cycle of providers does. `loop.run_in_executor`
  copies no context, so its thread resolves outside the execution.
- **di (new API):** `loom.core.execution.per_execution(key, make)` returns a
  callable building one value per execution (fresh outside one).
  `LoomContainer.graph` is the container's `DependencyGraph`;
  `LoomContainer(*, classify_key=, implicit=)` sets how it reads
  constructors; `LoomContainer.seal(analysis=None, *, deferred=(), strict=True)`
  takes the start-up analysis, the execution kinds to defer, and whether a
  reached binding that does not compile fails the seal or its first resolve.
  `UseCaseFactory.graph` is that same graph. `create_kernel` and the
  composition build their container reading through
  `loom.core.repository.registration.classify_key` and
  `loom.core.use_case.factory.main_repository`, which gives a use case built
  through `UseCase.__init__` its main repository, with the execution kinds
  declared by `loom.core.use_case.kinds.declare_kinds` before any module
  runs.
- **di:** a factory function bound with `register` or `register_default`
  gets its required parameters from the container, as a class gets its
  constructor's: `def gateway(client: HttpClient) -> Gateway: ...` then
  `container.register(Gateway, gateway)`. Its parameters are edges of the
  dependency graph, so start-up analysis refuses a missing binding, a
  singleton factory taking a per-execution binding, a cycle, an execution
  kind or an unannotated parameter with the path
  (`Desk -> gateway: Gateway -> client: HttpClient: ...`), and seal leaves
  unbuilt such a singleton nothing reaches. The `provider` parameter is typed
  `Callable[..., Any]`. A zero-argument function (`lambda: ...`), a bound
  method or any other callable is still called with no arguments and is
  opaque to the graph. A factory function with a required parameter used to
  fail with `TypeError` at its first resolve.
- **composition:** start-up walks, for each root, every execution-kind
  declaration it reaches through the dependency graph: those of its own and
  its dependencies' constructor and factory parameters, and of the
  `execute()` of the root and of the use cases it reaches through call edges,
  each named by the path to the parameter. Each root is walked once and each
  node visited once. It runs at start-up only.
- **di:** a composed application's seal builds its singletons with no
  execution: those its use cases, jobs and callbacks reach first, then every
  other `APPLICATION` binding, as `validate()` does. A singleton the graph
  reaches that declares an `Agent()`, `Mcp()` or other kind no resolver is
  bound for is refused at start-up with the path, as a `BootstrapError`
  wrapping a `DependencyGraphError`. `HttpTestHarness` defers the agent and
  MCP kinds instead: such a singleton warns with
  `loom.core.di.errors.DependencyWarning`, is not built, and is built by its
  first resolve once a resolver is bound. A singleton nothing reaches whose construction
  would be refused, or that declares an execution kind, is not built: it
  warns with `loom.core.di.errors.DependencyWarning` and fails with the reason
  when first resolved. `DependencyUnresolvable` is now a `DependencyWarning`.
- **di (behaviour change):** before seal, registering a key again drops
  only that key's built instance, and every binding's compiled construction
  is rebuilt once at its next resolve, so a binding built per execution or
  per resolve gets the new binding from then on. Every other built instance
  is kept, so a singleton already built that holds the old binding keeps it.
  After seal, a `register*` raises `ContainerSealed`. **Migration:** register
  every replacement (an override, a fake) before anything resolves the
  singletons that depend on it, for example in `Recipe.overrides` or a module
  passed to the application, instead of re-registering after a first
  resolve.
- **engine (behaviour change):** each execution opens one execution context,
  and `RuntimeExecutor.run` builds the use case or job inside it, before
  `EXEC_START`: a constructor's `Caller()`, a per-execution adapter declaring
  `Caller()`, and the `Agent()` / `Mcp()` resolvers of `execute()` all read
  the identity of that execution, and a constructor failure raises as is with
  no runtime event. `ApplicationInvoker.invoke`, REST routes, `InlineJobService.run`
  and its inline dispatches, `CeleryJobService.run` and the job worker
  (Celery, Lambda) build through `executor.run`. A build failure is logged as
  `[FAIL] <UseCase>` with `error_kind="build"` and raised, with no runtime
  event (the execution never started). An inline dispatch whose job fails to
  build is therefore reported like a job whose `execute()` fails: logged, its
  `on_failure` callback run if any, and dropped, as the Celery worker does;
  it used to raise into the drain as a `PostCommitError`.
  `run(type)` executes the plan compiled for `type`, so the builder must
  return an instance of exactly that class. An execution leaves its context
  when it ends, so a use case that enters an execution
  (`ExecutionContext.entered`) and never closes it now makes that end raise
  `RuntimeError` (misuse) and closes the context.
- **jobs (behaviour change):** job callbacks (`on_success`, `on_failure`;
  inline, Celery sync and async) are built and called inside an execution
  acting as the identity captured when the job was dispatched, which the
  inline dispatch and the Celery link install
  (`loom.core.job.callback.notify`), in the task thread for a sync hook or
  inside the coroutine the worker's async bridge runs for an async one, the
  link's caller installed there too (no context variable needs to cross
  the bridge): a
  constructor `Caller()`, a handle, row-level security and a job the callback
  dispatches see the dispatcher, where a callback used to run with no
  caller. A dispatch with no caller gives its callbacks none (`Caller()`
  raises `Unauthenticated`). `REQUEST` bindings of a callback are built once
  per callback run. **Migration:** a callback that must not act as the
  dispatcher runs its work with `executor.run(UseCase, identity=...)`.
- **testing:** `GoldenHarness.run` builds the use case inside its execution,
  so a constructor `Caller()` receives the `identity` given (and raises
  `Unauthenticated` without one).
- **testing:** `UseCaseTest` binds its `Agent()` and `Mcp()` doubles through
  execution resolvers and serves doubles to adapters declaring the markers too.
- **engine (new API):** `RuntimeExecutor(builder=...)` builds the class
  `run(type)` executes; `create_kernel` passes its factory's `build`.
  `run(type, factory=...)` still works and overrides it; `factory` is now
  optional, and `run` raises `TypeError` when neither is given.
- **engine (internal):** `RuntimeExecutor` is split by its reasons to change.
  `loom.core.engine.boundaries` runs each execution in one unit of work
  (`OpensScope`, `JoinsScope`, `WithoutUnitOfWork` or `ReadsOnItsOwn`) and
  settles its post-commit actions;
  `loom.core.engine.preparation` compiles each plan once, on its first
  execution, into the steps it declares and builds the arguments of
  `execute()`; `loom.core.engine.observation` reports one terminal outcome
  per attempted run, a build failure included (`[FAIL]` with
  `error_kind="build"`, no runtime event, as before).
  `ParameterBindingError` is defined in `loom.core.engine.preparation` and
  still importable from `loom.core.engine.executor`.
- **engine (steps):** `ComputeStep` and `RuleStep` are one class,
  `loom.core.engine.plan.CommandStep`; both old names stay as aliases of it,
  so `ComputeStep is RuleStep` and a compute step compares equal to a rule
  step with the same function. **Migration:** tell the two apart by the plan
  field holding them (`compute_steps` or `rule_steps`), not by type.
- **engine (events):** `RuntimeEvent.status` is typed
  `loom.core.engine.events.Status | None` and `RuntimeEvent.error_kind`
  `loom.core.engine.events.Phase | None`, both string enums with the same
  values as before (`"success"`, `"failure"`, `"rule_failure"`, `"begin"`,
  `"build"`, ...). A plain string still works at run time; a type checker
  flags code building `RuntimeEvent(status="success")`. **Migration:** pass
  `Status.SUCCESS` (and the matching `Phase` member).
- **engine (logs):** every attempted execution logs exactly one line, its
  terminal outcome. The `[EXEC] <use case>` line logged when it started is
  gone (the `EXEC_START` event stays); log pipelines keyed on `[EXEC]` must
  key on `[DONE]` / `[FAIL]`. A run refused before its unit of work opens now
  logs one `[FAIL]` with `error_kind="begin"` where it logged nothing: a plan
  that fails to compile on demand, a caller past its delegation, a writer
  under a read-only execution, and a metrics adapter raising on the start
  event. With `debug_execution=True`, the `[STEP] <step>` lines are replaced
  by a `steps` field on the `[DONE]` or `[FAIL]` line, listing the steps run
  in order. A broken rule no longer logs its own
  `[RULE] <rule> failed: <field>: <message>` warning: the `[FAIL]` warning of
  a rule failure carries `broken_rules`, a list of
  `{"rule", "field", "message"}` entries, `rule` null for violations raised
  by `execute()` itself.
- **engine (logs):** compiling a use case logs one info line with the fixed
  event `[BOOT] Compiled UseCase` and the fields `usecase`, `detected`
  (each marker parameter found, such as `"Input: CreateUser"`,
  `"LoadById: User by user_id"` or `"Agent('triage') -> triage"`),
  `computes`, `rules` and `steps`. It replaces
  the `[BOOT] Compiling UseCase: <name>`, `[BOOT]  - Detected ...`,
  `[BOOT]  - Validated <n> compute steps`, `[BOOT]  - Validated <n> rules` and
  `[BOOT]  - ExecutionPlan built (<n> steps)` lines.
- **engine (errors):** an execution that declares `Caller()`, `Agent()` or
  `Mcp()` and carries no identity raises `loom.core.errors.MissingCaller`, an
  `Unauthenticated` naming the use case, the parameter and its marker
  (`"Report.execute declares 'caller = Caller()' but ..."`), kept as its
  `use_case`, `parameter` and `marker` attributes. A lookup error names the
  marker as written (`Load() User`, no longer `LoadById() User`).
- **execution:** `ExecutionKinds.resolve` raises
  `loom.core.execution.UnboundKind` (a `LookupError` carrying `.kind`) for a
  kind with no resolver bound; the no-resolver errors name the kind as
  `'agent'` or `'mcp'`.
- **engine:** a writing use case or job run under a read-only execution is
  refused with `UndeclaredStoreWrite` before it is built, so its constructor
  no longer runs first.
- **core:** `create_kernel` takes `agent_resolver=` and `mcp_resolver=`, bound
  on its `RuntimeExecutor` as `bind_agent_resolver` / `bind_mcp_resolver`
  bind them, so a standalone kernel serves an adapter declaring `Agent()` or
  `Mcp()` (a singleton one only with `ExecutionResolver`s).
- **composition:** a use case built through `UseCase.__init__` reaches its
  main repository in the start-up graph: the repository mapped to its model
  and, when it declares a standard capability (`Listable[Order]`), that
  capability's key. A missing capability binding was refused by the factory's
  verification at seal, as a bare `ResolutionError`; it is now refused at the
  end of registration, as a `BootstrapError` wrapping `DependencyGraphError`.
- **use cases (behaviour change):** an `Agent()`, `Mcp()` or `Caller()` marker
  that reaches code unresolved (its class was built by a provider loom does not
  read, such as a lambda) raises `MarkerNotResolved` on its first attribute
  use, naming the marker and the remedy (let loom build the class), instead of
  failing later with a bare `AttributeError` on an anonymous object.
  `MarkerNotResolved` is an `AttributeError`, so `hasattr`, `getattr` with a
  default, copy, pickle and `inspect.signature` keep working, and the markers'
  own fields (`.name`, `.server`, `.include`) read as before. The three markers
  now have a readable `repr` (`Mcp('acme-crm', include=['find_*'])`).
- **use cases (behaviour change):** `UseCaseFactory` builds a use case or a job
  through its compiled plan, compiled once from the container's graph (and
  again after any `register*`), as a binding is: `LoomContainer.compiled(type)`
  returns it. Inside an execution a build
  shares that execution's `REQUEST` instances; outside one each is built
  fresh, as before. A constructor's `Agent()`, `Mcp()` or `Caller()` default
  is resolved at build instead of passed through as the raw marker, so a
  `Caller()` one raises `ExecutionRequired` when built outside an execution
  (the executor builds inside its execution). An `Agent()` or `Mcp()` one
  with no resolver bound fails every build with `ResolutionError`.
  An input marker (`Input()`, `Query()`, `LoadById()`, `Load()`, `Exists()`)
  as a constructor default now fails `verify()` with the start-up refusal
  message (the composed pipeline already refused it at start-up), and every
  build on a standalone `create_kernel`. `register(type)` raises `DependencyGraphError` for a required
  parameter that names nothing the container serves (`X: p: tuple[str, ...]
  names nothing the container can serve`), which failed the first build with
  a `TypeError`; `create_kernel` and `bootstrap_app` thus fail at start-up
  with a `BootstrapError` wrapping it. `verify()` checks the registered
  classes only (a class merely built before it is no longer verified): the
  graph refuses a missing binding, a main repository's capability included,
  or a cycle, then every registered class is compiled, so no build compiles
  afterwards; a mapped main repository whose capability is not bound still
  builds unverified, as before; a missing key now reads
  `X -> p: K: no binding is registered for it` (was `X injects p: K, which is
  not registered in the container.`), a missing main-repository capability
  `X -> main_repo: Listable[M]: no binding is registered for it` (was
  `... (main repository capability), which is not registered ...`), both
  `DependencyGraphError`. A build reaching an unbound key or an unmapped model
  raises the same path form (was `No binding registered for: K` /
  `No repository mapping registered for model: M`). Removed
  `loom.core.use_case.factory.DepToken`; new `DependencyGraph.unresolvable(node)`
  and `loom.core.di.graph.BINDING_REFUSALS` (the missing-binding and cycle
  refusals). **Migration:** match the new error text, and replace
  `DepToken` with the key itself.
- **core:** `create_kernel` builds one `RuntimeExecutor`, not a throwaway one
  first, and validates its container once, with the kernel's keys bound: an
  `APPLICATION` provider resolving `RuntimeExecutor` while it validates gets
  the one the kernel serves, and resolving `ApplicationInvoker` or
  `UseCaseRegistry` gets the kernel's own instead of failing as unbound.
- **deprecation:** `loom.core.bootstrap.bootstrap_app` warns with a
  `DeprecationWarning`; compose the application with
  `loom.composition.create_app`, or build a kernel with `create_kernel`, which
  is not deprecated. Its result is unchanged. Like any `DeprecationWarning`
  it is hidden under Python's default filters outside `__main__` and shown by
  test runners. **Migration:** `bootstrap_app(config, use_cases=...,
  modules=...)` → `create_kernel(config=config, use_cases=...,
  modules=...)` for a bare kernel, or `create_app(...)` for an application.
- **deprecation:** `UseCaseFactory(container)` over a container still on the
  default reading (`LoomContainer()`) warns with a `DeprecationWarning` and
  adopts the use-case reading and the execution kinds once
  (`loom.core.use_case.kinds.declare_kinds`), so `RepoFor[Model]`, a use
  case's main repository and a constructor `Caller()` are injected as on
  `create_kernel`'s container; before, a constructor `Caller()` received the
  marker object itself. The deprecated `bootstrap_app` builds the same
  container. Over a container that reads another way it
  raises `ValueError`; over a sealed bare container, `ContainerSealed`.
  **Migration:** `UseCaseFactory(LoomContainer())` →
  `create_kernel(config=..., use_cases=[...], modules=[...]).factory`, or
  the application's factory from `loom.composition.create_app`.
- **cache:** a deployment that binds its own `RepositoryDecorator` without a
  `cache:` section now logs `CacheDecoratorAlreadyRegistered` naming it, as
  it already did with the section; the binding is kept either way.
- **composition:** `loom.composition.build` no longer re-exports
  `configure_job_service`, `reject_manifest_agents_without_ai_section`,
  `load_application_config` or `add_code_path`. A test that patched them there
  patches the module that calls them instead:
  `loom.composition.phases.configure_job_service`,
  `loom.composition.source.load_application_config` and
  `loom.composition.source.add_code_path`. The manifest-agents check has no
  patch target any more: it runs inside the AI wiring and raises
  `ConfigError`.
- **testing:** `HttpTestHarness.build_app` composes its application through
  the same pipeline as `create_app`, with the new `Recipe.lenient` flag: as
  before, it runs no deploy check, does not verify use-case dependencies,
  refuse a store a component cannot write to, or refuse an agent or MCP
  marker; a failing `APPLICATION` binding is still refused. Its container
  binds the `AppConfig` of a `test-harness` application in place of a private
  placeholder config, and also an inline `JobService`, `SqlQueryService`,
  `CallerBoundSql`, `ObservabilityRuntime`, `StoreCatalog`,
  `UseCaseRegistry`, `ApplicationInvoker` and the unconfigured cache keys, so
  a use case injecting one of them is served. It logs the
  `loom.composition.composed` event. It no longer calls the deprecated
  `bootstrap_app`.
- **testing:** `HttpTestHarness.inject_repo` also binds the fake under each
  capability its class declares, as a store binds its repository: the
  standard ones (`Readable[Model]`, …) and its own repository `Protocol`
  bases. A use case injecting a custom repository protocol is served by a
  fake that subclasses it.

### plugins

- **plugins:** `loom.core.plugins.entrypoints.list_entry_points` reads the
  installed distributions once per entry-point group for the life of the
  process, instead of on every lookup; each read takes milliseconds. Composing
  an application whose two stores both host models read them 4 times; the
  first composition in a process now reads them once and every later one
  not at all (4 → 1 → 0; with one store, 2 → 1 → 0). A group with no entry
  point is cached too. A distribution installed after the first lookup of its
  group (persistence backends, AI engines, ...) is no longer seen until the
  process restarts; a long-lived process that installs a plugin later calls
  `list_entry_points.cache_clear()` first.

### ai

- **ai:** every entry point checks `Mcp()` declarations before `Agent()`
  ones, each in an error of its own: where both a server and an agent are
  unknown, start-up reports the servers (`MCP_MARKER_UNKNOWN`) first and the
  agents (`AGENT_MARKER_UNKNOWN`) once those are fixed. An entry point without
  agents (a Celery worker) used to report the agents first.
- **ai:** `StateShape` computes its `defaults` (the decode of an empty
  object, read-only) when it is built, and `StateShape.resolve(agent, state)`
  returns the caller's state or those defaults. A run of a shape with a field
  lacking a default still raises `STATE_REQUIRED`; its message no longer
  quotes the validation error.
- **ai:** the application's `ApplicationInvoker` is resolved once: by the
  agent runtime when it starts, for the output hook and the conversation
  loader, and when each engine is built, for `usecase` tools. An invoker
  registered or replaced in the container afterwards is not used. Each call
  still acts as the identity acting where it runs.
- **ai:** the agent runtime refuses to start with `INVOKER_BOUND` when the
  container's `ApplicationInvoker` is bound to an identity
  (`AppInvoker.for_identity`), and with `USECASE_INVOKER_MISSING`, naming the
  agents, when a plan grants use cases and the container holds no invoker.
  Building a pydantic-ai engine for such a plan raises the same
  `USECASE_INVOKER_MISSING`; before, each tool call answered a refusal.
- **ai:** a tool call refused for the caller (past the delegation deadline,
  `Unauthenticated`, `Forbidden`, a SQL role refusal) that escapes a tool now
  fails the run with `UNAUTHORIZED` (class `AUTHORIZATION`, never retried);
  before it was classified `PROVIDER_UNAVAILABLE` and the run was retried.
- **ai:** `McpGrantView.tools()` (an agent handle's `mcp(server).tools()`)
  requires an authenticated caller inside an execution, as `call()` does.
- **ai:** a `usecase` tool no longer reads the dependency bundle, so a bundle
  without `container` only fails the `sql` tool, the one that reads it.
- **ai:** `AgentHealth.checks` is typed `Mapping[str, HealthState]`.
- **ai:** an interrupted MCP call through an `Mcp()` handle or an agent
  handle's `mcp()` view raises the session's own `McpCallInterrupted`
  (`MCP_CALL_INTERRUPTED`, unchanged), no longer a copy whose message is
  prefixed with `mcp server '<name>':`.
- **ai:** `CompiledOutputHook` and `CompiledConversation` share the base
  `CompiledUseCaseCall`; `StateShape.decode(body)` decodes state bytes for
  both the HTTP surface and the runtime's defaults;
  `AgentEndpointConfig.active` and `AiConfig.active_endpoint(name)` state the
  one "enabled and named `auth`" rule the HTTP mount, the A2A anonymity
  opt-out and the JWT audience check share. The A2A task states are
  `loom.ai.a2a.events.TaskState`.
- **ai:** in a use case that declares both `Agent()` and `Mcp()`, the resolvers now
  run in declaration order, and a missing identity or an unbound resolver names the
  first-declared marker; before, agents always came first.
- **ai:** start-up reads every `Agent()` and `Mcp()` the dependency graph
  reaches, not only those in a use case's `execute()`: one declared by an
  adapter, a factory or a constructor counts, from each use case, job and
  callback that reaches it. Its server is opened and its tool filter checked
  when the agent runtime starts, sharing the one session per server with
  every other declaration, and its agent is compiled on a Lambda jobs or
  event function (which compiles only the agents a declaration names) and
  reported by that agent's health. An unknown server or agent, an `include`
  matching no tool, and either marker on an entry point without agents (a
  Celery worker) fail at start-up as before, and the message names the path:
  `orders.market: parameter 'Market -> quotes: Quotes: gateway' names unknown
  mcp server 'pricng'`. A port bound with `register_instance(Port, Fake())`
  hides its adapter's declarations, so nothing is opened or compiled for
  them. The graph is walked once per start-up (about 2 ms for 200 use cases)
  and never during an execution. A server reached only through use cases,
  in `execute()` or through an adapter, is still not an agent health check.
  The unexported modules `loom.core.use_case.agent_markers` and
  `loom.core.use_case.mcp_markers` (`declaring_agent_bindings`,
  `declaring_mcp_bindings`) are removed; the start-up walk of the composition
  replaces them.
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
- **ai:** a `5xx` `/run` body carries the fixed message `An unexpected error
  occurred` instead of the run error's, `HOOK_FAILED` and `CONVERSATION_LOAD_FAILED` included; `code`
  and `interaction_id` stay, and the error is logged at `ERROR`.

### jobs

- **jobs:** an inline `JobHandle.wait()` on a failed job raises
  `JobFailedError` carrying the job's exception as `cause`, as on Celery;
  it used to raise `IndexError`. Waiting before the dispatch has run raises
  `JobTimeoutError`. A success callback that raises leaves the job's result
  in place.
- **jobs (logs):** a failed job logs one line, the executor's `[FAIL]`,
  which now carries `committed` and `failures` when post-commit actions
  failed. The Celery worker's extra `JobPostCommitFailed` error line is gone.
  **Migration:** alert on `[FAIL]` with a `committed` field instead of
  `JobPostCommitFailed`.
- **jobs:** an inline dispatch drained outside any work while its
  dispatcher acts again resumes the captured delegation, ending at the
  earlier of the captured deadline and the deadline of the caller acting, so
  a later delegation of the same caller never extends it. Drained inside work
  already acting as its dispatcher, it is refused (`DelegationExpired`) once
  the captured deadline has passed, even when that work started the
  dispatcher afresh.
- **jobs:** an inline callback whose sync `on_success` or `on_failure`
  returns an awaitable has it awaited inside the callback's execution.
- **jobs:** a Celery failure callback reads the failed job's exception from
  the result backend inside its span, once its link's caller has passed the
  deadline check: a link past its deadline reads nothing.
- **jobs:** a dispatch that attaches `on_success` or `on_failure` refuses,
  with `ValueError` naming the key, a payload holding `job_id`, `result`,
  `exc_type` or `exc_msg`, in `InlineJobService`, `CeleryJobService` and
  `RecordingJobService`. Before, the payload overwrote the arguments of a
  Celery callback, and an inline success callback raised `TypeError` and
  then ran `on_failure` for a job that succeeded.
- **jobs:** a Celery callback task decides whether an async hook may fall
  back to `asyncio.run` per request, like the job task: `request.is_eager`
  first, then `task_always_eager`. `task.apply()` now falls back without
  `task_always_eager` set. On the worker, the link's `job_id`, `result`,
  `exc_type` and `exc_msg` always reach the hook, whatever the link's
  `context` holds.
- **jobs:** a Celery callback whose plain `def` hook returns an awaitable
  raises `TypeError` and closes it, instead of dropping it unawaited.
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
- **stores:** the unit-of-work log events are the members of
  `loom.core.uow.abc.UowEvent` (`UoWBegin`, `UoWCommit`, `UoWRollback`, ...,
  `InvocationOutcome`); the logged strings do not change.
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

- **rest:** an agent or MCP handle refusing its caller inside a use case
  (`AgentRunError` with `UNAUTHORIZED`) answers `401` for an anonymous caller
  and `403` for an authenticated one, with generic text. It used to answer
  `500` and log an unhandled error. FastAPI and Lambda answer the same; every
  other `AgentRunError` code is still a `500`.
- **rest:** a `5xx` body no longer carries the error's message, which could
  name hosts, databases, stores or classes: it keeps `code`, `trace_id` and
  `committed`, with the fixed message `An unexpected error occurred` (`503`:
  `The service is temporarily unavailable`), also for an `HTTPException`
  whose detail is a string. The message is logged at `ERROR` under the same
  `trace_id`. FastAPI and Lambda answer the same; `4xx` bodies are unchanged.

### use_case

- **use_case:** `Rule` is a frozen value. `Rule.check`, `Rule.forbid` and
  `Rule.require_present` keep their call shapes and return a `Rule`, and
  `from_command`, `from_params` and `when_present` return a new one instead
  of changing the rule they are called on. `require_present(...)` now also
  accepts `from_params(...)`. Rules are evaluated as before.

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

