# Changelog

# Unreleased

## 💥 Breaking

- **Packaging:** `loom-kernel` requires Python 3.12 or later. Python 3.11 is no longer supported
  or tested; stay on 11.x for it. `loom.streaming.core.StreamPayload` is now a
  `typing.TypeAliasType`. The Bytewax import error now asks to pin Python `>=3.12,<3.13`.
- **ETL:** a ClickHouse source predicate whose value is not a string, number, boolean, date,
  datetime or `None` (a `UUID`, for example) raises `InvalidType` before the query runs. Before,
  its text was written into the SQL bare, which did not parse as the intended value.
- **Prefect:** `SlackNotifier` refuses to post to a webhook URL that does not use https, raising
  `InvalidValue` from `notify`. The URL is checked each time it is read, so a `DsnRef` whose secret
  changes is checked too. Before, `urllib` opened any scheme, `file:` included.
- **Core:** internal invariants that were `assert x is not None` (unit of work, ClickHouse source
  reader, Lambda handler, `@transactional` and others) now raise `InternalError` instead of
  `AssertionError`, and still fire under `python -O`. Valid input never reaches them.
- **ETL:** decoding a row of a `ModelTable` whose model is not a msgspec Struct raises `InvalidType`
  naming the model, after the row's values convert. Before, it raised a bare `TypeError`. An empty
  frame still returns `[]`.
- **AI:** an output check that is a `functools.partial`, or a callable without a qualified name of
  its own, is refused with `InvalidType` when the plan fingerprint is computed. Before, an unnamed
  one raised `AttributeError` and a partial named by `update_wrapper` shared its function's
  fingerprint. Declare the check as a module-level function.
- **Core:** `@cache_call` refuses a `functools.partial`, or a callable without a qualified name of
  its own, with `InvalidType` when it is applied, and `CachedCalls.wrap` refuses one that carries
  the marker, such as a partial named by `update_wrapper`. Before, the decorator accepted a partial
  and it ran uncached with a warning, a callable instance raised `AttributeError` instead of
  `InvalidType`, and a partial named by `update_wrapper` was wrapped and shared the cache entries
  of its function. Declare the cached call as a coroutine function.
- **Stores:** the SQLAlchemy compilation takes model classes typed `type[msgspec.Struct]` instead
  of `type`: `compile_model` and `compile_all` in `loom.stores.sqlalchemy.schema` and the
  `SqlCompilation` methods behind them, the `SqlCompilation` fields `compiled` and `models`,
  `CoreModel(struct_cls=...)` and `CoreRelationStep(related_struct=...)`. This changes types only:
  a loom model is a `Struct`, so code that runs keeps running. A caller that passes a value typed
  `type[object]` now gets a type-checker error; type it as the model class.
- **Streaming:** `StreamFlow[InT, OutT]` is invariant in both payload types. This changes types
  only. A type checker may now reject an assignment that relied on input contravariance or output
  covariance; annotate the consumer with the flow's own payload types, or make it generic in them.
  `Process` keeps its contravariant input and covariant output.
- **HTTP:** every REST and auth name has one public import path, the module that defines it, and
  only that module lists it in `__all__`: `AuthenticationUnavailable` and `InvalidCredentials` from
  `loom.http.auth.errors` (no longer exported by `loom.http.auth.abc`); `JwtAlgorithm` and
  `JwtPublicKey` from `loom.http.auth.keys` (no longer exported by `loom.http.auth.config`);
  `JwtIssuer` from `loom.http.auth.issuer` (no longer importable from `loom.http.auth.jwt`); `PaginationMode` from `loom.core.stores.repository` (no longer exported by
  `loom.rest.model`). A module that uses one of these names still binds it; that binding is not
  part of the API. Every public module of `loom.rest` and `loom.http` now declares `__all__`, so
  `import *` brings only the names listed there. `RestAuthConfig`, `SUPPORTED_ALGORITHMS`,
  `RESERVED_CLAIMS`, `MAX_LEEWAY_SECONDS` and `MAX_ISSUER_TTL_SECONDS` are no longer part of the
  API; write the `app.rest.auth` section in YAML instead of building `RestAuthConfig`.
  `loom.rest.autocrud.CRUD_OP_CAPABILITY` is now private and has no replacement.

- **ETL:** one rule decides a valid run key: 1 to 255 lower-case ASCII letters, digits, `-` and
  `_`. `RunAttempt`, `DeploymentRunRequest`, `S3RunProgressStore.load`/`save` and
  `ETLRunner.cleanup_run_key` refuse any other key, such as `Sales` or `orders.2024`, with
  `InvalidValue` instead of rewriting it; the message reads `run_key is refused: a run key is 1 to
  255 lower-case ASCII letters, digits, '-' and '_'.` A request decoded from JSON reports it as
  `msgspec.ValidationError`. Before, `S3RunProgressStore` accepted upper case and 256 characters,
  and the temp folders accepted a dot inside a key, such as `orders.2024`.

- **ETL:** `FromMongo.batch_size`, `FromDynamoDB.batch_size` and their specs reject a value that is not an
  integer (a float or a bool) with `InvalidValue` at declaration; the message reads
  `batch_size must be an integer between 1 and <max>`.

- **ETL:** `loom.etl` exports nothing; import each name from its sub-package. `loom.etl.declarative` and `loom.etl.pipeline` no longer re-export what `loom.etl.declarative.source`, `loom.etl.declarative.target` and `loom.etl.declarative.expr` export. Names that left the root:
  - `loom.etl.pipeline`: `ETLParams`, `ETLStep`, `StepSQL`, `ClientStep`, `ETLProcess`, `ETLPipeline`
  - `loom.core.config`: `OtelConfig`
  - `loom.core.schema`: `SchemaMode` (`loom.etl.declarative.target` no longer repeats it)
  - `loom.etl.compiler`: `InvalidStageError`, `ConfigValueError`
  - `loom.etl.declarative`: `WithAgent`, `Format`, `ReadOptions`, `CsvReadOptions`, `JsonReadOptions`, `ExcelReadOptions`, `ParquetReadOptions`, `WriteOptions`, `CsvWriteOptions`, `JsonWriteOptions`, `ParquetWriteOptions`, `UnsupportedFormatError`
  - `loom.etl.declarative.expr`: `TableRef`, `col`, `params`, `ParamExpr`
  - `loom.etl.declarative.source`: `Sources`, `SourceSet`, `FromTable`, `FromFile`, `FromTemp`, `FromConfig`, `FromClickHouse`, `FromMongo`, `FromDynamoDB`
  - `loom.etl.declarative.target`: `IntoTable`, `IntoFile`, `IntoTemp`, `IntoClient`, `IntoHistory`, `HistorifyInputMode`, `DeletePolicy`, `HistoryDateType`, `HistorifySpec`, `HistorifyRepairReport`, `HistorifyKeyConflictError`, `HistorifyDateCollisionError`, `HistorifyDeleteMarkerError`, `HistorifyTemporalConflictError`, `EmptyReplaceError`, `UpsertDeleteFlagError`, `UnsupportedUpsertDeleteFlagError`, `IntoClickHouse`
  - `loom.etl.executor`: `AgentMapper`
  - `loom.etl.lineage`: `ETLObservabilityConfig`, `LineageConfig`
  - `loom.etl.maintenance`: `MaintenanceStep`, `MaintainTable`, `MaintainSchema`, `MaintenanceRunner`, `MaintenanceReport`, `MaintenanceError`, `VacuumResult`, `OptimizeResult`, `LogResult`, `TableMaintenanceResult`, `DeltaTableMaintainer`
  - `loom.etl.ports`: `TableDiscovery`, `SourceReader`, `TargetWriter`, `AgentBatchRunner`, `ClientCommandExecutor`
  - `loom.etl.runner`: `ETLRunner`, `RunAttempt`
  - `loom.etl.schema`: `JsonMismatch`, `ColumnSchema`, `LoomDtype`, `FrameType`, `SchemaNotFoundError`, `SchemaError`, `ListType`, `ArrayType`, `StructType`, `StructField`, `DecimalType`, `DatetimeType`, `DurationType`, `CategoricalType`, `EnumType`
  - `loom.etl.storage`: `TableLocation`, `StorageLocator`, `StorageEngine`, `StorageConfig`, `StorageDefaults`, `CatalogConnection`, `TablePathConfig`, `TableRoute`, `FilePathConfig`, `FileRoute`, `MaintenanceConfig`, `MaintenanceVacuumConfig`
  - `loom.etl.temp`: `FsspecTempCleaner`, `TempScope`, `TempStore`
  The modules `loom.etl.ports.contracts` and `loom.etl.runner.core` are private: import from
  `loom.etl.ports` (which also exports `ETLEngine`, `RunBackends`, `StreamingSourceReader` and
  `JsonDecodeFailureRecognizer`) and from `loom.etl.runner`.

- **ETL:** the step validators of `loom.etl.compiler` are methods of their owners. `validate_step`, `validate_merge_spec`, `validate_param_exprs`, `validate_execute_signature` and `validate_params_compat` leave `loom.etl.compiler`: call `StepCompilationContext.validate()`, or one of its `check_merge_spec()`, `check_param_exprs()`, `check_file_path_templates()` and `check_historify()`. `validate_execute_signature` and `validate_params_compat` have no public replacement: `ETLCompiler` runs both.

- **ETL:** the acronym is spelled `ETL` in every class name (PEP 8). Rename: `EtlEngine` to
  `ETLEngine`, `EtlEngines` to `ETLEngines`, `PolarsEtlEngine` to `PolarsETLEngine`,
  `SparkEtlEngine` to `SparkETLEngine`, `EtlEvent` to `ETLEvent`, `EtlKey` to `ETLKey`,
  `EtlDeclaration` to `ETLDeclaration`, `EtlFlowDefinition` to `ETLFlowDefinition` and
  `EtlFlowBody` to `ETLFlowBody`. The entry points of the `loom.etl.engines` group now target
  `PolarsETLEngine` and `SparkETLEngine`.
  The log event values (`loom.etl.pipeline_compiled`, ...) and the key values do not change.

- **ETL:** `FromTable`, `FromFile`, `FromTemp`, `FromClickHouse` and `IntoTemp` no longer expose
  what they declare as properties (`table_ref`, `predicates`, `json_columns`, `path`, `format`,
  `temp_name`, `scope`, `is_fan_in`). Read those values from the compiled spec of the step
  (`StepPlan.source_bindings[...].spec`, `StepPlan.target_binding.spec`) instead. `Sources.aliases` stays.

- **ETL:** the intermediate data a step writes for another step is called temp everywhere,
  and checkpoint names only the Delta log operation. Rename: `loom.etl.checkpoint` to
  `loom.etl.temp`, `CheckpointStore` to `TempStore`, `CheckpointScope` to `TempScope`,
  `CheckpointIO` to `TempIO`,
  `CheckpointRoot`, `CheckpointOptions`, `CheckpointEncryption` and `CheckpointAddress` to
  `TempRoot`, `TempOptions`, `TempEncryption` and `TempAddress`, `RunBackends.checkpoint_io()`
  to `temp_io()`, `StorageConfig.checkpoint_root` to `temp_root`,
  `StorageConfig.checkpoint_storage_options` to `temp_storage_options`, the `checkpoint_store=`
  keyword of `ETLRunner` and `ETLExecutor` to `temp_store=`, and `EtlEvent.CHECKPOINT_*` and
  `EtlKey.CHECKPOINT` to `ETLEvent.TEMP_*` and `ETLKey.TEMP`. `MaintainTable(...).checkpoint()`
  and `CheckpointSpec` do not change, and neither do the YAML keys.

- **ETL (logging):** the log events and the key of the temp store are renamed. Update the log
  queries and alerts: `loom.etl.checkpoint_missed` is `loom.etl.temp_missed`,
  `loom.etl.checkpoint_hit` is `loom.etl.temp_hit`, `loom.etl.checkpoint_written` is
  `loom.etl.temp_written`, `loom.etl.checkpoint_cleaned` is `loom.etl.temp_cleaned`,
  `loom.etl.checkpoint_options_ignored` is `loom.etl.temp_options_ignored`,
  `loom.etl.checkpoint_encryption_ignored` is `loom.etl.temp_encryption_ignored`,
  `loom.etl.checkpoint_cleanup_failed` is `loom.etl.temp_cleanup_failed`, and the key
  `loom.etl.checkpoint` is `loom.etl.temp`. The message of the internal error a writer raises
  for a temp target names `TempStore`. The loggers `loom.etl.checkpoint.*`
  are `loom.etl.temp.*`, `loom.etl.engines.polars._checkpoint` is `..._temp` and the same
  holds for Spark.

- **ETL:** optional arguments of the runner, executor, compiler, compilation error, maintenance
  builders, `TempStore` and `FromConfig` are keyword-only. `ETLRunner(reader, writer, *, observability=...,
  dispatcher=..., temp_store=..., client_executor=..., config_context=..., agents=...)` and
  `ETLExecutor` take them by name; pass the observability as `observability=`. `ETLRunner.from_config`,
  `from_spark` and `from_dict` take it as `observability=` too (`from_config(config, obs)` becomes
  `from_config(config, observability=obs)`). Write `ETLCompiler(catalog=...)`,
  `ETLCompilationError(code, component, message, field=...)`,
  `TempStore(root, backend, cleaner=...)` and `FromConfig("key", value_type=...)`.

- **ETL:** the maintenance builders take their options by name and `z_order_by` takes its columns
  as arguments. Write `.vacuum(retention_hours=168)`, `.compact(target_size=...)` and
  `.z_order_by("date", "id", target_size=...)` in place of `.vacuum(168)`, `.compact(...)` with a
  positional size and `.z_order_by(["date", "id"])`, on `MaintainTable` and `MaintainSchema`.

- **Serverless:** every deployed service is declared in one section, `services`, in place of
  `lambda`, which is now refused with an error that says where each key goes. A service is
  `services.<name>`, with its `runtime` (`kind: lambda`, the only kind, and the settings of the
  function), its `trigger`, and `stores`, the keys of `stores` it uses. `services.defaults.lambda`
  holds what the services share and the one `handler` of the application, `entry.app` when
  omitted; no service can be called `defaults`. An `http` trigger takes `exposure`, `private` by
  default or `internet`, which only tells the deployment. No `config.overridable` entry may open
  `services.*.trigger`, `services.*.stores` or `services.defaults.lambda.handler`. The deploy
  manifest is version 4: `functions` is `services`, each with its `runtime`, `handler` included,
  and its `stores`. Rename `--function` of `loom deploy` to `--service`, and `function=` of
  `LambdaRuntime`, `LambdaTestClient` and `LambdaWorker` to `service=`. In
  `loom.serverless.aws.lambda_`, the module `functions` is `services`, `LambdaConfig` is
  `ServicesConfig`, `LambdaFunction` is `Service`, `FunctionJobs` is `ServiceJobs`,
  `FunctionManifest` is `ServiceManifest` and `HttpFunction` is `HttpService`.

- **Serverless:** a service opens only the `stores` it lists. The sections of the others are not
  resolved, so it needs neither their secrets nor a route to them, and a use case or job that
  uses one fails with `StoreNotOpened`. List every store a service uses: one without `stores`
  opens none. The deploy manifest describes each store under `stores`, with its `backend` and
  the `table` or `bucket` it names, and leaves out of a service the secrets and parameters of
  the stores it does not open. `backend: s3` is a new connection-only store that names a
  `bucket`. A `StorePlugin` of your own declares `session_type`, `None` when it has no session.
  The error for a model in a connection-only store no longer mentions sinks.
  `loom deploy manifest` refuses a store `backend` given by a placeholder: write its value.
  No value may be copied from a store with `${stores.<name>...}`: use that store by its name.

- **Config:** every secret lives under `secrets`, and anywhere else a value reads it only by its
  name, `${secrets:<name>}`. Each entry of `secrets.<name>` writes the one place it is kept,
  as it is, with no `${...}` placeholder: `ssm`, `secretsmanager`, `file` (a local file or
  cloud object whose text is the secret, such as a PEM key), or a `value` outside a
  deployed environment; write the whole path per environment, or `%VAR%`. A secret is named by
  letters, digits and underscores. `loom.core.config` holds every file, as written and before
  anything resolves, to this rule in every environment and every entry point (API, Lambda,
  `loom serve`, Celery, ETL, Prefect, Kafka, Bytewax, Alembic): loading fails on a
  `${ssm:...}`, a `${secretsmanager:...}`, a `${file:...}`, a `${secrets:...}` that holds no single name (loom
  11's `${secrets:/shop/jwt}`), a resolver named by a placeholder, and an `includes` entry that
  is not text or copies a key or calls a resolver other than `${oc.env:VAR}`. A keyed collection is read as
  written: one given by a placeholder fails. A later file replaces the whole entry of a
  secret it declares again. The error names the file and the key and says how to move it: declare
  `secrets.<name>: {ssm: /path}` and read `${secrets:<name>}`. `${secrets:<name>}` must be the
  whole value of its key: written inside a longer text it fails to load. `${secrets:<name>}`
  resolves to a reference, `SecretRef`, never to the value: loading, reading a section, copying
  and composing read no secret and call no AWS API; only `reveal()` reads it, once per process.
  When the configuration serves a deployed environment, a value written straight into a
  `Secret[...]` field, or an address written with its password into a `Dsn` field, fails to
  decode with a `ConfigError` naming the key: declare `secrets.<name>` and read
  `${secrets:<name>}`. An address without a password (`redis://cache`, IAM-auth Postgres) and
  any literal outside a deployed environment still decode; a `secrets.<name>.value` loads and
  `loom.secrets.E004` reports it. The environment is the one the entry point is given, else
  `LOOM_ENV`, else production: `ConfigContext` holds it as `environment` (`from_yaml`,
  `from_dict` and `for_application` take `environment=`), and `convert_config`,
  `convert_section`, `loom.core.config.section`, `StructBinder.convert`,
  `decode_database_config`, `convert_storage_config` and `ClickHouseConnectionRegistry.from_config`
  take a required `environment=`, `None` for data built in code.
  A reference reaches a `Secret[...]`, `Dsn`, `RedactedMap` or `Any`/`object` field; in any
  other, such as `str`, reading the section raises the new `SecretFieldError` naming the key,
  whether or not the service opens the secret. `RedactedMap.reveal()` reveals the references it
  nests. A reference is equal and hashes by its name, a copy is itself, and pickling it raises
  `TypeError`. `secrets` is loom's own resolver, registered by every load; a resolver of yours
  named `secrets` is refused. The `ssm`, Secrets Manager and `file` resolvers are no longer
  registered (`FileResolver`, `default_resolvers` and `with_default_resolvers` are removed;
  `read_file` stays), and neither are `loom.connections.resolvers`, `built_in_resolvers`,
  `with_built_in_resolvers`, `merge_resolvers` and the `loom.config.resolver_default_skipped`
  event. `loom.connections.aws.AwsSecretReader` fetches the `ssm` and `secretsmanager` secrets
  through `SsmParameterReader` and `SecretsManagerReader`, which take a region
  (`AwsSecretReader(ssm=SsmParameterReader("eu-west-1"))`); loom's entry points pass it, and
  `ConfigContext.from_yaml`, `ConfigContext.for_application` and `LoadedConfig.from_sources`
  take it as `secret_reader=`. `SsmResolver` and `SecretsManagerResolver` are renamed
  `SsmParameterReader` and `SecretsManagerReader`: they are no configuration resolvers, so
  `resolve(key, _root_)` becomes `read(key, config)`, `name` is gone, and they keep no value;
  the secrets of a configuration keep what they read, once per process. Stores read
  their credentials by name too: `url: ${secrets:db_url}`.
- **Streaming (Kafka):** `resolve_producer_topic(ref, settings)` and
  `resolve_consumer_topics(ref, settings)` are removed from `loom.streaming.kafka`: call
  `ProducerSettings.topic_for(ref)` and `ConsumerSettings.topics_for(ref)`.
- **Auth:** `JwtPublicKey.pem` is a `Secret[str]`: build it with `pem=Secret(text)`. A
  `public_keys` entry written as bare PEM text cannot read a secret; write `{alg, pem}`.
- **Auth:** `JwtAuthConfig.secret_path` is removed: it read a key file outside `secrets`, open to
  every service and absent from the manifest. Declare the file and read it by name:
  `secrets.jwt: {file: /run/secrets/jwt}` and `app.rest.auth.jwt.secret: ${secrets:jwt}`. A
  configuration that still writes `secret_path` fails to load naming the unknown field.
- **Stores:** each key of `stores.settings.cursors.keys` is a secret read by its name
  (`"2026-10": ${secrets:cursor_2026_10}`); the `path` and `env` key sources are removed and
  fail to load. `stores.settings` gives no service a secret, so every service that opens a store
  lists the cursor key secrets under `services.<service>.secrets`; the new deploy check
  `loom.cursors.E002` names each one that does not.
- **Serverless:** a service opens only the secrets it lists under `services.<name>.secrets` and
  those the stores it opens read directly in `stores.<store>` (not `stores.settings`, nor a
  value copied from another key), so a store's credentials are not declared twice. A secret the
  service does not open is never fetched: its section still reads, and `reveal()` raises
  `SecretNotGranted`, naming the secret, before anything is read. A
  process that serves no service, and `app.entry: fastapi`, open every secret; an `app.entry`
  that names no declared service opens none, and one written as a placeholder fails. The
  service is fixed when the configuration loads: `create_app` takes it from a runtime with a
  `service` property (`ServiceRuntime`, such as `LambdaRuntime(service=...)`), and
  `Project.load(service=...)` directly; composing another service reads the same configuration
  under that service's grant, with no copy. Starting a service in a deployed environment opens
  every secret it opens, so a missing IAM permission fails the start naming the secret. IAM is
  the boundary; the grant inside loom checks the declaration, and services composed in one
  process share the values read. The deploy manifest lists
  in each service where `secrets` keeps each secret it opens, `secretsmanager` under `secrets`,
  `ssm` under `ssm_parameters` and an `s3://` `file` under the new `s3_objects`, and reads no
  placeholder. `loom check --deploy` reports
  `loom.secrets.E002` to `E004` and `W001`. No `config.overridable` entry may open `secrets` or
  `services.*.secrets`. A local `value` is plain text in a local file: `raw`, `document` and a
  dump show it to every service.

- **Jobs:** a job declares the queue it is read from as `__input_queue__` and the queues it
  sends other jobs to as `__output_queues__`, a tuple. Rename `__queue__`, which now raises
  `TypeError` when the class is defined, and `jobs.<Job>.queue`, which is now
  `jobs.<Job>.input_queue`. `queue=` of a dispatch keeps its name. The deploy manifest lists
  the `jobs` and `output_queues` of each service. `loom check --deploy` refuses an output
  queue that is not a key of `sqs.queues`, and warns of a job that no service runs.

- **ETL:** import `frame_type_to_polars` from `loom.etl.engines.polars.dtype` and
  `frame_type_to_spark` from `loom.etl.engines.spark.dtype`.

- **ETL:** `filter_plan(plan, include)` is removed from `loom.etl.compiler`. Write
  `plan.filtered(include)`, a method of `PipelinePlan`. A bare string is still refused with
  `InvalidType`, now naming `PipelinePlan.filtered()`. `InvalidStageError` moved from
  `loom.etl.compiler._filter` to `loom.etl.compiler._errors`, so its pickles from 11.x do not load.

- **ETL:** `ETLCompilationError` is an `InvalidUse` (so a `LoomError` and a `RuntimeError`), not a
  plain `Exception`. An `except` on its own class works as before; a handler for `InvalidUse`,
  `LoomError` or `RuntimeError` now also catches it.

- **ETL:** what a retry resumes from is now the run progress, in `loom.etl.deployment`, and
  `loom.prefect` no longer exports it. Rename `S3JsonManifestStore` to `S3RunProgressStore`,
  `ManifestStore` to `RunProgressStore`, `RunManifest` to `RunProgress`, `StepEntry` to
  `StepProgress`, `ManifestObserver` to `RunProgressObserver`, `correlation_id` to `run_key`
  in them, and the `manifest_store=` of `etl_flow` and `backfill_flow` to
  `progress_store=`. `completed_steps(manifest)` is now the property
  `progress.completed_steps`, and `mark_step(manifest, ...)` is `progress.with_step(...)`.
  A run key that ends in a line break is now refused, and the error of a refused key says
  `cannot name an S3 object`. The objects are now
  `<prefix>/<run_key>.json`, by default under `loom/run-progress`. Finish unfinished retries
  before upgrading: one that is left starts from the first step, and its old object stays in
  the bucket. The event `loom.prefect.manifest_save_failed` is
  `loom.etl.run_progress_save_failed` and carries `loom.etl.run_key`; the load and delete
  ones are gone.

- **ETL:** two launches of one run key never work at once. With a progress store, the second
  raises `RunKeyBusy` before any step, where both used to run and delete each other's
  `RUN_KEY` temporaries. A killed attempt keeps its key for at most 60 seconds; give the
  retries of a flow a longer delay. An attempt that loses its key while it runs ends with
  `RunKeyTakenOver`. For a `RunProgressStore` of your own: `save` is a compare-and-swap on
  `RunProgress.revision` and returns the saved progress, or `None` when the stored copy is
  another; `load` raises for progress it cannot read; and `delete` is gone, because the
  progress of a finished run stays. Expire old objects with a lifecycle rule (see the ETL
  guide). `RunProgressObserver` is gone: the coordinator saves the progress.

- **ETL:** `S3RunProgressStore` uses the AWS client of loom (the `aws` extra) and not `s3fs`,
  takes `config=` and `clients=`, and also needs the `s3:ListBucket` permission. An object it
  cannot read now stops the launch; it used to start the run from its first step.

- **ETL:** a launch of some processes that leaves steps undone no longer ends the run. Its
  progress and its `RUN_KEY` temporaries stay, and the next launch of the run key runs only
  the steps that are left. `ETLRunner.run` takes `finishes_run=False` for this, and
  `TempStore.close_attempt` takes `run_finished=` in place of `succeeded=`.

- **ETL:** a launch delivered again after its run was completed, with the same
  `DeploymentRunRequest.launch`, runs nothing. In Prefect the launch is the flow run id.

- **ETL:** the attempts of a run are now counted and share its `run_id`. With a progress
  store, each retry used to open a new `run_id` and always said it was attempt 2; now the
  progress keeps the run and its last attempt, so the lineage rows of one run join by
  `run_id`. `RunProgress` has the new fields `run_id`, `attempt_id` and `number`, and
  `StepProgress.error`, which nothing filled, is gone: read the error of a step in the
  lineage tables. `plan.steps_left(done, processes)` is `plan.steps_left(done, include)`, and
  takes names of steps too.

- **Prefect:** the names of the run key are the ones of the ETL core. In the YAML,
  `correlation_field` is `run_key_field`; the old key is a `ConfigError`. The flow parameter
  `correlation_id` is `run_key`, and so is the field of `NotifyEvent`: notifications say
  `run key`, and their log records carry `loom.etl.run_key` in place of the correlation id.
  Deploy the flows again after you rename them. A params type with a field of its own named
  `run_key` no longer builds an `etl_flow`: rename the field.

- **Prefect:** a deployment runs once at a time. Every deployment gets a
  concurrency limit of 1 when you register it (an existing one, when you deploy it again),
  and the runs that arrive meanwhile queue. One that you start several times at once, such
  as a backfill per month, now runs them one after another. It needs `prefect>=3.8.5`,
  which keeps the place of a run while its process waits for a retry.

- **Prefect:** `discover_and_deploy_etls` builds every flow before it registers the first
  deployment. A pipeline that does not compile, a `run_key_field` that is not a field of the
  params type or an invalid cron used to leave the deployments before it registered. With
  `config=`, each is now a `ConfigError` that names the ETL; an invalid cron is one for
  `flows_package=` and `deploy_flow` too.

- **Prefect:** `loom.prefect` exports less. `FlowCtx` is gone, because no flow read it: its
  `dry_run` and `force` did nothing. So are `PrefectTaskRunObserver`, which the flows add by
  themselves (it stays in `loom.prefect.observer`), and `resolve_placeholder`. In
  `loom.prefect.flow`, `flow_settings_from_mapping(body)` is `FlowSettings.from_mapping(body)`
  and `check_inherited_params(settings.trigger, params_type, name=name)` is
  `settings.check_trigger(params_type, name=name)`; `build_etl_flow` and
  `flow_attribute_name` are internal, as is the former `deploy.entrypoint.build_flow`. Use
  `etl_flow`, and `FlowIdentity.named(name).attribute`.

- **Prefect:** an `etl_flow` without `run_key_field` uses the flow run id in its run key, not
  a random value, so with a progress store its retries skip the steps that succeeded.
  The summary of a run marks a process with `✓` when all its steps are done; it said `0/3`.
  A flow with retries and no `progress_store` logs `loom.prefect.retries_without_progress`
  when it is built: its retries start from the first step. A `run_key_field` that the
  params type does not have is refused when the flow is built, not when it runs.

- **Config:** `development` is a deployed environment: it runs the deploy checks, refuses
  unsigned cursors, limits the `LOOM__*` overrides and logs JSON. A developer's machine
  uses the new environment `local`: set `LOOM_ENV=local`, rename `development.yaml` to
  `local.yaml`, and rename the `development` key of a Prefect `environments` block that
  deploys to a local pool. Deploy those flows again with `env="local"`: a registered
  deployment keeps `env=development`, and its runs fail on a local worker.

- **Config:** an environment may be named by its abbreviation: `prod`, `stg`, `dev` or
  `develop`. A config directory with `dev.yaml` in place of `development.yaml` is a
  `ConfigError`, and so is an `environments` block that names one environment twice.

- **ETL:** a compiled plan answers for its own processes and steps. In
  `loom.etl.compiler`, `iter_processes(plan)` is `plan.processes`,
  `iter_steps_in_process(process)` is `process.steps` and `iter_all_steps(plan)` is
  `plan.steps`; they are tuples, not iterators. `flatten_step_names(plan)` is gone: use
  `tuple(step.name for step in plan.steps)`, and to keep only some processes read
  `process.steps` of each `plan.processes` whose `process.name` you want.
  `plan.stage_names` is new: every process and step name `include=` accepts.
  So is `plan.steps_left(done)`, the steps a later attempt has to run.
  So are `plan.temp_names`, every temp a step writes or reads, and `plan.run_key_temp_names`,
  the ones written with `TempScope.RUN_KEY`.
  `validate_step_catalog`, `validate_process_catalog`, `validate_plan_catalog` and
  `validate_plan_temps` are gone: `ETLCompiler(catalog)` checks the tables in `compile_step`,
  `compile_process` and `compile`. Only `compile` checks the temps, with or without a catalog.

  A target whose class extends `TempSpec` or `TempFanInSpec` now counts as a temp the
  step writes, as it already did when the step ran; reading it no longer fails to compile.

- **ETL:** every step that writes the same fan-in temp must give it the same `scope`.
  A pipeline that mixes `ATTEMPT` and `RUN_KEY` for one name no longer compiles
  (`INVALID_TEMP_SCOPE_MIX`): each scope has its own folder and `FromTemp` read only one,
  so the rows of the other writers were lost without an error.

- **ETL:** trying a run again leaves its temps as if it had never failed. Each step that
  writes a fan-in temp keeps its own part, named after the step, and replaces it when it
  runs again; before, a retry added its rows to the ones already there. A first attempt
  (`RunAttempt.first`) with a run key deletes the temps earlier runs of the key left,
  whatever steps it selects, and fails if it cannot; pass `failed.next_attempt()`
  to keep it. Do not run one key twice at once, nor use it
  for two pipelines: the runs delete each other's temps.
  A Prefect flow continues only when its run progress has a finished step, and then runs again
  the finished steps whose `ATTEMPT` temp a pending step reads. Without one it starts from
  scratch, so selecting with `processes` only the steps that read a `RUN_KEY` temp no longer
  finds it. Selecting only finished processes no longer deletes the progress of the others.

- **ETL:** `FromTemp` reads a fan-in temp from the writers that run before it in the
  pipeline, and fails if the part of one is missing; before, it read whatever was there.
  It looks only in the folder of the scope the temp is written with.
  Selecting with `include` the reader and only some writers of a new run is now an error.
  Parts written by an earlier version are not read: start a run that failed before the
  upgrade again with `RunAttempt.first`; a Prefect flow does so by itself.

- **ETL:** a fan-in temp has every column of every writer, null where a writer lacks it.
  Before, the first writer fixed the columns: the others lost their extra ones, and values
  that did not convert became null. A column with different types is now an error
  (`InvalidType`); cast it in one of the steps. On Spark this includes `int` and `bigint`,
  and two names that Spark reads as one column, such as `ID` and `id`.
  Two writers of one temp need step names that differ in more than upper case
  (`DUPLICATE_FAN_IN_WRITER`), so one step cannot be listed twice as a writer.
  `TempIO.write` and `TempStore.put` take `writer=` in place of `append=`.
  `TempIO.probe` takes `writer=` and returns one part, `TempIO.union` is new and
  joins them, and `TempStore.get` takes the `writers` to join and the `scope`.
  The events `TEMP_HIT` and `TEMP_MISSED` are now logged once for each part,
  with its own URI.

- **ETL:** the name of a temp ignores upper case and the blanks around it: `IntoTemp("Sales")`
  and `FromTemp("sales")` are one temp, stored as `sales`. Two temps that differed only in
  upper case are now one, and no longer compile unless both are `is_fan_in`. Any other
  character than ASCII letters, digits, `-`, `_` and `.` is refused, as in a run key
  (`InvalidValue`): `sales/daily` was stored in the folder of `sales`, and `a*` also read the
  rows of `ab`. Rename it, for example `sales/daily` to `sales_daily`.

- **Prefect:** `etl_flow` with a `progress_store` refuses a pipeline where two processes or
  steps have one name (`InvalidValue`), also one step listed twice. The run progress knows them
  only by name: when one finished, a retry skipped the other. Give each its own name.

- **ETL:** `ETLRunner.run` takes the attempt as one object. Replace `run_id`,
  `correlation_id`, `attempt` and `last_attempt` with
  `attempt=RunAttempt.first(run_key="...")`, and pass `failed.next_attempt()` to retry.
  `RunAttempt` is imported from `loom.etl.runner`. `last_attempt` has no replacement: temps
  with `TempScope.RUN_KEY` are deleted when an attempt succeeds and kept
  when it fails or when `include` selects no step, and the warning `loom.etl.correlation_not_cleaned` is gone.

- **ETL:** a temp is scoped by the identifier it lives with. Replace
  `CheckpointScope.RUN` with `TempScope.ATTEMPT` (still the default),
  `CheckpointScope.CORRELATION` with `TempScope.RUN_KEY` (their values are now
  `"attempt"` and `"run_key"`), and
  `runner.cleanup_correlation(id)` with `runner.cleanup_run_key(run_key)`. Temps are
  stored under `attempts/` and `run-keys/`; delete the old `runs/` and
  `correlations/` folders after the upgrade. `run()` refuses a `RUN_KEY` temp without
  a run key before any step runs, also when the selected steps only read it; the error
  is `InvalidUse`, it was `InvalidValue` at the first write. With temps
  configured, a run key may only have lower-case ASCII letters, digits, `-`, `_` and `.`,
  and may not start with `.`; any other is refused too, because keys such as `..`,
  `sales::file` or `*` could delete the temps of other runs, and some disks keep `Sales`
  and `sales` in one folder. In Prefect this applies to a `correlation_id` set by hand;
  the next entry covers the ones loom computes. `TempStore.put` and `get`
  take `attempt=`,
  `close_attempt` replaces `cleanup_run`, and `cleanup_run_key` replaces
  `cleanup_correlation`. The log event
  `loom.etl.checkpoint_cleanup_failed` replaces `checkpoint_run_cleanup_failed` and
  `checkpoint_correlation_cleanup_failed`, and also `checkpoint_cleanup_skipped`:
  `FsspecTempCleaner.delete_tree` raises, and `TempStore` logs it,
  always as a warning.
  `CheckpointCleanupError`, which nothing raised, is removed. Only `ETLRunner.run`
  deletes temps; `ETLExecutor.run_pipeline` no longer does.

- **Prefect:** the run keys that loom computes from a date or datetime change, and some others.
  The `T` is now lower case (`orders-20240101t000000`), and a fraction of a second is kept
  (`orders-20240101t000000_100000`). When the flow name or the value has upper case, spaces,
  accents or other symbols, the value has a `-` or is 12 hexadecimal digits, or the key
  passes 255 characters, the key is written in plain characters and ends in a digest
  (`caf_-20240101t000000-<12 hex>`), so two units of work do not share one.
  Finish or clear unfinished retries before upgrading: a retry that looks for the new key does
  not find the old manifest and starts from the first step. Old manifests stay in the bucket
  until you delete them, and old lineage rows keep the old form.

- **ETL:** the lineage tables and records have `run_key` in place of
  `correlation_id`, and a new `attempt_id`. A table that exists takes both columns on
  the next append and keeps `correlation_id` for its old rows; read history with
  `coalesce(run_key, correlation_id)`. `process_runs` and `step_runs` now store the
  attempt number passed to `run` instead of always 1; under Prefect it is still 1.

- **ETL:** lifecycle log records carry `loom.lifecycle.meta.run_key` and
  `loom.lifecycle.meta.attempt_id`, and their `loom.correlation_id` is now empty. The
  `loom.lifecycle.event_id` of a pipeline is its `attempt_id`; it was the `run_id`.
  The `loom.lifecycle.meta.target` of a step is the table or path, such as
  `staging.orders`; it is `client` for a `ClientStep` and empty for a temp or
  ClickHouse target.
  `RecordingRunObserver` events have `run_key` in place of `correlation_id`.

- **ETL:** `run_id`, `process_run_id` and `step_run_id` are UUIDv7. Under Prefect,
  `run_id` was `<deployment>-<8 hex>`; filter by `run_key` to find a deployment. The
  audit column `_loom_run_id` takes the new format too.

- **Prefect:** the `retry` block of a deployment counts attempts, the first one
  included. Replace `flow_retries: 2` with `max_attempts: 3`, and
  `flow_retry_delay_seconds` with `delay_seconds`. The defaults keep their meaning:
  three attempts, 60 seconds apart. An unknown key in the block is now a
  `ConfigError`; it used to be ignored. A list of delays or a fractional delay is
  also a `ConfigError`: `delay_seconds` is one whole number.

- **Prefect:** `etl_flow` no longer takes `flow_config_path`, and `FlowConfig` and
  `load_flow_config` are removed. Declare the policy in the `retry` block of the
  file passed as `config_path`.

- **ETL:** the package `loom.etl.io` is removed. Import `FromMongo`, `FromDynamoDB` and
  `FromClickHouse` from `loom.etl.declarative.source`, and `IntoClickHouse` from
  `loom.etl.declarative.target`. The document readers and the
  ClickHouse writer are now part of the Polars engine and are not public.

- **ETL:** `ClickHouseClientExecutor` is no longer public. With the Polars engine,
  configure `storage.clickhouse` and `ETLRunner.from_config` builds it. Otherwise
  pass your own `ClientCommandExecutor` as `client_executor`.

- **ETL:** a ClickHouse writer without a connection raises `InvalidUse` instead of
  `InvalidValue`, with the same message as the reader and the client executor.

- **ETL:** the document sources and the ClickHouse target log under new names. Update
  any logging configuration that names them: `loom.etl.io.sources.*` is now
  `loom.etl.engines.polars.sources.*`, and `loom.etl.io.targets._clickhouse` is now
  `loom.etl.engines.polars.targets._clickhouse`.

- **ETL:** the module `loom.etl.runner.errors` is removed. Import
  `UnsupportedFormatError` from `loom.etl.declarative`.

- **ETL:** `ConfigValueError` and `ConfigValueFailure` are no longer in
  `loom.etl.ports`. Import `ConfigValueError` from `loom.etl.compiler`, and
  `ConfigValueFailure` from `loom.etl.compiler`.

- **ETL:** every failure to read a `FromConfig` value is now a `ConfigValueError`
  when the step runs, and an `ETLCompilationError` with `UNRESOLVED_CONFIG_VALUE`
  when it compiles. Previously an error raised by the `__post_init__` of the
  declared type, or the OmegaConf error of a key that crosses a list, reached the
  caller and could carry the config value. Update any handler that caught those.

- **ETL:** `TempStore` requires `backend`. It no longer falls back to the
  Polars temp I/O, and passing `None` is not supported. `ETLRunner` already
  passes the backend of its engine; pass your own `TempIO` if you build a
  store yourself.

- **ETL:** a `CheckpointScope` pickled with an earlier version no longer loads,
  because the enum is defined in another module. Rebuild it as
  `TempScope.ATTEMPT` if it was `RUN`, or as `TempScope.RUN_KEY` if it was
  `CORRELATION`. Import it from `loom.etl.temp`
  (`loom.etl.checkpoint.CheckpointScope` becomes `loom.etl.temp.TempScope`).

- **ETL:** the temp backends log under new names. Update any logging
  configuration that names them: `loom.etl.checkpoint._io._polars` is now
  `loom.etl.engines.polars._temp`, and `loom.etl.checkpoint._io._spark` is
  now `loom.etl.engines.spark._temp`.

- **ETL:** `SparkStepRunner` now applies read declarations to table and file seeds.
  Supply raw rows as stored before filtering, selection, casting and decoding.
  Seed JSON text for `parse_json()` columns and every column of the model or
  declared schema (or the `columns()` selection), plus any filter-only columns.
  Only rows matching `where()` reach the step. ClickHouse and Mongo seeds bypass
  these transformations.

- **ETL:** `loom.etl.engines.spark` and `loom.etl.engines.polars` export nothing.
  Spark drops `SparkSourceReader`, `SparkTargetWriter` and `apply_schema_spark`;
  Polars drops `PolarsSourceReader`, `PolarsTargetWriter`, `PolarsFileWriter`,
  `PolarsPhysicalSchema`, `frame_type_to_polars` and `polars_to_frame_type`. Each
  engine is loaded through its entry point; import a name from its own module if
  you need it directly. `polars_to_frame_type` is removed and has no replacement.
  `apply_schema_spark` is removed: call `SparkPhysicalSchema(schema).align(frame,
  mode)` from `loom.etl.engines.spark._schema`.

- **ETL:** `DatetimeType` and `DurationType` raise `InvalidType` for a `time_unit`
  other than `ns`, `us` or `ms`. The Polars engine read any other unit as `us`.

- **ETL:** MongoDB and DynamoDB sources with `.columns()` now deliver exactly
  the named columns in selection order. A declared schema supplies their types.
  Previously, unselected declared fields appeared as null columns, and
  schemaless reads followed sample order and omitted names absent from the
  sample. Those names now register as String and read as null when absent.
  MongoDB previously included `_id` by default in projections. It now includes
  `_id` only when named. `on_extra_fields()` previously applied to projected
  reads with a schema. It now applies only to reads without `.columns()`.
  To migrate: name `_id` in `.columns()` (and declare it) to keep it; add any
  null columns the step relied on inside the step; drop `.columns()` to keep
  `capture` or `error`. A schemaless projected read of an empty source now
  returns the named columns as String instead of no columns. Field names are
  matched literally, so names such as `*` are no longer read as patterns.

- **ETL:** `FromMongo.project()` and `FromDynamoDB.project()` are removed. Use
  `.columns()` with at least one name. `.columns()` with no names, a blank
  DynamoDB name, or a MongoDB name containing `.` or `$` raises `InvalidValue`
  in the builder call. A column that the declared schema lacks raises
  `InvalidValue` when the step is compiled.
  `MongoSourceSpec` and `DynamoDBSourceSpec` take keyword arguments only.

- **ETL:** `loom.etl.engines.polars.decode_json_columns` is removed. Test a
  step whose source declares `parse_json` through `PolarsStepRunner`: seed
  the column as JSON text and the step receives it decoded, as the reader
  delivers it.

- **ETL:** a DynamoDB number with more than 28 significant digits, up to
  DynamoDB's 38, no longer aborts the read with `decimal.InvalidOperation`.
  An integral number keeps every digit: a `Decimal(38, 0)` column reads it
  exactly, a `Float64` column rounds it as any float does, an integer column
  whose range it exceeds refuses that cell (as PostgreSQL refuses `bigint out
  of range`), and an undeclared column whose batch holds it infers `Int128` instead of an
  approximate `Float64`. A non-integral number still becomes a float first,
  so the range check sees the rounded value.

- **ETL:** `TableSourceSpec`, `FileSourceSpec` and `ClickHouseSourceSpec` take
  keyword arguments only; a positional call raises `TypeError`. Name every
  argument (`TableSourceSpec(alias="orders", table_ref=ref, columns=("id",))`).

- **ETL maintenance:** `DeltaTableMaintainer` has two new members,
  `checkpoint(location)` and `clean_log(location)`, both returning a
  `LogResult`. A custom backend implements them to keep satisfying the
  protocol. `OpSpec.execute` and `TableMaintenanceResult.op_results` may now
  hold a `LogResult` besides a `VacuumResult` or an `OptimizeResult`.

- Typed MongoDB and DynamoDB column reads change for these stored values.

  | Stored value | Target column | New reading |
  | --- | --- | --- |
  | Fractional number | Integer | Refused |
  | Padded number text | Integer or float | Refused |
  | `"+5"`, `"005"`, `"1_000"` | Integer | Refused |
  | Boolean aliases such as `"yes"`, `"no"` and `"t"`, or unsupported numeric values | Boolean | Refused |
  | Boolean or datetime | Integer or float | Refused |
  | Number or numeric text | Datetime | Epoch seconds, subject to the column's range |
  | Number or datetime away from midnight UTC | Date | Refused |
  | `"20260102"` | Date | Refused |
  | `"12:00"` | Time | Refused |
  | `"14:00:00+02:00"` | Time | `14:00`: the clock time as written, offset dropped, like PostgreSQL `timetz::time` (unchanged) |
  | Date-only text such as `"2026-01-02"` | Datetime | Refused |
  | Datetime outside the column's time-unit range (year 2500 in a `ns` column) | Datetime | Refused; declare a `us` column for far dates |
  | Datetime finer than the column's time unit | Datetime | Cut to the unit, toward the past: `23:59:59.999999` reads `23:59:59.999` in a `ms` column |
  | Empty string, object, list or bytes | Covered scalar | Refused |

  For Decimal, Duration, Binary, Categorical and Enum, the old scalar
  `unconvertible str` and `expected scalar` notes are dropped. Declared reads
  keep the base shape diagnostics for undeclared complex fields, wrong
  containers and extra struct keys. Refusals take the per-batch flag cap first.
  Fallback shape records show converted datetimes as integer ticks.

- **ETL:** A `where()` or `replace_where` predicate that the store cannot
  render now raises `InvalidType` with a `predicate:` prefix during
  compilation: an unsupported node, a non-column on the left, or a column or
  expression on the right (including inside `isin`). A non-iterable `isin`
  value (`col("x").isin(42)`) now raises `TypeError` during compilation too.

- **ETL:** Removed `fold_predicate` and `PredicateDialect` from
  `loom.etl.declarative.expr`. The internal `sql_literal` and `predicate_to_*`
  helpers were removed. ClickHouse predicates render Python `None` as `NULL`.

- **ETL:** Every comparison and `isin` in a `where()` or `replace_where`
  predicate has `col(...)` on the left and a value or `params.x` on the right,
  in every source. A predicate node with a literal or param on the left
  (`params.x == 5`, or a hand-built `LtExpr(left=5, right=col("a"))`), or with
  a column or expression on the right (`col("a") == col("b")`,
  `col("a").isin([col("b")])`), raises `InvalidType` before reaching the
  store. Before, SQL, Polars and ClickHouse rendered these forms, and MongoDB
  and DynamoDB either rejected them or failed in the driver. Python already
  turns `5 < col("a")` into the valid `col("a") > 5`. Compare columns in the
  step. A `params.x` inside an `isin` list now resolves in every source.

- **ETL:** A second `FromTable(...).where(...)` adds its predicates to the
  earlier ones, like `FromMongo`, `FromDynamoDB` and `FromClickHouse`. Before,
  it silently replaced them and the source read more rows than declared.

- **etl:** MongoDB and DynamoDB source limits must be integers when provided.
  `FromMongo.limit(None)` and `FromDynamoDB.limit(None)` raise `TypeError`.

- **ETL:** Removed `SourceRef` and `materialize_filter`. Source readers never
  applied them, and a predicate containing `SourceRef` raised `InvalidType`.
  To filter a source by another step's values, read both and join or filter
  in the step.

- **ETL:** `loom.etl.declarative.expr` no longer exports the predicate node
  aliases `PredicateNode`, `EqPred`, `NePred`, `GtPred`, `GePred`, `LtPred`,
  `LePred`, `InPred`, `AndPred`, `OrPred` and `NotPred`. Import the node types
  from `loom.core.expr.nodes` under their own names: `ExprNode`, `EqExpr`,
  `NeExpr`, `GtExpr`, `GeExpr`, `LtExpr`, `LeExpr`, `InExpr`, `AndExpr`,
  `OrExpr` and `NotExpr`.

- **ETL:** `resolve_param_expr(expr, params)` is removed from
  `loom.etl.declarative.expr`; call `expr.resolve(params)` on the `ParamExpr`.
  A nested params field named `resolve` (`params.group.resolve`) now names the
  method, like the existing `path`, `isin` and `between`.

- **identity:** Import `IdentityContext` in place of `Acting`. Replace
  `current_identity()` with `IdentityContext.current().effective`,
  `current_caller()` with `IdentityContext.current().caller`, and
  `captured_delegation()` with `IdentityContext.current().delegation`.
  Replace `set_identity(identity, until=...)` and `reset_identity(token)`
  with `with IdentityContext.as_transport_caller(identity, until=...):`.
  Replace `configure_delegation(seconds)` with
  `IdentityContext.limit_delegation_to(seconds)`.
  Transport caller switches propagate the original reporting exception after
  restoring the previous caller, including when reporting raises `StopIteration`.

- **execution:** In `loom.core.execution`, replace `current_execution()` with
  `ExecutionContext.find_current()`, `per_execution(key, make)` with
  `ExecutionContext.per_execution(key, make)`, `execution_ended()` with
  `ExecutionContext.has_ended()`, `execution_identity()` with
  `ExecutionContext.identity()`, and `live_execution_identity()` with
  `ExecutionContext.live_identity()`.

- **invocation scope:** In `loom.core.stores.uow.scope`, replace `current_scope()`
  with `InvocationScope.find_current()`, `current_participant(...)` with
  `InvocationScope.find_participant(...)`, `current_handle(...)` with
  `InvocationScope.find_handle(...)`, `refuse_write_under_read_only(...)` with
  `InvocationScope.refuse_write_under_read_only(...)`, `unscoped()` with
  `InvocationScope.suspended()`, and `refuse_inside_open_scope(...)` with
  `InvocationScope.refuse_inside_open_scope(...)`.

- **stores:** Replace `create_store_engine(database, **engine_kwargs)` with
  `StoreEngine(database).create(**engine_kwargs)` and `connect_store(database)`
  with `StoreEngine(database).connect()`. Import `StoreEngine` from
  `loom.stores.sqlalchemy`.

- **config:** Replace `loom.core.config.load_config(...)` with
  `ConfigContext.from_yaml(...)`. For YAML-backed typed sections, replace
  `section(cfg, key, target_type)` with `context.section(key, target_type)`.

- **config:** Replace `loom.core.config.overrides.load_application_config(...)` with
  `ConfigContext.for_application(...)`, which takes the same arguments.

- **projection:** Build plans with `ProjectionPlan.from_projections` or
  `ProjectionPlan.from_steps` and run them with `plan.execute`. The module
  functions `build_memory_loader(loader, relation)` and
  `find_relation_name_for_loader(model, loader)` are gone: guard with
  `is_projection_descriptor(loader)`, then call `loader.build_memory_loader(relation)`
  and `ModelDeclaration(model).relation_name_for(loader)`. A custom loader that is not a
  descriptor is used as it is, as before.
- **stores:** Replace `scope_protection_hook(schema)` with
  `ScopeProtectionRewriter(schema)` from `loom.stores.sqlalchemy.migrations`.
  Pass the instance as Alembic's `process_revision_directives` callback.
- **core:** internal helpers leave the package exports: `loom.core.config` (`merge_resolvers`, `with_default_resolvers`, `default_resolvers`, `expand_config_glob`, `is_cloud_uri`, `parse_failure_detail`), `loom.core.logger` (`current_log_fields`), `loom.core.stores.repository` (`get_repository_registration`, `require_cursor_sort`), and `loom.core.environment` exports only `Environment`. The reference now states which names are public, and marks `loom.streaming` provisional.
- **AI HTTP:** the agent response and streaming modules are internal adapter
  modules and have been removed from the public reference.

- **core:** `create_kernel(...)` is now `Kernel.create(...)` with the same keyword
  arguments. Calling it on a subclass builds an instance of that subclass. The
  sealed DI execution-kind error, the incompatible `UseCaseFactory` container
  error, and the missing `UseCaseRegistry` key error now name `Kernel.create`.

- **cache:** Replace `loom.core.cache.cached_calls(container)` with
  `loom.core.cache.CachedCalls.of(container)`. Custom binders must subclass
  `CachedCalls` and implement `wrap`.

- **testing:** `loom.testing.serialize_plan(plan)` is now `ExecutionPlan.snapshot()`, a method of the compiled plan (`plan.snapshot()`); the output is unchanged.

- **job:** `flush_pending_dispatches()` and `clear_pending_dispatches()` are internal: the guides no longer show them and they are not part of the public API. A test records dispatches with `RecordingJobTransport` on a composed application, or tests a job's effects inline with `TestApp`.
- **authz:** Rename `AuthzProduct` to `AuthzPolicy`, the module
  `loom.core.authz.product` to `loom.core.authz.policy`,
  `Project.authz_product` to `Project.authz_policy`,
  `create_kernel(authz_product=)` to `Kernel.create(authz_policy=)`,
  `ElevableScope.product` to `ElevableScope.policy`,
  `ScopedElevationSink(stores, product=)` to `ScopedElevationSink(stores, policy=)`, and
  `DeferredScopedSettings.provider(..., product=)` to
  `DeferredScopedSettings.provider(..., application_settings=)`. Error messages
  say "authorization policy" and "application settings", and the
  `component` of `ElevableScopeInSeveralStores.issue` is now
  `"AuthzPolicy.elevations"`.

- **Celery:** Replace `loom.celery.config.create_celery_app(cfg)` with
  `cfg.create_app()` on `CeleryConfig`.
- **AI:** Read `AgentEndpointConfig.is_active` in place of
  `AgentEndpointConfig.active`.

- **testing:** Replace `loom.testing.build_repository_harness(...)` with
  `loom.testing.RepositoryIntegrationHarness.from_models(...)` using the same
  keyword arguments.

- **Job callbacks.** Replace `loom.core.job.callback.notify(factory, callback_type, outcome, **arguments)`
  with `outcome.notify(factory, callback_type, **arguments)`. Forwarding `factory`,
  `callback_type`, or `outcome` raises `TypeError` at the call. Await the
  returned coroutine to run the hook.
- **Job identity.** Replace `loom.core.job.envelope.resumed_delegation(delegation, trace_id)`
  with `Acting.as_dispatcher(delegation, trace_id)` from `loom.core.identity`.
- **Environment.** Replace `resolve_environment(explicit)` from `loom.core.environment`
  with `Environment.resolve(explicit)`, and `parse_environment(raw, source=...)`,
  `confirm_environment(declared, source=...)`, and `config_source_paths(source, environment)`
  from `loom.core.environment` with `Environment.parse(raw, source=...)`,
  `Environment.confirm(declared, source=...)`, and `environment.config_source_paths(source)`.
- **Logging and observability.** Replace
  `loom.core.logger.install.configure_logging(settings, identity, **options)`
  with `settings.install(identity, **options)`. Read `settings.logger_levels`
  as a property. Replace `loom.core.observability.otel_ids.build_sampler(config)`
  with `OtelExport(config).sampler()` from `loom.core.observability.observer.otel`.
- **Routing.** Replace `loom.core.routing.as_logical_ref(value)` with
  `LogicalRef.of(value)`. Replace
  `loom.core.use_case.registry.model_entity_key(model)` with
  `ModelDeclaration(model).entity_key` from `loom.core.model.introspection`.
- **Repository cursors.** Replace `register_cursor_codec(container, codec)` from
  `loom.core.stores.repository` with `codec.register_in(container)`.

- **core:** `loom.core.bootstrap.kernel.seeded_container` is removed. Replace
  `with seeded_container(container, seeds, modules=..., reserved=...) as filled:` with
  `with ContainerRecipe(seeds=..., modules=..., reserved=..., authz_policy=...).fill() as container:`;
  the recipe creates the container itself.

- **Dependency graph.** Replace these names from `loom.core.di.graph` with
  attributes and methods on a `DependencyGraph` instance (`graph`).
  - `REFUSALS` → `graph.refusals`
  - `LENIENT_REFUSALS` → `graph.lenient_refusals`
  - `UNREACHED_REFUSALS` → `graph.unreached_refusals`
  - `BINDING_REFUSALS` → `graph.binding_refusals`
  - `refuse_unbound(kinds, skip=...)` → `graph.refuse_unbound(kinds, skip=...)`
  - `refuse_unmapped_repository(nodes)` → `graph.refuse_unmapped_repository(nodes)`

  Custom `Refusal` callbacks change from `(node, path, graph)` to `(graph, path)`.
  Read the node from `path.end`. `graph.analyse` passes the graph being traversed
  to every refusal, including callbacks supplied by another graph's policy tuple.

- **Connection configuration.** Replace
  `loom.core.config.reject_retired_keys(data, path, connection)` with
  `connection.reject_retired(data, path)`. Replace
  `loom.core.config.reject_retired_sections(ctx)` with
  `ctx.reject_retired_sections()` and
  `loom.core.stores.sql.config.reject_retired_sql_keys(raw, path)` with
  `SqlConfig.reject_retired(raw, path)`. `loom.core.config.retired` also no longer
  exports `reject_retired_keys` or `reject_retired_sections`.

- **Store configuration.** Replace `load_database_config(ctx, store, installed=...)`
  from `loom.core.stores` or `loom.core.stores.database` with
  `DatabaseConfig.load(ctx, store, installed=...)`. Replace
  `loom.core.stores.catalog.store_of(model)` with `ModelDeclaration(model).store`.

- **rls:** Replace `from loom.stores.sqlalchemy.rls import verify` and
  `await verify(url, schema)` with `await schema.verify(url)` on
  `StoreSchema` from `loom.stores.sqlalchemy.alembic`. Replace
  `from loom.stores.sqlalchemy.rls import apply_bootstrap` and
  `await apply_bootstrap(superuser, config, passwords, **options)` with
  `from loom.stores.sqlalchemy.rls import GuardBootstrap` and
  `await GuardBootstrap(config, **options).apply(superuser, passwords)`.
  Pass `lock_timeout`, `path`, `revisions`, and `salt_factory` to
  `GuardBootstrap`. The old functions are also removed from their defining
  modules.
  The returned `Report` gains `failed_checks`, the names of the checks that
  found a difference.

- **rls:** Replace `audit_state(conn, schema, guard)` and
  `audit_shape_findings(conn, schema)` with
  `AuditLog.on(conn, schema=schema).state(guard)` and
  `AuditLog.on(conn, schema=schema).shape_findings()`. Replace
  `audit_findings(state, active)` with `state.findings(active)` and
  `audit_privilege_findings(acl, state, bootstrap)` with
  `SchemaPrivileges(acl, bootstrap).audit_findings(state)`. These four
  functions are removed from `loom.stores.sqlalchemy.rls.audit_verify` and
  from any incidental imports through `loom.stores.sqlalchemy.rls.verify`.
  Import `SchemaPrivileges` from `audit_verify` and import `AuditLog`,
  `AUDIT_RELATIONS`, `AUDIT_REGISTRY`, `AUDIT_SHAPE`, `AUDIT_SUPPORTED`,
  `EXPIRED_AUDIT_PARTITIONS`, and `audit_shape_problems` from the sibling
  module `integrity`. `WRITES`, `USAGE`, `RELATION_ACL`, `SERIALS`, and
  `FOREIGN_KEYS` move from `verify` to `audit_verify`.
  Rename the `AuditState.supported` attribute and constructor keyword to
  `is_supported`. `AuditLog.state()` on a guard with audit support and
  `AuditLog.shape_findings()` require an explicit schema. Omitting it
  raises `InvalidUse` with the message “the audit log's startup checks name
  their schema: build it with AuditLog.on(connection, schema=...)”.

- **etl:** Direct `MongoSourceSpec` and `DynamoDBSourceSpec` construction
  rejects zero and negative limits with `InvalidValue("limit must be >= 1")`.
  MongoDB previously accepted PyMongo's zero (unlimited) and negative
  (single batch) limits. DynamoDB now uses the same error text as the builders.

- **etl:** The Polars minimum is now 1.44.1. The supported range is `>=1.44.1,<2.0`.

- **authz:** Serial startup loads the first `loom.authz` entry once per project and
  supplies the validated policy to each `ElevableScope(scope, policy)` and
  `ScopedElevationSink(stores, policy)`. An entry with the wrong type raises
  `TypeError` on every composition startup, including applications without
  elevation-capable stores. Tests can supply an entry through
  `Project.load(installed=...)`. Hand-built kernels no longer read the entry point
  and accept the policy through `Kernel.create(authz_policy=...)`. Elevation
  without a supplied policy raises `ConfigError` with the message
  “this application was built without an authorization policy”.
  The process-wide `register_authz_product`, `clear_authz_product`,
  `loom.core.authz.load_authz_product`, and `require_authz_product` functions
  are removed. `loom.stores.sqlalchemy.rls.validate_elevations` moves to
  `ScopedElevationSink.validate_elevations`. `loom.core.authz.product.ENTRY_POINT_GROUP`
  is renamed `AUTHZ_ENTRY_POINT_GROUP`.

- **authz:** Declare each write scope a use case may elevate with
  `clerk: ElevableScope = Elevable("clerk")` in the constructor, then call
  `clerk.elevate(decision, at=at)`. An `Elevable` declaration in `execute()`
  raises `CompilationError`. This replaces the
  removed `loom.stores.sqlalchemy.rls.elevate` and `elevate_scope` functions.
  `ElevationFrame` is internal to loom. The legacy frame helpers
  `elevation_scope`, `elevated_scopes`, and `in_execution_frame` are removed.
  Elevation takes the permission from the configured product's `elevations`
  mapping and no longer accepts `permission=`. A read-only use case declaring
  `Elevable` directly in its constructor raises `DependencyGraphError` at
  startup. A read-only execution and
  its nested frames raise `ReadOnlyElevation` before product or scope lookup.
  Missing-frame and read-only errors now name `ElevableScope.elevate`.
  A decision refusal raises `PermissionError` with the shape
  `scope 'x' cannot be elevated: <reason>`. The reasons are
  `the decision is denied`, `role '<role>' lacks Permission(name='<permission>')`,
  and `grant on <scope> does not cover <at>`.
  Replace `evaluate`, `scopes_with`, `can_grant`, and `can_revoke` with
  `SubjectGrants.decide`, `SubjectGrants.scopes_with`, `SubjectGrants.can_grant`,
  and `SubjectGrants.can_revoke`. Construct `SubjectGrants(catalog, grants, now=...)`
  before calling those methods. Time validation now raises at construction.
  `Decision.allowed` and `GrantCheck.allowed` are now `is_allowed`, and
  `GrantCheck.missing` is now `missing_permissions`.

- **testing:** The `loom_sqlite` pytest plugin starts transactions at
  the first statement on every SQLite SQLAlchemy engine so released
  savepoints roll back with their outer transaction. Concurrent sessions
  on one in-memory connection now raise, and file databases can report
  `database is locked` when a reader holds a transaction open across a
  writer's commit. Disable the plugin with `-p no:loom_sqlite`.

- **rest:** Deploy check `loom.rest.W005` names writable SQL connections with
  enabled endpoints in FastAPI configurations. It lists connection names in
  sorted order and reads the flags as written. Only the YAML booleans
  `readonly: true` and `sql_endpoint.enabled: false`, or their safe defaults,
  rule out the finding. FastAPI startup drops both SQL endpoint `UserWarning`s
  and announces each mount with the existing
  `loom.http.sql_endpoint_mounted` log record. `ResolvedAuth.roles_source_detail`
  is removed. Run `loom check --deploy` in any environment to see the finding.

- **rest:** Named HTTP Lambda startup and Lambda manifest generation no
  longer emit a Python warning for unserved interfaces. Deploy check
  `loom.rest.W004` names declared interfaces that no deployed API serves in
  `loom check --deploy`, `loom deploy manifest`, and `loom deploy verify`.
  A deployed FastAPI API serves every declared interface for this check.
  `loom deploy manifest --skip app.rest` omits the check.

- **rest:** FastAPI startup no longer emits Python warnings for public
  Prometheus metrics or anonymously served schema and documentation, and
  `RestDeclaration.warn_anonymous_schema` is removed. Deploy check
  `loom.rest.W003` reports FastAPI metrics whose written settings allow
  anonymous scrapes, regardless of authentication configuration. Its finding
  names the setting. `loom.rest.W001` reads `docs_url`, `redoc_url`, and
  `openapi_url` as written, including when `docs_public: false` locks the pages.
  Startup runs deploy checks in a deployed environment. Run
  `loom check --deploy` in any environment.
- **core:** `UseCaseFactory(container)` over a container on the default reading
  (`LoomContainer()`) raises `InvalidUse`; the `DeprecationWarning` and the
  in-place switch to the use-case reading are removed. A sealed default
  container gets the same `InvalidUse` in place of `ContainerSealed`.
  A container on any other reading, which already raised `InvalidUse`, now
  gets a message naming the replacements below instead of "the container
  already reads constructors another way".
  **Migration:** take the factory from `Kernel.create(...).factory` or from the
  application built by `loom.composition.create_app`; for a hand-built
  container, start from `KernelRecipe.container()`.

- **composition:** When `anyio` is unavailable, composing with an `ai:`
  section or declaring an `Agent()` or `Mcp()` marker raises
  `MissingExtraError` naming `ai-pydantic` in place of `ModuleNotFoundError`.

- **core:** An OTLP exporter set insecure for an endpoint that is not local is
  reported by the deploy check `loom.config.W002` (`loom check --deploy` and
  start-up in deployed environments); `OtelConfig.validate` no longer emits a
  `UserWarning`. The check reads `observability.otel.enabled`,
  `observability.otel.config.insecure` and `observability.otel.config.endpoint`
  as written: only the YAML boolean `false` or an absent key counts as off. An
  endpoint counts as local only when it is a literal URL, with no placeholder
  anywhere in it and a valid port, whose host is `localhost`, `127.0.0.1` or
  `::1`; a placeholder or unparsable endpoint counts as not local. An `OtelConfig`
  built in code is no longer warned about. Silence it with
  `checks.silenced: [loom.config.W002]`.

- **core:** Configuration parse errors omit parser messages, file text, and
  malformed placeholder keys. Marked YAML errors report line and column.
  Decoded cloud YAML is absent from traceback locals on parse failure.
  Local read failures in `load_config` report the exception type
  (`PermissionError`, for example) in place of OS error text such as
  `[Errno 13] ...`. Invalid document shapes and failures while resolving
  the `includes` list raise `ConfigError` with a safe detail for the file; an
  `includes` written as a mapping, even an empty one, is refused.
  These errors omit the underlying exception from the chain.
  `loom schema init` reports unreadable or
  unparseable files as `could not read the config file: <detail>` and exits
  with status 1. Failures such as `PermissionError`, `IsADirectoryError`,
  and invalid `!!bool` or `!!timestamp` values produce a type name in
  place of a traceback or a path-specific permission error. YAML serialization
  failures report `could not serialize the config file: <type>` and exit with
  status 1.

- **serverless:** Lambda deploy manifests use schema version 3. HTTP `event.auth` masks
  only non-null values under secret-named keys such as `secret` and
  `secret_path`. All other entries are published as written. A literal
  `secret_path` path or URI is masked. Only names from `${secrets:...}` and
  `${ssm:...}` are listed in `secrets` and `ssm_parameters`.
  Null auth is absent, non-null scalar auth is refused, and null secret
  entries stay null. Remove a blank `secret` written beside `secret_path`.
  A blank secret entry in any `trigger.auth` stops every service of the
  deployment at start-up. Manifest generation also refuses blank inherited
  `app.rest.auth` secret entries.
  `HttpTrigger.auth` and `HttpService.auth` require a `RedactedMap` or `None`.
  Use `dump_config` to serialize a `ServicesConfig` with trigger auth. Native
  msgspec JSON and builtin encoders raise `TypeError`. `HttpService` takes
  keyword arguments only, requires a service name for an auth override,
  and derives `auth_section` from that name.

- **serverless:** Loom 12.0.0 publishes deploy manifest version 4, following
  version 2 in loom 11.x. `DeployManifest` requires `manifest_version: 4`
  and refuses a missing field or any other version. Each loom major release
  states its manifest version. The field replaces `MANIFEST_VERSION`.
  `event.dead_letter_required` is `false` for a service consuming an
  `abandoned: discard` queue.
  `check --deploy` and `deploy manifest` refuse mappings that name a missing
  queue. For FIFO mappings, both commands refuse a `batch_size` over 10 or
  a `batching_window_s` over 0. A FIFO batch over 10 reports the FIFO limit
  when the batching window is missing or zero. Lambda accepts those settings
  only in provisioned mode. `deploy manifest --service X` also fails when
  another service names a missing queue or exceeds a FIFO limit.
  `check --deploy` reads `sqs.queues` as written even for configurations
  without Lambda functions. A placeholder in a numeric queue attribute
  fails the check.
  On standard queues, `dead_letter_retention_s` must be at least
  `message_retention_s`. On FIFO queues, dead-lettered messages start a new
  retention period, so the two settings are independent.
  **Migration** Regenerate stored manifests with `loom deploy manifest`.

- **stores:** A store's repository builder builds its registration module; the
  loose module builders are removed with no alias.
  `build_sqlalchemy_repository_registration_module(session_manager, models, cursor_codec=..., repository_type=..., logical_models=...)`
  becomes `SQLAlchemyRepositoryBuilder(session_manager=..., cursor_codec=...).registration_module(models, repository_type=..., logical_models=...)`.
  `build_dynamodb_repository_registration_module(dynamo_client, table_name, models, store=..., repository_type=..., logical_models=..., executor=...)`
  becomes `DynamoDBRepositoryBuilder(dynamo_client=..., table_name=..., executor=...).registration_module(models, store=..., repository_type=..., logical_models=...)`.
  `build_mongo_repository_registration_module(database, models, collections=..., id_policy=..., session_provider=..., cursor_codec=..., store=..., repository_type=..., logical_models=...)`
  becomes `MongoRepositoryBuilder(database=..., collections=..., id_policy=..., sessions=MongoSessions(client, store), cursor_codec=...).registration_module(models, repository_type=..., logical_models=...)`.
  `loom.stores.sqlalchemy.registry.register_session_manager(container, session_manager)`
  becomes `session_manager.register(container)`. `logical_models` takes
  `LoomStruct` types.

- **stores:** `loom.stores.sqlalchemy.registry` and `loom.stores.dynamodb.registry`
  export only their repository builder. Import `RepositoryRegistration`,
  `RepositoryToken`, `get_repository_registration` and `repository_for` from
  `loom.core.stores.repository`.

- **a2a:** the inbound endpoint serves A2A 0.3.

  1. Agent cards advertise `protocolVersion: "0.3.0"`. A2A SDK 1.x clients select the 0.3 transport.
  2. Invalid JSON, invalid UTF-8, and escaped unpaired surrogates anywhere in
     the body return `-32700` with `id: null` before envelope validation.
  3. Absent or null IDs, missing or incorrect versions, and missing or
     non-string methods fail call validation with `-32600` and the reason
     `'jsonrpc' must be '2.0', 'method' a string and 'id' a string or an integer`.
     The response echoes a readable ID, including when a version or method is
     an out-of-range number. An unreadable ID or a non-object body returns
     `-32600` with `id: null` and the envelope decoder's reason.
  4. Non-object `params` reach method dispatch. Unknown names, including
     `""` and `tasks/list`, return `-32601`. Task get, cancel, and resubscribe
     return `-32001` with `data.reason`. The four push configuration methods
     return `-32003` without `data`. The authenticated extended card returns
     `-32004` with `data.method` and `data.reason`. Each echoes the request ID.
  5. A message is admitted by the installed A2A 0.3 SDK model. Malformed send
     parameters, including scalar `parts`, return `-32602` before checking
     `taskId`. The reason quotes the first invalid path, up to three levels
     below `params`, followed by `does not match the A2A 0.3 message schema`.
     These refusals produce no server-fault log.
  6. A valid non-text part returns `-32005` before the prompt size check.
     Empty parts still return `'params.message.parts' must carry a text part`.
  7. Tool-call status messages carry `messageId` in the form `<taskId>-step-<n>`.
     Both send modes put object output directly in the data part and wrap
     other output as `{"result": <value>}`.

- **ai:** A2A delegation reports `TOOL_CALL_FAILED` (HTTP 500) for an
  unusable reply, including a non-completed task, a blank answer, or a reply
  containing a file or contentless part. Transport and protocol failures
  still use `TOOL_UNAVAILABLE`, and the deadline uses `TOOL_TIMEOUT`.
  `loom.ai.tool_remote_agent_reply_unusable` records a fixed `loom.reason`.
  `loom.ai.tool_remote_agent_unreachable` records the failure type and any
  HTTP response status without attaching the SDK exception. The engine
  preserves the exception chain of already-coded run errors, leaving remote
  refusals and transport failures detached from the underlying exception. A
  response without a message or task is refused as carrying no content.
  `RemoteAgent.http_client()` replaces `build_a2a_http_client`, and an optional
  `remote_sender=` on `PydanticAIEnginePlugin` flows explicitly through
  `build_toolsets` and `BuildContext`.

- **http:** `app.rest.middleware` now selects scanned `RequestMiddleware`
  installers by name and in list order. Replace `module:Class` references
  with names declared in an installer from `app.packages`. An unknown or
  ambiguous name or a provider without a string name fails at start-up. The
  `loom check --deploy` command reports `loom.rest.E005` for invalid literal
  selections or providers without string names. `RestConfig.resolve_middleware` is
  removed, and `RestDeclaration.middleware` now holds a tuple of provider types
  instead of resolved middleware factories.
- **http:** Lambda HTTP builds and validates the middleware stack during
  mount. FastAPI builds and validates it during ASGI lifespan start-up.
  `loom serve` enables Uvicorn's strict lifespan mode, so a startup failure
  stops the worker before it accepts requests. Pass `--lifespan on` when
  launching Uvicorn directly. With lifespan off, FastAPI builds its stack
  on the first request.
  `RestDeclaration.mount_request_stack` now takes the sealed container.

- **http:** Remove `authenticator=` from `create_app`, `FastAPIRuntime`,
  `RestDeclaration.compose`, `LambdaRuntime`, and `LambdaHTTPHandler.compose`.
  Remove the `authenticator` field and constructor argument from `RestDeclaration`.
  `custom: true` selects the `Authenticator` an installer in `app.packages` binds.
  JWT and unauthenticated configurations ignore that binding. A custom selector
  without a binding fails at composition. Jobs functions can collect the same
  installer, including its settings and startup resource checks. The `loom.rest.E001`
  hint refers to the failing sections and explains when silencing applies. The
  verified-caller configuration error directs users to the installer binding.
- **http:** `ResolvedAuth.from_config` takes the sealed container.
  `RestAuthConfig.require_declared_mechanism` is removed. A custom binding must
  be application-scoped and implement the `Authenticator` protocol, including
  `async def authenticate`. Composition refuses per-execution bindings before
  constructing them and reports malformed bindings with the required members.

- **rest:** every command that loads the checked project (`loom check`, `loom deploy manifest`,
  `loom deploy verify`) reads the REST declarations as start-up reads them, for `app.rest` and
  for each http service of `services`, whenever the process uses `app.rest`. A
  declaration start-up refuses now fails the command with
  `<where> cannot be composed: <start-up text>`, where `<where>` is `app.rest declarations`,
  `app.rest` or `services.<name>`, whatever `checks.silenced` lists; `--skip app.rest`
  leaves the declarations unread. An http service whose `trigger.interfaces` names no
  interface, or a name two interfaces share, is refused with start-up's own text
  (`services.<name>.trigger.interfaces names ...`) instead of serving nothing; like any
  configuration error raised while loading, it makes `loom check` exit before printing the
  findings report. The REST declarations and the scan are read before any check is called, so a
  refused declaration or an unscannable package is reported instead of a check that raises; an
  invalid `checks` section, a check set that does not import and one id in two sets are still
  reported first. `loom check` converts the `app` section before running the checks, so an
  invalid `app` section is reported before an invalid `checks` section.
- **composition:** `CheckedProject` and `loom.composition.checked` are removed.
  `CheckedProject.load(*paths, config_dir=, environment=, excluded=, installed=)` is
  `project = Project.as_written(*paths, config_dir=, environment=, installed=)` then
  `report = project.check(excluded=)`. `checked.project` is the project, `checked.report` the
  returned `DeployReport`, `checked.unknown_paths(paths)` is
  `project.check_run.unknown_paths(paths)`, `checked.startup_project(log_stream=)` is
  `project.for_startup(log_stream=)`.
- **composition:** `Project.checks` is `Project.check_run`.
- **serverless:** `TriggerJobs` replaces `trigger_job` and `check_triggers` in
  `loom.serverless.aws.lambda_.trigger_jobs`. Use `TriggerJobs(by_name=jobs).job_of(name, trigger)`
  for a job mapping, or `ServiceJobs.resolve(project.config, declared, project.discovered.jobs, queues)`
  with a decoded `ServicesConfig` and the keys of `sqs.queues` to validate a declaration.
- **cli (Python API):** `check_config(config, env, skip)` returns `(project, report)`;
  `print_report` is gone: `DeployReport.lines(environment)` gives the printed lines.
- **rest:** `RestRoutes(source)` names its argument `source` (a `Project` or a `CheckRun`)
  instead of `project`.

- **rest:** Resolve authentication, validate its `WWW-Authenticate` challenge and deployed JWT
  claims, and enforce SQL endpoint authentication after sealing the container. Route selection,
  deploy checks, stores, installers and kernel verification now take precedence over those
  failures. A FastAPI or Lambda runtime is consumed if post-seal resolution fails.
  SQL shape errors precede deploy-check configuration errors. During deploy checks, an
  unimportable check module is reported before malformed silenced IDs.
- **http:** An invalid or missing `WWW-Authenticate` challenge is now reported before an SQL
  endpoint error: an application with both faults, such as a multi-role SQL connection no
  mechanism binds, fails on the challenge. Installer composition raises `ConfigError` when its
  binding lacks the challenge. Direct `ResolvedAuth` construction requires a conforming
  `Authenticator` and propagates `AttributeError` for a missing `www_authenticate`. An invalid
  challenge value raises `ConfigError`.
- **rest:** Verified-caller refusals name the effective authentication section when a selector
  or JWT audience is missing, including `services.<name>.trigger.auth` for an override.
- **rest:** Reject simultaneous JWT and custom selectors during configuration decode, before
  stores build. `loom check --deploy` reports `loom.rest.E004` for conflicting REST or Lambda
  trigger selectors without resolving their secrets.
- **rest:** `loom.rest.E001`, `E002`, `E003` and `E004` read each service's
  `trigger.auth` from its own mapping, so a service whose name holds a dot is judged correctly.
  A JWT trigger on `api.v1` that names neither `audience` nor `issuer` now reports `E002` and
  `E003` under `services.api.v1.trigger.auth`, where it reported `E001` before.
- **rest:** `RestDeclaration` holds the planned auth and SQL configuration and exposes resolved
  `auth` and `sql` only after composition. It is mutable and no longer hashable.
  `SqlExposure.from_config` is removed. Use `Project.sql_config` to read the SQL section, decoded
  once per project. Lambda HTTP uses it and reports the replacement for retired SQL keys.
- **composition:** A recipe can set `after_seal`. Composition calls it once with the sealed
  container, before gathering resources, and propagates its exceptions.

- **a2a:** Rename the exported `loom.ai.a2a.A2AEventProjector` to `A2ARunProjection`.
- **checks:** `CheckRun.run()`, `CheckRun.enforce()` and `ChecksConfig.written(config).silenced_ids()` replace `run_deploy_checks`, `enforce_deploy_checks` and `silenced_checks`. Register checks that need the run with `CheckSet.register_run_check` in place of `CompositionCheck`. `CheckSet.items()` and `add_to()` now expose callables that take a `CheckRun`.
- **checks:** `CheckSet.register` and `register_run_check` reject a duplicate ID when the decorator stores its callable, even if both decorators were created before either was applied.
- **checks:** The `code.function.name` field on `loom.checks.deploy_skipped`, `loom.checks.deploy_silenced` and `loom.checks.deploy_warned` changes from `enforce_deploy_checks` to `enforce`.
- **auth:** `ResolvedAuth.require_deployed_claims(checks: CheckRun)` replaces `require_deployed_claims(ctx: ConfigContext, environment: Environment)`.
- **discovery:** `loom.core.discovery.checks.EmptyEntryPointGroups` is removed. The `app.entry_points` deploy-check set owns `loom.discovery.W001`.
- **discovery:** A hand-built `InstalledEntryPoints` emits `loom.discovery.W001` only if it includes loom's `app.entry_points` deploy-check entry.
- **discovery:** `installed.with_entries(...)` replaces the W001 check set when given a `loom.deploy_checks` entry named `app.entry_points`.
- **rest:** Invalid path parameter annotations now raise `InterfaceCompilationError`
  when the route declaration is read. A placeholder accepts a single non-binary text
  scalar described by Loom. Containers (such as `list[int]` and `dict[str, int]`),
  structs, dataclasses, Pydantic models (including `RootModel[str]`), plain classes,
  type variables (including bound and constrained ones), and unsupported literals
  such as `Literal[1.1]` are refused. Enums must use string values or be `IntEnum`
  subclasses. An unresolved annotation encountered while describing a path
  parameter is reported with the interface, route, and parameter.
  This also refuses `bytes`, `bytearray`, `memoryview`, multi-type unions such as
  `int | str`, and types without a Loom scalar schema such as `object`, `complex`,
  `pathlib.Path`, `IPv4Address`, and `SecretStr`.
  `ExecuteSignature.path_param_annotation` has been removed. The
  `CompiledRoute.path_params` property has been replaced by the required
  `CompiledRoute.path_parameters` constructor field.
- **rest:** A route path is literal text and `{name}` placeholders, and any other
  path raises `InterfaceCompilationError` when the declaration is read, for Python
  and YAML routes alike. A name is an ASCII identifier that is not a Python
  keyword and not `profile`, written once. Converters (`/{id:int}`), stray braces
  (`/{id`, `/id}`), empty placeholders (`/{}`) and spaced names (`/{a b}`) answered
  requests before and are now refused. Doubled braces (`/{{id}}`) and non-ASCII
  names (`/{café}`) mounted but could not be reached as written (a 422, or no match
  for an ASCII URL) and are now refused. `/{profile}` answered with the selected
  profile in place of the segment and is now refused. Repeated names, keywords and
  names starting with a digit already failed at mount.
- **http:** `RouteHandler.__call__(request, path_values)` takes the path values as one
  mapping instead of keyword arguments, so a placeholder named `request` reaches
  `execute`. The served endpoint takes its arguments by keyword only.

- **http:** A custom authenticator supplies the `WWW-Authenticate` challenge on its 401 responses, with a refusal-specific override through `InvalidCredentials(www_authenticate=...)`.
- **http:** Resolving a mechanism with a missing or invalid `www_authenticate` fails at startup. Supply one ASCII RFC 9110 challenge with case-insensitively unique parameter names, such as `ApiKey header="X-API-Key"`. A missing attribute is reported by mechanism name during resolution and raises `InvalidValue` in directly constructed middleware.
- **http:** An explicit `InvalidCredentials.www_authenticate` is read-only and rejects duplicate parameter names, regardless of case.
- **http:** A raised `HTTPException(401)` with no explicit challenge receives the mounted mechanism's challenge, or `Bearer` without a mechanism.
- **http:** A bare `InvalidCredentials()` from a use case uses the mechanism's default challenge, including plain `Bearer` behind JWT.
- **http:** `HttpErrorMapper.response_for` leaves a missing 401 challenge for the HTTP exception handlers and maps explicit challenges as supplied.
- **rest:** Remove `app.rest.backend` from configuration. It now raises an unknown-field error. Use `app.entry` to select the transport.
- **stores (sqlalchemy):** A refused or cancelled startup check raises its
  original error even if engine disposal also fails. Disposal is protected
  from subsequent cancellation, and a disposal failure is attached as a note.
- **prometheus:** Base and Lambda installs no longer include `prometheus-client`. Install `loom-kernel[prometheus]` to enable metrics outside the REST extra.
- **prometheus:** Base and Lambda installs no longer include `prometheus-client`. Install `loom-kernel[prometheus]` to enable metrics outside the REST extra. Starting a configured standalone scrape listener without the dependency raises `MissingExtraError` naming the `prometheus` extra.

- **ai:** On a run or tool deadline, an engine that lets the cancellation
  propagate receives `CancelledError` at its stream exit. The timeout event arrives at the deadline while the engine
  unwinds. A `TimeoutError` raised by the engine surfaces as an engine error.
- **ai:** Conversation-load failures from `AgentHost.run_stream` surface on the
  first pull instead of on context entry.
- **ai:** Caller cancellation received during stream cleanup takes precedence
  over an exception leaving the stream body. The body exception is its cause.
- **ai:** A run's stream ends at its terminal event. The host then waits up to
  the wind-down bound for the engine to close; a failure while closing is logged as
  `loom.ai.run_failed_after_consumer_left` instead of being raised to a caller
  that already holds the run's result.
- **rest:** `RestInterface.model` is a class attribute, read once from the bases
  when the interface class is defined; it is no longer called.
  `auto_crud_model()` stays a classmethod.
  - A leftover `Orders.model()` now calls the model class itself: it builds an
    instance, or raises `TypeError` for its missing fields, instead of
    returning the model. Search for `.model()` on interface classes.
  - An interface class that declares its own `model` or `is_template` attribute
    has it replaced when the class is defined.
  - An interface whose base overrides `__init_subclass__` without calling
    `super().__init_subclass__(**kwargs)` is refused at start-up, naming the
    class; before, it was served.
  **Migration:** `Orders.model` instead of `Orders.model()`.
- **rest:** an interface class whose model is still a type variable is a
  template and is no longer served, also when it writes routes.
  - `class AuditRoutes(RestInterface[T])` with a prefix and written routes was
    served. Discovery now skips it and serves its specialisations
    (`class OrderAudit(AuditRoutes[Order])`). Passing the template explicitly
    to route composition raises `InterfaceCompilationError`. Explicit
    composition also checks for faulty definitions, as discovery does.
  - If a template inherits several model arguments, specialising any one of
    them can supply the concrete model. The first concrete model in base order
    wins.
  - A class that inherits from such a class without subscripting it
    (`class Health(LibraryBase)`, where `LibraryBase(RestInterface[T])` comes
    from another package) was served; now it is refused at start-up:
    `Health inherits from the template LibraryBase without naming its model:
    write LibraryBase[Model]`.
  **Migration:** drop the type variable (`class AuditRoutes(RestInterface)`)
  or name the model (`AuditRoutes[Order]`, `LibraryBase[Order]`).
- **etl (internal):** the ETL engine loader takes the root's installed entry
  points. Compose runners through `ETLRunner.from_*(installed=...)`.
- **etl:** the `loom.etl.engines` plugin contract changes. An engine has one
  method, `EtlEngine.for_run(storage, spark=None)`, which returns the
  `RunBackends` of one run: `io()`, `lineage_writer(lineage)`,
  `client_executor()` and `temp_io()`. `create_backends`,
  `create_lineage_writer` and `create_client_executor` are removed, and the
  engine now builds the temp I/O the runner used to choose. `ETLEngine`
  and `RunBackends` are imported from `loom.etl.ports`
  (`EtlEngine` was in `loom.etl.runner._engines`).
  - The Spark engine requires the session once, in `for_run`; the separate
    refusal of `create_lineage_writer` without a session is gone with the method.
  - The warning `TEMP_ENCRYPTION_IGNORED` keeps its event and fields and
    is logged by `loom.etl.engines.spark.engine`.
  - Internal: `loom.etl.runner._wiring` is removed; `resolve_engine(config, spark)`
    is `StorageConfig.run_engine(spark)`.
  - `TempIO`, the type `temp_io()` returns, is exported from
    `loom.etl.temp`.
  - Invalid temp roots, including cloud URIs with a whitespace-only
    authority, raise `ConfigError` during storage validation, before lineage
    validation. The message starts with `storage.temp.root must be a cloud URI`
    instead of `temp_root must be a cloud URI`.
  **Migration:** in a third-party engine, write a class built from
  `(storage, spark)` and return it from `for_run`. Its `io()`,
  `lineage_writer(lineage)` and `client_executor()` take the bodies of
  `create_backends`, `create_lineage_writer` and `create_client_executor`.
  Its `temp_io()` is new: return a `loom.etl.temp.TempIO`,
  an object with `probe(name, base)` and `write(name, base, data, *, append)`
  for the engine's frame type.
- **checks:** `CompositionCheck` rejects an invalid id at construction. Deploy
  reports list each configuration path once under `checked` or `skipped`, even
  when several installed check sets or composition checks share it.
- **http:** the agent and A2A streams are served by `sse-starlette`, a new
  dependency of the `rest` extra, through
  an internal `EventStreamResponse`. loom no longer keeps its own
  connection, heartbeat or disconnect machinery: `with_heartbeats`,
  `HEARTBEAT_MS` and `HEARTBEAT_FRAME` are removed from
  the agent transport, `HEARTBEAT_FRAME` from the agent stream encoder, and `stream_sse(events)` no longer
  takes `heartbeat_ms`.
  - The frames are the same bytes. The comment frame `: ping` is now sent every
    15 s from the start of the stream, whether or not frames flow; before, the
    15 s restarted after each frame. The responses also carry
    `Cache-Control: no-store` and `X-Accel-Buffering: no`, so a proxy does not
    buffer the stream.
  - The relay task closes the frames and shields awaited cleanup from
    cancellation on disconnect and shutdown. Frame generators must keep their
    cleanup bounded.
  - Importing `sse-starlette` wraps `uvicorn`'s exit handler, so open streams end
    when the server starts to shut down. Call
    `sse_starlette.sse.AppStatus.disable_automatic_graceful_drain()` to opt out.
    `AppStatus.should_exit` is process-wide and stays set after a `uvicorn`
    shutdown. Set `AppStatus.should_exit = False` before serving again in the
    same process, for example between test apps.
  - The output hook's guarantee against a client that leaves does not depend on
    the transport: it lives in the agent turn.
  **Migration:** drop `heartbeat_ms=` from `stream_sse` calls, and return
  `EventStreamResponse(frames)` where a `StreamingResponse` relayed
  `with_heartbeats(frames)`. `stream_sse` now yields data frames only, so replace
  `StreamingResponse(stream_sse(...))` with `EventStreamResponse(stream_sse(...))`
  to keep the pings.
- **http:** `mount_sql_endpoints(app, service=, config=, authenticator=, observability=)`
  is replaced by `SqlExposure(config, auth).mount_on(app, service, observability)`
  (internal to `loom.http.fastapi`), where `auth` is the application's
  `ResolvedAuth`.
  - Building `SqlExposure` refuses endpoints the authentication cannot guard, so a
    hand-built one is checked like `create_app`'s: an identity-bound endpoint
    without authentication or JWT audience, and a multi-role connection no
    mechanism binds. The binding refusal now fails when the object is built (at
    composition) instead of at mount, with the same message.
  - A hand composition calling `mount_on` now gets the SQL start-up warnings,
    pointed at its own call.
  **Migration:** build `SqlExposure(sql_config, auth)` with the application's
  resolved authentication.
- **http:** authentication is decided at the route the router matched, not by a
  list of paths. `AuthenticationMiddleware` leaves the request's caller on the
  scope, unverified, and never answers itself; every private route verifies it as
  the first step of its handler, before its body is read or its use case runs, and
  a public route never asks the mechanism.
  - A route declared `public` is served without credentials: a token sent to it is
    ignored, its use case runs as `ANONYMOUS`, and it keeps answering while the
    mechanism is unavailable.
  - `/health` reads `app.rest.health_public`, the schema and documentation pages
    `app.rest.docs_public`, the metrics scrape `observability.prometheus.public`
    (all default `true`); SQL endpoints are private whenever the application
    authenticates; agent run, stream, health and A2A follow `allow_anonymous`.
  - A request without a bearer token is answered `401` with
    `WWW-Authenticate: Bearer`; a token the mechanism refuses with
    `WWW-Authenticate: Bearer error="invalid_token"` (RFC 6750 §3.1). An
    unavailable mechanism answers `503` with the generic message
    `The service is temporarily unavailable`.
  - `loom.http.authentication_refused` is logged by the route and carries
    `http.route`, the route template.
  - The mechanism is asked at most once per request, and only by a private route.
    A middleware that wants the caller reads
    `await RequestCaller.from_scope(scope).identity()`; `current_identity()` no longer
    reads the caller outside a use case, and middleware configured in
    `app.rest.middleware` now runs for refused requests too.
  - Routes added to the application by hand are not guarded: a handler that needs
    a caller asks `await RequestCaller.from_scope(request.scope).identity_for(template,
    is_locked=True)` on its first line.
  - Removed: `AuthExclusions` (`loom.http.fastapi.auth.exclusions`), the
    `exclude_paths` argument of `AuthenticationMiddleware`, and every start-up
    refusal that compared paths (a catch-all route capturing `/health` or the
    schema, an excluded path declared twice, a SQL path or agent invocation path
    excluded), and `JwtAuthMiddleware`. `exclude_paths` under `app.rest.auth`
    or `app.rest.auth.jwt` is refused at start-up. `CompiledApi.from_kernel` and `FastAPIRouter` take a required
    `authenticates` keyword.
  **Migration:** declare `public` on the routes served without credentials and
  set `health_public`, `docs_public` or `prometheus.public` instead of listing
  paths in `exclude_paths`.
- **ai, http:** the agent and A2A surfaces and their helpers are members of the
  objects they read.
  - `is_retriable(code)` and `run_error_class(code)` are `code.is_retriable` and
    `code.error_class` on `AgentRunErrorCode`; `loom.ai` no longer exports
    `is_retriable`.
  - `build_agent_card(plan, config, mechanism=..., prefix=...)` is
    `AgentCard(plan, config, mechanism, prefix).document`.
  - `mount_agent_endpoints(app, ...)` and `mount_a2a_endpoints(app, ...)` are
    `AgentExposure(host, config, auth, ...).mount_on(app)` and
    `A2AExposure(host, config, plans, auth, ...).mount_on(app)`; both take the
    application's `ResolvedAuth`.
  - `mount_health(app, probes)` and `reject_health_collision(app)` are
    `HealthEndpoint(probes).mount_on(app)` and `.reject_collision(app)`.
  - From `loom.ai.transport`: `always_closed(span)` is `span.end_on_exit()`,
    `failure_event(exc)` is `ErrorEvent.from_exception(exc)`,
    `usage_attributes(usage)` and `annotate_usage(span, usage)` are
    `usage.span_attributes` and `usage.annotate(span)`, `project_output(...)` is
    `result.with_builtin_output(output_type)`, `with_projected_output(...)` is
    `host.projected_events(name, events)`, and `result_payload(result)` is
    `result.wire_payload`.
  - `loom.ai.transport` moved into the internal agent transport of `loom.http.fastapi`, with
    `require_caller`; `AgentHost.run_and_annotate` is `projected_run`, which
    also projects the output.
  - `require_authenticator` and `require_jwt_audience` are one
    `ResolvedAuth.require_verified_callers(subject)`.
  - `agent_engine_contract_suite` runs the checks of the new
    `loom.testing.agents.AgentEngineContract(engine_factory)`.
  - `loom.ai.abc.TERMINAL_EVENTS` is the one tuple of terminal stream events.
  **Migration:** call the members above and import from the new module.
- **http:** the `Authenticator` decides; nothing guesses from headers.
  - `authenticate` returns an `Identity`, `None` when nothing it reads was
    presented, raises `InvalidCredentials` for a presented credential it refuses
    and `AuthenticationUnavailable` when it cannot decide. `JwtAuthenticator`
    follows it; `has_authorization` is removed.
  - A private route answers `None` with a plain `Bearer` challenge,
    `InvalidCredentials` with `Bearer error="invalid_token"` and an outage with
    `503`. An agent declaring `allow_anonymous` asks the mechanism too: it runs
    anonymous only on `None`, and refuses an expired or invalid credential.
  - The agent and A2A surfaces answer a refusal with the standard error body,
    trace id included, through the application's error handlers.
  - The documentation lock covers only the pages FastAPI serves: `docs_public:
    false` starts with `docs_url: null` or `openapi_url: null`, and the
    anonymous-schema warning lists only served paths.
  **Migration:** an authenticator that returned `None` for a refused credential
  raises `InvalidCredentials`.
- **http:** one verb for the lock. `ResolvedAuth.guard` is `lock_paths`,
  `RestConfig.guard_documentation` is `lock_documentation`, and
  `RequestCaller.identity_for(route, is_public=...)` takes `is_locked=...`, with
  the meaning inverted.
  **Migration:** call `identity_for(route, is_locked=True)` where the code passed
  `is_public=False`.
- **checks:** `enforce_deploy_checks(config, environment, ...)` requires the
  keyword `installed`, the `InstalledEntryPoints` its check sets are read from.
  `run_deploy_checks` takes it as an option and reads the environment when omitted.
  **Migration:** pass `installed=InstalledEntryPoints.read()`, or the `installed`
  of the `Project` at hand.
- **composition:** `Project(...)` and `CheckedProject(...)` built field by field
  require `installed`, and so does `Project.from_loaded`. `Project.load` and
  `CheckedProject.load` are unchanged: they read the environment when
  `installed` is omitted.
  **Migration:** pass `installed=InstalledEntryPoints.read()`.
- **stores:** store plugins resolve from an `InstalledEntryPoints`, and the loose
  readers of the `loom.stores.plugins` group are gone.
  - `load_catalog(ctx)` is replaced by `StoreCatalog.from_config(ctx, installed=...)`.
  - `resolve_store_plugin(name, path=)` and `Project.resolve_store_plugin(key, default=)`
    are replaced by `StoreCatalog.resolve_plugin(key, default=)`: the plugin the
    store declares, else the one named *default*.
  - `StoreSpec(...)` and `StoreCatalog(...)` built field by field require `installed`,
    the same object in the catalog and in each of its specs.
  - The module `loom.core.stores.registry` is removed; `PLUGIN_ENTRY_POINT_GROUP`
    lives in `loom.core.stores.catalog` and is still exported from `loom.core.stores`.
  - `loom check` (`CheckedProject.load`) resolves the store plugins after
    `app.code_path` joins `sys.path`, as start-up does, so a plugin registered in
    the code directory is accepted; a non-literal `app.code_path` is now reported
    before an unknown or uninstalled store plugin.
  - With no store plugin registered, an unknown `stores.<key>.backend` now says
    `No store plugins are registered.` instead of an empty list.

  **Migration:** `StoreCatalog.from_config(ctx, installed=InstalledEntryPoints.read())`,
  or the `installed` of the `Project` at hand (`project.catalog` is that catalog);
  `project.catalog.resolve_plugin(key, default=name)`. To build a plugin by its name
  alone, without the store messages:
  `installed.load(PLUGIN_ENTRY_POINT_GROUP, name, on_duplicate="error")()`.
- **ai:** the engine plugin resolves from an `InstalledEntryPoints`, and the loose
  reader of the `loom.ai.engines` group is gone.
  - `resolve_engine_plugin(name)` (`loom.ai.registry`) is replaced by
    `AiConfig.resolve_engine_plugin(installed=...)`, which resolves the engine
    `ai.engine` names, with the same handshake and the same errors.
  - `engine_plugin_from(name, loaded)` (`loom.ai.registry`) is new and public: the
    plugin an engine entry point loaded, a class instantiated with no arguments,
    handshake verified.
  - `build_agent_host(config, root=...)` requires `engine_plugin`; it no longer
    resolves `config.engine` itself.
  - `PolarsAgentRunner(config, root=...)` requires `engine_plugin`, the callable
    building the plugin of each host. `ETLRunner.from_yaml` and the other
    constructors pass the engine of their own `installed`.
  - `loom.ai.etl.agent_runner(context, root=...)` requires the keyword `installed`.

  **Migration:** `ai_config.resolve_engine_plugin(installed=InstalledEntryPoints.read())`,
  or the `installed` of the `Project` at hand, and pass the result as
  `build_agent_host(..., engine_plugin=...)`. For a runner built by hand, call
  `loom.ai.etl.agent_runner(context, root=..., installed=InstalledEntryPoints.read())`:
  it returns the runner `ETLRunner.from_yaml` builds. That runner pickles until it
  has compiled an agent (`validate`, `version` or `map` make it hold the compiled
  plans, which do not pickle), and only when the entry point of the configured
  engine and its target pickle themselves. A callable that holds an
  `InstalledEntryPoints` does not pickle, and neither does a lambda.
- **discovery:** the scan reads the `app.entry_points` groups from an
  `InstalledEntryPoints`, and `loom.discovery.W001` is no longer a deploy check
  registered as an entry point.
  - `PackageScanner(packages, entry_points=...)` requires the keyword `installed`,
    the entry points its groups are read from.
  - The `loom.deploy_checks` entry point `app.entry_points` is removed.
    `EMPTY_ENTRY_POINT_GROUP_CHECK` and the W001 producer live in
    `loom.core.discovery.checks`; `CompositionCheck` lives in `loom.core.checks`.
  - `run_deploy_checks` and `enforce_deploy_checks` called by hand report
    `loom.discovery.W001` only when they are given the composition checks. Every
    entry point of loom passes them, so `loom check` and start-up report the warning
    as before: same id, message and hint, same `checked:` and `skipped:` listing of
    `app.entry_points`, and `checks.silenced` and `--skip app.entry_points` leave it out.
  **Migration:** pass `installed=InstalledEntryPoints.read()` to `PackageScanner`, or
  the `installed` of the `Project` at hand (`project.discovered` is that scan). Pass
  `composition=(EmptyEntryPointGroups(config, installed).as_check(),)` to direct
  calls to `run_deploy_checks` or `enforce_deploy_checks`. Import
  `EmptyEntryPointGroups` from `loom.core.discovery.checks`. Reinstall an editable
  checkout's metadata with `uv pip install --python .venv/bin/python --no-deps -e .`; a stale
  `app.entry_points` entry point raises `ModuleNotFoundError`.
- **plugins:** `check_api_version(obj, requirement)` is now the method
  `ApiVersionRequirement.check(obj)`, with the same contract.
  **Migration:** call `requirement.check(plugin)`.
- **core:** `CompilationError` lives in `loom.core.engine.errors` and
  `ExecuteSignature` in `loom.core.engine.signature`. `ExecuteSignature.param_types`
  is replaced by `parameters`, a tuple of `ExecuteParameter(name, annotation,
  default)`, and `has_profile_parameter()` by `annotates(name)`, beside
  `declares(name)`.
  **Migration:** import `CompilationError` from `loom.core.engine.errors` and
  `ExecuteSignature` from `loom.core.engine.signature`.
- **core:** A use case or job whose `execute` annotations cannot be resolved, or
  whose result declares `Created` malformed, is refused when the application is
  composed, in every composition. Before, the compiler bound every parameter of
  such an `execute` as `Any` (no coercion, an empty agent tool schema) and REST
  used the raw annotation text. `ExecuteSignature` is the one reader of `execute`:
  the kernel, REST and the Lambda event-trigger check all refuse through it. The
  refusal is raised as `CompilationError`, or as `BootstrapError` with it as
  `__cause__` when the kernel compiles the use case first; the message names the
  cause:
  ```
  GetOrder.execute annotations cannot be resolved (name 'UUID' is not defined);
  import the names they use at runtime, not only under TYPE_CHECKING
  ```
  `InterfaceCompilationError` is left for faults of a REST interface declaration.
  `loom check --deploy`, `loom deploy manifest` and `loom deploy verify` report it
  on one line, `<where> cannot be composed: <message>`, and exit 1.
  The typical case is a name that ruff's `TC` rules moved under `if TYPE_CHECKING:`:
  ```python
  from __future__ import annotations

  from typing import TYPE_CHECKING

  if TYPE_CHECKING:
      from uuid import UUID


  class GetOrder(UseCase[Order, Order]):
      async def execute(self, order_id: UUID) -> Order: ...
  ```
  A use case defined inside a function whose `execute` annotates a type local to
  that function stops compiling for the same reason.
  **Migration:** import the names `execute` annotates at runtime. To keep ruff from
  moving them back, list the module under
  `[tool.ruff.lint.flake8-type-checking] exempt-modules`, or add `# noqa: TC003`
  (`TC001`/`TC002` for first-party and third-party imports) on the import;
  `runtime-evaluated-base-classes` and `runtime-evaluated-decorators` only cover
  class-level annotations, not the parameters of `execute`. Define use cases, jobs
  and the types they annotate at module level. Code that caught the refusal must
  catch `CompilationError` and `BootstrapError` (reading its `__cause__`).
- **http:** One encoder serves the SQL and agent
  surfaces; values `msgspec` does not encode natively are written as their `str()`.
  Responses are byte-identical.
  **Migration:** `loom.http.fastapi.agents.response.encode_exotic` and `ENCODER`
  are gone, with no public replacement; `msgspec.json.Encoder(enc_hook=str)`
  encodes the same way.
- **http:** The events of the HTTP layer are named `loom.http.*`. Every `HttpEvent`
  and `HttpKey` value changes from `loom.rest.<name>` to `loom.http.<name>`, and
  the SQL endpoint events (`SQL_ENDPOINT_MOUNTED`, `SQL_ENDPOINT_FAILED`,
  `SQL_ENDPOINT_UNHANDLED`) and the `ROLES_BOUND` key move from `RestEvent` and
  `RestKey` to `HttpEvent` and `HttpKey`. Only `COLUMNS_ALL_EXPOSED` stays in
  `RestEvent`; `RestKey` is gone.
  **Migration:** search logs and alerts for `loom.rest.<name>` and use
  `loom.http.<name>` for the names in `docs/reference/log-contract.txt`; import the
  SQL events and `ROLES_BOUND` from `loom.http.event`.
- **http:** The FastAPI adapter for REST, SQL, agents and A2A moves to
  `loom.http.fastapi`, one folder per surface. Behaviour, responses, log event
  values and config keys are unchanged. `loom.rest.fastapi` and `loom.ai.fastapi`
  are gone, `loom.ai.fastapi` re-exports included.
  **Migration:** change the import paths:
  - `loom.rest.fastapi.auto` → `loom.http.fastapi.app` (`create_app`);
    `describe_fastapi_app` is no longer public and has no replacement;
  - `loom.rest.fastapi.runtime` → `loom.http.fastapi.runtime` (`FastAPIRuntime`).
  The rest of the adapter is internal to `loom.http.fastapi`, with no public
  path: the JSON and event-stream responses, the error handlers, the health
  endpoint, the authentication wiring, the REST router and its OpenAPI, the SQL
  endpoints, the agent endpoints and stream, and the A2A server
  (`loom.ai.fastapi` and `loom.ai.a2a.server` included). Declare agents in
  `loom.ai.config` and serve them with `create_app`.
  `loom.ai.a2a.card` and `loom.ai.a2a.events` stay. The loggers of the moved
  modules take their new module names, e.g. `loom.http.fastapi.runtime` instead
  of `loom.rest.fastapi.runtime` and `loom.http.fastapi._agents.streaming`
  instead of `loom.ai.fastapi.streaming`; a per-logger level set under an old
  name no longer matches.
- **http:** Authentication, the HTTP error mapper, CORS, the trace id middleware
  and the HTTP header names move to the framework-free `loom.http` package.
  Log event values, config keys (`app.rest.auth` stays), responses, statuses and
  messages are unchanged.
  **Migration:** change the import paths:
  - `loom.rest.auth.*` → `loom.http.auth.*` (`abc`, `config`, `errors`, `issuer`,
    `keys`, `middleware`); the built-in JWT verifier is internal;
  - `loom.rest.errors` → `loom.http.errors`;
  - `loom.rest.cors`, `loom.rest.middleware.TraceIdMiddleware` and the header
    constants of `loom.rest.constants` are internal: the runtime mounts CORS
    from `app.rest.cors` and the trace id middleware by itself;
  - the authentication and HTTP error events (`TOKEN_*`, `AUTHENTICATION_*`,
    `AUTHORIZATION_DENIED`, `REQUEST_UNHANDLED`, `HTTP_ERROR_*`) and the
    `ERROR_CLASS` key: `RestEvent`/`RestKey` in `loom.rest.event` →
    `HttpEvent`/`HttpKey` in `loom.http.event`, with the same values;
  - `loom.ai._transport` → `loom.ai.transport`.
  The loggers of the moved modules take their new module names, e.g.
  `loom.http.auth._jwt` instead of `loom.rest.auth.jwt`.
- **http:** `loom.http.fastapi.error_handlers`, `.health`, `.response` and
  `.sse`, and the packages `loom.http.fastapi.rest`, `.sql`, `.auth`, `.agents`
  and `.a2a`, are internal and take a leading underscore (`_error_handlers`,
  `_rest`, ...), with no alias. Only `loom.http.fastapi.app` (`create_app`) and
  `loom.http.fastapi.runtime` (`FastAPIRuntime`) are public. Their loggers take
  the new module names, e.g. `loom.http.fastapi._agents.streaming`. Where a
  generated request body shares its OpenAPI component name with another
  model, the component name carries the module path, which now reads
  `loom.http.fastapi._rest.openapi.<Name>Request` instead of
  `loom.http.fastapi.rest.openapi.<Name>Request`.
  **Migration:** serve the application with `create_app` or `FastAPIRuntime`;
  update stored OpenAPI references to the new component names.
- **http:** `loom.http.asgi`, `loom.http.cors`, `loom.http.json` and
  `loom.http.auth.jwt` are internal and become `loom.http._asgi`,
  `loom.http._cors`, `loom.http._json` and `loom.http.auth._jwt`, with no
  alias. The names they define (`RequestBodyLimit`, `BodySizeLimitMiddleware`,
  `TraceIdMiddleware`, `HttpErrorResponse`, `ErrorField`, the header constants,
  `CorsConfig`, `ENCODER`, `JwtAuthenticator`) are not public API. The JWT
  verifier logs as `loom.http.auth._jwt`; a filter on `loom.http.auth` still
  matches it.
  **Migration:** configure CORS in `app.rest.cors` and JWT in
  `app.rest.auth.jwt`; a custom authenticator implements
  `loom.http.auth.abc.Authenticator`.
- **rest:** `loom.rest`, `loom.rest.auth` and `loom.rest.fastapi` no longer
  re-export names; each package holds only its docstring, so
  `import loom.rest.model` loads no web framework and no route compiler.
  **Migration:** import each name from the module that defines it, e.g.
  `from loom.rest.model import RestInterface`,
  `from loom.http.auth.abc import Authenticator`,
  `from loom.http.fastapi.app import create_app`.
- **rest:** `loom.rest.compiler`, `loom.rest.config`, `loom.rest.constants`,
  `loom.rest.discovery` and `loom.rest.selection` are internal and become
  `loom.rest._compiler`, `loom.rest._config`, `loom.rest._constants`,
  `loom.rest._discovery` and `loom.rest._selection`, with no alias. The names
  they define (`RestInterfaceCompiler`, `CompiledRoute`, `RestRoutes`,
  `InterfaceSelector`, `RouteKey`, `RouteSources`, `RouteSelection`,
  `InterfaceCompilationError`, `UncomposableDeclaration`,
  `RestInterfaceConfigError`, `QueryParam`) are not public API.
  **Migration:** declare interfaces with `loom.rest.model` and
  `loom.rest.autocrud`, and serve them with
  `loom.http.fastapi.app.create_app`.
- `single_store` and `loom.core.stores.uow.alone` are removed. Enter the unit of
  work by hand (`async with uow:`), or run a block as an invocation with
  `InvocationScope.transaction(coordinator, frame)`, the same one the executor
  opens for a top-level writer. It refuses to open inside an open scope, binds a
  post-commit channel of its own, and leaves the actions the outcome lets run in
  `scope.actions_to_run` for the caller to drain. SQLAlchemy and Mongo units of
  work derive from `TransactionalUnitOfWork` and declare `store`;
  `OrderedCommits.from_unit_of_work(store, uow)` builds the one-store coordinator.
- A task that outlives its use case and dispatches a job inside its own
  read-only decorated method now raises `UndeclaredStoreWrite`, as during the use case. Outside that
  method its dispatch still goes out detached.
- `invocation(coordinator, read_only=...)` is now `InvocationScope.open(coordinator, read_only=...)`.
- **REST:** HTTP deployment manifests can build their route keys without FastAPI.
  Use `HttpService.from_config` to read an HTTP service's configuration.
- **Generated CRUD:** Strict startup refuses an operation its model's own
  repository cannot serve and names the missing contract, in every composition.
  Use an explicit `include` or provide a repository that serves the contract;
  disabling the route only hides it. This also applies to routes written with
  `GeneratedCrud.routes()`.
  `RouteSources.select_routes()` refuses a disable target that names no declared
  Python route, before store composition. A disabled route is still checked
  as a declaration (method, duplicate, status 201 with `Created`) but is not
  compiled, so its plan-dependent options are no longer checked.
  The Lambda deploy manifest lists declared routes without checking repository
  capabilities. Compose the selected function to verify that its store serves them.
  `GeneratedCrud.use_cases()` returns a read-only mapping. Use the use-case key
  when inspecting a generated operation. The backend pruning helpers were removed.
- **Composition:** Every composition of one application holds the same use-case
  registry: FastAPI serving all or some interfaces, every Lambda function (HTTP,
  `jobs`, schedule, event), the Celery worker. It holds the use cases
  `app.packages` scans, every discovered job and the generated CRUD of every
  declared interface (Python and `app.rest.interfaces`, disabled routes
  included). A composition only chooses what it exposes. A broken declaration
  anywhere now stops every function. A job that does not compile, or reads an
  undeclared or unservable model, now stops FastAPI and HTTP Lambda functions
  too. A job with `@use_case_key` is in every registry, so a key it shares with
  a use case is refused in HTTP applications that used to boot.
- **REST:** `RestInterface.routes` holds only written routes; read
  `declared_routes()`. `auto_crud_model()` is a classmethod and `model` a class
  attribute. No route is written on the class when it is defined: generation errors (a
  composite key with an `/{id}` operation) are raised when the application is
  composed, and a subclass reads `auto`, `include` and the model itself instead
  of inheriting its parent's generated routes.
- **REST:** `RestInterfaceCompiler.compile` and `compile_sources` are replaced by
  `RouteSources.from_interfaces(...).select_routes()` and `compile_selection`.
  `RestRoutes(project)` takes no selector; call `select_routes(selector)`.
  `CompiledApi.from_kernel` takes a `RouteSelection`; its diagnostic is now
  `REST routes must be a RouteSelection instance, got <type>. Pass RouteSources.from_interfaces(python=[...]).select_routes().`
- **Celery:** `CeleryRuntime(interfaces=)` and `bootstrap_worker(interfaces=)`
  are removed: the worker serves the generated keys of every declared
  interface, such as `order:list`. `jobs=` marks only the jobs this worker
  consumes; every discovered job stays executable by key. Use the interface's
  `include` to leave an operation out.
- **Jobs:** `use_cases=` is removed from `bootstrap_worker`, `CeleryRuntime` and
  `LambdaRuntime`: list the package of those use cases in `app.packages`. A job
  named in `jobs=` must be one `app.packages` discovers; otherwise the
  composition raises `UndiscoveredJob`, naming the job. Two jobs sharing a
  qualname are refused when `app.packages` is scanned, in every composition.
  Import `DuplicateJobName`, `UndiscoveredJob` and `DiscoveryEvent` from
  `loom.core.discovery.base`; `loom.core.discovery.worker` and
  `WorkerComponents` are removed. The `loom.discovery.no_jobs_discovered`
  warning is logged by the `loom.core.discovery.base` logger.
- **Lambda:** A `jobs`, schedule or event function compiles the generated CRUD
  of every declared interface; the `loom.serverless.autocrud_ignored` warning
  is removed. The deploy manifest reports a broken REST declaration as
  `app.rest declarations cannot be composed: ...` for every function.
- **REST:** A route with status 201 whose use case returns `Created` is refused
  when its interface's declarations are read, disabled or not.
  `RouteSources.from_interfaces` no longer takes `disabled`; pass it to
  `select_routes(served, disabled)`. An application declaring only
  `app.rest.interfaces` in YAML is served instead of refused as "Nothing
  discovered".
- **Hand-wired repositories:** Generated CRUD requires capability aliases.
  Migrate from `container.register_repo` alone to
  `RepositoryBindingSpec.serving(RepositoryRegistration(model=M, repository_type=R)).bind(container, provider)`.
- **Dependency injection:** A standard main-repository contract must be an alias
  of the model's mapped repository. Strict startup and `UseCaseFactory.verify()`
  refuse missing or independently bound capabilities with
  `main_repo: Listable[Order] is not served by the repository of Order`.
  An unmapped model is reported by `UnservedModelError`, including for typed use cases.
  Bind hand-wired repositories that serve contracts through
  `RepositoryBindingSpec.serving(...).bind(...)`.

- **REST:** Build FastAPI applications from configuration with `create_app`.
  The `create_fastapi_app` factory and export are removed. Tests can pass explicit
  interfaces to `HttpTestHarness`.

- **Composition:** `Recipe.log_runtime` requires a concrete `LogRuntime`. Read
  `Observability.log_runtime` to carry the current runtime into a recipe.

- **REST:** Explicit middleware passed to `create_fastapi_app` now runs
  first-outermost. Reverse lists that relied on the previous order.
- Every `module:symbol` reference (REST middleware, job transports, execution
  observers) refuses a relative module name such as `.audit:Layer` as an
  invalid reference instead of failing inside `importlib` with `TypeError`.

- SQLAlchemy repository methods decorated with `@with_session_scope` take
  their store's session from the current task. Passing `session=` raises
  `TypeError` before opening a session or accessing the cache. Introspection
  shows the method as declared, including the injected session parameter.
  A standalone writer owns a unit of work. An uncertain commit raises
  `StoresNotCommittedError` and a failed
  post-commit action raises `PostCommitError`. Writes to another store require
  an execution that declared it,
  and repository calls from a child task, including `asyncio.gather`, cannot
  join a session the parent task holds. This applies even when the child
  opens its own decorated read on a different store. A child running a
  read-only use case now raises `ScopeOwnershipError` before checkout when
  it reads a store its parent holds. It can still read other stores independently.
- A decorated read that opens its own session refuses repository writes and
  post-commit job dispatch. The existing detached dispatch path still applies
  to tasks whose inherited execution has already ended. Entering a unit of work
  by hand inside an open invocation raises `UnitOfWorkInsideScope`.
- Custom cached queries run inline without cache lookup, storage, or miss
  coalescing while their task holds a session, including inside a decorated
  read. In the two-store PostgreSQL probe, each bypass cost two application
  SELECTs compared with a warm hit.

- **REST and Lambda ownership:** Use `RestInterfaceConfig.build_interface(name)` on each decoded entry,
  `FastAPIRouter(app, factory, executor, observability).mount(routes)`, and
  `DeployManifest.from_project` in place of `build_interfaces_from_config`,
  `mount_interfaces`, and `build_manifest`. OpenAPI fragments come from
  `RouteOpenAPI` via `request_body`, `success_responses`, and
  `query_parameters`. The standalone `build_success_response_schema` entry
  point was removed.
- **REST:** construct `RestApiDefaults` with keywords. It is a frozen Loom
  struct that rejects unknown fields on decode. Decoded `max_limit` must be
  positive. Direct construction skips field validation.
- **REST compilation:** A directly constructed `CompiledApi` requires its
  resolved `defaults`, and `CompiledRoute` requires `effective_max_limit`.
  Invalid route-source types now report that REST compilation requires
  `RouteSources`.
- **REST composition:** Use `CompiledApi.from_kernel` in place of
  `loom.rest.fastapi.app.compile_api`. The request stack is mounted with
  `RestDeclaration.mount_request_stack(app, scrape_app=...)`.
  `RestDeclaration.metrics` replaces its `metrics_cfg` constructor argument
  and attribute. Use `RestDeclaration.build_introspection` to build the
  introspection result.
- **REST composition:** Use `RestRoutes(project, selector)` for the
  `components` and `sources` previously returned by `served_routes`.
  `RestDeclaration.compose` and `LambdaHTTPHandler.compose` replace the
  module functions `compose_rest` and `compose_http`.

- SQLAlchemy, MongoDB, DynamoDB, and InMemory share their create, bulk create,
  and update operations. An empty patch uses the normal read path and no longer
  raises `UndeclaredStoreWrite`. Missing rows still return `None`.
- Repository create and update events report model column names, including
  store-filled fields. MongoDB, DynamoDB, and InMemory also record events when
  an invocation collects them. Cache wrapper invalidations carry entity and
  IDs without inspecting the command. Repositories without their own entity
  name use the model declaration's namespace. `InvocationScope.collect_mutation`
  accepts an event builder and runs it only for an active collector.
- SQLAlchemy singleton creates use the bulk INSERT and readback strategy.
- SQLAlchemy propagates ordered INSERT sentinel mismatches. Declare primary-key
  column types that preserve their bound values on readback.
- Mutation dependency tags use enum values for both scalar fields and
  identities. JSON, array, and text-search columns produce no column tags.
  InMemory refuses writes during a read-only invocation or from a task that
  does not own the active invocation. MongoDB `IGNORE` propagates a write-concern failure even
  when its write errors are duplicate identities.
- MongoDB singleton creates use the ordered bulk insert path. DynamoDB
  singleton batches use conditional `PutItem`.
- InMemory no longer accepts a `creator` constructor argument. To translate a
  custom command, override `create` and delegate to `super().create()`.
- Build standalone SQLAlchemy Core tables with
  `SqlCompilation.sa_table_for(model, name)`. Each call uses fresh metadata.
- Use `SqlCompilation.for_metadata(metadata)` to retrieve the compilation shared
  by the SQLAlchemy module registry. `SqlCompilation(metadata)` creates an
  independent compilation without attaching it to metadata.

- Inject client fill generators through the repository's `generators` mapping.
  Repository construction checks a generated sample for type and width and
  refuses client-generated UUID4 and ObjectId fills on pattern-constrained
  fields with `InvalidUse`.
- MongoDB reports unsupported BSON write values through PyMongo's serialization
  error. Query validation continues to report `InvalidValue`.
- MongoDB builds create and bulk-create results from the BSON-decoded
  document and stores bytes as BSON binary. Filters use the same BSON conversion and accept
  `bson.datetime_ms.DatetimeMS` values. Generated ObjectIds reach BSON encoding
  in native form.
- Patch validation checks a typed primary-key echo before other patch values
  and raises `InvalidUse` when the echo changes the key.
- InMemory builds written entities using model conversion. An invariant
  failure during readback raises `msgspec.ValidationError`.
- SQLAlchemy mapped tables no longer attach model defaults as client-side
  column defaults. Repository writes supply defaults from the model.

- SQLAlchemy, MongoDB, DynamoDB, and InMemory validate
  create and patch commands before I/O, including every member of a bulk insert.
  Unknown field names, encoded mapping keys, populated read-only fields,
  and changed primary keys are refused with `InvalidUse`. A patch that writes a
  derived-key field or component now raises `InvalidUse` in place of
  `BoundaryValidationError`. Invalid or missing required values raise
  `InvalidValue` before I/O. Invalid UTC offsets on date-time and time columns
  raise one `InvalidValue` listing all affected fields in name order. Generated
  REST writes report `InvalidValue` as HTTP 422 with code `boundary_validation`
  and the repository's message. Missing required columns use one diagnostic,
  regardless of how the field was declared. A patch may echo a primary key in
  a form that converts to the same declared key value. Model defaults are
  physically persisted.
- A struct field equal to its default is written. `Patch[T]` defaults to `UNSET` when no default is declared. Remove explicit
  `= None` defaults to preserve omission. Explicit `None` writes NULL on nullable
  fields, including SQL JSON columns. Empty patches read the existing row
  without stamping it.
  DynamoDB uses a conditional attribute update and preserves attributes outside
  the Loom model.
- Build dynamic `Command` subclasses with `Command.define`. The command
  metaclass supplies implicit patch defaults. An unresolved annotation on a
  command field raises `InvalidType` when the class is defined, including fields
  with defaults and native deferred annotations. Define referenced types
  before the command.
- The store supplies NOW on insert, including when a
  command supplies a timestamp. Fill declarations that require generation on
  create must default to `UNSET`, including autoincrement keys. A contradictory
  nullability declaration on ordinary columns or a `server_onupdate` other
  than NOW raises `InvalidType`. A nullable primary key, autoincrement on a
  non-key column, or OBJECT_ID on a field other than the sole string primary key
  raises `InvalidType` at declaration. For forward annotations, model column
  introspection completes declaration validation when the types resolve.
  A column may declare only one creation producer among derived values,
  autoincrement and server defaults. A primary-key or derived column cannot have
  an update fill. A primary-key column cannot declare a NOW creation fill.
  NOW requires a date, time or datetime field. UUID4 is generated by Loom on
  the client for keys and ordinary columns in every repository. Repositories
  raise `InvalidUse` at construction if UUID4 or OBJECT_ID generation cannot
  satisfy a field's constraints. Client-side NOW also checks that the column's
  timezone matches its field annotation. Generated string fields require
  constraints that guarantee every generated value fits.
  MongoDB requires declared ID generation and a compatible policy.
  MongoDB and DynamoDB refuse integer autoincrement at repository construction.
  When a MongoDB application eagerly constructs those repositories, the refusal
  surfaces as a bootstrap error.
- Relation and projection values of `UNSET`, `None` and `[]` are omitted on create
  and patch. Other values raise `InvalidUse`. Generated REST create commands
  expose caller-assigned keys, update-only stamps and optional overrides for
  non-key UUID4 defaults.
  Generated REST update commands exclude fixed business-key
  fields and every column the store stamps with NOW (on create or update);
  like `@CreationTimestamp(updatable=false)`, a patch never writes them. Standalone SQL row and query bindings use the model's UTC-offset rule
  when available and share the repository's offset refusal wording.
- Client-generated NOW values follow the column's declared timezone. MongoDB
  treats a datetime type with no timezone option as naive and reports
  incompatible key fills with the same error as other unsupported store fills.
  Custom MongoDB ID policies declare their supported key fills via `fills`.
  InMemory reserves one sequence value per custom creator invocation and reuses
  it for a generated identity. Explicit ids without a creator leave the sequence
  alone. InMemory rejects plain objects and scalars as write commands with
  `InvalidUse`. Custom creators retain their own input contract.
- DynamoDB validates low-level serialization of every bulk item before the first
  request. Unrepresentable values, including non-finite numbers, raise
  `InvalidValue`. Null errors name all
  affected columns, and write validation uses the tag to select a tagged union arm.
- MongoDB time filters use the same encoding as writes, including the `Z` suffix
  stored for UTC times. MongoDB applies ordinary BSON encoding to primary keys,
  reflects BSON millisecond precision for nested timestamps in write results,
  and accepts BSON-native values in payloads. Unsupported BSON values raise
  `InvalidValue`. SQLite returns naive datetimes without a UTC offset,
  including for columns declared with `DateTime(tz=True)`.
- The create, bulk create and update capabilities accept named structs and
  mappings. The cached repository supports both input forms.
- Bulk insert with `IGNORE` skips an existing primary key. Other unique
  violations raise `Conflict` where the destination enforces them. InMemory
  also refuses updates that collide with an existing business key. PostgreSQL
  applies the primary-key conflict target to all-default rows. SQLite does
  not support `DEFAULT VALUES` with that conflict clause.
- SQLAlchemy `create_object` keeps explicit `None` on transient objects.
  At flush an explicit `None` binds SQL NULL even when the column has a
  default. Direct repository DML binds ordinary NULL values as parameters.
- Patch validation checks column values. Cross-field invariants
  in `__post_init__` run on construction, including readback. A failure during
  readback rolls back a SQLAlchemy-owned write session. SQLAlchemy refreshes
  rows already loaded in a joined session from UPDATE RETURNING. The caller
  controls a joined SQL session or MongoDB transaction. An acknowledged MongoDB autocommit
  or DynamoDB write can survive readback failure. SQL foreign keys and CHECK
  constraints are enforced by the destination.

- **model:** `ModelDeclaration.table_name` requires a string `__tablename__` in the
  class's own body and raises `InvalidType` when it is missing or invalid.
  `loom_model` identifies Loom models and `persistible_model` identifies those with
  their own table. Classes without their own table are excluded from persistent
  model discovery, SQLAlchemy table compilation and model lists folded from REST
  config routes. Explicit SQLAlchemy compilation raises `InvalidType`. Repository
  registration refuses those classes when selecting a store-family builder and
  still gives an explicit builder precedence. Cache dependency inference requires
  a Loom model with its own string table name. A non-Loom class or a
  `LoomStruct` child declaring `__tablename__` no longer yields a tag.
  Duplicate-table checks use each model's own table name and refuse any model
  without one.
  **Migration:** Declare `__tablename__` on any subclass that must be a table.
  Declare `depends_on` explicitly for a non-Loom child.

- **SQLAlchemy:** Store preparation and Alembic schema loading raise
  `InvalidType` for relation or projection dependencies assigned to another store.
  Before registering tables, a managed batch checks roots, discovered models,
  staged models and their projection targets against the supplied store key.
  A mismatch reads `<Model> belongs to store '<actual>', but compilation is for
  store '<supplied>'`. Direct compilation checks store declarations on typed
  relations and then projections for each discovered model, before resolving
  untyped relations. For managed compilation, use one batch per metadata.
  A direct relation without a model annotation always needs `table.column`.
  Typed relations accept a bare column. For many-to-one it names a column on
  the owner and that column's `ColumnField` foreign key supplies the target.
  It raises `InvalidType` if the owner column is absent or has no foreign key to
  the annotated table. A qualified name must agree with the annotated table.
  Schema-qualified names match the table's full name.
  A relation raises `InvalidType` when its target has no table of its own or its
  join cannot resolve in the compilation. Failed `compile_all` and `compile_model`
  calls roll back the batch, leaving the previous compilation available. A
  surviving SQLAlchemy foreign key can refer to a removed table until the
  corrected batch is retried. Reentrant compilation or reset on the same metadata
  raises `InvalidUse`. Tables and Core plans are validated before ORM mapping.
  Each batch owns its SQLAlchemy registry and disposes failed mappings through
  the registry's public API. ORM mapping errors surface during compilation.
  When `compile_all` adds relationships to a
  columns-only `compile_model` mapping, it publishes a new mapper for that table.
  An unrelated batch keeps a columns-only mapping staged when it has no
  relationships. An explicit `compile_all(Model)` publishes its Core plan.
  Many-to-one relations declared with a qualified destination raise `InvalidType`
  when multiple owner columns declare the referenced foreign key. The error names
  the candidate columns and suggests declaring the owner column directly.
  ORM, Core and SQL projection loaders use every resolved join column, including
  the tenant column on scoped relations. Core follows the referenced unique owner column
  for one-to-one, one-to-many and many-to-many reads. SQL projections follow the
  same alternate keys, association links and named owner foreign keys.
  Self-referential many-to-one relationships load the parent, and self-referential
  many-to-many relationships use both directed joins through the association table.
  One-to-one and one-to-many relations raise `InvalidType` when the named target
  column does not reference the owner. Many-to-many relations require the
  association model among the roots, and their `foreign_key` names the association
  column that points at the owner. A link table with two target tables is refused
  independently of which target models have been compiled. Multiple target
  foreign-key columns on a link table also raise `InvalidType`. A missing target
  foreign key, an uncompiled target table, and a missing target column report
  distinct errors. Reset disposes dependent mappings before their target mappings.
  **Migration:** Keep related models in one store. Point a relation at the model
  with the table and build the event from the row. Type a direct relation or
  write `table.column`. When several owner columns reference the same destination,
  set `foreign_key` to the bare owner column on each many-to-one relation.
  Pass association models to compilation and name the
  owner-link column, either bare or qualified with the association table. Use
  a separate association table for each owner-to-target pair. After correcting a
  failed declaration, retry the batch with the same metadata. Use
  `get_compiled` after `compile_all` to obtain the mapping with relationships.

- **SQLAlchemy:** Generated ORM relationships ignore assignments at flush and
  `Session.merge()` does not traverse them. When a foreign key still references
  a parent, the database refuses its deletion unless the constraint declares an
  applicable delete action. SQLAlchemy previously cleared nullable child foreign keys.
  **Migration:** Write foreign-key columns, association rows and child rows
  through their repositories. Set the row's scope when creating it to establish a
  scope-only relationship. Before deleting a parent, remove its children or
  clear nullable foreign keys explicitly, or configure a database `ON DELETE`
  action that matches the intended child lifecycle.

- **repositories:** SQLAlchemy, MongoDB, DynamoDB and the in-memory repository
  drop relation fields with `UNSET`, `None` or an empty list during `create`,
  `create_many` and `update`. Any other relation value raises `InvalidUse`
  naming the offending field and the write route before encoding. The
  many-to-one diagnostic names the local column for a bare key, or the
  foreign-key column that references a qualified key.
  Struct updates use the fields msgspec sends, honoring renamed fields and its
  default omission rules while preserving the original field values. Array-like
  structs raise `InvalidUse` on all three operations, including `create` and
  `create_many`. Writes use declared fields exclusively, with wire tags omitted
  even if a model uses the same name for a field. In-memory default creation
  ignores encoded and unknown keys and leaves relations unset. In-memory mapping
  creates use the supplied id or the repository counter. In-memory updates apply
  the accepted fields directly and preserve the other stored values. In-memory
  creators receive the original command after relation validation, and their
  returned entities follow the same relation policy. A bulk write validates all
  commands before invoking any creator and stores rows only after the entire
  batch has been prepared.
  **Migration:** Send only column values in write commands. Set the owner's
  foreign-key column, write children directly, or write association rows to
  change membership.

- **model:** Frozen struct subclasses with no `__post_init__` declaration inherit the
  hook Python lookup selects when it is a Loom hook.
  When lookup selects a foreign hook or finds no hook, Loom uses its redaction-only
  fallback. Inherited Loom hooks check redaction on the concrete subclass. Constructors
  and decoders can now reject previously accepted input through an ancestor's validator.
  **Migration:** Supply values that satisfy inherited validators when constructing or decoding a subclass.

- **stores:** Registered bindings follow explicit model order, followed by any remaining
  registered models in the store's model order.
  **Migration:** Replace `build_repository_registration_module` with
  `RepositoryRegistrationModule.for_store(...)`, which returns a callable module.
  Replace `capabilities_of(T)` with `RepositoryCapabilities(T).standard_protocols()`
  and `capability_keys(T, model)` with `RepositoryCapabilities(T).keys_for(model)`.
  Create `registration = RepositoryRegistration(model=model, repository_type=repository_type)`
  and replace `register_repository_binding(...)` with
  `RepositoryBindingSpec.serving(registration).bind(container, provider)`.
  If you supplied your own `capability_keys`, use
  `RepositoryBindingSpec(binding_key=RepositoryToken(model), capability_keys=keys, registration=registration).bind(container, provider)`.
  Import `RepositoryBindingSpec` from `loom.core.stores.repository.registration` and
  `RepositoryRegistration` from `loom.core.stores.repository.registry`.
  If you supplied a custom primary `binding_key`, move primary registrations,
  overrides, and lookups to `RepositoryToken(model)`, imported from
  `loom.core.stores.repository.registry`. To keep the old key for lookups,
  register it as an alias of the token after binding.
- **repository:** every repository, default or registered, is built by one call,
  `builder(context)`. `RepositoryBuilder` (`loom.core.stores.repository`) is one
  `Protocol`, `__call__(self, context, /)`, replacing both `DefaultRepositoryBuilder` and
  the `Callable` alias of the same name, with no alias. The store builders are renamed
  `SQLAlchemyRepositoryBuilder`, `DynamoDBRepositoryBuilder` and `MongoRepositoryBuilder`
  (from `SQLAlchemyDefaultRepositoryBuilder`, `DynamoDBDefaultRepositoryBuilder` and
  `MongoDefaultRepositoryBuilder`); each builds `context.repository_type`.
  `MongoDefaultRepositoryBuilder.build` and `loom.stores.mongo.registry.collection_name`
  are removed. `RepositoryBuildContext` takes a required keyword-only `repository_type`:
  the store's repository class for a default model, the registered class otherwise.
  `RepositoryRegistrationModule.for_store(*, models, explicit_models=(), builder,
  repository_type, store)` replaces `build_registered_repository=`, `default_builder=`
  and the optional `default_repository_type=`. The replacement `repository_type=`
  is required by `for_store` and the three store module factories. Pass
  `SQLAlchemyRepository` for SQLAlchemy, `DynamoDBRepository` for DynamoDB, or
  `MongoRepository` for Mongo. Use your own repository base for a custom store.
  A registered class must subclass that base to use the store builder.
  `RepositoryRegistration.builder_for(store_builder, store_repository_type)` chooses a
  registration's builder: its own `builder`, else the store's for a subclass of the
  store's repository class, else the class called with no arguments.
  A builder registered under `store_binding(RepositoryBuilder, store)` now builds the
  registered repositories of its family as well as the default ones.
  When `RepositoryRegistration.builder_for` selects the store builder for a
  non-persistible model, it raises `InvalidType` with
  `<StoreRepository> cannot serve non-persistible type <Model>`.
  This happens during module installation, before `seal()`, and applies to
  default bindings and registered classes using the store builder, including
  DynamoDB and Mongo subclasses.
  If builder selection raises `InvalidType`, the installation leaves the
  container unchanged: selection runs before the store's own dependencies
  (session manager, cursor codec) are registered, so with both faults present
  the `InvalidType` is raised, not the codec `ConfigError`.
  `build_repository_harness` raises the same `InvalidType` for non-persistible
  models that select the SQLAlchemy builder. Supply a repository instance or a
  declared builder to serve such a model. The harness calls a registered class
  outside the SQLAlchemy family with no arguments when it has no declared builder.
  It previously passed the SQLAlchemy keywords.
  **Migration:** rename the imports; import `RepositoryBuilder` where you imported
  `DefaultRepositoryBuilder` and key a swapped builder
  `store_binding(RepositoryBuilder, store)`. A swapped builder builds
  `context.repository_type`, not a class of its own, or a registered subclass loses its
  methods. Pass `repository_type=` to the registration module builders and to
  `RepositoryBuildContext`. Pass a store backend's builder as `builder=` and its
  repository class as `repository_type=` to `for_store`. A registered class outside the
  store's family whose constructor takes arguments declares
  `repository_for(..., builder=...)`. Direct calls to
  `SQLAlchemyRepositoryBuilder`, `DynamoDBRepositoryBuilder` or
  `MongoRepositoryBuilder` assume a context already validated by
  `RepositoryRegistration.builder_for` because those builders no longer check
  whether the model is persistible.
- **repository:** `get_repository_registration(Sub)` returns `None` if only a
  parent model is registered. A store serving only the subclass no longer binds
  the parent's repository keys.
  **Migration:** Decorate the subclass's repository with `@repository_for(Sub)`
  when the subclass needs its own registration.
- **rest:** The FastAPI CRUD gate reads the backend's `repository_type` even for models with
  `repository_for`. A missing attribute raises `AttributeError`.
  **Migration:** Replace `GeneratedCrud(model).registered_repository_type()`
  with `RepositoryRegistration.repository_type_for(model, None)`. Store plugins
  must declare `repository_type`, using `None` when they serve no repositories.
- **rest:** `full_path` and `published_routes` (`loom.rest.compiler`) are removed, with no alias.
  **Migration:** `full_path(interface, route)` is `RouteKey.from_route(interface, route).full_path`;
  `published_routes(sources)` is `sources.select_routes().published_keys`, a tuple of `RouteKey`,
  which unpacks and compares as the `(method, full_path)` tuple did.

- **discovery:** `DiscoveryResult` is now `AppComponents` (`loom.core.discovery`), with no alias.
  **Migration:** replace every use of `DiscoveryResult` with `AppComponents`, including imports,
  annotations and constructors; its fields, `with_changes` and `project.discovered` do not change.

- **discovery:** when distinct classes compare equal through a metaclass, which of them the package
  scan keeps, and in which group, may change.

- **cache:** the type parameters of `CachedRepository` are invariant; a type checker may reject an
  annotation that relied on their variance.
  **Migration:** annotate with the concrete type arguments of the wrapper, or with `Repository`, whose
  variance does not change.

- **use case:** `UseCase.describe_main_repo()` is removed, with no alias.
  **Migration:** `describe_main_repo()[0]` is `main_repo_model()`; the repository contract is no
  longer public.

- **rest:** `app.rest.interfaces` composes the model the use case holds (`main_repo_model()`), where
  it used to read the generic base again. The result changes when a class of the hierarchy
  overrides `__init_subclass__` without calling `super()` (no model, or the model of its parent), or
  when a use case already defines a `main_repo_model` of its own.

- **stores (sqlalchemy):** one rule for the scope sources, on `DeferredScopedSettings`, on both schema load and startup. A store with scoped tables and no `schema.scopes` is ``<path>.schema.scopes is required when a model is RowScoped: run `loom schema init <schema>` to write the derived names``, the schema-load message. A declared scope with no binding is `<path>.schema.scopes is missing a source for: <scopes>`, every missing scope, sorted.

  Removed, with no alias:
  - `rls_session_settings(schema, product=None)` is `DeferredScopedSettings.from_schema(schema).provider(schema.scoped, product)`. It does not move onto `StoreSchema`: the schema changes with the declaration and the migration entry, and the provider changes with scope keys, elevation, actor claims and the product merge.
  - `scoped_session_settings(...)` is `DeferredScopedSettings(sources, path=path).provider(scoped, product)`.
  - `privilege_names` and `group_privilege_names` are `GuardProtection.privilege_names` and `GuardProtection.group_privilege_names`.
  - `actor_settings()` (`loom.stores.sqlalchemy.rls.provider`) is gone. Its four keys, `loom.actor.subject`, `loom.actor.mechanism`, `loom.actor.on_behalf_of` and `loom.trace_id`, are in every result of the provider, `DeferredScopedSettings(...).provider(scoped)()`.
  - `check_dialect(dialect, scoped, ...)` takes the table names: `check_dialect(dialect, names, ...)`.
  - `GuardCatalog.table_problems` is an instance method of the catalogue that was read; `verify` reads the catalogue once for the guard review and the table protection.
  - `AuditLog.on` takes the connection and an optional schema. `startup_problems(*, audited, guard)` requires the guard schema the revision check reads; it and `trigger_problems` raise `InvalidUse` on a log built without `schema`, as `audit_problems` required one.
  - `build_session_manager(...)` is `SessionManager.build(...)`.
  - `register_listeners(...)` is `GuardTable.listen(...)`.
  - `canonical_policies(privileges)` (`loom.stores.sqlalchemy.rls.integrity`) is `expected_policies(privilege.value for privilege in privileges)` (`loom.stores.sqlalchemy.scoped_ddl`), which takes the privilege names. It returns a `frozenset`; the old function returned a `set`.
  - `PartitionRun` holds the store's `SchemaGuard`: it is `PartitionRun(guard, table, lock_timeout)`, built by `PartitionRun.from_store(store, table, lock_timeout)`. Its `store`, `bootstrap` and `path` are `run.guard.store`, `run.guard.bootstrap` and `run.guard.path`. The migrator is admitted by `SchemaGuard.admit`.
  - `startup_checks(...)` in `loom.stores.sqlalchemy.plugin` is a method of the store that plugin builds; the store's startup check reads the guard name from its own `schema.guard`. `check_time_zone_columns(dialect, metadata)` stays a function.

  What changes:
  - The missing-source message, as above. A schema that misses two scopes names both; schema load used to name only the first (`<path>.schema.scopes.<scope> is missing`), and startup used to say `<path>.schema.scopes is missing bindings for <list>`.
  - Startup of a store with scoped tables and no `schema.scopes` gives the schema-load message above; it said `<path>.schema.scopes is missing bindings for <list>`.

- **stores (sqlalchemy):** a module-level function that reads or threads a loom object is a method of that object. Removed, with no alias:
  - `check(config, schema)` (`loom.stores.sqlalchemy.migrations`) is `schema.check(config)` (`StoreSchema.check`).
  - `run_alembic_env(*, kind)` is `RevisionLine.run_alembic_env(*, kind)`. The shipped `env.py` calls that. A guard operation outside it raises `ConfigError` (`guard operations run only through loom's RevisionLine.run_alembic_env`).
  - `create_schema(migrator_url, schema, *, lock_timeout=...)` (`loom.stores.sqlalchemy.rls`) is `schema.create_tables(migrator_url, *, lock_timeout=...)`. `rls/schema.py` is gone. The refusal prefix stays `create_schema:`, and startup still names `create_schema(migrator_url, schema)`.
  - `ensure_audit_partitions(connection)` and `drop_expired_audit_partition(connection)` are `AuditLog.on(connection).ensure_partitions()` and `AuditLog.on(connection).drop_expired_partition()`. `rls/audit.py` is gone. The SQL routines keep those names.
  - `audit_problems(...)` is `AuditLog.on(connection, schema=schema).startup_problems(audited=..., guard=guard)`. `audit_months_covered(connection, schema)` is `AuditLog.on(connection, schema=schema).months_covered()`.
  - `guard_problems`, `catalog_problems`, `owner_problems` and `access_problems` are `GuardCatalog.read` and `GuardCatalog.problems`. Startup reads the landing schema, the catalogue, the scoped tables and the audit log, and reads recording triggers only when the rest is clean; that order lives in the SQLAlchemy plugin's startup check, not on `GuardCatalog`. `startup_problems(...)` (`loom.stores.sqlalchemy.rls.integrity`) is that check, a method of the store the plugin builds, with no public replacement; it reads the guard name from the store's `schema.guard` before any statement.
  - `table_problems(...)` is `catalog.table_problems(connection, schema=schema, scoped=scoped)` on the `GuardCatalog` that was read. The expected policy names (`loom_select`, `loom_<write>`) are `expected_policies(privilege_names)` (`loom.stores.sqlalchemy.scoped_ddl`), a function of the privilege names alone.
  - `require_installed_revision(connection, guard, *, minimum=None, revisions=GUARD_REVISIONS)` (`loom.stores.sqlalchemy.rls.integrity`) has no single replacement; read the guard's function catalogue and hand it to the revisions, keeping your `minimum`:
    `rows = connection.execute(CATALOG, catalog_parameters(guard, (FUNCTIONS,)))`, then
    `revisions.require_functions(catalog_lines(rows)[FUNCTIONS], guard, minimum=minimum)`.
    `CATALOG`, `catalog_parameters` and `catalog_lines` are in `loom.stores.sqlalchemy.rls.catalog`; `FUNCTIONS` and `GUARD_REVISIONS` are in `loom.stores.sqlalchemy.rls.guard_manifest`. `SchemaGuard.require_migrator` runs the same sequence.

  `alembic_config(script_location, url)` stays a function. `audit_shape_problems(lines)` stays a function. `Problem` and `AsyncConnection` stay as they are.

- **core:** these public names moved to their owners with no alias.
  - `merge_extra(built, extra, connection, ...)` → `connection.merge_extra(built, extra, ...)`. Remove the `case_insensitive=` keyword. The shared merge compares names exactly and now rejects a `str, Enum` key whose value is a reserved name such as `"password"`. The Mongo builders still reject reserved option names regardless of case.
  - `drain_after_failure(channel)` → `channel.drain_after_failure()`.
  - `bind_channel`, `reset_channel` and `active_channel` are methods on `PostCommitChannel`. `store_channel` moved to `InvocationScope.store_channel`.
  - `require_text(value, field)` → `connection.require_text(field)`.
  - A connection config subclass can no longer declare a field named `merge_extra`, `require_text`, `reserved_option_names` or `reserved_context_names`: such a field now hides the config method that builds or checks the connection. Rename the field.
  - `build_tracer(config, service_name=...)` and `build_log_export(config, identity, service_name=..., exporter=...)` moved to `OtelExport(config, service_name=...)`. Pass `identity` and the optional `exporter` to `build_log_export`.
  - The RLS partition entry points moved to `PartitionRun.ensure_range_partitions` and `PartitionRun.detach_range_partitions`. Alembic revision calls keep their existing names.
  - `loom.core.engine.post_commit.log_never_ran` → `PostCommitChannel.log_never_ran(action)`.
  - `ContributorRef.contributor_callable()` → `ContributorRef.resolve()`.
  - `describe_app(introspection)` → `introspection.describe()`. The module `loom.core.introspection.describe` is gone; `AppIntrospection` and the rest import from `loom.core.introspection` as before.
  - `get_command_fields(cls)`, `get_input_fields(cls)`, `get_calculated_fields(cls)`, `get_internal_fields(cls)`, `get_patch_fields(cls)` and `is_patch_command(cls)` → `CommandFields.of(cls).by_name`, `.input`, `.calculated`, `.internal`, `.patch` and `.is_patch`, respectively. Pass the class positionally. The old accessors also accepted `cls=`. Use `dict(fields.by_name)` for a mutable copy.
  - `Command.from_payload` resolves field names per command class, including when a parent skips `super().__init_subclass__()` and its payload cache is already populated. Child fields supplied by either their Python or encoded names are accepted and recorded by their Python names in `fields_set`.
  - `Interval` → `PartitionInterval`. `validate_interval(interval=...)` → `PartitionInterval.parse(text=...)`. Passing an unhashable interval such as `[]` to `PartitionInterval.parse`, `PartitionRange.from_date_range`, `EnsureRangePartitionsOp` or `DetachRangePartitionsOp` now raises `InvalidValue` instead of `TypeError`. The exported RLS methods `PartitionRun.ensure_range_partitions` and `PartitionRun.detach_range_partitions` also raise `InvalidValue` before connecting when given an unhashable interval.
  - `EnsureRangePartitionsOp.interval` and `DetachRangePartitionsOp.interval` now hold a `PartitionInterval`. Its repr is, for example, `<PartitionInterval.DAY: 'day'>`. String equality and rendered migration code are unchanged.
  - `range_partitions(...)` → `PartitionRange.from_date_range(...)`. `partition_name(...)` → `PartitionRange.name_for(...)`. Pass a `PartitionInterval` to `name_for`. Direct strings raise `AttributeError`. Parse interval text at the caller with `PartitionInterval.parse(text)`.
  - `audited_table(model, ...)` → `AuditedTable.from_model(model, ...)`.
  - `is_audited(model)` → `ModelDeclaration(model).is_audited`.
- **rest:** `loom.rest` imports no web framework and no extra, so `import loom.rest`, `loom.http.errors` and every `loom.celery` module load with FastAPI and Starlette absent. `HttpErrorMapper` moves to `loom.http.errors`, and `HttpErrorMapper.to_http(error)` is `HttpErrorMapper.response_for(error)`, which returns a framework-neutral reply instead of an `HTTPException`; the reply gains `fields`, the typed and public detail fields as ordered `(key, value)` pairs, a shallow snapshot of field bindings taken when the error is mapped, and one `detail()` builds every error detail; the reply raises `ValueError` on construction when a field uses a reserved detail key. The mapper logs a conflicting `public_detail()` declaration and returns a fixed 500. `HttpErrorMapper.http_exception_of(response)` is removed; the FastAPI adapter converts the reply to `HTTPException` internally. Removed with no alias or replacement: `loom.rest.dispatcher` with `RestUseCaseDispatcher` and its `error_mapper=` hook (a custom mapper is no longer pluggable; the generated routes are the REST entry point), and `loom.core.transport` with `UseCaseDispatcher` and `ExecutionRequest`. `loom.rest.parser` with `PydanticCommandParser` is removed; `Command.from_payload(payload)` turns a payload into a command. `loom.rest.constants.PROFILE_DEFAULT` is removed. `loom.rest.fastapi.response.created_response(created)` is removed with no public replacement; the JSON response is internal to `loom.http.fastapi`. Public detail fields are materialized before the mapper computes headers. The status, headers, detail key order and key objects, causes and wire bytes of every error are unchanged; the one disclosed difference is trace timing: the active trace id is now read when the detail is built, after `public_detail()` runs, so an application `public_detail()` that changes the trace id is seen in the reply (it was read before). The `app.rest` deploy checks (`loom check --deploy`) no longer need FastAPI installed: a declared `app.rest` is checked instead of failing on a missing `loom-kernel[rest]`.

- **model:** Read `ModelDeclaration` metadata as properties by dropping the call parentheses.
  The examples below show the property names and replacements for the removed
  `loom.core.model` exports.
  - `business_key_of` → `ModelKeys.business_key(model)`
  - `declared_checks` → `ModelConstraints(model).checks()`
  - `declared_indexes` → `ModelConstraints(model).indexes()`
  - `declared_partial_indexes` → `ModelConstraints(model).partial_indexes()`
  - `declared_partial_unique` → `ModelConstraints(model).partial_unique()`
  - `declared_partition` → `ModelConstraints(model).partition()`
  - `declared_privileges` → `ModelDeclaration(model).privileges`
  - `declared_unique` → `ModelConstraints(model).unique()`
  - `derived_key_of` → `ModelKeys.derived_key(model)`
  - `get_column_fields` → `ModelDeclaration(model).column_fields`
  - `get_id_attribute` → `ModelDeclaration(model).id_attribute`
  - `get_id_attributes` → `ModelDeclaration(model).id_attributes`
  - `get_projections` → `ModelDeclaration(model).projections`
  - `get_relations` → `ModelDeclaration(model).relations`
  - `get_table_name` → `ModelDeclaration(model).table_name`
  - `is_row_scoped` → `ModelDeclaration(model).is_row_scoped`
  - `scope_columns` → `RowScope(model).columns()`
  - `verify_keys` → `ModelKeys.verify(model, rows)`
- **model (fields):** Replace `loom.core.model.field.column_field` with `ColumnField`.
- **REST:** Replace `loom.rest.autocrud.build_auto_routes(model, include)` with `GeneratedCrud(model).routes(include)`.
  - `supported_crud_ops(repository_type)` → `GeneratedCrud.supported_crud_ops(repository_type)`
  - `registered_repository_type(model)` → `GeneratedCrud(model).registered_repository_type()`
  - `crud_op_of(use_case_type)` → `GeneratedCrud.crud_op_of(use_case_type)`
- **model:** Replace these removed names from `loom.core.model.introspection`:
  - `resolve_type_hints` → `loom.core.model.inference.resolve_type_hints`
  - `extract_model_from_hint(hint)` → `Annotation(hint).model_type()`
  - `list_element_type(hint)` → `Annotation(hint).list_element_type()`
  - `generic_type_arg(hint, origin)` → `Annotation(hint).generic_type_arg(origin)`
  - `column_annotations(model)` → `ModelDeclaration(model).column_annotations()`
  - `scalar_column_annotations(model)` → `ModelDeclaration(model).scalar_column_annotations()`
  - Import `Annotation` from `loom.core.model.inference` and `ModelDeclaration` from `loom.core.model`.

- **model:** Loom validates `__business_key__` at class creation when the
  declaration resolves. The first lookup sees a key set or replaced by a class
  decorator. `loom check --deploy` retries deferred declarations on discovered
  models. A key field the store fills (`server_default`, `server_onupdate` or
  `autoincrement`) raises `ConfigError` for both supplied and derived IDs. The
  diagnostic identifies the field and explains that the key is unknown until
  storage. Set the value in the application with `ColumnField(default=<function>)`
  or pass it in the command. Use `__unique__` for a uniqueness constraint that
  includes a store-filled field.
  Derived composite keys now report the first invalid field in key order. The
  former store-fill pre-pass could report a later field first. If an unknown,
  nullable or noncanonical field comes before a store-filled field, Loom raises
  `InvalidValue` and names the earlier field. The diagnostic says the column
  is unknown, the field is nullable, or the field's type has no canonical form,
  respectively.

- **model (keys):** A derived companion field cannot declare `server_onupdate`. Derived-key validation raises `InvalidValue` with "`<Model>.<field>: a derived field cannot declare server_onupdate`".

- **model (keys):** an empty business-key part counts as no value on a model with a derived key, as `None` does: `""`, or an `Enum` whose value is `""` (one wrapping such an `Enum` included). `Model.key_for`, `ModelKeys.verify` and every repository `create` and `create_many` given a struct (the model or a command) refuse it with `BoundaryValidationError` "`<Model>: the business key field '<name>' has no value`", and a model built with it leaves its derived id unset. Two rows that left a key part empty derived the same id and merged under `ON CONFLICT`. The refusal names the first business-key field, in key order, without a value or a canonical form, so a row with an empty part before a naive `datetime` now names the empty part. A plain `dict` given to the SQLAlchemy repository's `create` or `create_many` is not checked yet. Whitespace is text and still hashed as given; `canonical_form("")` is unchanged. A model whose primary key does not derive is unchanged.

- **model (keys):** a derived field is declared with `ColumnField(derived=...)` only. A field whose `Annotated` metadata carries `Field(derived=...)` is refused at first use (`key_for`, `ModelKeys.verify`, `ModelKeys.derived_key`, a repository) with `InvalidValue` "`<Model>.<field>: declare a derived field with ColumnField(derived=...)`", also when the field is declared with `ColumnField` too. On its own it was derived by `key_for` but left `UNSET` by the constructor; beside a `ColumnField` it was ignored. `Annotated` without `derived=` is unchanged.

- **model (keys):** `KeyMismatch` gains `field`, the derived field that does not hold its value, as its third field: `KeyMismatch(row, expected, field)`. `ModelKeys.verify` reports one per drifted derived field of a row.

- **rest:** the request body limit, the standard error reply and the HTTP error conversion each have one owner, in the framework-neutral `loom.http` package, which imports neither FastAPI, Starlette, `loom.rest` nor `loom.ai`. The body limit and the error reply are internal (`loom.http._asgi`); `HttpErrorMapper` (`loom.http.errors`) is the public conversion. `ErrorField` left `loom.rest.errors`: `from loom.rest.errors import ErrorField` fails. Removed with no alias: `loom.rest.auth.middleware.send_unauthorized(send)`, `loom.ai._transport.read_body_capped(request, max_bytes=)` (the agent and A2A endpoints keep answering `PROMPT_TOO_LARGE` and `-32602`), and the private `send_payload_too_large`, `payload_too_large_message`, `payload_too_large_detail`, `malformed_body_detail`, `malformed_body_error` and `_public_message`. Same status codes, headers and body bytes on every refusal. The `HTTPException` the SQL endpoint raises for a `413` or malformed JSON, and the router for malformed JSON, carries a detail keyed by `ErrorField` (it was plain `str` keys): a custom FastAPI exception handler reading `type(key)` sees the enum, while equality, lookups by text and the JSON body are unchanged.

- **jobs:** the job envelope owns its JSON wire form. Removed from `loom.core.job.envelope`, with no alias: `wire_job_name(qualname)` is `JobEnvelope.wire_name_for(job_type)`; `encode_job_message(job_type, payload=, params=, identity=, trace_id=, task_id=)` is `JobEnvelope.for_job(job_type, delegation=, payload=, params=, trace_id=, task_id=).encode()` (pass `Delegation(identity, None)` for a bare identity); `decode_job_envelope(body)` is `JobEnvelope.from_json(body)`, which also takes bytes; `job_context(trace_id, identity)` is `envelope.act_as_caller()`, and `resumed_delegation` now yields the caller. `loom.celery.constants.TASK_JOB_PREFIX` is gone: import it from `loom.core.job.envelope`. `JobEnvelope` is a `LoomFrozenStruct`. The Celery worker still rebuilds the envelope from its task kwargs in `loom.celery.runner`. Same wire bytes and field names.

- **sql:** the SQL connection rules and role resolution have one owner, `SqlConnectionConfig` (`loom.core.stores.sql.config`). Removed with no alias:
  - `resolve_query_roles(identity, *, connection, roles_bound, allowed_roles, requested_roles)` (`loom.core.stores.sql`) is `SqlConnectionConfig.roles_for_identity(connection, identity, requested)` for a caller whose roles a mechanism binds; work with no binding takes `roles_for_system(connection, requested)`. There is no `roles_bound` switch.
  - `roles_need_identity_binding(allowed_roles, *, mechanism_binds_roles)` is `SqlConnectionConfig.needs_identity_binding(*, mechanism_binds_roles)`; `require_identity_binding(connection, mechanism)` raises the refusal, given the authentication mechanism or `None`.
  - `mounted_sql_endpoints(config)` (`loom.rest.fastapi.sql`) is `SqlConfig.mounted_endpoints()`.
  - `SqlExecutionOptions.limit` is required and is an `int`: the service sends the limit it bounded (`SqlConnectionConfig.effective_limit`), and `ClickHouseSqlExecutor` runs that limit as given. It applied `default_limit` to a missing limit and clamped to `max_limit` again; the `max_result_rows` backstop at `max_limit + 1` stays.

  New: `AuthenticationMechanism` (`loom.core.identity`), the `name` and `provides_roles` of a mechanism; `loom.rest.auth.Authenticator` extends it. On the config: `SqlConnectionConfig.bound_mechanism(mechanism)`, `.effective_limit(requested)`, `.admits_statement(sql)` and `SqlEndpointConfig.is_mounted`.

  What changes:
  - A role requested twice runs once on the path with no caller: `SqlQueryService.execute(..., roles=["a", "a"])` reaches the executor as `("a",)`; it reached it as `("a", "a")`. The identity-bound path already removed repeats.
  - The SQL endpoint resolves the roles before it opens the request's span, so a request it refuses for its roles opens no span. On a single-role connection (empty `allowed_roles`), a body role was refused inside the span, which was recorded with the error.
  - A multi-role connection that no authentication mechanism binds to the caller identity is refused with one `ConfigError` template, `SQL connection '<name>': 'allowed_roles' is not empty but no role is bound to the caller identity (<reason>). Without that binding any authenticated caller could pick any allowlisted role. Either configure a mechanism that provides roles (for JWT: 'app.rest.auth.jwt.roles_claim'), or leave 'allowed_roles' empty and pin a single 'default_role'.`:
    - When a mechanism is configured but provides no roles, `create_app` and `mount_sql_endpoints` both raise it with `<reason>` = `the '<mechanism>' authentication mechanism provides none`. Each had its own text, and `mount_sql_endpoints` never named the mechanism.
    - When no mechanism is configured, `mount_sql_endpoints` raises it with `<reason>` = `no authentication mechanism is configured`. `create_app` does not reach it: its earlier, unchanged refusal of an identity-bound endpoint without authentication comes first (`<subject>: the endpoint requires a verified caller but the application configures no authentication. ...`).
    - Both refusals stay where they were.
  - The role-denial record (`loom.stores.role_authorization_denied`) is logged by the `loom.core.stores.sql.config` logger; it was `loom.core.stores.sql.roles`, a module that no longer exists.

- **stores (sqlalchemy):** a URL that does not fit the store section is a `ConfigError` naming its source in every place loom takes one: `ensure_range_partitions` and `detach_range_partitions` (`target`), `verify` (`url`) and `create_schema` (`migrator_url`) raised the `InvalidValue` of `DatabaseConfig.with_url`. `create_schema` reads the dialect from `DatabaseConfig.backend_name` before connecting, so a URL that is not one (`garbage`) on a store with scoped tables is the dialect `ConfigError` where SQLAlchemy's URL parse error came first. The section at another login's URL is built by one constructor, `StoreSchema.database_at(url, source=...)`, which `StoreSchema.migration_database` and the `loom schema` commands use; `apply_bootstrap`, the partition operations, `verify`, `create_schema` and `loom schema` connect through `connect_store`, as the shipped `env.py` does.

- **stores (sqlalchemy):** the released guard revisions are one object, `GuardRevisions` (`loom.stores.sqlalchemy.rls.guard_manifest`), and `GUARD_REVISIONS` is one of them, not a tuple: iterate `GUARD_REVISIONS.released`, take `GUARD_REVISIONS.latest` instead of `GUARD_REVISIONS[-1]`. The revision check has one synchronous owner, `loom.stores.sqlalchemy.rls.integrity.require_installed_revision(connection, guard, *, minimum=None, revisions=GUARD_REVISIONS)`; async callers enter through `AsyncConnection.run_sync`. The catalogue's read side is a new module, `loom.stores.sqlalchemy.rls.catalog`, so the manifest holds data only. Same statements, messages and error types. Removed or moved, with no alias:
  - `MIN_COMPATIBLE_GUARD_REVISION`, `PARTITION_GUARD_REVISION` and `AUDIT_GUARD_REVISION` are the fields `GUARD_REVISIONS.minimum_compatible`, `.partition_revision` and `.audit_revision`.
  - `pending_revisions(applied)` is `GUARD_REVISIONS.pending(applied)`.
  - `required_guard_revision(audited)` is `GUARD_REVISIONS.required_for(audited)`.
  - `revision_of(functions_digest)` (`rls.integrity`) is `GUARD_REVISIONS.identify(functions_digest)`.
  - `require_revision`, `require_guard_revision` (async) and `require_guard_revision_sync` are `require_installed_revision`; the decision on the catalogue lines is `GuardRevisions.require_functions(lines, guard, *, minimum=None)`.
  - `FUNCTIONS` and `CATALOG_CHECKS` move from `rls.integrity` to `rls.guard_manifest`, with `digest` and `catalog_digest`; the catalogue query `_CATALOG_SQL` is `rls.catalog.CATALOG`, with `catalog_parameters`, `guard_parameters` and `catalog_lines`. `SyncExecutor` lives in `loom.stores.sqlalchemy.scoped_ddl`, beside the guard calls that take it.

  New: `apply_bootstrap(..., revisions=GUARD_REVISIONS)` installs only the revisions given (`GUARD_REVISIONS.as_of(n)` installs an older guard, lowers `minimum_compatible` to `n` when it was above, and raises `InvalidValue` for `n` below 1), and `startup_problems` and `guard_problems` take `revisions=`, and `catalog_problems(lines, guard, revisions=GUARD_REVISIONS)` judges against them.

- **stores (sqlalchemy):** the scoped-table calls to the guard go through two objects of `loom.stores.sqlalchemy.scoped_ddl`: `GuardSearchPath(schema, guard)` puts the guard first (`put_guard_first`, `put_application_first`, the `guard_first(connection)` bracket that restores the application-first path unless a `DBAPIError` aborted the transaction), opens the hatch, prepares the version tables and runs the schema assertion; `GuardTable(schema, name)`, which validates both names when built, protects a table (with a `GuardProtection`, the scope documents and privilege names in the guard's wire format, built and validated by `GuardProtection.from_scoped(scoped)`), unprotects and grants it, and creates, detaches and lists its partitions. Two calls stay direct: the DDL listener opens the hatch with the statement itself when no `GuardSearchPath` is on the connection (outside `create_schema` the guard's name is unknown), and the audit and bootstrap calls (`rls.audit`, `rls.bootstrap`) are not part of this change. Each Alembic guard operation is a `GuardOperation`: it makes its own call (`call_guard(connection, path)`), declares the guard revision it needs (`minimum_revision`), runs with `op.run(operations)`, and registers itself with Alembic when its class is defined. Same statements, transactions, messages and error types. Removed, with no alias:
  - `scope_documents(scoped)` is `GuardProtection.from_scoped(scoped).scopes`.
  - `protect_parameters`, `grant_parameters`, `table_parameters`, `create_partition_parameters`, `detach_partition_parameters`, `create_partition_calls` and `detach_partition_calls` are the methods of `GuardTable`; the readers' and writers' privilege names of an unscoped table are `GuardProtection.group_privilege_names(privileges)`.
  - `run_guard_operation(operations, op)` is `op.run(operations)`.
  - The type aliases `Parameters`, `GuardCall` and `PartitionCall` are gone.

- **stores (sqlalchemy):** the migrator has one rule, `SchemaGuard.require_migrator(connection, *, minimum=None)`, which migrations, `ensure_range_partitions`, `detach_range_partitions` and `create_schema` all apply: the connection acts as the owner inside the application schema, the guard is at a compatible revision (`minimum`, raised to the audit log's revision when the store audits), and both guard event triggers exist and are enabled. `SchemaGuard` moves from `loom.stores.sqlalchemy.migrations.guard` to `loom.stores.sqlalchemy.rls.schema_guard`, with `GUARD_SQLSTATE`, and knows nothing of Alembic. `SchemaGuard.from_store(store, *, purpose)` takes a `GuardPurpose` (`MIGRATIONS`, `PARTITIONS`, `CREATE_SCHEMA`), which its refusal names; `SchemaGuard` also owns "lock the schema, then apply the rule" (`admit(connection, lock_timeout, *, minimum=None)`), the guarded `create_all` (`create_tables(connection, lock_timeout)`) and the audit reconciliation (`reconcile_audited(connection, declared)`, `reconcile_present(connection)`). `GuardRevisions.required_for(*, audited, minimum=None)` is keyword-only and takes the call's own minimum. Removed, with no alias:
  - `reconcile_audited(connection, *, schema, guard, declared)` (`rls.audit`) is `SchemaGuard.reconcile_audited(connection, declared)`. `present_audited(connection, schema, declared)` (`rls.audit`), which returned the declared tables that exist, has no public replacement: `SchemaGuard.reconcile_present(connection)` reads the store's present audited tables and reconciles them in one call. Their statements (`PREPARE_AUDIT_LOG`, `PROTECT_AUDITED`, `UNPROTECT_AUDITED`, `REGISTERED_AUDITED`, `PRESENT_TABLES`, `AUDIT_LOG_EXISTS`) move to `rls.schema_guard`.
  - `PROTECT_SIGNATURE`, `CURRENT_SCHEMA` and `GUARD_FUNCTION` (`rls.schema`) are gone with the check they served.
  - `SchemaGuard.require_matching_registry(connection)` is synchronous; `SchemaGuard.require_matching_registry_at(database)` runs it on a connection of its own, which `check` uses.
  - `SchemaGuard.read_only`, `.alembic_options`, `.guarded_run(session)` and `.close_revision(...)` leave the guard for the Alembic adapter: `RevisionLine.from_store(store, kind, *, read_only)` holds `read_only` (`run_online(database)` no longer takes it), and `StructureLine.guarded_run(guard, session)` and `StructureLine.close_revision(guard, ctx, step, heads, run_args)` replace them; `StructureLine` sets `process_revision_directives`, `on_version_apply` and the guard option itself.

  What changes:
  - One refusal text for a connection that does not land as the owner inside the schema, from all four commands: `the migrator must act as '<owner>' inside schema '<schema>', found '<user>' in '<landed>': run apply_bootstrap`. The partition commands said `partitions are managed by the migrator acting as ...`, and `create_schema` said `the migrator lands in schema ...`.
  - `create_schema` refuses a login that lands in the schema but is not the owner; it checked the schema only, so such a login was refused only when `protect_scoped_table` did not resolve to the guard on its path, and otherwise failed later with a database error.
  - `create_schema` no longer checks that `protect_scoped_table` resolves to the guard on the migrator's own search path: every guard call it makes puts the guard first, so a migrator whose path omits the guard creates the schema. A guarded `create_schema` reads the catalogue three times before creating tables (landing, guard revision, event triggers) where it read four.
  - Migrations and the partition commands refuse a guard whose event triggers are missing or misconfigured (absent, not enabled `ALWAYS`, filtered by tag, or with another owner or handler): `the guard of schema '<schema>' has missing or misconfigured event triggers [...]: run apply_bootstrap again`, as `create_schema` did. One more catalogue query per run.
  - One wording for that problem, `missing or misconfigured`, in the migrator's refusal (`create_schema` said `missing or disabled`) and in the `guard.event_triggers` finding of `verify`, the startup refusal and the bootstrap's final verification (which said `missing or changed`).
  - `create_schema` checks the guard's revision before its event triggers, as migrations and the partition commands do: a guard that is unknown or below the revision the store needs and also misses an event trigger is refused with the revision error; the trigger error came first.
  - An audited structural revision puts the guard first once before its closing assertion: the audit reconciliation already does, so the second `set_config` call is gone. A listener on the migration connection sees one statement fewer per revision; the search path and the transaction are the same.
  - `check` and `create_schema` run their guard statements synchronously inside `run_sync`, so a connection with `stream_results=True` (set, for example, by an `engine_connect` listener) gets their own refusals: `check` the `registry drift ... unexpected [...]` one, `create_schema` the lock, the landing check and the rest of the migrator rule (a login that is not the owner is refused with `the migrator must act as ...`). Both raised `AsyncMethodRequired` from `AsyncConnection.execute()`.
  - The partition commands on a store that audits need the audit log's guard revision: a guard at the partition revision, below the audit revision, is refused with `guard revision pending`; it was admitted and the partition then failed with a database error (`... is not in schema ...`).
  - `create_schema` and the partition commands validate the store's bootstrap declaration as migrations do, so a hand-built `StoreSchema` whose bootstrap names are invalid (for example a role named twice) is refused with `ConfigError` naming `<store path>.schema`. The partition commands validate the whole bootstrap, names and settings (`audit_retention_months`, `scram_iterations`, the version tables), before they read `lock_timeout`: a store with an invalid setting and an invalid `lock_timeout` is refused for the setting, where the timeout was reported. A `StoreSchema` from `StoreSchema.from_config` was already validated.

- **stores:** `build_page_result` is no longer exported from `loom.core.stores.repository` (nor `loom.core.stores.repository.query`), with no alias left behind. Build a page with the named constructor `PageResult.from_page(items, total_count, page_params)`.

- **identity:** `encode_identity` and `decode_identity` (`loom.core.identity.wire`) are gone, with no alias: use `Delegation(identity, None).encoded()` and `Delegation.decoded(payload).caller`.

- **introspection:** a `describe` contributor reference that is malformed, names a module that does not import, or names a missing attribute is refused with one message, `contributor '<ref>' of section '<section>' cannot be resolved: <cause>`; each had its own message. An `AttributeError` raised while the contributor's module imports is now reported the same way, with the cause chained, where it escaped unwrapped. A reference whose target is not callable keeps its own message. The reference is imported by the new `ContributorRef.contributor_callable()`.

- **config:** loom loads an application's configuration in one place, `LoadedConfig.from_sources(*sources, environment=None, resolvers=(), keyed_collections=())`, which `AppConfig` joins in `loom.core.config.application` (both leave `loom.composition.project`; `loom.composition` still exports `AppConfig`). Each source is a file, a cloud URI or a directory standing for its `base.yaml` and the `LOOM_ENV` overlay; sources merge left to right, and no source loads the default config directory. Resolvers are registered as given, so the core imports no AWS code; `create_app`, `bootstrap_worker`, `Project.load`, `loom check`, `ETLRunner`, `StreamingRunner`, `load_kafka_settings` and `StoreSchema.from_config` pass the built-in ones. Renamed or removed, with no alias:
  - `LoadedConfig.from_paths` is gone.
  - `select_config_paths(config_paths, config_dir, environment, caller=...)` is now `select_config_sources(config_paths, config_dir, caller=...)`, which keeps the factories' "config files or config_dir, not both" refusal and returns the sources.
  - `environment_config_paths` is gone: `config_source_paths(source, environment)` is the one path rule.
  - `keyed=` is now `keyed_collections=` on `load_config`, `ConfigContext.from_yaml` and `load_application_config`.
  - `StoreSchema.is_guarded` is gone: `StoreSchema.bootstrap` is set exactly when the store needs the guard.

  What changes:
  - `loom check --deploy` and `loom deploy manifest` take several directories and mix them with files, merged in order; they refused "pass one config directory or YAML files, not both".
  - A directory among the files of `create_app`, `bootstrap_worker` or `Project.load` loads its `base.yaml` and overlay.
  - A `config_dir` that is not an existing directory is refused with `<caller>: config_dir '<path>' is not a directory`; it was `config directory '<path>' has no base.yaml`.
  - `load_kafka_settings` takes config directories, reads the default config directory with no file, and resolves `${secrets:...}`, `${ssm:...}` and `${file:...}` through the built-in resolvers, which it did not register.
  - `StoreSchema.from_config` reads `app` as start-up does (`AppConfig.from_config`), so a missing `app.name` or a declared `app.discovery` is refused with start-up's message.
  - The shipped Alembic `env.py` loads the default config directory only and no longer reads `config.attributes["config_path"]`; pass the loaded schema in `config.attributes[AlembicAttribute.STORE_SCHEMA]` or the files with `-x config=` instead (see the Alembic environment entry below).

- **stores (sqlalchemy):** `load_store_schema(config_path=None, *, store=...)` is replaced by `StoreSchema.from_config(*paths, store=...)` (`loom.stores.sqlalchemy.alembic`), with no alias left behind. It loads the configuration as the application's runtime does: the files or directories given merge left to right, a later one winning (a directory stands for `base.yaml` and the `LOOM_ENV` overlay, as before), and `${secrets:...}`, `${ssm:...}` and `${file:...}` values resolve through the built-in resolvers, which `load_store_schema` did not register. A store declared with `backend: none` in a base file and with `sqlalchemy` in a later overlay now loads. `loom schema bootstrap`, `verify`, `audit drop-expired` and `audit ensure-partitions` take `--config` repeatedly, in merge order; `loom schema init` still takes one file. Replace `load_store_schema(path, store="audit")` with `StoreSchema.from_config(path, store="audit")`, and `load_store_schema()` with `StoreSchema.from_config()`.

- **stores (sqlalchemy):** the shipped Alembic `env.py` is one call, `run_alembic_env(kind=RevisionKind.STRUCTURE)`, and the data directory's `env.py` is `run_alembic_env(kind=RevisionKind.DATA)`; both names import from `loom.stores.sqlalchemy.migrations` (`RevisionKind` lives in `loom.core.stores.migrations`), and `kind` is required. `RevisionLine.from_store(store, kind)` (`loom.stores.sqlalchemy.migrations`) is a store's default line of one kind, a `StructureLine` or a `DataLine`; `run_online(database, *, read_only=False)` runs it through the store's guard with the locks, commits, checks and messages of the old runners. `loom.stores.sqlalchemy.migrations.runners` is deleted, with no alias:
  - `run_migrations` and `run_data_migrations` are gone: `run_alembic_env` runs the lines from `env.py`.
  - `migration_database(config, schema)` is now `StoreSchema.migration_database(config)` (`loom.stores.sqlalchemy.alembic`), same rule and errors; it reads `sqlalchemy.url` once, so a `%%` the URL holds after Alembic's own unescaping is no longer turned into `%`.
  - `include_object_for(names)` is now the method `RevisionLine.include_object`.
  - `DATA_TREE`, `STRUCTURAL_TREE`, `SCRIPT_LOCATION` and `config.attributes["tree"]` are gone: `alembic_config(script_location, url)` no longer infers the kind from a trailing `data`; each `env.py` declares its kind.
  - `READ_ONLY` and `GUARD_SQLSTATE` leave the runners: the `config.attributes` keys are `AlembicAttribute.STORE_SCHEMA` and `AlembicAttribute.READ_ONLY` (`loom.stores.sqlalchemy.alembic`), and `GUARD_SQLSTATE` is in `loom.stores.sqlalchemy.rls.schema_guard`.
  - `config.attributes["application"]` is now `config.attributes[AlembicAttribute.STORE_SCHEMA]`. Without it the environment loads the files named with `-x config=<path>`, repeatable and merged in the order given (`StoreSchema.from_alembic_config(config)`), else the default config directory.
  - The guard operations' refusal now reads `guard operations run only through loom's RevisionLine.run_alembic_env`.

  What changes: a data `env.py` run by the `alembic` command line runs the data line; before, without `alembic_config`'s `tree` attribute, it ran the structural runner and refused every data revision. `check(config, schema)` records *schema* in the configuration, replacing any schema recorded there, so Alembic's comparison, the guard and the registry check all use the caller's schema and its `env.py` no longer reloads the configuration and rescans packages. Offline mode is refused before the configuration loads. A store with no scoped or audited table is refused before connecting. A data run under `check`'s read-only flag takes no lock, as the structure run does. Write `alembic/data/env.py` as the two lines above, and replace `migration_database(config, schema)` with `schema.migration_database(config)`.

- **stores (sqlalchemy):** `create_store_engine` and `SessionManager` refuse an `isolation_level` keyword, and an `execution_options` that sets `isolation_level`, with a `TypeError`; they used to accept them. A store section whose `connect_args` sets `isolation_level` or `autocommit` is refused, as `user` and `password` are. These are the places loom checks; a driver option in the URL query (psycopg's `?autocommit=true`) is outside them. Set the level in the section, `stores.<name>.isolation_level`. An `AUTOCOMMIT` engine is no longer possible through them, so the session manager's `session_settings` check for it is gone.

- **model (scoped tables):** `ScopedTables` (`loom.core.model.scoped`) is a frozen, read-only mapping built from its tables, `ScopedTables(tables)`, still keyed by `(schema, name)` and equal to a plain mapping with the same items; it was an alias of `Mapping[tuple[str | None, str], ScopedTable]`, so code that passed a `dict` where loom takes scoped tables (`DeferredScopedSettings.provider`, the store's `startup_checks`, `startup_problems`, `StoreSchema(scoped=...)`) passes `ScopedTables(...)`. Two tables that share a name are refused with `InvalidValue`, since the guard registers tables by name. It answers what the loose functions answered, which are gone with no alias:
  - `declared_scopes(scoped)` is now the property `scoped.declared_scopes`, and `elevable_scopes(scoped)` (`loom.core.stores.elevation`) the property `scoped.elevable_scopes`.
  - `scoped.names`, `scoped.by_name`, `scoped.names_granting(privilege)` and `scoped.partitioned(name)` replace the name sets and indexes each caller built; `StoreSchema.require_partitioned(model)` is the partition operations' refusal, with the same message.
  - `registered_model_tables(registered, scoped)` is gone: the registry rule belongs to the guard's adapter, `GuardRegistry.drift(scoped) -> RegistryDrift(expected, registered)` (`loom.stores.sqlalchemy.rls.registry`), with `missing` and `extra` and falsy when the two agree. `GuardRegistry.read(connection, *, schema)` is the one reader of a guard's registry; it is synchronous (async callers use `AsyncConnection.run_sync`) and the caller puts the guard first on the search path. `verify` and the migrations' registry check both use them.
  - `loom.core.stores.elevation` no longer re-exports `ScopedTables`; import it from `loom.core.model.scoped`.
  - `loom.stores.sqlalchemy.rls.verify.REGISTERED` moves to `loom.stores.sqlalchemy.rls.registry`.

  What changes: the migrations' registry check (`check`) reads the registry with `verify`'s statement, which joins the guard's `scoped_table` to the catalogue by oid, instead of matching the names the guard's `registered_tables()` returns against partitions found by name; and both checks now count a registered table as a partition only when its parent is in the application schema. So a registered table whose parent lives in another schema is reported by `verify` as `registry` drift (an unexpected table) instead of `partition.registration`, as `check` already did. Messages and findings are otherwise unchanged.

- **testing:** installing loom turns on the `loom_isolation` pytest plugin in every project that runs pytest: test runs drop inherited `AWS_*` variables, `LOOM__*` overrides and the environment and config selectors (`LOOM_ENV`, `LOOM_CONFIG_DIR`, `LOOM_STORAGE_CONFIG_PATH`, `LOOM_ETL_CONFIG`) and `LOOM_DB_PASSWORD_*` passwords, and use fake AWS credentials with no region: a suite that relied on an inherited `AWS_DEFAULT_REGION` gets `NoRegionError` until it declares one with pytest-env. Extend it with the `loom_isolation_prefixes` ini option or pytest-env; turn it off with `-p no:loom_isolation`.

- **testing:** `make` keeps declared defaults; only fields without a default are generated. A field the caller leaves out keeps the model's `default` or `default_factory` (`None` included) on every dataclass, msgspec Struct and `BaseModel`, so `make(PolicySpec, retries=0)` keeps `max_usd=None` and `make(PoolConfig)` keeps every key undeclared; both were generated. On a `BaseModel`, a column left `UNSET` is still generated unless loom or the store fills it: an autoincrement key, a derived key (now derived from the business key), a server default or an on-update value keeps the model's value, and relations and projections stay `UNSET`. A field a registered `SampleFactory` declares still wins over the default. A test that asserted on a generated value of a defaulted field gets the default: pass the value it asserts on. Also:
  - A non-empty mapping passed for a field with a default, when the field is typed as a dataclass or Struct (or an `Optional` of one), builds that field from its values, as a non-empty list of mappings does for a list of them: `make(SqlConnectionConfig, sql_endpoint={"path": "/reports"})` builds the endpoint, where it raised `AttributeError`. For an `Optional` of more than one type (`Node | Leaf | None`), Polyfactory chooses which member the mapping builds, as before. Other mappings, `{}` or one for a type wrapped in `Annotated` included, are not supported.
  - A `BaseModel` column typed `X | UnsetType` with no default is generated as polyfactory generates it, as before: it may come out `UNSET`. Pass the value, or type the column `X`, when a test needs one.
  - A `ClassVar` re-annotation of a column with a default gives the constructor's value, where `make` raised polyfactory's `ParameterException`.
  - A `PostGenerated` callback no longer sees a defaulted field the caller did not give: the model's constructor fills it after the callback runs.
  - `make` is deterministic for every value except one drawn up to the current time and one the model's own `default_factory` produces: a generated `datetime` or `date` can change as the clock advances (a `date` across days, a `datetime` across seconds), as before, and a `default_factory=uuid4` field now gets a new value on each call, where it was generated from the seed; the docs no longer promise identical instances.
  - Values generated after a field that now keeps its default can change: that field no longer draws from the seeded sequence, so later fields draw different values (an `UNSET` column after a defaulted one gets another string). Pass every value a test asserts on.
  - Not supported: column metadata that contradicts across the branches of a `BaseModel` diamond (bare against autoincrement, column against relation); a stateful `default_factory`, which polyfactory calls while reading the fields and the constructor calls again; a constrained bare `list` column (`Annotated[list, msgspec.Meta(min_length=1)]`), which raises under `build` and `coverage()` as before; and a `SampleFactory` subclass that caches `get_model_fields`.

- **environment:** the names of the variables loom reads from the host (`ENVIRONMENT_VARIABLE`, `OVERRIDE_PREFIX`, `CONFIG_DIR_VARIABLE`, `DB_PASSWORD_PREFIX` and the other `*_VARIABLE` constants) move from `loom.core.environment` to `loom.core.environment_variables`, a module that imports nothing outside `typing`, with no alias left behind. Import them from there.

- **rest, prefect (type hints):** `names_query_spec` (`loom.rest.compiler`) and `is_datetime_annotation` (`loom.prefect.flow._signature`) are gone, with no alias: ask the annotation, `Annotation(hint).admits(QuerySpec)` and `Annotation(hint).admits(datetime)` (`loom.core.model.inference`), which also gains `alternatives`, `without(absent)` and `mentions(predicate)`; `admits` looks through `Annotated`, qualifiers and unions, as `admits_none` does.

  What changes: a path parameter whose `execute` annotation is `int | UnsetType` validates as `int`; it validated as `str`. A field typed `AwsClientConfig` inherits from `aws:` now also when its annotation carries `UnsetType` or a `Required`, `NotRequired`, `ReadOnly` or `Final` qualifier (only `None` and `Annotated` were looked through before). A config field typed `UnsetType | list[Dsn | None] | None` now blanks an empty address inside its list; the union's first member that is neither `None` nor `UnsetType` is the one read, where `UnsetType` used to be read and hid the list.

- **use cases (field references):** `FieldRef.resolve(command)` and `FieldRef.is_present(command, fields_set)` replace the private `_predicates` helpers, and a command field is read by `loom.core.expr.eval.resolve_path`, the walk the expression evaluator uses; one operator table evaluates the six comparisons. What changes:
  - A dict-valued command field is read by key, where it raised `AttributeError`: `F(Cmd).meta.items` reads the key `"items"`, and a missing key raises `KeyError`.
  - `resolve` and `is_present` are reserved after a path segment: `F(Cmd).addr.resolve` is the method, while `F(Cmd).resolve` still reaches a top-level field.

- **core (model):** the repr of every Loom struct masks secret-named entries of mapping fields as `***`. `LoomStruct`, `LoomFrozenStruct` and `StrictStruct` share one display, used by `repr` and by rich's `__rich_repr__`: each field goes through `mask_structure`, so a plain `dict` field such as a job payload no longer prints a password, token or API key, at any depth of mappings, lists, tuples and nested Loom structs; a struct outside the Loom family shows its own repr. A container that holds itself shows the cycle as builtins do (`{...}`, `[...]`, `(...)`), and a struct met again inside its own fields as `...`, as msgspec does. A struct with nothing to mask shows exactly as msgspec shows it, and a `Secret`, `Dsn` or `RedactedMap` field as before. What changes for a test that pins a repr: a `Secret` or `Dsn` inside a mapping, list or tuple field shows as the quoted string `'***'` or the quoted masked address. `mask_structure` keeps keys as written and returns a value with nothing to mask as it is, so `repr`, `str` and `format` of a `RedactedMap` and `dump_config` keep a non-string key such as `{1: 'http'}`, where they showed `{'1': 'http'}`.

- **Prefect:** `backfill_flow` and `maintenance_flow` refuse a YAML that sets `retry` or `run_key_field` with a `ConfigError`, and so does one that inherits either through `includes`; both kinds of flow ignored them without a word. Remove the key from the YAML of such a flow.

## ✨ Features

- **ETL:** `loom.etl.schema` exports `TimeUnit`, the units `DatetimeType` and `DurationType`
  accept (`"ns"`, `"us"`, `"ms"`).

- **ETL:** `DeploymentRunCoordinator` (`loom.etl.deployment`) runs a deployment from any
  launcher, such as a Lambda or an ECS task. It takes a `DeploymentRunRequest`, resolves its
  placeholders, continues a run that failed and returns a `DeploymentRunResult`. The Prefect
  flows run through it.

- **core:** `loom.core.uuid7.uuid7()` returns a UUIDv7, whose values sort by the
  millisecond they were created. Python has its own only from 3.14.

- **ETL maintenance:** `MaintainTable` and `MaintainSchema` declare
  `checkpoint()`, which writes a checkpoint of the table's log at its current
  version, and `clean_log()`, which deletes the log entries older than
  `delta.logRetentionDuration` (30 days by default) that a checkpoint covers.
  delta-rs checkpoints on its own only every `delta.checkpointInterval`
  commits, and deletes expired entries only when a commit lands, so a table
  nobody writes to any more kept its old log. `clean_log()` before
  `checkpoint()` raises `InvalidValue`, and so does a `MaintenanceSpec` built
  directly with that order or with both compact and Z-Order; a table with
  `delta.enableExpiredLogCleanup = false` keeps its log. The config-driven
  block takes `maintenance.checkpoint` and `maintenance.clean_log` and runs
  them last, in that order. Each logs `loom.etl.table_checkpointed`,
  `loom.etl.table_log_cleaned` or `loom.etl.table_log_cleanup_disabled` with
  the table's URI and version. `CheckpointSpec`, `CleanLogSpec`, `LogResult`
  and `OpResult` are exported from `loom.etl.maintenance`.

- **repository:** `create_many(on_conflict=OnConflict.IGNORE_BUSINESS_KEY)`
  inserts each row unless a row with the same `__business_key__` is stored or
  came earlier in the batch, which is skipped; only the inserted rows come
  back, in input order. A primary key that exists under another business key
  raises `Conflict` and nothing is written. SQLAlchemy writes `INSERT ... ON
  CONFLICT (<business key>) DO NOTHING` on PostgreSQL and SQLite; the
  in-memory repository applies the same rule. A model without a business key,
  and DynamoDB and Mongo, which do not enforce one, refuse it with
  `UnsupportedQuery` before any write. `IGNORE` still skips by primary key
  only.
- **serverless:** The `runtime` of a service of `services` declares, beside its
  `kind`, `memory_mb` (128–10240), `timeout_s` (1–1800), `architecture`
  (`arm64`, `x86_64`), `ephemeral_storage_mb` (512–10240) and
  `log_retention_days` (a retention CloudWatch Logs accepts).
  `services.defaults.lambda` completes what a service leaves out;
  `ServicesConfig.declared_in` returns the services with it applied. A queue a
  service consumes that declares no `visibility_timeout_s` takes six times
  the service's `timeout_s` plus its `batching_window_s`; one declared under
  the `timeout_s` is refused by `loom check --deploy` and `loom deploy
  manifest`, as Lambda refuses the mapping. `ServicesConfig.consumed_queues`
  gives the queues as the services consume them. The manifest lists the
  five settings of each service under its `runtime`, with `null` for undeclared
  settings.
- **jobs:** An entry of `sqs.queues` declares what its deployment creates:
  `visibility_timeout_s` (0–43200), `message_retention_s` (60–1209600) and,
  on an `abandoned: dead_letter` queue, `max_receive_count` (1–1000) and
  `dead_letter_retention_s` (60–1209600). `sqs.queue_defaults` completes
  what a queue leaves out; a `discard` queue takes no dead-letter attribute
  from it. A dead-letter attribute written on a `discard` queue is refused.
  The retention comparison refuses `dead_letter_retention_s` only when
  it is below `message_retention_s` on a standard queue. FIFO queues are
  exempt from that comparison. `QueueConfig.declared_in` reads the
  queues as written; `SQSConfig.load` applies the same defaults and checks.
  `loom deploy manifest` lists the four attributes of each queue, `null` when
  undeclared. The consuming function still reads the `RedrivePolicy` in AWS.
- **core:** A `ConfiguredInstaller` section that is absent or `null` decodes as an empty
  mapping, so it may be left out when every field of `settings_type` has a default; a required
  field still fails at start-up and in `loom check`, naming the field.
- **rest:** `loom.rest.W002` warns that a served route answers without credentials and changes
  state (`POST`, `PUT`, `PATCH`, `DELETE`): at `loom check`, every served API's routes; at a
  deployed start-up, the routes the starting process serves.
- **checks:** A check set can name a preparer, `CheckSet(prepare=...)`, which reads once per
  run what its checks ask for with `CheckRun.prepared_for(set)`. A process that already read
  it hands it over as `CheckScope(prepared={set: ...})`, so it is not read twice. Every
  preparation runs before any check is called, and a refused one is raised at once.
  `CheckRun.scan` and `CheckRun.discovered` give a preparer the root's scan of `app.packages`;
  `CheckScope.http_triggers(config)` gives the trigger of each http function as written.
- **rest:** `RestRoutes.selection()` selects the served routes without refusing an application
  that discovers nothing; `RouteSelection.public_writes` lists the public routes that change
  state; `RestRoutes.named_interface()` resolves the interface an http function names.

- **http:** `loom.http.fastapi.app.create_app` takes `installed=`, the entry points
  plugins and discovery resolve from, as `loom.composition.create_app` does.
- **rest:** an interface can be a template. A class that leaves the model as a
  type variable (`class CrudTemplate(RestInterface[T])`) holds what its
  specialisations share (`auto`, `requires_roles`, written routes) and is never
  served, even when it declares a prefix and routes. A specialisation
  (`class Orders(CrudTemplate[Order])`), a subclass of one, and one reached
  through a second template (`Template2(CrudTemplate[U])`) read their model
  through the chain and generate its CRUD. Among several bases, the first that
  names a model wins, also over a base that leaves it as a type variable.
  `RestInterface.is_template` tells the two apart: it is
  true while the model is still a type variable. A second-level template
  subscripts the first (`class Narrow(CrudTemplate[U])`); a class that inherits
  from a template without subscripting it (`class Orders(CrudTemplate)`) is
  refused at start-up: `Orders inherits from the template CrudTemplate without
  naming its model: write CrudTemplate[Model]`. An interface with no type
  parameter (`class Health(RestInterface)`) is not a template. Before, the
  specialisation found no model, and a template that wrote no route was itself
  refused at start-up.
- **http:** the agent endpoints read one body, `AgentRunRequest`, for `/run` and
  `/stream`, and one total table, `RUN_ERROR_STATUS`, gives the HTTP status each
  run-error code answers with. The statuses are unchanged; the
  deliberate `500`s are now listed in it.
- **etl:** `ETLRunner` loads the ETL engine once per runner from the root's
  `installed` entry points and uses it for backends, lineage, and client commands.
  A duplicate-engine warning is logged once per runner.

- **lambda:** each route of an http function in the deploy manifest carries
  `public`, the value of its declaration (`{"method": "GET", "path": "/orders/", "public": true}`),
  so an API Gateway authorizer can skip it. Version 3 includes this field.

- **rest:** A route declares that it is served without credentials:
  `RestRoute(..., public=True)`, and an auto-CRUD interface names its public
  operations, `public = ("list", "get")`. YAML mirrors both
  (`app.rest.interfaces.<name>.public: [list, get]` and `public: true` on a
  route). There is no interface-wide switch: a later addition to `include` is
  never published by accident. Refused at start-up:
  - `public` naming an operation the interface does not generate (outside
    `include`, unknown, or a `/{id}` operation over a composite key), or
    `public` on an interface that generates no CRUD route;
  - a public route that requires roles, itself or through its interface:
    ```
    Products: route (GET, '/{id}') is public and requires roles ('admin',);
    a public route has no caller to hold a role
    ```
  - a public route whose use case's `execute` declares `Caller()`:
    ```
    Products: route (GET, '/{id}') is public but ListMine.execute declares
    Caller(); a public route has no caller
    ```
  `Agent()`, `Mcp()` and `Input()` stay accepted on a public route; the handle
  runs as the anonymous caller. Not detected: `Caller()` taken by a constructor
  (of the use case or of a dependency) and `current_identity()` read in a body;
  both fail closed at run time. `ExecuteSignature.declares_caller` says whether
  `execute` declares `Caller()`.

- **plugins:** `InstalledEntryPoints` (`loom.core.plugins.entrypoints`) holds a
  set of entry points grouped once and resolves plugins from it with the loader's
  policy: `select`, `load`, `names` and `in_group`. `InstalledEntryPoints.read()`
  reads the installed distributions; `with_entries(...)` returns a copy where an
  entry with the same group and name replaces the held one in its place. An
  object built by hand is the whole set. `select_entry_point`, `load_entry_point`
  and `registered_names` delegate to it and behave as before.

- **composition:** the entry points take an optional `installed`, the
  `InstalledEntryPoints` plugins resolve from: `loom.composition.create_app`,
  `Project.load`, `CheckedProject.load`, `loom.celery.auto.create_app`,
  `bootstrap_worker`, `HttpTestHarness.build_app`, `LambdaTestClient` and
  `LambdaWorker` (through their options), `ETLRunner.from_config`,
  `from_yaml`, `from_spark` and `from_dict`, the Bytewax
  `StreamingRunner.from_context`, `from_yaml`, `from_dict` and `run`, and
  `run_deploy_checks`. Omitted, each call of a root reads the environment once;
  check sets are no longer cached for the process, so pass the same `installed`
  to reuse one read. `Project.load` reads after `app.code_path` joins
  `sys.path`; a caller passing `installed` read it before that directory was
  there, so entry points registered only in the code path are not in it. The deploy
  checks read their check sets from it, so
  `create_app(path, runtime=..., installed=InstalledEntryPoints.read().with_entries(entry))`
  adds a check set without installing a distribution. Engines
  still read the environment. A Prefect flow run reads the environment once and shares it between
  its slices.

- **stores:** `load_database_config(ctx, store)`, `StoreSchema.from_config(*paths)`
  (the Alembic entry) and the streaming `compile_flow(flow, config=...)` take an
  optional `installed`, the `InstalledEntryPoints` the store plugins resolve from;
  omitted, each call reads the environment, so a process that calls one repeatedly (a
  warm Lambda) reads once and passes it. `HttpTestHarness.build_app(installed=...)`
  and every root that already took `installed` now resolve their store plugins from
  it, so `installed.with_entries(entry)` adds a store plugin without installing a
  distribution. `StoreSchema.from_config` reads after `app.code_path` joins
  `sys.path`. Engines still read the environment.
- **discovery:** `Project.discovered` and `StoreSchema.from_config` scan the
  `app.entry_points` groups of their `installed`, so `installed.with_entries(entry)`
  adds a scanned module without installing a distribution, and a configuration that
  declares `app.entry_points` no longer reads the environment once per group.
- **checks:** `CompositionCheck` (`loom.core.checks`) is a check of one
  configuration path that needs more than the configuration, such as the installed
  entry points. `EmptyEntryPointGroups(config, installed).as_check()` supplies the
  discovery warning. `run_deploy_checks(..., composition=...)` and
  `enforce_deploy_checks(..., composition=...)`
  run each as a one-check set: the check scope decides whether its path is checked
  or skipped, a silenced id does not run, and a local environment runs none.

- **ai:** `await AgentHost.probe_health()` probes every agent once and records the
  answers that `health(name)` returns, as one pass of the background probe does;
  an agent whose probe raises is recorded as `unavailable`. The background probe
  now runs it every `health_cache_ttl_ms`, and `health` still only reads what was
  recorded. On a host that was not entered it raises `InvalidUse`.
- `loom deploy verify [--service NAME]` loads the project as a service does and
  composes each service of `services`, resolving the placeholders it reads,
  and serves nothing; it exits 1 with `services.<name> cannot be composed:
  <error>` for the first service that does not compose.
- **REST:** `app.rest.middleware` declares ordered ASGI middleware classes
  for FastAPI and Lambda HTTP. The first entry wraps the others, inside
  authentication. Invalid references fail at composition.

- **REST:** FastAPI and Lambda read `app.rest.defaults` for pagination mode,
  pagination override, default profile, allowed profiles and maximum page size.
  Route settings take precedence over interface settings and then global
  defaults. Both adapters clamp omitted and excessive limits to the configured
  ceiling, and FastAPI advertises the same limit and effective default in
  OpenAPI. Startup rejects any effective cursor route without a configured
  codec. A route declaring offset can serve without a codec.
- **model:** `Real` (`loom.core.model`, `ColumnKind.REAL`) declares a single-precision floating column, portable across SQL dialects (SQL `REAL`) and stored in the lake as Float32. It also serves as an array item: `Postgres.ARRAY(Real)` compiles to `real[]`.
- **model (keys):** a `str` field other than the primary key may declare `derived=KeyHash...` beside a derived single primary key: it is filled from the same `__business_key__` with its own formula, by the model when it is built and by every repository at create given a struct (a plain `dict` given to the SQLAlchemy repository's `create` or `create_many` is written as given); a supplied value that does not match is refused ("`<Model>.<field> is derived from (<fields>) with <formula>; the value given does not match the derived one`", violation "`does not match the derived value`"), an update that writes it is refused (violation "`is derived from the business key`"), and `ModelKeys.verify` reports it when it drifted. `DerivedKey.companions` lists those fields as `DerivedField(name, key_hash)` (`loom.core.model`). A derived field beside it follows the id's rules: `str`, outside its own business key. The auto-CRUD create and update inputs leave it out, as they leave out the id.
- **stores (sqlalchemy):** `stores.<name>.isolation_level` pins the transaction isolation of every connection of a relational store: one of `SERIALIZABLE`, `REPEATABLE READ`, `READ COMMITTED` or `READ UNCOMMITTED` (`IsolationLevel`, `loom.core.stores.database`), spelt as SQLAlchemy spells them; any other value, `AUTOCOMMIT` included since a store session is transactional, is a `ConfigError` naming the key, and an `InvalidValue` when `DatabaseConfig` is built directly. `create_store_engine` passes it to the engine. `with_url` keeps it, so migrations and admin tools connect at the section's level. A dialect may support fewer levels (SQLite: `READ UNCOMMITTED` and `SERIALIZABLE` only); another one fails at the first connection. The Postgres store-section integration tests (`test_store_section.py`) are now marked `integration`, so CI's Postgres lane runs the `read_timeout` test too.
- **stores (sqlalchemy):** `create_store_engine(config, **engine_kwargs)` (`loom.stores.sqlalchemy`) creates the async engine of a relational store section, as SQLAlchemy's `engine_from_config` does for a mapping: `username` and `password` win over the URL's credentials, the driver's `connect()` takes `config.client_options()` (`connect_args` plus the standard timeouts) and the engine takes `echo` and `hide_parameters`; a caller's `connect_args` is refused with a `TypeError`. It is the one place loom creates an async engine and reveals a store's secrets: the session manager, the shipped `env.py`, `check`, `create_schema`, `verify`, `apply_bootstrap`, the partition operations and `loom schema` all go through it. `DatabaseConfig.with_url(url)` is the same section at another database login's URL, its `username` and `password` cleared, for the migrator, the verifier or the superuser. `StoreSchema.migration_database(config)` (`loom.stores.sqlalchemy.alembic`) is the section at the Alembic configuration's `sqlalchemy.url`, a `ConfigError` naming the option when it is missing; the shipped `env.py` and `check` connect through it, and an `env.py` of your own can too. An invalid `LOOM_MIGRATOR_URL`, `LOOM_SUPERUSER_URL` or `LOOM_VERIFY_URL` is a `ConfigError` naming the variable. `connect_store(config)` (`loom.stores.sqlalchemy.engine`) opens one connection through an engine of its own, with a `NullPool`, and disposes of it on exit, and `sqlstate_of(exc)` (`loom.stores.sqlalchemy.integrity`) reads the SQLSTATE a driver error reports.
- **model (indexes):** a model declares partial non-unique indexes with `__partial_indexes__ = {rule: (columns, where)}`, the shape of `__partial_unique__`: one `CREATE INDEX ix_<table>_<rule> ON <table> (columns) WHERE <where>` per rule, which Alembic's autogenerate creates and `check` then reports as no drift. The rule, the columns and the predicate are checked as in `__partial_unique__`; the predicate is literal SQL from the model, and loom checks only that it is non-empty. Alembic does not compare the `WHERE` of an existing index, so changing a predicate takes a hand-written revision. `declared_partial_indexes(cls)` (`loom.core.model`) reads the declaration.

- **logging (names):** the log names loom declares are published in `docs/reference/log-contract.txt`, one `event` or `key` (with its `ValueKind`) per line, generated by `uv run poe log-contract`; from 12.0 they only grow, and a test fails when a listed name is no longer declared or a declared one is not listed.

- **testing:** `RecordingRepository(inner, fails_with=None)` (`loom.testing`) wraps any repository and records each call of the repository port in order as a `RepositoryCall(method, arguments)`, the arguments by parameter name with defaults included and the rows of `create_many` copied into a tuple at the call. With `fails_with` every call raises that error after it is recorded and is not forwarded, so a test asserts that nothing was sent, which rows were sent in which order, or how many times its caller retried, and drives a `Conflict`, an `UnsupportedQuery` or a store outage without a repository double of its own. It declares every capability of `RepoFor` and forwards each call to the wrapped repository's method of the same name.

- **observability:** an application declares its own execution observers in `observability.execution_observers`, a list of `module:Class` references per environment. Each class has `on_event(event: ExecutionEvent)`, is built with no arguments and receives every execution event after the observers loom builds, including `JOB_FAILED` and `JOB_ABANDONED` with its `AbandonReason`, on every transport. One fan-out delivers to all of them and logs and skips an observer that raises. A malformed entry, an unimportable module or class, or a class without `on_event` is a `ConfigError` naming the entry, at start-up and in `loom check --deploy`. See "React to job outcomes in your application" in the Celery guide.

- **jobs:** a delayed inline job that is lost reaches the execution observers as `JOB_ABANDONED`. `AbandonReason` gains `SHUTDOWN` (cancelled when the process stopped, in `cancel` mode or when the `wait` timeout expired) and `STEP_CRASHED` (a delayed step raised outside the settle path). `AsyncioJobTimer` and `ManualTimer` take an optional `execution_observer`; composition passes the kernel's, and the `JobTimer` protocol is unchanged. Each lost job is one `ERROR` record `Job abandoned` with `loom.reason` (new `LogField.REASON`), replacing the `Delayed jobs lost at shutdown` warning and the `Delayed job step failed` record. `loom_job_events_total` counts the new reasons.

- **discovery:** a group of `app.entry_points` can be declared optional: each item is a string (required, as before) or `{group: <name>, optional: true}`. An empty optional group gives no `loom.discovery.W001`, so silencing it no longer hides a typo in another group; an empty required group still warns, and an optional group with installed entry points is scanned. The item is decoded once into `EntryPointGroup` (`loom.core.config.entry_points`), which `AppConfig.entry_points`, `PackageScanner(entry_points=...)`, the W001 check and `loom check` share; a key other than `group` and `optional` is a `ConfigError` naming it. `PackageScanner` takes `EntryPointGroup` items instead of strings.

- **cache:** `CacheGateway.take(key, type=...)` returns a stored value and
  deletes its key, so that of several concurrent calls one gets the value and
  the rest get `None`: the read for single-use entries such as a refresh token
  or an authorization code. On Redis it is one `GETDEL` (Redis 6.2 or later),
  atomic across processes; on any other backend it is a read followed by a
  delete, and only the caller whose delete removed the key keeps the value.
  `type=` converts as in `get_value`.

## Changed

- **AI:** `AiConfig.endpoint_keys()` yields the configuration keys that would
  expose agents over HTTP or A2A.
- **Lambda:** The `loom.serverless.aws.lambda_.handler` logger now emits the
  ignored agent endpoint warning.

- **discovery:** Findings and start-up warnings from multiple `app.entry_points` check sets follow installed order, so `loom.discovery.W001` can precede another finding for that path.
- **docs:** Document Lambda database connection pooling, session scope, and concurrency limits.
- **lambda:** Lambda HTTP uses the shared FastAPI REST mount and request stack through Mangum. OpenAPI and documentation endpoints remain unserved.

- **ai:** The provider can start as soon as the stream context is entered. The
  output hook runs when the run reaches its final event, even if the consumer
  leaves before reading it.

- **http:** The names that cross modules in `loom.http.fastapi` and
  `loom.http.auth` drop their leading underscore and say what they hold; those
  in the internal modules of `loom.http.fastapi` stay internal. Behaviour and config keys
  are unchanged; the Prometheus scrape path still comes from
  `observability.prometheus.config.path`.
  - `_AuthWiring` → `ResolvedAuth` (`loom.http.fastapi._auth.wiring`);
  - `_RestConfig` → `RestConfig` and `_RestMetrics` → `PrometheusMetrics`
    (`loom.http.fastapi.runtime`), with `PrometheusMetrics.path` →
    `scrape_path`, `build_execution_observer` → `execution_observer` and
    `build_pool_metrics` → `pool_metrics`;
  - `_RestAuthConfig` → `RestAuthConfig` (`loom.http.auth.config`);
  - `_ResolvedRoute` → `RouteBinding` and `_RouteHandler` → `RouteHandler`
    (`loom.http.fastapi._rest.router`);
  - `RestConfig.documentation_paths` → `default_auth_exclusions`.

- **REST:** Route compilation resolves pagination, profiles, roles, and query
  fields in one place. Route keys own the labels used in compiler diagnostics.

- SQLAlchemy orders supported bulk creates with ordered insertmanyvalues.
  Supplied-key conflict skipping correlates returned keys within each VALUES
  chunk. SQLite is intended for development and tests. SQLAlchemy may issue
  one INSERT per row on SQLite autoincrement tables, even with supplied IDs.

- **rest:** a Lambda function no longer reports REST compilation errors at startup for an
  interface it does not serve. The function serving that interface reports its compilation errors;
  an interface no function serves is not compiled. `RouteSources.python` leaves out the interfaces
  also given in `unserved`.

## 🐛 Fixes

- **ETL:** ClickHouse source reads bind predicate values as server-side parameters and quote
  predicate column identifiers. Strings containing backslashes and quotes are passed as data.
- **Streaming:** a `ContextSupplier` that returns the wrong kind of context manager for its node
  (an async one under `With`, a sync one under `WithAsync`) in batch scope is refused with
  `TypeError` when a batch opens, after the contexts already entered are exited. Before, it raised
  `AttributeError`.

- **Core, AI, stores:** a `functools.partial` or a callable instance no longer raises `AttributeError` where loom reads a name. `qualified_name` names a partial without a qualified name of its own by the function it wraps and any other callable without one by its class, and takes a keyword-only `separator`. `@transactional` logs the callable's `__name__`, or the last part of that qualified name. The AI plan fingerprint refuses an output check that is a partial, or a callable without a qualified name of its own, with `InvalidType`, since two such checks would share one fingerprint; declare the check as a module-level function. Names and fingerprints of functions, methods, classes and generic aliases are unchanged.

- **Core (security):** a payload sets only a command's input fields. A key that names an `Internal` or `Computed` field, by its Python or its wire name, is treated like an unknown key: ignored, or refused with `422 boundary_validation` and the violation ``(key, "Object contains unknown field `key`")`` when the command sets `forbid_unknown_fields=True`. It is never in `fields_set`. Before, any caller of `from_payload` (REST, AI tool calls, Lambda, jobs, Celery) could set such a field, for example a `tenant_id` that `execute` trusts. A job or invoker payload that carries an internal value now loses it; a `Compute` step sets it. AI output hooks and conversation loaders are no longer fed internal or calculated names, and `UseCaseTest.with_command` sends only input fields. An internal or calculated field with a `default_factory` keeps its factory value instead of becoming `None`.

- **Stores, streaming:** an address read with `${secrets:<name>}` reaches its driver. A relational store whose `url` is a secret used to fail to open with `ArgumentError: Could not parse SQLAlchemy URL`, since the plugin and the session manager parsed the masked text to find the backend and the pool class; they now ask the section's `backend_name` and `StoreEngine.default_pool_class()`. An `IntoTable` Delta `uri`, a Delta `storage_options` value and an inline SQLAlchemy `url` held as secrets used to become `***`, and a ClickHouse sink skipped its engine check on a store whose `url` is a secret. `Dsn.from_section` reads the address a resolved section holds, keeping a secret a reference.

- **Prefect:** a flow YAML whose `environments` is not a mapping, even an empty list or `false`, raises a `ConfigError` that says so; a non-empty one used to fail with an `AttributeError`. An environment whose settings are neither a mapping nor null raises one too; it used to be skipped without a word.

- **Prefect:** in a backfill or a maintenance flow, a parameter called `run_key` is an ordinary parameter; it no longer names the flow run.

- **ETL:** `import loom.etl.runner` no longer needs `fsspec`; it is loaded only when a run reads or writes temp data, so a launcher installed without an engine extra can import the runner.
- **Prefect:** an `etl_flow` runs its pending steps in one `ETLRunner.run` call
  instead of one per process. A process can now read an `IntoTemp` written by an
  earlier process; it used to fail with "Intermediate not found". Processes declared
  in parallel now run in parallel, `pipeline_runs` gets one row per attempt, and the
  Prefect UI shows a task run per step but no longer one per process. Prefect's
  default task retries no longer apply to a process: a failure goes straight to the
  retries of the flow. Pipeline observers get one span per attempt, and buffered
  observers flush when the attempt ends instead of after each process.

- Declared and sample-inferred integer, float, boolean, date,
  datetime and time columns from MongoDB and DynamoDB convert each normalized
  value independently with msgspec's lax conversion. Refusals become null.
  Both read summaries report the refusal count in `loom.etl.refused_values`.
  Each flagged row reports the refused column paths and Python types, up to
  the existing row and note caps. Driver normalization and msgspec can round
  numeric inputs before the column conversion checks their representation.

- **ETL:** A typo in a `params.x` reference in a MongoDB or DynamoDB
  `where()` filter or inside an `isin([...])` list now fails during compilation.

- **etl:** Parallel DynamoDB scans share one raw-row budget across segments
  and cap each request's page size before reading. If segment startup fails,
  the scan stops and joins the workers it already started.

- **etl:** Steps reading from `FromMongo` or `FromDynamoDB` now get the correct rows
  when they apply a Polars filter, including a step filter after a row limit
  (`head(n).filter(...)`). The scan applies the filter to the requested raw rows
  before selecting columns. A zero-row MongoDB scan request returns no rows
  without opening a cursor.

- **ai:** An A2A delegation returns the remote answer from message parts or
  completed task artifacts, including both text and data in order. A data
  object with only a `result` key yields that value. Strings are returned
  directly and other data is compact JSON with SDK numbers, such as `7.0`.

- **discovery:** `app.packages` entries compiled into a module (Nuitka `--mode=module`)
  are scanned: when their `__path__` holds no directory, the package loader's `iter_modules`
  lists their modules and subpackages.
- **http:** After a five-second stalled SSE frame send, the server closes the
  connection as a client disconnect. Agent and A2A streams release their run
  slot and preserve the hook outcome.
- **sqlalchemy:** Close the store's pooled connections when its startup check fails, including on in-memory SQLite.
- **sqlalchemy:** Close the store's pooled connections when its startup check fails,
  including on in-memory SQLite. Disposal continues through subsequent cancellation
  and preserves the original startup error. If disposal fails without another
  cancellation, its error is attached as a note.
- **ai:** A run deadline never cancels the run twice. A stalled unwind after
  a deadline is bounded and logged as `loom.ai.run_abandoned_at_bound`.
- **ai:** Each streamed agent run executes in its own task. Leaving before the
  terminal event cancels production once. After a terminal event, engine cleanup
  continues without cancellation. The host gives cleanup the tool timeout plus two
  grace periods, logs abandonment if it outlasts the bound, and releases the slot.
  It also logs run failures the consumer left without retrieving.

- **ai:** an agent's output hook and conversation loader keep running when their
  consumer is cancelled again while they run. A client that disconnects is
  cancelled at every checkpoint, which used to cut the step at the second
  cancellation.
  - The output hook now commits once however many times the consumer is
    cancelled, instead of rolling back at the second cancellation.
  - A conversation loader now completes when the run is abandoned.
  - Each step is still cut at `tool_timeout_ms`, and a step cut at that bound is
    waited on for its grace period before the consumer's cancellation
    propagates.
  - The consumer always receives its first cancellation.

- **REST testing:** Building an app with `HttpTestHarness` preserves the log
  runtime on the supplied `Observability` instance.

- **FastAPI:** The OpenAPI `pagination` query parameter lists only the
  effective mode when a route disallows pagination overrides.

- A DynamoDB write interrupted by caller cancellation settles as `Uncertain`.
  The original cancellation explains that the write may still land.

- SQL bulk returns follow input order and omit skipped rows. A fallback SELECT refreshes values already in the identity map.
  SQL RETURNING reflects the insert statement's result. Changes made by
  AFTER INSERT triggers are outside that readback contract.
- SQL and Mongo session teardown waits through repeated cancellation within
  one deadline. A close timeout is attached to an existing body error.
- Repositories assemble mutation events only when their invocation collects them.

- **Mongo:** A transactional unit of work cancelled while its transaction starts
  ends its session. The unit of work holds the session before
  `start_transaction`, so the close the coordinator runs on a failed or
  cancelled `begin` ends it; before, a `CancelledError` there left the session
  open with no owner.

- **rest:** a Lambda function serving generated CRUD routes on DynamoDB can start when another
  function serves a sibling interface over the same model, including a hand-declared generated list route.

- **prometheus:** `http_requests_total` and `http_request_duration_seconds` carry the path the matched
  route declares, instead of `path_template="__unmatched__"` on every series; a request that reaches no
  route, or a plain Starlette one such as `/docs`, keeps `__unmatched__`. Dashboards and alerts that
  use it to select all traffic must change. The prefix of a mounted application or of
  `include_router(prefix=...)` may be missing (#617).
- **logger:** a record logged with `exc_info=False` is written; every format raised `TypeError` and
  lost it.
- **command:** `CommandFields` takes a read-only snapshot even when constructed directly.
- **stores (record):** a struct field typed `list[int | UnsetType]` is no longer treated as able to hold `UNSET`: only a field whose own annotation, through `Annotated` and unions, admits `UnsetType` has its `UNSET` value left out of a created row.
- **stores (errors):** a store that translates a driver error raises loom's error without chaining it (`from None`), so no traceback, OpenTelemetry `exception.stacktrace` or log stack repeats the statement, the bound parameters or Postgres' `DETAIL` with the failing row: the SQLAlchemy integrity translation, the Mongo and DynamoDB duplicate-key `Conflict` and ClickHouse's `SqlExecutionError`. Only those are unchained: a connectivity failure (ClickHouse's transport `SystemError`, a `CommitUncertain`) keeps its cause. The SQLAlchemy `Conflict` names the constraint (or, for a not-null violation, the column) for asyncpg as for psycopg, and nothing when the driver names none: `A referenced entity does not exist (<name>).`, `A record with these values already exists (<name>).`, `A required field is missing (<column>).` (it was `Field '<column>' is required.`, and `Field 'unknown' is required.` without one) and `Value violates check constraint (<name>).`. A foreign-key `Conflict` no longer appends Postgres' `DETAIL` (it named the missing key's value). SQLite violations are read from `sqlite3`'s result code (`sqlite_errorname`), not from its message, so a SQLite `Conflict` names no column or constraint (a rowid clash is a unique violation). An unclassified violation is a `SystemError` naming its SQLSTATE, table, column, constraint, driver class and SQLite result code. A Mongo and DynamoDB duplicate names the fields, not their values: the id field for a repeated key (`Article with the same id already exists.`, it was `with id=7`), the index fields for a Mongo secondary unique index (`Article with the same title already exists.`), on `create`, `create_many` and `update`. Mongo reads the fields from the server's `keyPattern`, else the names of its `keyValue`; a duplicate it cannot name is `<Model> with the same values already exists.`, and `create_many(on_conflict=IGNORE)` skips only a duplicate the server reports on the id, raising that `Conflict` for any other. Mongo `update` raised the driver's `DuplicateKeyError`, with the duplicate value, for a secondary unique index; it raises that `Conflict` now. Code that read `__cause__` of these errors finds `None`.
- **stores (sqlalchemy):** an `IntegrityError` is translated where a session's statements run, not per repository method: in `SessionManager.operation_session` (the session of every repository operation, `@with_session_scope` method and raw-SQL block, joined or of its own), before its `OPERATION_SESSION_ROLLED_BACK` record is logged, and in `SQLAlchemyUnitOfWork.flush` and `commit`. So a custom write (`@with_session_scope(write=True)` or `session.execute(insert(...))`) and a constraint refused at flush or commit (a deferred one) is a `Conflict` (or the integrity `SystemError`) instead of SQLAlchemy's `IntegrityError`, and loom's rollback record carries that error, not the driver's statement, parameters or `DETAIL`. A session handed in with `session=` is translated the same way, so a repository method raises the same error whoever opened its session. `handle_integrity_errors` is now `translate_integrity_errors()`, a context manager that also decorates an async function, and `classify_integrity_error` is gone: it is the only entry point. A commit whose connection was invalidated is a `CommitUncertain` even when the driver reported it as an `IntegrityError`. Any other driver error is raised as before.
- **model (keys):** a supplied id that does not match the one a business key derives is refused without repeating either id: the violation reads `does not match the derived id`.
- **prefect (logs):** the log bridge is a subclass of Prefect's `APILogHandler`, attached to the `loom` logger for the whole flow body by `assemble_flow` (`log_bridge`), so only loom's records reach the Prefect UI. It gives each record its flow run (held by the handler) and the active task run, and writes the event, its logfmt fields and the stack (`RecordFields.body`, shared with the text format): Prefect batches, sizes and sends it. Loom's own queue, worker thread, retries and `dropped_logs` are gone, so a failed batch is not retried (as Prefect's own logs). Records are shipped from every thread and a record with no flow run is not sent.
- **logging (render at write):** nothing writes loom's context on a `LogRecord` any more (the Lambda formatter still sets the runtime's `_frame_type`): `ContextFilter`, its stamp marker and `configure_logging`'s filter loop are gone, and each output derives the code origin, the service identity, the `log_context` fields, the trace ids, the `extra` fields and the failure when it writes the record, in the thread that emitted it (`RecordFields(record, identity)`). The failure is read from `exc_info` by the JSON, text, Lambda and OpenTelemetry outputs themselves, so a `JsonFormatter` used alone on a plain handler keeps `exception.type`, `loom.error.code` and the stack, and a handler of yours without loom's formatter sees the record as it was logged. `configure_logging(settings, identity, extra_handlers=...)` takes the `LogIdentity` (now mutable, shared by reference with the formats; `run_as(runtime)` replaces `with_runtime`) and returns nothing; `JsonFormatter`, `TextFormatter` and `LambdaFormatter` take `identity=`. The OpenTelemetry log export emits through `LoggerProvider.get_logger(...).emit(...)` instead of the SDK's deprecated `LoggingHandler` and a record copy: its attributes leave out the fields the Resource carries and, inside a recording span, the trace and span ids that the emitting context gives. `OtelConfig.service_name` is optional and the Resource's `service.name`, for logs and traces, is the configured one, else `app.name`, else `loom` (it was always `loom`). The Prefect log bridge no longer writes the service identity. `loom.core.logger.stamp` is now `loom.core.logger.identity`.
- **logging (perf):** a record costs loom about 1.5–1.8× a stdlib JSON formatter instead of 2–3.9×: `RecordFields` renders the fields in one pass (`fields()` for the OTel export and the JSON formats, which write a field named like one of Lambda's keys under `loom.extra.`, `logfmt()` and `body()` for the text format, and `stack`, in place of `raw`, `rendered` and `laid_out`) and `render_value` checks the common scalar types before the redaction types. JSON, one handler: 9.0 µs on 3.14 and 9.4 µs on 3.12; two handlers: 15.8 and 16.4 µs. The OTel export carries no private attribute of the record (`_frame_type` under Lambda).
- **logging (names):** a log event out of the `<area>.<subject>_<fact>` form, or whose value another class or member already declared, and a log key out of dotted lowercase `snake_case`, or a `loom.` key declared outside the `loom` package, raise `ValueError` when the class is declared, in production too (re-declaring the same class, as `importlib.reload` does, is accepted). The log contract reads each record alone: a key passed as plain text, even a declared key's value, is undeclared. `FailureForm`, `LogEvent.failure_form`, `EVENT_FORM`, `LogEvent.is_well_formed` and `ValueKind.of` are gone, and `ErrorSummary.fields()` returns `LogField` keys. A loom record whose fields hold `exception.type` breaks the contract, since only loom's formats write it, from `exc_info`, and the contract also reads the keys of the enclosing `log_context`.
- **jobs (inline):** `InlineJobTransport` runs each dispatch in a context of its own, detached from the sender: a job sent with `dispatch_now` from a writer no longer joins the sender's still-open invocation scope (`ScopeOwnershipError` on its first write) nor carries the sender's log fields, and it acts as the dispatch's delegation and in its trace whatever execution drains it (`Acting.resumed` is gone). A `JobTimer` runs each step in an empty context (`AsyncioJobTimer` and `ManualTimer` do), and its `Step` returns a coroutine; `resumed_delegation` (`loom.core.job.envelope`) is the one way a consumer acts as a dispatch's caller and trace.
- **logging (keys):** every log key has one meaning and declares its kind (`ValueKind`: text by default, or `NUMBER`, `BOOLEAN`, `ARRAY`, `OBJECT` for a bag) where it is defined, and declaring a key that clashes with another (a second kind, or a value that is also the prefix of other keys) raises `ValueError`; renamed `loom.job` → `loom.job.name`, `loom.use_case` → `loom.use_case.name`, `loom.rest.route`/`loom.ai.route` → `http.route`, `loom.rest.subject`/`loom.stores.subject` → `loom.identity.subject`, `loom.rest.connection`/`loom.clickhouse.connection` → `loom.stores.connection`, `loom.sqlalchemy.store` → `loom.stores.store`, and `loom.etl.duration_s` → `loom.duration_ms` (milliseconds); `LogField.BOOTSTRAP_MODULE` and `LogField.EVENT_ID` move to `BootstrapKey.MODULE` and `LifecycleKey.EVENT_ID` (`loom.lifecycle.event_id`).
- **logging (debug):** the log contract checks every `loom.*` record at DEBUG too.
- **logging (debug):** a cache entity key holds the SHA-256 digest of the entity id instead of the id, so `loom.cache.key` never writes it; existing cache entries miss once after upgrading.
- **logging (debug):** the ClickHouse query record writes `loom.etl.predicates` (a count) instead of `loom.etl.sql`, and `etl.delta_write_predicate` with `loom.etl.predicate` is gone.
- **logging (debug):** the `subject` span attribute (`loom.meta.subject`) is gone from the SQL, agent, tool and AI endpoint spans, and `params` (`loom.meta.params`) from the pipeline span; security events (`rest.token_issued`, `rest.authorization_denied`, `stores.role_authorization_denied`, `identity.caller_switched`) name the caller by its keyed `user.hash`, per OWASP.
- **logging (contract):** a bag key (`loom.lifecycle.meta.<name>`) must hang from an `OBJECT` key and follows the value rules too.
- **logging (exceptions):** loom's formats are the one writer of `exception.type`, `loom.error.code` and the stack: the 27 records that wrote the exception type by hand (25 spreading the error summary, including the invalid conversation history, and the two elevation records) pass the exception as `exc_info` instead, so every ERROR record about a caught exception carries the standard Python stack, messages included, foreign ones too (driver and library text is the developer's; set SQLAlchemy `hide_parameters=True` to keep bound parameters out). Loom's fields never carry exception text, and the log contract fails a record with `exc_info` whose field holds that text. The JWT verification and signing failures still log the type only, since their frames hold the token and the key; a job signal's record keeps `loom.reason` and no longer carries `exception.type`.
- **stores (sqlalchemy):** a relational store section accepts `hide_parameters` (default `false`), passed to SQLAlchemy's engine so bound parameters stay out of its error messages, and therefore out of loom's ERROR stacks; the driver's own text, such as a Postgres `DETAIL:` line, is not affected.

- **logging (contract):** the log contract is strict for every `loom.*` record: the test fixture fails on a text message, a `%` argument, an undeclared key, an opaque value or a retyped key, an architecture test rejects a literal as the first argument of a logging call in `src/loom`, the Prefect run logger local is named `run_logger`, and `docs/guides/logging.md` says what loom guarantees and what stays the developer's.

- **logging (etl):** every record of the temp store, compiler, executor, runner, engines, sources, targets and maintenance became an event of one `EtlEvent` (70 events named `etl.<subject>_<fact>`; the sources share `etl.source_query_started`, `etl.source_read_completed`, `etl.source_schema_inferred`, `etl.source_batch_read` and `etl.source_read_degraded`) with `EtlKey` (24 keys `loom.etl.<name>`, one value kind each) in `loom.etl.event`; the correlation id uses `loom.correlation_id`. About 90 text messages and the old ad hoc keys (`table`, `uri`, `rows`...) are gone: constants moved into the event name, the exception text into `exception.type`/`loom.error.code`, and values that only repeated configuration or another record were dropped.

- **logging (authz, plugins):** the elevation records and the duplicate entry-point warning became events: `ElevationEvent` (`elevation.flags_clear_failed`, `elevation.invalidation_failed`) with `ElevationKey` (`loom.elevation.scopes`) and the exception type in `exception.type`, and `PluginsEvent` (`plugins.entry_point_duplicated`) with `PluginsKey` (`loom.plugins.group`, `loom.plugins.entry_point`, `loom.plugins.distributions`). Three text messages became events; both packages import `loom.core.log_names` and nothing else from loom.

- **logging (post-commit):** the three action records became `PostCommitEvent` members: `engine.post_commit_action_failed` (with `loom.post_commit.interrupted`) and `engine.post_commit_shielded_action_never_ran`, naming the job and task it sends by `loom.post_commit.sent_job` and `loom.post_commit.sent_task_id` (new `PostCommitKey`s, replacing `job_name` and `task_id`, omitted when the action names none), so `loom.job` and `loom.task_id` stay those of the running job. `LoggedAction.log_fields()` returned a dict; it is now `subjects()` returning `ActionSubject(job, task_id)`, implemented by the Celery send and the SQS send and batch. Three text messages became events.

- **logging (stores):** the store records became events with declared keys: `SqlalchemyEvent` (16 events, `sqlalchemy.<subject>_<fact>`) with `SqlalchemyKey` (11 keys, `loom.sqlalchemy.*`), `MongoEvent` (`mongo.unit_of_work_chosen`, `mongo.readiness_probe_failed`, `mongo.bulk_undo_failed`) with `MongoKey` (`transactions`, `document_count`), `ClickhouseEvent` and `DynamodbEvent` with one key each. Text messages and `%` arguments are gone: the constant pool-sizing reason is in the event name, the audit-partition remedy text was dropped, an operation-session or bulk-undo failure carries `exception.type` instead of the error text, the session manager logs through the module logger, and the instrumented pool class takes its base pool's module so SQLAlchemy's own pool records leave the `loom.*` logger namespace.

- **logging:** a list of scalars longer than 20 items keeps its first 20 instead of being written as the type name `list`, so a long column or date list stays readable in every output.

- **logging (ai):** the records of `loom.ai` became events of one area: `AiEvent` (32 events, `ai.<subject>_<fact>`, in `loom.ai.event`) with `AiKey` (8 keys, `loom.ai.*`: agent, config_path, engine, route, model, tool, step, interaction), reusing `loom.error.code` and the `exception.type` of loom's formats. The REST and A2A transports share `ai.run_failed`, `ai.stream_failed` and `ai.endpoint_failed`. 31 text messages and every `%` argument are gone: the plaintext reason became `ai.remote_plaintext_accepted` with `loom.ai.plaintext_host`, and the mount and A2A publication notices became `ai.endpoint_mounted` and `ai.a2a_agent_published`, carrying the agent, its route, `loom.ai.anonymous` and `loom.ai.conversational` (both together say the conversation id is the only credential); the identity sentences, `allow_anonymous`, the auth mechanism, capability lists, the unpriced-spend policy and the history bound were dropped. Run failures keep their `AgentRunErrorCode` in `loom.error.code`: loom's formats now keep an explicit `loom.error.code` from `extra` when the exception carries no code of its own (a loom error's code still wins). A history that fails validation logs `exception.type` instead of the validation error, and the debug record of a skipped optional remote client (its reason text) is gone. `AgentHost.capability_kinds` was removed (unused).

- **logging (prefect, jobs, celery, composition):** the records of these packages became events of four areas: `PrefectEvent` (11 events, `prefect.<subject>_<fact>`) with `PrefectKey` (4 keys: flow, run, deployment, window), reusing `loom.name`, `loom.status`, `loom.event_kind` and `loom.correlation_id`; `JobsEvent` (5 events, `jobs.<subject>_<fact>`, shared by the inline and SQS transports) with `JobsKey` (`loom.jobs.failed_entries`); `CeleryEvent` (5 events, no keys of its own); `CompositionEvent` (3 events) with `CompositionKey` (`loom.composition.phase_ms.<phase>`). The retry-policy line is now the core `job.retry_policies_described` with `loom.job.retry_policies`, and `JobSettings.describe_retries` returns `Job: policy` strings; the transport is the logger name (`loom.composition._jobs`, `loom.celery.runtime`) instead of a `transport` field. The inline timer logs `job.delivery_abandoned`, and the SQS send failure names job and task by `loom.post_commit.sent_*`. Text messages became events; the composed record keeps the use-case count, the duration and one `phase_ms` value per phase and drops the other counts; the failure-callback record no longer carries the callback task name; outside a Prefect run `PrefectObserver` writes the core lifecycle events.

- **logging (rest, serverless):** the records of `loom.rest` and `loom.serverless` became events of one area each: `RestEvent` (17 events, `rest.<subject>_<fact>`, in `loom.rest.event`) with `RestKey` (4 keys, `loom.rest.*`: route template, subject, connection, error class) and `ServerlessEvent` (7 events, `serverless.<subject>_<fact>`, in `loom.serverless.event`) with `ServerlessKey` (3 keys, `loom.serverless.*`), reusing `loom.job`, `loom.attempt`, `loom.reason`, `loom.use_case`, `loom.job.queue`, `JobEvent.RETRY_POLICIES_DESCRIBED` (the SQS retry policies) and `exception.type`, and adding the OpenTelemetry names `http.request.method` and `http.response.status_code` to `LogField`. All 25 text messages became events; the JWT verification failures share `rest.token_invalid` and carry the exception type, never its text, the SQL endpoint mount notice became `rest.sql_endpoint_mounted` with `loom.rest.roles_bound`, and the token issue record no longer carries audience, key id, roles or expiry.

- **logging (streaming):** the records of `loom.streaming` became events of one area: `StreamingEvent` (20 events, `streaming.<subject>_<fact>`, in `loom.streaming.event`) with `StreamingKey` (11 keys, `loom.streaming.*`), reusing `trace_id`, `loom.correlation_id`, `loom.duration_ms`, `loom.attempt` and `loom.error.code`. Every text message and `%` argument is gone. The ClickHouse, Delta and SQLAlchemy sinks share `streaming.sink_flushed` and `streaming.sink_flush_failed`; an unknown message or payload type is `streaming.record_type_unknown` with its type, other undecodable records are `streaming.record_undecodable`, with `exception.type` when a codec failed. Dropped: the Delta debug records (staging stream, mini batch, write start), the three Kafka dispatch debug records (the probe record carries the message type), config values (staging limit, compression, restart limit, timeout), payload-derived values (message id, resume token, the wire-decode reason, the bad close count) and the target type names. An asynchronous offset-commit failure carries the Kafka error code in `loom.error.code` instead of the broker's message, and a Mongo CDC skip carries `exception.type` instead of the described error.

- **logging (render):** each of loom's outputs renders its own copy of the fields and none writes context onto the record or changes a value: the JSON, Lambda and text formatters and the OpenTelemetry log export write the same rendered values (an object is its type name, a long string is cut, a `Secret` or `RedactedMap` is masked, where the export used to receive the raw value and a `RedactedMap`'s contents unmasked), a `JsonFormatter` on a handler without `configure_logging` writes no `repr` and no secret, and any handler you add sees the raw record whether it runs before or after loom's. The `text` format quotes a value holding a space, `=` or `"` (logfmt) and writes UTC ISO 8601 timestamps like `json`; JSON and Lambda output are unchanged.


- **testing:** `InMemoryRepository` stamps the fields the store stamps, as the SQLAlchemy store's server defaults do. A model whose `CreatedAtField` or `UpdatedAtField` is left `UNSET` is stored instead of raising `msgspec.ValidationError`: `create` and `create_many` leave out every `UNSET` value the command holds and give each `ServerDefault.NOW` field it leaves unset or `None` one current UTC time, keeping a value the command supplies; `update` ignores the `UNSET` fields of the command and stamps every `ServerOnUpdate.NOW` field with the current UTC time, whatever the command sends for it. The entity a `creator` callable builds is stamped the same way. Stamping has one owner: `ServerStamps` (`loom.core.stores.repository.record`) gains `with_create_stamps(values, now)`, which fills the empty `NOW` fields, and `with_update_stamps(changes, now)`, which overwrites the on-update ones, each with one shared instant the store passes in its storage form; the in-memory, DynamoDB and MongoDB stores share them, and `ServerStamps.missing_in` is removed.

- **testing:** `InMemoryRepository` behaves like the SQLAlchemy store on two points. `create_many(IGNORE)` skips only the rows that collide on the IGNORE target, the business key when the model declares one and the primary key otherwise; a collision on any other unique key, a primary key that differs from the business key included, raises `Conflict` and stores nothing, where it used to overwrite the stored row and report both rows as inserted. `create` and `create_many` also refuse a repeated or stored business key, as its UNIQUE constraint does. A model with a composite primary key is accepted instead of raising `ConfigError`: rows are keyed by the tuple of key values, and `get_by_id`, `update` and `delete` take that tuple in key order, as `SQLAlchemyRepository` does. The id form is one `PrimaryKey` value (`loom.core.stores.repository.record`) the SQLAlchemy mixin now shares.

## 💥 Breaking

- **ETL:** `FromMongo.batch_size`, `FromDynamoDB.batch_size` and their specs reject a value that is not an
  integer (a float or a bool) with `InvalidValue` at declaration; the message reads
  `batch_size must be an integer between 1 and <max>`.

- **stores (sqlalchemy):** a store's migrations and schema tools connect with its `connect_args`, `connect_timeout` and `read_timeout`, as its runtime engine does: the shipped `env.py`, `check`, `create_schema`, `verify`, `ensure_range_partitions`, `detach_range_partitions`, `apply_bootstrap` and the `loom schema` commands. Before, they connected with the URL alone, so SSL, `server_settings` or `search_path` reached the application and not the migration, and a migration statement ran without the store's `read_timeout`. `SessionManager(url, *, echo=..., hide_parameters=..., connect_args=..., ...)` becomes `SessionManager(config: DatabaseConfig, ...)`, which takes those three from the section; `apply_bootstrap(superuser_url, ...)` takes the section at the superuser's URL; `loom schema audit drop-expired` and `ensure-partitions` read the configuration (`--config`, else `LOOM_CONFIG_DIR` or `./config`). A store section whose `connect_args` sets `user` or `password` is refused: the login is the URL's, or `username` and `password`.
  **Migration:** write `SessionManager(DatabaseConfig(url=Dsn(url)), ...)`, or pass the store's own section; move a login from `connect_args` into the URL or `username`/`password`; `apply_bootstrap(schema.database.with_url(superuser_url), schema.bootstrap, passwords)`; run the audit commands where the configuration is. A migration whose statements outlast the store's `read_timeout` runs from a configuration whose `read_timeout` is raised or unset, the one key that bounds it on the client.
- **etl (storage):** `StorageLocator` (`loom.etl.storage`) is the one reader of the table storage config: `StorageLocator.from_config(config, engine)` for the engine that reads the tables (each engine passes its own, so a Spark engine never builds `uc://` paths), and `StorageLocator(root: PathLocation)` for one root (`PolarsStepRunner(delta_root=...)`); `LineageConfig.locator(storage, engine)` places the lineage tables, by catalog name with `database:` (refused by Polars) and under `root:` otherwise. `Catalogs` and `UnplacedTableError` are exported from `loom.etl.storage`. `locate_table(ref)` returns a `TableLocation`, now `CatalogLocation(name) | PathLocation(uri, storage_options, write_options)`; `locate_path(ref)` returns the `PathLocation` a delta-rs reader opens and raises `InvalidUse` for a catalog table. `PathLocation.storage_options` is a `RedactedMap`, masked in `repr` by the shared secret-name rule and revealed for delta-rs by `driver_storage_options()`; `DeltaWriteOptions(writer, commit, table_properties, target_file_size)` holds read-only copies all the way down and gives every delta-rs write its arguments through `delta_rs_kwargs()`. Each `storage.tables` entry builds its own location (`TableRoute.to_location`, `TablePathConfig.to_location`); a table goes to its entry, else under `defaults.table_path`, else to its catalog table. The Polars `uc://` mapping and its workspace and token options moved from the Polars engine into `Catalogs`. `StorageConfig.validate(engine=None)` builds every table location for the engine of the run, the declared `storage.engine` when none is given; `ETLRunner.from_yaml`, `from_dict` and `from_config` validate for Spark when given a Spark session. `PolarsSourceReader`, `PolarsTargetWriter`, `SparkSourceReader` and `SparkTargetWriter` take a `StorageLocator` (no root string, no `None` catalog mode, no `route_resolver=`); `PolarsPhysicalTable(ref, location: PathLocation)` and `SparkPhysicalTable(spark, ref, location)` replace the target they held, and the `_WritePolicy._physical_table(ref)` hook locates the table itself. `MaintenanceRunner(maintainer, config)` locates tables itself (no `locator` argument); `OpSpec.execute(maintainer, location)` and the `DeltaTableMaintainer` methods `vacuum/compact/z_order(location, spec)` receive a `PathLocation` instead of `uri` plus `TableLocation`. Removed, without aliases: `ResolvedTarget`, `CatalogTarget`, `PathTarget`, `TableRouteResolver`, `CatalogRouteResolver`, `PathRouteResolver`, `FixedCatalogRouteResolver`, `FixedPathRouteResolver`, `CompositeRouteResolver`, `RoutedCatalog`, `build_table_resolver` (the `loom.etl.storage.routing` module), the `TableLocator` protocol, `PrefixLocator`, `MappingLocator`, `StorageConfig.to_path_locator`, `has_path_routes`, `has_catalog_routes`, `LineageConfig.to_table_path` and `TableRef.qualify`.
- **etl (storage):** a catalog ref is named by the engine that reads it. Spark reads a 3-part ref as is, puts a 2-part ref under its route's `catalog`, and reads any other name as written in its session's current catalog; an unrouted 2-part table with no `defaults.table_path` was read as `default.<schema>.<table>` when `storage.catalogs` declared `default`, and is now read as `<schema>.<table>`. Polars opens a 3-part ref at `uc://<name>` with the credentials of its first part, where a route's `catalog` used to supply them, and a 2-part ref under the route's `catalog`, else `default`. An unrouted Polars table with no root raised `UnknownKey`; it is now opened in its declared catalog (`uc://default.<schema>.<table>` for a 2-part ref under a declared `default`, `uc://<name>` for a 3-part ref whose catalog is declared) and otherwise raises `UnplacedTableError`, a `ConfigError`. A route whose `catalog` differs from the first part of its 3-part ref, and a ref with an empty or padded part (`.raw.orders`, `a..b`, ` raw.orders `), are refused with `ConfigError` at load; empty parts used to be dropped.
- **etl (maintenance):** a `ref:` route is no longer vacuumed or optimised at a made-up path under `defaults.table_path`: under `engine: spark` it is a catalog table that maintenance skips (`missing_table_policy="skip"`, logged as `loom.etl.maintenance_table_skipped`) or refuses with `InvalidUse` (`"error"`); under `engine: polars` it is maintained at its `uc://` location. `MaintenanceRunner.from_config` no longer raises when the config has no path route. Under `missing_table_policy="skip"` only a table nothing places (`UnplacedTableError`) or a catalog table (`InvalidUse`) is skipped; a catalog without credentials raises `ConfigError` under either policy, where any error used to be skipped.
- **etl (storage):** `defaults.table_path.target_file_size` reaches every Polars write under the default root; it was dropped unless the config also declared a table route.
- **model:** `PartialUnique` (`loom.core.model`) is renamed `PartialIndex` and gains `kind: PartialKind`, a new `StrEnum` valued by the declaring attribute (`UNIQUE = "__partial_unique__"`, `NON_UNIQUE = "__partial_indexes__"`); `declared_partial_unique` returns `PartialIndex` items, and `PartialIndex.name_in(table)` gives the index name.
- **stores (sqlalchemy):** two constraints or indexes of one table that resolve to the same name raise `ValueError` reading `has two constraints or indexes named '<name>'` (it read `has two constraints named`); when both come from model declarations it adds `, from <A> and <B>` (`__indexes__ (tenant_id, active)`, `__partial_indexes__ rule 'active'`), and the hint on the `fk` naming convention is added only when a foreign key is one of the two; the name-length refusal names an `__indexes__` entry the same way (`__indexes__ (a, b)`, it read `__indexes__ rule 'a, b'`).

- **config:** `ConfigKey`, the enum of YAML section names in `loom.core.config.keys`, is renamed `ConfigSection` (values unchanged), and the log-key class `ConfigLogKey` of `loom.core.config.event` takes the free name `ConfigKey`, as every area names its log keys; a reference to the old `ConfigKey` now resolves to the log keys and fails on its first section name.

- **logging (record fields):** `RecordFields.raw` and `RecordFields.rendered` are removed (#575): read the rendered fields with `fields()` (or `logfmt()` and `body()` for the text forms), the record's own `extra` values with `extras()` and the stack with `stack`. A test that captures log records reads what it passed with `RecordFields(record).extras()`.

- **model:** `ColumnFieldInfo.name` is removed (#582): the column name is the key of the `get_column_fields(cls)` mapping.

- **etl (spark):** a `parse_json` contract that is a scalar type, rather than a struct, a list or an array, raises loom's `InvalidType` when the Spark reader builds the read, instead of Spark's analysis error.

- **logging:** every log event of loom now starts with `loom.`, as its field keys do (`cache.entry_hit` is `loom.cache.entry_hit`); `LogEvent` refuses a loom event without the prefix and a `loom.` event declared outside the `loom` package. Collector filters on event names must add the prefix.

- **logging (security events):** `rest.token_issued`, `rest.authorization_denied`, `stores.role_authorization_denied` and `identity.caller_switched` no longer write the subject: they write `user.hash`, the HMAC-SHA256 of the subject under the new `observability.log.subject_key` (32 hex characters), and a switch names the previous caller in `loom.identity.previous_user.hash` instead of `loom.identity.switched_from`/`switched_to`; without a key no caller is written and startup logs `logging.subject_hash_disabled` once, even with `observability.log.enabled: false`. The span of a switch no longer carries `loom.identity.switched_from`/`switched_to`; `IdentityKey.SUBJECT`, `SWITCHED_FROM`, `SWITCHED_TO` and `annotate_current_span` are gone.

- **logging (events):** loom's events state a fact that happened, and a variant is a field instead of a second event (255 events become 241). Renamed: `bootstrap.container_initialising` → `bootstrap.container_build_started`; `bootstrap.module_registering`, `bootstrap.use_cases_compiling`, `bootstrap.container_validating`, `config.resolver_fetching`, `etl.pipeline_compiling`, `etl.step_compiling`, `etl.yaml_loading` and `streaming.runner_shutting_down` → `bootstrap.module_registered`, `bootstrap.use_cases_compiled`, `bootstrap.container_validated`, `config.resolver_fetched`, `etl.pipeline_compiled`, `etl.step_compiled`, `etl.yaml_loaded` and `streaming.runner_shut_down`, logged after the work they name, as `sqlalchemy.session_opened` now is (a module that raises during bootstrap is named in its `BootstrapError` instead: `Bootstrap failed in <module>: <type>`); `sqlalchemy.audit_partitions_running_out` → `sqlalchemy.audit_partitions_nearly_exhausted`, `stores.uow_invocation_outcome` → `stores.uow_invocation_settled`, `etl.merge_full_scan` → `etl.merge_partitions_undeclared`, `etl.source_risky_row` → `etl.source_row_flagged`, `elevation.flags_may_remain` → `elevation.flags_clear_failed`, `observability.host_provider_random_trace_ids` → `observability.host_id_generator_kept` and `composition.inline_jobs_wait_in_memory` → `composition.inline_jobs_held_in_memory`. Merged: `ai.a2a_agent_published` and `ai.endpoint_mounted` lose their `_anonymous` and `_anonymous_conversational` variants and carry `loom.ai.anonymous` and `loom.ai.conversational` (booleans); `ai.remote_plaintext_loopback`/`_private` → `ai.remote_plaintext_accepted` with `loom.ai.plaintext_host`; `rest.sql_endpoint_mounted_shared_role`/`_roles_bound` → `rest.sql_endpoint_mounted` with `loom.rest.roles_bound`; `stores.cursor_signing_ephemeral`/`_unsigned` → `stores.cursor_signing_weakened` with `loom.stores.cursor_signing`; `engine.post_commit_action_failed_after_interruption` → `engine.post_commit_action_failed` with `loom.post_commit.interrupted`; `cache.calls_already_registered`/`cache.decorator_already_registered` → `cache.binding_kept` with `loom.cache.slot`; `etl.source_schema_fields_appeared`, `_absent`, `_dropped`, `etl.source_undeclared_fields_dropped`, `etl.source_types_conflicted` and `etl.source_nested_types_conflicted` → `etl.source_schema_drifted` with `loom.etl.drift` (a `SchemaDrift`). A job's `meta` bag moves from `loom.meta.<key>` to `loom.lifecycle.meta.<key>`. Classes: `BootEvent`/`BootKey` → `BootstrapEvent`/`BootstrapKey`, `EntryPointEvent`/`EntryPointKey` → `PluginsEvent`/`PluginsKey`, `LifecycleLog` folds into `ObservabilityEvent` (`LIFECYCLE_STARTED`, `LIFECYCLE_ENDED`, `LIFECYCLE_FAILED`), and `UowEvent.BEGIN`/`COMMIT`/`ROLLBACK` → `TRANSACTION_BEGAN`/`TRANSACTION_COMMITTED`/`TRANSACTION_ROLLED_BACK`.

- **logging (levels):** `observability.log.level` and `named_levels` values are a `LogLevel` (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`), in capitals only: `info` is refused when the configuration is read, and `loom.logger.E002` names every unknown level in one finding.

- **logging (install):** `configure_logging` loses `filters=`; a new call replaces the `loom` handler of the previous one. `LogIdentity.environment` is an `Environment`.

- **logging (error type):** `exception.type`, `error.type`, span status and events, ETL lineage `error_type` and the `exc_type` a failure callback receives name the fully qualified class (`loom.core.job.outcome.JobAbandonment`), a builtin bare (`ValueError`), as OpenTelemetry names it. Text that can reach a client (`ErrorSummary.message_for`: agent errors, Kafka error envelopes, streaming failure reasons) keeps the bare class name.

- **logging (libraries):** `configure_logging` sets `asyncio`, `botocore`, `boto3`, `s3transfer`, `urllib3`, `httpx`, `httpcore` and `sqlalchemy.engine` to `WARNING` (`QUIET_LIBRARIES`); a `named_levels` entry of the same logger name overrides one.

- **prefect:** `PrefectObserver` writes loom's lifecycle records (`observability.lifecycle_*` with fields) instead of `[scope] START name` lines on the Prefect run logger; the log bridge sends each record as its event followed by its fields in logfmt.

- **logging (error type):** a failure with no exception to carry writes `error.type` (the OpenTelemetry name) instead of `exception.type`, with `loom.error.code`: `ErrorSummary.fields()`, and so the records `rest.token_invalid`, `rest.token_signing_failed` and `observability.lifecycle_failed`. `exception.type` is written only by loom's formats, from the record's `exc_info`; the `exception` event of a span keeps it. The streaming node log context is written under `loom.streaming.flow`, `loom.streaming.node_index` and `loom.streaming.node_type` instead of `flow_name`, `node_idx`, `node_type` and `method`, and a lifecycle event's `meta` key `node_idx` is now `node_index`.

- **logging (core):** the records of `loom.core` name their fields with area keys and, where they were text, log events. New events: `cache.*` (18, one `cache.entry_hit` and `cache.entry_missed` for every cached read), `config.*` (3), `checks.*` (3), `discovery.no_jobs_discovered`, `execution.context_closed`, `identity.*` (2), `job.delivery_abandoned`, `engine.use_case_*` (3), `engine.post_commit_plain_actions_dropped` and `engine.post_commit_drain_failed_during_teardown`, `observability.*` (3), `runner.*` (2), `bridge.shutdown_timed_out` and `stores.*` (3, plus the seven `UowEvent` names, now `stores.uow_*`). New keys: `loom.cache.*`, `loom.config.*`, `loom.checks.*`, `loom.identity.*`, `loom.job.*`, `loom.use_case.*`, `loom.post_commit.count`, `loom.observability.provider`, `loom.execution.read`, `loom.runner.type`, `loom.bridge.timeout_ms`, `loom.stores.*`. A constant moved into the event name (the use case's `[DONE]` status, the guidance and setting of the OTel provider and identity records, the cursor signing text), a failure is its `exception.type` and `loom.error.code` instead of `str(error)`, the broken rules of a use case are `rule:field` strings, a coordinator outcome is one `store:outcome:backend` string per store, and the post-commit bump failure no longer logs entity ids. The post-commit action failure records keep their text until their fields move to a value object.

- **logging:** `LogEvent` and `LogField` move to `loom.core.log_names`, a stdlib-only leaf (`loom.core.logger.event` and `loom.core.logger.field` are gone, and `loom.core.logger` no longer exports the names: import them from `loom.core.log_names`). It adds `LogKey`, the base of an area's field keys declared next to its `LogEvent`, and `SubKey`, the key `LogKey.of(name)` makes for an open bag (`loom.lifecycle.meta.<name>`). The compiler record's `detected`, `computes`, `rules` and `steps` fields become `loom.compiler.*` keys. The test contract fails a record whose message is a `LogEvent` for `%` arguments, an undeclared key, an opaque value or a key whose kind of value changes.

- **errors:** `LoomError` is now an empty marker base for loom's own errors, with no code and no transport meaning; packages move their errors under it one by one, after which `except LoomError` catches anything from loom. The old `LoomError` (code, `http_status`, `is_retryable`, `public_*`) is renamed `CodedError`; `DomainError` and `SystemError` derive from it, and REST, the job runner and `ErrorSummary` treat only `CodedError` as a translated failure. An application error that declares its HTTP answer now subclasses `CodedError`. `ConfigError` and `BootstrapError` derive from `LoomError`. New `InvalidValue(LoomError, ValueError)`, `InvalidType(LoomError, TypeError)`, `InvalidUse(LoomError, RuntimeError)`, `InternalError(LoomError, RuntimeError)` (a broken loom invariant) and `UnknownKey(LoomError, KeyError)` (read without the quotes `KeyError` adds) replace loom's plain `raise ValueError/TypeError/RuntimeError/KeyError`, package by package.

- **errors (core):** the misuse raises in `loom.core` are now `InvalidValue`, `InvalidType`, `InvalidUse`, `InternalError` and `UnknownKey`, each still the same built-in (`ValueError`, `TypeError`, `RuntimeError`, `KeyError`), so `except ValueError` keeps working, except the sites that changed family: configuration checks raise `ConfigError` (`OtelConfig.validate()` and the `observability.otel.export_logs` checks); a missing OTLP exporter raises `MissingExtraError` (an `ImportError`) naming the `etl-otel` extra; a wrong type now raises `InvalidType` (a `TypeError`) where it was a `ValueError` or `RuntimeError` (entry-point group items, business-key and `__partial_unique__`, `__partition_by__`, `__checks__` declarations, a model that derives no key, a projection relation or repository that lacks what a plan needs, the cache wrapper's repository and `@cache_query` checks); a missing runtime-context key in `Compute` and `Rule` raises `UnknownKey` (a `KeyError`) where it was a `ValueError`; a call made in the wrong state raises `InvalidUse` (a `RuntimeError`) where it was a `TypeError` or `ValueError` (`UseCaseExecutor.run()` without `factory=`, a container that already reads constructors another way, `Compute` and `Rule` `from_params` without runtime context), and a repository registered twice raises `InvalidValue` where it was a `RuntimeError`. `StrictStruct` with `frozen=False` raises `InvalidValue` where it was a `TypeError`; `Forbidden` and `InsufficientAuthentication` arguments of the wrong type raise `InvalidType` where they were a `ValueError`; `Mcp(include=<str>)` raises `InvalidType` where it was a `ValueError`. `loom.core.authz` keeps its built-ins because it imports only the standard library, and `ErrorCode.issue()` keeps `TypeError` because `loom.core.errors.base` imports `loom.core.errors.codes`. Messages no longer carry the received value: they name the parameter and the rule, never a role, key, column, table, reference, URL or payload that was passed in.
  **Migration:** catch the new class where a site changed family, for example `except ConfigError` around `OtelConfig.validate()` and `except InvalidType` where a declaration of the wrong type was caught as `ValueError`; match on the class, not on a message that quoted a value.
- **errors (etl):** the misuse raises in `loom.etl` are now `InvalidValue`, `InvalidType`, `InvalidUse`, `InternalError` and `UnknownKey`, each still the same built-in (`ValueError`, `TypeError`, `RuntimeError`, `KeyError`), except the sites that changed family: `TypeError` to `InternalError` (a spec that should never reach a write policy or the ClickHouse reader and writer: 6 sites) and to `InvalidUse` (a reader or executor not configured with what the step needs: 5 sites, now a `RuntimeError`); an empty Delta field name, `TypeError` to `InvalidValue` (a `ValueError`); the writer and commit "Invalid key" sites of the storage config, `TypeError` to `ConfigError`; the Spark reader's XLSX refusal, `TypeError` to `UnsupportedFormatError`; a missing `boto3`, `RuntimeError` to `MissingExtraError` (an `ImportError`); an unresolved `SourceRef` in a Mongo predicate, `ValueError` to `UnknownKey`; and storage, engine, lineage and maintenance configuration errors, `ValueError` to `ConfigError`. `ConfigError` is not a `ValueError`: a caller that caught `ValueError` around ETL config loading (`ETLRunner.from_yaml`, `StorageConfig` validation) must now catch `ConfigError`. Messages no longer carry the received value (the offending number, name read from data, path, row or payload).
- **errors (streaming):** the misuse raises in `loom.streaming` are now `InvalidValue`, `InvalidType`, `InvalidUse`, `InternalError` and `UnknownKey`, each still the same built-in (`ValueError`, `TypeError`, `RuntimeError`, `KeyError`), except the sites that changed family: `TypeError` to `InternalError` (a source, record or decode result that should never reach the Bytewax adapter, the Kafka consumer or the plan builder, and a Mongo change event whose resume token or nested document stops being a mapping after normalisation: 11 sites) and `RuntimeError` to `InternalError` (a missing Bytewax source, an output compiled but never written, an `IntoSink` with no compiled sink: 4 sites, still a `RuntimeError`); `RuntimeError` to `MissingSinkError` (a missing Bytewax sink: 3 sites) and to `MissingBridgeError` (a missing async bridge: 2 sites) and `ValueError` to `MissingBridgeError` (`WithAsync` without a bridge), and `TypeError` to `UnsupportedNodeError` (a router branch node the adapter does not support); these three streaming classes now derive from `LoomError` through `LoomStreamingError`, not from a built-in, so `except RuntimeError`, `except ValueError` and `except TypeError` no longer catch them; `ValueError` to `ConfigError` (the `IntoTable` sink config resolution: a missing section, a missing or retired `store` key, a non-ClickHouse connection: 7 sites; `ConfigError` is not a `ValueError`, so a caller that caught `ValueError` around `IntoTable` config resolution must catch `ConfigError`); `ValueError` to `InvalidType` (a non-mapping Delta sink config key, a `TypeError`); `TypeError` to `InvalidValue` (a batch-expand result whose length differs from the batch, a partition count outside the pending items, an empty Mongo change event field: `except TypeError` must become `except ValueError`); `RuntimeError` to `InvalidValue` (a batch task output whose length differs from its input, a `ValueError`); and `KeyError` to `UnknownKey` (an unknown Mongo CDC partition, still a `KeyError`). Stream compilation catches the new `InvalidType` of a non-mapping Delta sink key (`staging`, `writer_properties`) and reports it as a `SINK_CONFIG_INVALID` issue. Messages no longer carry the received value (the offending partition key, count, compression, write mode, url scheme or output length).

- **errors (stores):** the misuse raises in `loom.stores` are now `InvalidValue`, `InvalidType`, `InvalidUse`, `InternalError` and `UnknownKey`, each still the same built-in (`ValueError`, `TypeError`, `RuntimeError`, `KeyError`), except the sites that changed family: a repository builder that is given a non-persistible model, or a registration that is not a class or not `BaseModel`-compatible (DynamoDB, MongoDB and SQLAlchemy: 7 sites), `RuntimeError` to `InvalidType` (a `TypeError`); a `Postgres.ARRAY` whose inner type is not a `ColumnType`, and a session setting key that is not a `str`, `ValueError` to `InvalidType` (a `TypeError`); a struct that does not serialize to a mapping (DynamoDB, MongoDB and SQLAlchemy: 3 sites), `TypeError` to `InternalError` (a `RuntimeError`); a projection descriptor with no SQL-path loader factory, `ValueError` to `InternalError` (a `RuntimeError`); and a SQLAlchemy lookup by a field that is not a mapped column, `ValueError` to `UnknownKey` (a `KeyError`). A caller that caught the old built-in around these sites must now catch `TypeError`, `RuntimeError` or `KeyError` respectively, or the new class. Messages no longer carry the received value (the profile, field, scope source, table, backend, timeout or setting that was passed in).

- **errors (ai, prefect, rest, testing, cli, jobs, celery):** the remaining packages' misuse raises (`loom.ai`, `loom.prefect`, `loom.rest`, `loom.testing`, `loom.cli`, `loom.jobs`, `loom.celery`, `loom.prometheus` and `loom.composition`) are now `InvalidValue`, `InvalidType`, `InvalidUse`, `InternalError` and `UnknownKey`, each still the same built-in (`ValueError`, `TypeError`, `RuntimeError`, `KeyError`), except the sites that changed family: `ValueError` to `ConfigError` (a non-mapping top-level YAML in a flow file, a negative `flow_retry_delay_seconds`, and the `loom schema init` config checks: 8 sites; `ConfigError` is not a `ValueError`, so a caller that caught `ValueError` around `read_yaml`, the flow `retry` section or `loom schema init` must catch `ConfigError`); `ValueError` to `InvalidType` (a test agent script that does not end in a terminal event, a `TypeError`); `TypeError` to `InvalidValue` (`deploy_flow()` on a flow built from a YAML declaration, `jwt_test_auth()` overriding its own key, `LambdaTestClient` options without a configuration path, `LambdaEvent.http()` given both `json_body` and `body`: `except TypeError` must become `except ValueError`); `ValueError` to `UnknownKey` (a `trigger.inherit_params` entry that is not a field of the params type, and a scenario entity not registered in `RepositoryIntegrationHarness`: now a `KeyError`); `ValueError` to `InternalError` (an identity with no roles reaching `JwtIssuer.issue()`, now a `RuntimeError`); and `LookupError` to `InvalidUse` (a container with no `ApplicationInvoker`, now a `RuntimeError`). Declaring a YAML ETL now wraps every `ConfigError` and the new `UnknownKey` from its flow settings in one `ConfigError` naming the file, so an unknown `environments` key also names the file; a plain `KeyError` from user code still propagates as before. Messages no longer carry the received value (the spec version, conversation id, queue ARN, correlation id, TTL, metrics path, agent name looked up, file path or identity attribute name that was passed in).

- **errors:** loom's own messages and log fields no longer copy a foreign exception's text, which can carry data values. `ErrorSummary` (`loom.core.errors.summary`) is the one owner: a log field takes `ErrorSummary.of(exc).fields()` (`exception.type`, `loom.error.code`), and a loom error that wraps a cause names it with `ErrorSummary.message_for(exc)`, the cause's message when its class is loom's and only its type otherwise; the cause stays on `__cause__`, so the traceback still shows it. `BootstrapError`, the container's `ResolutionError` and `WorkerNotOpenError` name their cause that way; `JobFailedError` says `Job '<id>' failed`; the cache, post-commit, job-abandonment and `[FAIL]` records drop `error`/`error_message`/`error_type` for `exception.type` and `loom.error.code`; a ClickHouse `SqlExecutionError` says `ClickHouse error <code>` only. A job failure callback's `on_failure(job_id, exc_type, exc_msg, ...)` becomes `on_failure(job_id, exc_type, exc_code, ...)`: `exc_code` is the `CodedError` code, `None` for any other error, never its message.
- **streaming:** the Kafka and Bytewax layers name a foreign failure the same way. `KafkaDeserializationError`, `KafkaDeliveryError`, `KafkaPollError` and `KafkaCommitError` name their cause with `ErrorSummary.message_for`, or name a confluent `KafkaError` by `name()` only (`_MSG_TIMED_OUT`), never its text; an `ErrorEnvelope.reason` (step, batch and scope failures, wire decode errors) and the DLQ header `x-dlq-error` follow the same rule. The `managed_boundary_error` record trades `reason` for `exception.type` and `loom.error.code`; `unhandled_boundary_error` drops `reason`; the Mongo CDC skip records drop `reason` from their text and keep `error_type`.
- **ai, rest, prefect, etl:** the AI pillar, the REST and A2A request edges and Prefect notifications name a foreign failure the same way. `AgentRunError` (and so the SSE `ErrorEvent`) carries `ErrorSummary.message_for` of a provider or tool exception, not `<Type>: <text>`; the schema-breaking cause is logged as `exception.type`, not the model's answer; MCP/A2A unreachable issues and streaming step/binding issues name their cause's type; a msgspec 422/`-32600` body drops echoed values; a Prefect `NotifyEvent.message` is loom's run summary only, never Prefect's state message; `HistorifyKeyConflictError` and `HistorifyDateCollisionError` name the key columns, not the colliding rows.
- **logging:** under the `lambda` format the runtime's handlers write loom's JSON line, so a record keeps its fields, masking and exception fields on Lambda as on stdout; before, loom left the runtime's layout, which dropped every field under the `Text` log format and wrote `errorMessage` (the exception's message) and unrendered extras under `JSON`. Under the function's `JSON` log format each record also states the runtime's JSON frame type (awslambdaric 4.2.3). The root level is now `observability.log.level` on Lambda too, where loom used to leave the runtime's. The Lambda variables are read in `loom.core.environment` alone (`is_inside_lambda`, `lambda_writes_json_logs`).

- **logging:** a record never carries an exception's message as a field. loom's formats are the one owner of the exception fields on every output loom owns, the OTEL log export included: `exception.type`, the new `loom.error.code` (`LogField.ERROR_CODE`) for a `CodedError`, and from ERROR up `exception.stacktrace`, the standard traceback keeping its last 16 384 characters after a marker (it was cut to its first 2 048), formatted once per record into `record.exc_text` and reused by every handler. An `extra` of one of those names is replaced, and an `extra` stack is never written. The formatters only render fields. `exception.message`, `LogField.EXCEPTION_MESSAGE` and `LogField.EXCEPTION_MESSAGE_SAFE` are removed. A stack is written once per record: pass `exc_info` where the exception is stopped.

- **testing:** `InMemoryRepository` takes its key from the model alone. The `id_field` argument is removed: the store key is the primary key the model declares, single or composite, read as every other repository reads it, so a single key not named `id` is stored, numbered by `create` and advanced by `seed` under its own name. A type that declares no primary key, a plain `msgspec.Struct` or `LoomStruct` included, raises `ValueError` at construction, naming the type, where it used to be keyed by an `id` attribute.
  **Migration:** drop `id_field=`; a model with no declared key declares it, as a `BaseModel` with its `__tablename__` and `ColumnField(primary_key=True)` on the key field.

- **jobs:** the inline transport enqueues like SQS. Every dispatch, `dispatch_now()`, a post-commit flush, with a countdown or with none, is handed to its `JobTimer` and runs once the sending call has returned, whatever the caller does next; it no longer runs inside the caller's await. A job that dispatches another enqueues it, so a chain runs one job after another instead of nesting, with the outer job's timeout and leases no longer running meanwhile. `InlineJobTransport` requires `timer=` (one owner of scheduling) and takes `can_wait_in_process` (default `True`; without it a countdown is refused, a postponement abandoned and a failure not retried, as before without a timer). Composition now gives a Lambda function an `AsyncioJobTimer` too, and `LoopHost` (so each Lambda invocation, HTTP or jobs) returns once the jobs it dispatched have run. New `await application.jobs.wait_until_idle()` (`Application.jobs` is the `JobService`) returns once no inline job is running or waiting, chained and delayed ones included; it is `JobService.wait_until_idle()`, a new member of the `JobTransport` and `JobTimer` protocols. `AsyncioJobTimer.wait_until_idle()` waits for its steps; `ManualTimer.wait_until_idle()` runs the steps already due without moving its clock; the Celery, SQS and recording transports return at once, their jobs running elsewhere. `HttpTestHarness` waits after each request, so a test asserts a job's effects right after the call.
  **Migration:**
  - Code that read a job's effect, or `handle.wait()`, right after `dispatch_now()` or a flush awaits `application.jobs.wait_until_idle()` (or `service.wait_until_idle()`) first. A runner or CLI that counts outcomes waits inside `running()` before it exits: otherwise `jobs.shutdown` applies to what is still enqueued, and under `cancel` those jobs are lost and reported with reason `shutdown`.
  - `InlineJobTransport(factory, executor)` → `InlineJobTransport(factory, executor, timer=AsyncioJobTimer())`; pass `can_wait_in_process=False` for the former timer-less behaviour. A custom `JobTransport` or `JobTimer` adds `async def wait_until_idle(self) -> None`.
  - An identity refusal at an inline job's start (an expired delegation, a fixed identity) no longer raises `PostCommitError` from the flush: the step is abandoned, reported as `JOB_ABANDONED` with reason `step_crashed` and logged as `Job abandoned`.

- **engine:** the port that receives execution events is named for what it does. `MetricsRecorder` is `ExecutionObserver` (`loom.core.engine.execution_observer`, was `loom.core.engine.metrics`), `NoMetrics` is `NullExecutionObserver`, and `PrometheusMetricsRecorder` is `PrometheusExecutionObserver` (`loom.prometheus.execution_observer`). Every `metrics=` parameter that carried it is `execution_observer=` (`Kernel.create`, `Kernel`, `UseCaseExecutor`, `UseCaseCompiler`, `JobRunner`, `InlineJobTransport`, `CeleryJobTransport`, `SQSJobTransport`, `CeleryRuntime`, the Lambda handler and `Recipe`), and `Kernel.metrics` and `Recipe.metrics` are `execution_observer`.
  **Migration:** rename the import and the keyword; the protocol itself is unchanged. Loom's log observer, `LifecycleObserver`, is a different port and keeps its name.
- **logging:** loom logs with the standard library and structlog leaves the core. `loom.core.log_names` holds `LogEvent` (a closed vocabulary of `<area>.<subject>_<fact>` events) and `LogField` (the field keys: OpenTelemetry semantic conventions where one exists, `loom.*` otherwise); `loom.core.logger` holds `log_context`. Each of loom's outputs writes on every record, loom's, the application's and a library's, with `service.name`, `service.version`, `deployment.environment.name`, `loom.runtime`, `trace_id`, `span_id` inside a recording OpenTelemetry span, `loom.use_case`, `loom.job`, `loom.task_id`, `loom.attempt` and `code.function.name`, `code.line.number`, `code.file.path`. `observability.log` is `{enabled, format, level, named_levels}`: `format` is `lambda` (loom's JSON line on the Lambda runtime's handlers only, or JSON on stdout when the runtime has none), `json` (one JSON object per line on stdout) or `text`, chosen from the environment when omitted; any other value is refused when the configuration is read. The formatters write a field as a scalar or a short list of them (any other object as its type name), mask a `Secret`, cut a value at 2048 characters, escape line breaks in the text format and prefix every row of its traceback, write `exception.type` alone below ERROR (the message and stack trace from ERROR up, or the message below it when the call sets `LogField.EXCEPTION_MESSAGE_SAFE`), and write an `extra` key named like a field of the record (`level`, `timestamp`, `logger`, `exception.*`) as `loom.extra.<key>`. Every output loom owns, the OTEL log export included, holds one `LogIdentity`. The OTEL log export hands the Logs API no exception, so it carries loom's `exception.type`, `loom.error.code` and stack, and never the SDK's `exception.message`. A failing scope no longer carries its exception's message anywhere: `LifecycleEvent.error` becomes `failure: ErrorSummary` (`loom.core.errors.summary.ErrorSummary`: the type and, for a `CodedError`, the code; `ErrorSummary.of(exc)` is the one place that reads them, and `LifecycleEvent.exception` now takes the exception itself), the lifecycle record writes `exception.type` and `loom.error.code` instead of `error.message`, a span's status describes the failure as `loom.core.errors.base.DomainError (not_found)` and its `exception` event carries the type and code only, the Kafka transport events and the Prefect observer follow, and the ETL lineage tables replace `error` and `error_message` with `error_code` and drop the never-filled `failed_step_run_id` and `failed_step`. `app.version` is a new optional key. The `loom.logger.W001` check is replaced by `loom.logger.E001` (unknown format) and `loom.logger.E002` (unknown level). Importing the logging module no longer loads structlog, rich or the configuration; the Lambda handler drops structlog and rich too.
  **Migration:**
  - `get_logger(name)` → `logging.getLogger(name)`; `log.info("event", key=value)` → `log.info("event", extra={"key": value})`. `LoggerPort`, `StructLogger`, `configure_logger_factory`, `reset_logger_factory`, `configure_logging` and `configure_logging_from_values` are removed; the `logger=` argument of `Kernel.create`, `KernelRecipe`, `UseCaseCompiler`, `UseCaseExecutor` and of the streaming table partitions is removed, and `Step.log`, `ContextSupplier.log` and the repository `log` attribute with it: log with `logging.getLogger(__name__)` in your module.
  - `observability.log.config.{renderer, colors, name, handlers, fields}` are removed. `observability.log.config.level` is `observability.log.level`, `named_levels` moves up the same way, and `renderer: console | json` becomes `format: text | json`. The variable `LOOM__OBSERVABILITY__LOG__CONFIG__LEVEL` is `LOOM__OBSERVABILITY__LOG__LEVEL`.
  - `StructlogLifecycleObserver` is `LogLifecycleObserver`; its records are `observability.lifecycle_started`, `observability.lifecycle_ended` and `observability.lifecycle_failed`, and the `meta` of an event is written under `loom.lifecycle.meta.<key>`. `build_log_correlation_processor` is gone: loom's formats write `span_id`, and the OTEL log export takes the span from the context.
  - `TraceIdMiddleware` no longer calls `log_context(trace_id=...)`: loom's formats write the active trace id.
  - The executor, the compiler and the kernel log `bootstrap.*`, `compiler.use_case_compiled` and the `loom.use_case` field in place of `[BOOT]` lines and the `usecase` field of compilation; the job runner's abandonment record carries `loom.job`, `loom.attempt` and `loom.task_id`. The other event names and fields change with the migration of each package.
  - Install `structlog` yourself if you still import it: loom no longer depends on it.

- **discovery:** an `app.entry_points` group with no installed entry point is no
  longer a `ConfigError`: it is a valid, empty state. The deploy checks at
  start-up and `loom check` report the warning `loom.discovery.W001` (silence it in `checks.silenced`).
  **Migration:** a consumer that built its own discovery to get past the error
  declares the group in `app.entry_points` and `app.packages` instead, so
  `loom check` finds its installers. `AppConfig.reject_misdeclared` no longer
  reads the installed entry points.
- **composition:** `AwsClients` is a reserved key with one owner: the recipe.
  The stores, the job transports and the container's `AwsClients` binding are
  one object, seeded before any installer runs, no longer registered after the
  modules. An installer or an override binding `AwsClients` fails with
  `ReservedBindingError` (`CompositionErrorCode.RESERVED_AWS_CLIENTS`).
  **Migration:** drop the binding. A test supplies a recording or fake
  `AwsClients` with the `aws=` parameter of `HttpTestHarness`,
  `LambdaTestClient` or `OverrideRuntime` instead of
  `Override.instance(AwsClients, double)` or a monkeypatch of
  `AwsClients.client`. `phases.build_stores` and `phases.register` no longer
  take `aws`: it is `Recipe.aws`.
- **composition:** `loom.composition.resources` is `loom.core.resources`, so an
  `Installer` in the core can name `Resource`. **Migration:** import `Resource`,
  `ResourceKind` and `closing` from `loom.core.resources`.
- **names:** Runtime runs the application. Plugin is what an entry point registers. Store, Engine, Ops and IO name the role. `close` ends a session and `shutdown` ends the application. `from_<source>` builds from an origin. `is_` and `has_` name booleans. Exceptions end in `Error`.
  **Migration:**
  - **Modules:** `loom.ai.runtime` → `loom.ai.execution`; `loom.etl.runtime` → `loom.etl.ports`; `loom.rest.fastapi.adapter` → `loom.rest.fastapi.runtime`; `loom.celery.adapter` → `loom.celery.runtime`; `loom.prometheus.adapter` → `loom.prometheus.recorder`; `loom.core.transport.adapter` → `loom.core.transport.dispatcher`; `loom.core.command.adapter` → `loom.core.command.parser`; `loom.rest.adapter` → `loom.rest.parser`; `loom.rest.rest_adapter` → `loom.rest.dispatcher`; `loom.core.cache.abc.backend` → `loom.core.cache.abc.store`; `loom.core.stores.backend` → `loom.core.stores.plugin`; `loom.stores.sqlalchemy.backend` → `loom.stores.sqlalchemy.plugin`; `loom.stores.dynamodb.backend` → `loom.stores.dynamodb.plugin`; `loom.stores.mongo.backend` → `loom.stores.mongo.plugin`; `loom.ai.engines.pydantic_ai.provider` → `loom.ai.engines.pydantic_ai.plugin`; `loom.etl.backends.polars.provider` → `loom.etl.engines.polars.engine`; `loom.etl.backends.spark.provider` → `loom.etl.engines.spark.engine`; `loom.etl.runner._providers` → `loom.etl.runner._engines`; `loom.core.observability.runtime` → `loom.core.observability.observability`; `loom.core.projection.runtime` → `loom.core.projection.plan`; `loom.rest.fastapi.router_runtime` → `loom.rest.fastapi.router`; `loom.etl.backends` → `loom.etl.engines`; `loom.etl.checkpoint._backends` → `loom.etl.checkpoint._io`.
  - **Runtimes and composition:** `Adapter` → `Runtime`; `FastAPIAdapter` → `FastAPIRuntime`; `CeleryAdapter` → `CeleryRuntime`; `LambdaAdapter` → `LambdaRuntime`; `OverrideAdapter` → `OverrideRuntime`; `_HarnessAdapter` → `_HarnessRuntime`; `ObservabilityRuntime` → `Observability`; `RuntimeExecutor` → `UseCaseExecutor`; `RuntimeEvent` → `ExecutionEvent`; `_CeleryAsyncRuntime` → `_CeleryProcessBridge`; `_AsyncRuntimeProtocol` → `_ProcessBridgeProtocol`; `_build_async_runtime` → `_build_process_bridge`; `async_runtime` (Celery only) → `process_bridge`; `_RouteRuntime` → `RouteBinding`; `build_agent_runtime` → `build_agent_host`; `AiWiring.runtime` → `agent_host`; the composed log field `adapter` → `runtime`.
  - **Ports and implementations:** `LoomAdapter` → `UseCaseDispatcher`; `LoomRestAdapter` → `RestUseCaseDispatcher`; `AdapterRequest` → `ExecutionRequest`; `CommandAdapter` → `CommandParser`; `PydanticAdapter` → `PydanticCommandParser`; `MetricsAdapter` → `MetricsRecorder`; `PrometheusMetricsAdapter` → `PrometheusMetricsRecorder`; `PrometheusLifecycleAdapter` → `PrometheusLifecycleObserver`; `CacheBackend` → `CacheStore`; `cache_backend` → `cache_store`; `ContextFactory` → `ContextSupplier`; `ResourceManager` and `resource_manager_for` are removed from `loom.streaming.bytewax._operators` (callers use `ResourceLifecycle`; the class `ResourceManager` in `_resource_manager.py` stays); `StubCatalog` → `InMemoryCatalog`; `StubSourceReader` → `InMemorySourceReader`; `StubTargetWriter` → `InMemoryTargetWriter`; `StubRunObserver` → `RecordingRunObserver`.
  - **Stores and plugins:** `StoreBackend` → `StorePlugin`; `NoneBackend` → `NullStorePlugin`; `SQLAlchemyBackend` → `SQLAlchemyStorePlugin`; `DynamoDBBackend` → `DynamoDBStorePlugin`; `MongoBackend` → `MongoStorePlugin`; `StoreRuntime` → `StorePluginContext`; `BACKEND_ENTRY_POINT_GROUP` → `PLUGIN_ENTRY_POINT_GROUP`; `resolve_store_backend` → `resolve_store_plugin`; `Recipe.default_store_backend` → `default_store_plugin`; `StoreSpec.resolve_backend` → `resolve_plugin`; `store_backends` → `store_plugins`; the composed log field `backends` → `store_plugins`.
  - **ETL:** `BackendProvider` → `EtlEngine`; `PolarsProvider` → `PolarsEtlEngine`; `SparkProvider` → `SparkEtlEngine`; `load_backend_provider` → `load_etl_engine`; `_BACKEND_EP_GROUP` → `_ENGINE_ENTRY_POINT_GROUP`; pyproject targets `loom.etl.engines.polars.engine:PolarsEtlEngine` and `loom.etl.engines.spark.engine:SparkEtlEngine`; `HistorifyBackend` → `HistorifyOps`; `PolarsHistorifyBackend` → `PolarsHistorifyOps`; `SparkHistorifyBackend` → `SparkHistorifyOps`; `_CheckpointBackend` → `_TempIO`; `_PolarsCheckpointBackend` → `_PolarsTempIO`; `_SparkCheckpointBackend` → `_SparkTempIO`; `_InMemoryCheckpointBackend` → `_InMemoryTempIO`; `BackendProjectionLoader` → `BatchProjectionLoader`; `make_memory_loader` → `build_memory_loader` (the function only; the descriptor method stays); `make_sql_loader` → `build_sql_loader`; `FromDynamoDb` → `FromDynamoDB`; `DynamoDbSourceSpec` → `DynamoDBSourceSpec`; `DynamoDbSourceReader` → `DynamoDBSourceReader`.
  - **Streaming:** enum `Backend` → `TableEngine`; `IntoTable(backend=)` → `IntoTable(engine=)`. The YAML `backend:` key is unchanged.
  - **AI:** `AgentRuntime` → `AgentHost`; `AgentEngineProvider` → `AgentEnginePlugin`; `PydanticAIEngineProvider` → `PydanticAIEnginePlugin`; `engine_provider` → `engine_plugin`; `ProviderIsland` → `ModelBuilder`.
  - **Exceptions:** `RuleViolation` → `RuleViolationError`; `RuleViolations` → `RuleViolationsError`; `StoresNotCommitted` → `StoresNotCommittedError`; `UnknownRole` → `UnknownRoleError`; `UnknownPermission` → `UnknownPermissionError`; `JobDelayRefused` → `JobDelayRefusedError`.
  - **Methods:** `Runtime.bind` → `mount`; `bind_interfaces` → `mount_interfaces`; `bind_sql_endpoints` → `mount_sql_endpoints`; `bind_agent_endpoints` → `mount_agent_endpoints`; `bind_a2a_endpoints` → `mount_a2a_endpoints`; `StructBinder.bind` and `ConfigContext.bind` → `convert`; `ExecutionKinds.bind` → `register`; `DeferredScopedSettings.bind` → `attach`; `CachedCalls.bind` → `wrap_methods`; `SessionManager.dispose` → `close`; log event `SessionManagerDisposed` → `SessionManagerClosed`; `ApplicationHost.stop` → `shutdown`; `Outcome.of` → `from_exception`; `BuildContext.of` → `from_plan`; `Scope.of` → `from_segments`; `CommandStep.of` → `from_callable`; `StoresNotCommittedError.of` → `from_outcome`; `Delegation.of` → `from_caller`; `MissingDependency.of` → `from_import_error`; `JobSettings.of` → `options_for`; `_OpenToolset.of` → `from_toolset`; `MarkerDeclarations.of` → `from_analysis`; `_ResolvedRoute.of` → `RouteBinding.from_compiled_route`; `QueueConsumer.bind` → `from_application`; `Boundaries.of` → `boundary_for`.
  - **Booleans:** `InvocationOutcome.succeeded` → `has_succeeded`; the `phased` marker → `is_phased`; `InvocationScope.owned_here` → `is_owned_here`; `DependencyPath.revisits` → `has_revisit`; `Scope.per_execution` → `is_per_execution`; `SqlEndpointConfig.binds_identity` → `is_identity_bound`.
  - **Entry points:** group `loom.stores.backends` → `loom.stores.plugins`; group `loom.etl.backends` → `loom.etl.engines`. Third-party packages re-register. The YAML `backend:` key and the entry names (`sqlalchemy`, `dynamodb`, `mongo`, `none`, `polars`, `spark`, `pydantic-ai`) are unchanged.
  - **Error codes:** `ADAPTER_ALREADY_COMPOSED` → `RUNTIME_ALREADY_COMPOSED`; `ADAPTER_RECIPE_MISSING` → `RUNTIME_RECIPE_MISSING`; `HOST_STOPPED_WHILE_OPENING` → `HOST_SHUT_DOWN_WHILE_OPENING`.
  - **Parameters:** `create_app` / `compose` `adapter=` → `runtime=`; `IntoTable(backend=)` → `IntoTable(engine=)`; `observability_runtime=` → `observability=`; `engine_provider=` → `engine_plugin=`; `context_factories` → `context_suppliers`; Celery `async_runtime` → `process_bridge`; `mount_agent_endpoints` and `mount_a2a_endpoints` `runtime=` → `host=`; `StorePlugin.build` `runtime` → `context`.

- **core:** `Kernel.create(...)` is the only way to build the application core.
  `bootstrap_app` and `BootstrapResult` are removed, and `KernelRuntime` is
  `Kernel`: its own frozen dataclass (no longer a subclass of the bootstrap
  result) holding `container`, `compiler`, `factory`, `executor`, `registry`,
  `invoker` and an optional `metrics`. `create_fastapi_app` takes a `Kernel`
  and no longer checks at run time for a registered executor.
  **Migration:** `bootstrap_app(config, use_cases=...)` becomes
  `Kernel.create(config=config, use_cases=...)` (it also verifies the use cases'
  dependencies), `KernelRuntime` becomes `Kernel`, and `kernel.app` becomes
  `kernel.invoker`.
- **jobs:** group callbacks are removed: `dispatch_parallel(jobs)` takes no
  `on_all_success` or `on_any_failure` (the inline and recording transports
  accepted them and never called them, Celery refused them), `JobGroup.then()`
  (it always raised), `JobTransport.check_parallel_callbacks`,
  `MixedJobTransportsError` and `ErrorCode.JOB_BACKENDS_MIXED` are gone.
  `dispatch_parallel` still sends a group of jobs and returns their handles.
- **jobs:** `InlineJobTransport` and `AsyncioJobTimer` are adapters, imported
  from `loom.jobs.inline`; `loom.core.job` exports only the ports (`JobTransport`,
  `JobTimer`), `JobService` and the job values.
- **jobs:** `Backoff.delay(attempt, rng)` takes the `random.Random` that draws the
  jitter, and `JobRunner(rng=...)` supplies it once; a runner built without one
  draws from its own.
- **jobs:** abandonment is observable. `Abandoned.reason` is an `AbandonReason`
  (`attempts_exhausted`, `not_retryable`, `job_asked`, `cannot_wait`; the class and
  message of the error stay on `Abandoned.error`), `JobDelivery` carries the
  `queue` the job is configured for, and `ExecutionEvent.reason` carries the reason on
  `JOB_ABANDONED`. The runner logs one WARNING `Job abandoned` for every message it
  abandons, on every transport, with `job`, `queue`, `attempt`, `postponements`,
  `reason`, `error_type`, `error_message` and `task_id`; the Lambda SQS trigger no
  longer logs its own `SQS job failed finally`. `PrometheusMetricsRecorder` counts
  job events in `loom_job_events_total{kind, job, reason}`. The dead-letter
  attribute `loom.abandonment_reason` keeps its text.
- **jobs:** `EventTrigger.queued` is `is_queued`.
- **testing:** `LambdaWorker` closes through the function only: it owns the moto
  mock and its own setup client, and the function owns the application and its
  clients. A closed worker no longer raises `the worker is closed`.

- **model:** `ColumnType.kwargs` is a tuple of `(name, value)` pairs, so a column type is
  hashable as `Annotated` metadata must be; read one option with `ColumnType.option(name)`.
  **Migration:** `ColumnType("Time", kwargs={"timezone": True})` becomes
  `ColumnType("Time", kwargs=(("timezone", True),))`.
- **testing:** `make` builds the same values on every call, registered factories included.
- **testing:** a field a registered `SampleFactory` declares wins over the model's default, even
  with `__use_defaults__ = True`.
- **config:** the `ssm` and `secrets` resolvers leave the core. `SsmResolver`
  and `SecretsManagerResolver` are in `loom.connections.aws` (no longer
  exported by `loom.core.config`). The core's internal defaults contain only
  the technology-free `file` resolver.
  The composition, the ETL runner and the Bytewax runner register all three
  through `loom.connections.resolvers.built_in_resolvers()` and
  `with_built_in_resolvers()`; `loom check` still calls no resolver. Nothing
  under `loom.core` imports `loom.connections` now.
  **Migration:** `from loom.core.config import SsmResolver` becomes
  `from loom.connections.aws import SsmResolver`; a loader that relied on
  `loom.core.config.default_resolvers()` for `ssm` and `secrets` uses
  `loom.connections.resolvers.built_in_resolvers()`.
- **testing:** `InMemoryRepository` declares the key capabilities (`Readable`,
  `Creatable`, `Updatable`, `Deletable`), so a harness that injects it binds
  those DI keys, and it behaves like a real repository on the contract the
  adapters share: `create` keeps the id the command carries, a duplicate id
  raises `Conflict`, and `update` leaves the fields a command did not send.
  `loom.testing.make` also builds `PageParams`, `FilterParams` and `QuerySpec`
  with their declared defaults.
- **stores:** the repositories are named technology first, then port:
  `RepositorySQLAlchemy` is `SQLAlchemyRepository`, `RepositoryMongo` is
  `MongoRepository` and `RepositoryDynamoDB` is `DynamoDBRepository`;
  `DynamoUnitOfWork` and `DynamoUnitOfWorkFactory` are `DynamoDBUnitOfWork` and
  `DynamoDBUnitOfWorkFactory`.
- **stores:** the duplicate (store, table) refusal moves from
  `PackageScanner.discover` to `StoreCatalog.models_by_store`, the one place
  that groups models by store, so the composition refuses them and `discover`
  only lists the models. `RepositoryCatalog` applies the same check
  (`refuse_duplicate_tables`) and raises `ConfigError`, not `ValueError`.
  The single primary-key rule of the DynamoDB, Mongo and in-memory
  repositories is `single_id_attribute` in `loom.core.stores.repository.record`.
- **stores:** a repository no longer promises a lookup it cannot serve.
  `Readable` is now the lookup by primary key (`get_by_id`) and the new
  `FieldReadable` (`get_by`) is the lookup by any field; `RepoFor` composes
  both, and the SQLAlchemy and Mongo repositories declare both. The DynamoDB
  repository declares `Readable` only and drops `get_by` and `exists_by`: it
  reached nothing but the key and refused every other field at call time.
  Mongo `create_many(on_conflict=OnConflict.IGNORE)` no longer raises
  `UnsupportedQuery` inside a transaction: it reads the stored keys in the
  transaction first and inserts only the missing documents.
  **Migration:** a use case that injects `Readable[Model]` for `get_by`
  injects `FieldReadable[Model]`; on DynamoDB read by key with `get_by_id`.
- **connections:** the SDK client builders leave the core. `AwsClients`,
  `aws_island`, `AwsIsland`, `mongo_island`, `MongoIsland`, `clickhouse_island`,
  `ClickHouseIsland` and the `client` modules are now in `loom.connections.aws`,
  `loom.connections.mongo` and `loom.connections.clickhouse`;
  `loom.core.connections` keeps the settings, the value types and the new
  `AwsClientSource` port that `RuntimeProfile.aws` and the config resolvers
  accept. Nothing under `loom.core` imports an SDK.
  **Migration:** `from loom.core.connections.aws import AwsClients` becomes
  `from loom.connections.aws import AwsClients`; likewise for the islands and
  `loom.core.connections.<engine>.client`.
- **jobs:** `JobService` is the one public job API, and it is a class, not a
  protocol: it holds `run`, `dispatch_after_commit`, `dispatch_now` and
  `dispatch_parallel` once, builds a validated `JobDispatch` (options, countdown,
  envelope, callbacks, reserved payload keys) and sends it through the
  `JobTransport` of the effective queue. `JobTransport` is the port a transport
  implements (`send_after_commit`, `send` and `check_callbacks`); the
  transports are `InlineJobTransport` (`loom.jobs.inline`),
  `CeleryJobTransport` and `SQSJobTransport`. `JobRouter`, `InlineJobService`,
  `CeleryJobService` and `SQSJobService` are removed, and "backend" leaves the
  jobs vocabulary: `JobBackendContext`, `JobBackendError` and
  `MixedJobBackendsError` are `JobTransportContext` and `JobTransportError`
  (the mixed-transports error is gone with the group callbacks). `JobService(default, *, factory=None, executor=None,
  routes=None, settings=None, callbacks=...)` takes the transport first;
  `default_transport` and `transport_for(queue)` return the transport that
  serves a queue. `JobOptions.delivery_for` is the only builder of a
  `JobDelivery`, whose `task_id` reads `envelope.task_id`.
  **Migration:** inject `JobService`; rename the error and context types;
  `app.job_service: module:Class` now names a `JobTransport` built as
  `Class(context)`; a custom service that implemented the old protocol
  becomes a `JobTransport`.
- **jobs:** `RecordingJobService` is `RecordingJobTransport`
  (`app.job_service: loom.testing:RecordingJobTransport`). It records the same
  `DispatchedJob`s in `dispatched`, once the execution commits, but it is the
  transport, not the service: read it with
  `service.default_transport.dispatched`, and build a unit-test service as
  `JobService(RecordingJobTransport())`. A composed service still validates
  dispatches and runs jobs in process; one built without a factory and executor
  raises `NotImplementedError` from `run()` instead of `RuntimeError`.
  `loom.testing` also exports `JobTestData` and `NoopJob` to build valid
  envelopes, deliveries and dispatches through `make`, and a `DispatchedJob`
  carries the `task_id` and `trace_id` of its dispatch.
- **errors:** `CodedError.retryable` is `CodedError.is_retryable`, in every
  subclass (`PostCommitError` included). **Behaviour change:** the job runner
  asks only loom errors whether a failure is retryable, and every foreign
  exception is retried; a foreign exception that carries a `retryable = False`
  attribute used to be abandoned and is now retried until its attempts run out.
  Raise a loom error with `is_retryable = False`, or `JobAbandonment`, to give
  up.
- **jobs:** one word per concept: *postpone* is a job asking to run later,
  without failing and without spending an attempt; *retry* is running again
  after a failure, spending an attempt; *abandon* is giving up for good (the
  job asks, its error is not retryable, or its attempts ran out; on SQS the
  message goes to the dead-letter queue). Renamed, none aliased or re-exported:
  `JobRetry` is `JobPostponement`, `JobRejection` is `JobAbandonment`,
  `Deferred` is `Postponed`, `Rejected` is `Abandoned`,
  `EventKind.JOB_DEFERRED` and `JOB_REJECTED` are `JOB_POSTPONED` and
  `JOB_ABANDONED` (wire values `job_postponed` and `job_abandoned`),
  `Status.DEFERRED` and `REJECTED` are `POSTPONED` and `ABANDONED`,
  `Redelivery.defers` is `Redelivery.can_postpone` and `Redelivery.retries` is
  `Redelivery.can_retry`, `RetryPolicy.allows_attempt_after` is `can_retry_after`,
  `JobDelivery.deferrals` is `postponements`, and the `deferrals` keyword of a
  Celery job task is `postponements`. The SQS message attributes
  `loom.deferrals` and `loom.rejection_reason` are `loom.postponements` and
  `loom.abandonment_reason`; `DEFERRALS_ATTRIBUTE` and
  `REJECTION_REASON_ATTRIBUTE` are `POSTPONEMENTS_ATTRIBUTE` and
  `ABANDONMENT_REASON_ATTRIBUTE`; `SQSQueue.defer_batch` and `reject_batch` are
  `postpone_batch` and `abandon_batch`. `failure()` on a job outcome is
  `as_exception()`, defined only on `Failed` and `Abandoned`: match
  `Succeeded` and `Postponed` before asking. **Migration:** rename every use;
  a Celery message already in flight with `deferrals` must be drained first,
  and a dead-letter consumer reads `loom.abandonment_reason`.
- **jobs:** `SqsQueue`, `SqsQueues`, `SqsRecord` and `SqsSettlement` are
  `SQSQueue`, `SQSQueues`, `SQSRecord` and `SQSJobSettlement`;
  `AsyncioTimer` is `AsyncioJobTimer`; `SQSRecord.unreadable` (a string, empty
  when readable) is `unreadable_reason` (`None` when readable) with an
  `is_readable` property; `QueueConfig.refuse_misshapen` is
  `check_written_shape`, `SQSQueue.consumed_retries` is `retries_for`,
  `SQSQueue.unserved_policy` is `unknown_job_policy`, `QueueConsumer.unserved`
  is `unknown_job_policy`, `JobRunner.unrunnable` is `decide_unrunnable`,
  `BatchResult.merged` is `merge`, and `SQSRecord.resent` and `rejected` are
  `as_postponement` and `as_abandonment`. `RuntimeProfile.waits_in_process` is
  `can_wait_in_process` (and the `configure_job_service` parameter likewise).
  **Migration:** rename every use; there is no alias.
- **discovery:** the `app.discovery` block is removed, with its modes
  `interfaces`, `modules` and `manifest` and every key under them
  (`interfaces.modules`, `interfaces.warn_recommended`, `modules.include`,
  `manifest.module`); a configuration that still has
  `app.discovery` is refused at load. The manifest module attributes `MODELS`,
  `USE_CASES`, `INTERFACES`, `REPOSITORIES`, `JOBS` and `AGENTS` are gone.
  Removed paths, none re-exported: `loom.core.discovery.config`
  (`DiscoveryConfig`, `decode_discovery`, `discover`), `loom.core.discovery.interfaces`,
  `loom.core.discovery.manifest`, `loom.core.discovery.worker_manifest`
  (`WorkerManifestAttr`), `loom.core.contracts.manifest` (`AppManifestAttr`),
  `loom.celery.bootstrap.WorkerManifest`, `DiscoveryEngine` and its three
  engines. `loom.core.discovery.modules.ModulesDiscoveryEngine` is now
  `loom.core.discovery.scanner.PackageScanner`. **Migration:** declare
  `app.packages: [acme]`; every model, use case, job, REST interface and
  `Installer` defined in those packages and their subpackages is found, in
  module then qualified-name order. An entry may also be a single module,
  which is scanned on its own; a package is walked recursively, and a
  directory inside it that holds `.py` files but no `__init__.py` is refused
  with a `ConfigError` naming it. Replace a manifest `AGENTS` list with
  `app.agents: [globs]`.
- **jobs:** `JobService.dispatch` is renamed to `dispatch_after_commit`.
  **Migration:** rename every call; there is no alias.
- **jobs:** the `eta` parameter is removed from every dispatch API.
  **Migration:** pass `countdown` in seconds (0 through 900).
- **jobs:** `countdown` is bounded to 0 to 900 s on every backend. A countdown
  outside that bound, including negatives, raises `ValueError` on SQS, Celery,
  inline and `dispatch_now`, not `SQSDispatchError`. `SQSErrorCode.DELAY_TOO_LONG`
  is removed.
- **jobs:** each `sqs.queues.<name>` is a mapping `{url, abandoned}`, not a
  URL string; a string entry, or a `sqs.queues` that is no mapping, is refused
  at load, naming the mapping. `abandoned` is `dead_letter` (default) or
  `discard`. On a `dead_letter` queue the attempt limit is the `maxReceiveCount` of
  the queue's `RedrivePolicy`, and a job it serves may not declare
  `jobs.<Job>.retry.max_attempts` (start-up fails naming the rule;
  `jobs.defaults.retry.max_attempts` gives way to `maxReceiveCount`); on a
  `discard` queue `max_attempts` decides (default 3). A Lambda function
  consuming a queue fails start-up when `sqs.queues` does not map it, or when
  an `abandoned: dead_letter` queue has no `RedrivePolicy`, and logs the effective policy of
  its jobs; an application that only dispatches makes no `GetQueueAttributes`
  or `GetQueueUrl` call. `SQSQueueConfigError` is no longer importable from
  `loom.jobs.aws.sqs`: import it from `loom.jobs.aws.errors`. The deploy
  manifest version 3 includes `url` and `abandoned` in each entry of
  `queues`. **Migration:** write
  `<name>: {url: https://..., abandoned: dead_letter}` for each queue (`dead_letter`,
  the default, sends an abandoned message to the queue's dead-letter queue; `discard`
  deletes it), and give every `dead_letter` queue a dead-letter queue.
- **jobs:** the role of a function consuming an SQS queue needs
  `sqs:SendMessage`, `sqs:ChangeMessageVisibility` and `sqs:GetQueueAttributes`
  on the queue, and `sqs:SendMessage` and `sqs:GetQueueUrl` on its dead-letter
  queue (`docs/rest/celery.md`, "Dead letters and attempts"). A message sent
  to a dead-letter queue directly is moved back with `StartMessageMoveTask`
  and a `DestinationArn` set to the source queue ("Redrive to custom
  destination").
- **jobs:** the runner knows what its transport can do with a job that must run
  again, so each transport no longer corrects its decision afterwards.
  `JobRunner(invocation, *, redelivery, metrics=None)` takes a
  `loom.core.job.policy.Redelivery`: `DELAYED` (Celery, SQS standard queue,
  inline with a timer), `SAME` (an SQS FIFO queue: the same message comes back,
  with no per-message delay) or `NONE` (inline without a timer, as in a Lambda
  function). A `JobRetry` where the transport cannot wait is `Rejected` with the
  reason `cannot wait: <reason>`, and a failure is retried only where the
  transport redelivers it; `JOB_REJECTED` is emitted by the runner, and
  `JOB_DEFERRED` only for a job that really waits. The static `JobRunner.decide`
  is the instance method `runner.unrunnable(error, attempt, policy)`, which
  also emits its event; `JobSettings.without_waiting`, `JobSettings.one_attempt`,
  `RetrySource.NO_TIMER`, `ResolvedRetry.single_attempt` and
  `InlineJobService.settings` are removed, and
  `JobSettings.describe_retries(redelivery)` is the one owner of the policy
  line, which shows `max_attempts=1 (no redelivery)` for `NONE`. The inline
  service gets the application's metrics, as Celery and Lambda do. A Lambda
  direct trigger (`Redelivery.SAME`) rejects a `JobRetry` and fails a failure
  for Lambda to retry the event, but neither the Lambda context nor an
  asynchronous event carries the retry number: every run is attempt 1,
  `JOB_FAILED` and `JOB_REJECTED` are per invocation, and the trigger's
  `maximum_retry_attempts` governs the retries. A countdown
  above zero with no timer is still refused at dispatch with `JobDelayRefusedError`.
  **Migration:** pass `redelivery=` to a `JobRunner` built by hand and call
  `runner.unrunnable` where `JobRunner.decide` was called.
- **jobs:** a Lambda function consuming an SQS queue settles each message by
  what its job came to, through the `JobSettlement` port
  (`loom.core.job.settlement`) and `loom.jobs.aws.settlement.SqsSettlement`; the
  trigger only builds each delivery, runs it and hands the outcomes over. The
  attempt is the record's `ApproximateReceiveCount` and the deferrals its
  `loom.deferrals` attribute (a Lambda job always ran as attempt 1 before), and
  the envelope's `task_id`, which SQS dispatch now fills, is the delivery's
  `task_id`. A success makes no call to SQS and no message is ever deleted by
  loom: Lambda deletes every record not in `batchItemFailures`.

  | Outcome | Action | In `batchItemFailures` |
  |---|---|---|
  | Succeeded | none | no |
  | Rejected, `dead_letter` | sent to the dead-letter queue with the reason | only if its send failed |
  | Rejected, `discard` | none: an ERROR log with `outcome=discarded` | no |
  | Deferred, standard queue | sent again with `DelaySeconds` and one deferral more | only if its send failed |
  | `JobRetry`, FIFO queue | Rejected, reason `cannot wait: <reason>`: a FIFO queue takes no per-message delay | as Rejected |
  | Failed | `ChangeMessageVisibility` to the backoff delay | yes |
  | Attempts exhausted | Rejected | as Rejected |

  A final failure is rejected at once, so it goes to the dead-letter queue
  instead of burning `maxReceiveCount` or, with `retry_final` unset, being
  lost: `retry_final` is removed from `QueueSource`. API calls are grouped by
  action and queue, at most ten entries each; a failed entry lists only its own
  message, and a failed visibility change is logged and never aborts the batch.
  Each settlement call is bounded: an SQS client with a 1 s connect timeout, a
  1 s read timeout and one attempt. A timeout in the middle of a settlement
  redelivers the batch: messages may run twice, none is lost. A record never
  run (out of time, or behind a failed message on a FIFO queue) stays in
  `batchItemFailures` without a settlement and is not an attempt of the job,
  though SQS counts its delivery in `ApproximateReceiveCount`. A malformed
  message (`MalformedJobMessage` is no longer retryable) is rejected at once,
  with the error class as reason; a message naming an unknown job stays
  retryable, for a deploy that rolls out, but is bounded by the queue's limit
  (the `RedrivePolicy` `maxReceiveCount` on `dead_letter`, the default
  `max_attempts` on `discard`) and then rejected. The queue is read once, at
  Init: the settlement shares the consumer's queue, so settling a batch makes
  no metadata call. A function holds the retry policies its queue implies and
  no longer rewrites `application.job_settings`; a Lambda jobs function logs
  the one `Job retry policies` line of its consumed jobs, with
  `transport=sqs` and the queue. `loom.testing.TEST_QUEUE` is the
  `sqs.queues` entry that the default queue ARN of a `LambdaEvent` record
  names (`loom-jobs`, never the FIFO `loom-jobs.fifo` of a record built with
  `group_id`: pass `queue_arn=` for that): declare it in the test configuration,
  and a failed record of a test settles instead of logging that no queue
  matches. `loom.testing.LambdaWorker` composes and binds a jobs function over
  moto's AWS mock (the new `testing-aws` extra, `moto[sqs]`): it enters
  `mock_aws()` itself, creates the queue the function consumes where the
  configuration says (the URL's region, account and name) and, for a `dead_letter`
  queue, a dead-letter queue with a real `RedrivePolicy`, and exposes `sqs` (a
  boto3 client of the mock), `queue_url` and `dead_letter_url`. It sets no
  environment and creates the queue through the application's own `sqs` client:
  the region resolves as for the application (`aws.region`, a profile,
  `AWS_DEFAULT_REGION`) and moto's account is `MOTO_ACCOUNT_ID`, else
  `123456789012`; when the queue moto makes is of another region or account
  than the configured URL, a `ConfigError` names the URL it made, what differs
  and the way out. The application's `sqs` client carries a last `before-send`
  handler that refuses any request moto did not answer (`aws.url`,
  `AWS_ENDPOINT_URL*`, a profile `endpoint_url`, a dualstack endpoint), so
  nothing reaches the network and a live endpoint such as LocalStack is never
  touched. `QueueConfig` gives the `region`, `account_id` and `queue_name` of
  its URL. `worker.deliver(job, payload)` sends the job with
  the envelope and the queue placement `SQSJobService` uses, receives it (a real
  receipt handle and `ApproximateReceiveCount`) and invokes the function;
  `worker.redeliver()` does so for what the queue shows, up to the trigger's
  `batch_size`, so a failure comes back and is counted
  (`docs/rest/testing.md`). The account of the SQS ARN of test records and of
  `TEST_QUEUE` is now `123456789012`, the one moto answers for (the other test
  events keep `000000000000`). A record whose `ApproximateReceiveCount` is not a
  positive integer or whose `loom.deferrals` is not a non-negative one is
  malformed, and only it is rejected. The dead-letter policy of the consumed
  queue is read at Init, never during an invocation, with the application's own
  SQS client and its retries: `GetQueueAttributes` and `GetQueueUrl`, once per
  cold start; a botocore error, or a `RedrivePolicy` that is missing or
  unreadable, names the queue and stops start-up. A record settles only if its
  event source ARN is the consumed queue; any other is logged and listed until
  the queue's own `RedrivePolicy` dead-letters it.
- **jobs:** a rejected or exhausted Celery job is acknowledged and not
  retried: the worker stores it as `FAILURE` with the job's own error and sends
  its failure callback task once, and an eager `.get()` raises that error. Loom does no
  RabbitMQ dead-lettering on Celery. A deferral (`JobRetry`) now carries its
  `JobRetry` as the retry reason.
- **jobs:** `loom.core.job.JobCallback` is a base class, not a `Protocol`, and
  its `on_success` and `on_failure` do nothing until overridden (each may be
  `def` or `async def`); `loom.core.job.NullJobCallback` and a worker
  manifest's `CALLBACKS` are removed. The package scan finds every concrete
  `JobCallback` subclass defined in `app.packages` as it finds a `Job`; an
  abstract intermediate inherits `JobCallback` and `ABC` and is skipped when it
  declares an abstract method. Discovered callbacks
  are dependency-graph roots in every adapter, like jobs, so one injecting an
  unbound service is refused at start-up. `loom.celery` registers a success and
  a failure task for each; the `callbacks=` parameter is removed from
  `CeleryRuntime`, `loom.celery.bootstrap.bootstrap_worker` and
  `loom.celery.auto.create_app`. Every job service the composition builds
  (inline, Celery, recording, and custom backends using `context.callbacks`)
  refuses, with a `ValueError`, a dispatch naming a callback class the scan did
  not find; a service built by hand accepts any class.
  **Migration:** inherit from `JobCallback` in a package listed in
  `app.packages` and drop `callbacks=`; replace `NullJobCallback()` with
  `JobCallback()`; a class that only implemented the hooks is neither found nor
  registered.
- **composition:** the `modules=` parameter is removed from
  `compose_application`, `build_application`, `loom.composition.create_app`,
  `loom.rest.fastapi.auto.create_app`, `loom.celery.auto.create_app`,
  `loom.celery.bootstrap.bootstrap_worker` and the `LambdaTestClient`
  options. **Migration:** subclass `loom.core.di.Installer`, implement
  `install(self, container)` and define it in an `app.packages` package;
  installers run in module then qualified-name order, before the framework
  registers its own bindings. Substitutions in tests use
  `loom.testing.Override` (see Features, testing).
- **composition:** every adapter derives its recipe from the project's scan, so
  the `Installer` classes and agents found in `app.packages` run in every entry
  point, Celery and Lambda jobs workers included (they were dropped there).
- **composition:** the composition now scans `app.packages` before the adapter
  plans, so an unimportable package is refused before a configuration the
  adapter would refuse (for instance a Lambda function serving an SQL
  endpoint).
- **stores:** a model's repository has one binding, `RepositoryToken(Model)`,
  an `APPLICATION` singleton built once as before. `RepoFor[Model]` and every
  other capability key are aliases of it (`LoomContainer.register_alias`), so
  all of them, `catalog[Model]` and injection return the same object, with no
  extra work per request. Binding a double to a capability key alone is
  refused with a `ConfigError` naming `Override.repository`.

- **serverless:** the module `loom.serverless.aws.lambda_.checks` is now
  `loom.serverless.aws.lambda_.trigger_jobs` (`trigger_job`, `check_triggers`).
  `check_triggers` now takes a `Project` or the `CheckedProject` of
  `Project.check` instead of a `ConfigContext`, and reads the jobs from the
  scan that object holds, so `loom check --deploy` and the manifest scan
  `app.packages` once; `loom deploy manifest` now reports handler and function
  errors before trigger errors. The functions are now `TriggerJobs` methods; see its
  entry above for the migration.
- **core:** `DeployCheckRegistry` is now `CheckSet`, and `DeployCheckRegistry.load_installed`,
  `REST_CHECKS`, `Recipe.skip_checks`, `CheckedProject.skipped` and the
  `skip=` parameters of `run_deploy_checks`, `enforce_deploy_checks` and
  `Project.check` are removed: `Recipe.check_scope` (a `CheckScope`),
  `scope=` and `excluded=` replace them, and `build_manifest` takes the
  `Project` of a `CheckedProject`. Each `loom.deploy_checks` entry point is
  named by a configuration path and targets a `CHECKS` set (`logger`,
  `repository`, `audit` and `rest` are now `observability.log`,
  `stores.settings.cursors`, `stores` and `app.rest`). A third-party module a
  used set needs that is not installed is a `ConfigError` naming the path,
  the module and the extras, no longer a silent omission. **Migration:**
  register your own checks with `CheckSet.register` and point your entry
  point at the set; reinstall loom so the new entry-point names exist.
- **cli:** `loom check --skip` and `loom deploy manifest --skip` take
  configuration paths (`app.rest`), no longer ids or areas (`loom.rest`);
  `loom.rest.E001` and `loom.rest.W001` no longer fire for a configuration
  that declares no `app.rest`, except for one that serves HTTP (`app.entry:
  fastapi`, or a `services` entry with an `http` trigger), which
  requires it as start-up does; a `--skip` path that matches no check set and
  no declared key is a usage error (exit 2). **Migration:** replace
  `--skip loom.rest` with `--skip app.rest`.
- **core:** `Kernel.create` now runs `kernel.factory.verify()` before returning.
  Before: a use case with a missing binding, a dependency cycle or a main
  model with no repository failed at its first invocation. Now: it fails at
  start-up with `BootstrapError`, caused by `DependencyGraphError` (naming the
  path) or `UnservedModelError`. **Migration:** register
  required ports in a module passed to `Kernel.create`; handle start-up failure
  where the kernel is created rather than waiting for the first invocation.
- **core:** `UseCaseExecutor.bind_agent_resolver`, `bind_mcp_resolver`, their
  constructor arguments, and `Kernel.create(agent_resolver=, mcp_resolver=)`
  require an `ExecutionResolver` with `resolve(declaration, annotation)`.
  Before: positional `(name, identity)` or `(server, include, identity)`
  callables emitted `DeprecationWarning`. Now: they raise `TypeError`.
  **Migration:** wrap the resolver in an object implementing `resolve` and
  read the execution identity when the returned handle is called.
- **aws:** AWS clients are built from `AwsClientConfig`, and `loom.core.config.aws`
  is removed. Before: `decode_aws(written_aws(ctx), own, path, Target)` decoded
  a product section and `build_aws_client("dynamodb", config)` (or
  `aws_island(extra=...).build_aws_client`) built the client. Now:
  `Target.from_config(ctx, path, own=section, **over)` decodes it,
  `AwsClients(config).client("dynamodb")` builds the client with boto3's
  service name, and `AwsClientConfig.inherit(ctx, own, path)` returns the
  merged mapping. `AwsClients` opens one boto3 session per profile and builds one client
  per service and distinct client settings (region, endpoint, profile, pool,
  timeouts, retries), taking a lock only on the first creation of a client;
  the composition registers one as an `APPLICATION` singleton shared by the
  stores and the job backends and releases its connections when the application closes, while the
  config resolvers, the Prefect notifier and the ETL construct their own.
  `aws_island()` takes no argument and names the `aws` extra.
  `written_aws`, `inherit_aws` and `decode_aws` no longer exist and nothing is
  re-exported. **Migration:** replace those calls with the methods above;
  `loom.core.connections.aws.client.build_aws_client(session, service, config)`
  is the island's builder, called only by `AwsClients`, and its `**extra`
  options are gone.
- **aws:** the `dynamodb` and `sqs` extras are replaced by one `aws` extra
  that installs boto3 for every AWS service; `config-ssm` and `prefect` keep
  their own boto3 requirement. **Migration:** install `loom-kernel[aws]`
  instead of `loom-kernel[dynamodb]` or `loom-kernel[sqs]`. pip only warns
  about an unknown extra, so an un-migrated `loom-kernel[dynamodb]` installs
  without boto3 and fails at the first client build with an error naming the
  `aws` extra.
- **stores:** the `persistence:` YAML section is removed and `stores.settings`
  replaces it. Before: `persistence.cursors` and `persistence.rollback_timeout`
  configured cursor signing and the rollback budget. Now: `stores.settings` is
  a reserved name holding the settings every store shares (`cursors`,
  `rollback_timeout`); a store named `settings`, a `settings` key that holds
  `backend`, an unknown key under `stores.settings` and any `persistence` key
  (empty or not) raise `ConfigError` naming the replacement. A store takes no
  `settings` of its own: `cursors` and `rollback_timeout` are global.
  `StoreSpec.settings()` is renamed `StoreSpec.section()`. `ConfigKey.PERSISTENCE` and `ConfigKey.PERSISTENCE_CURSORS`
  are removed and `ConfigKey.STORES_SETTINGS` is added.
  `LOOM__PERSISTENCE__CURSORS__*` is now `LOOM__STORES__SETTINGS__CURSORS__*`,
  protected from `config.overridable` as before, and
  `LOOM__STORES__SETTINGS__POOL__SIZE` and its siblings are refused in
  a deployed environment: `stores.settings` is no store, so no `stores.*`
  entry opens it. **Migration:**

  | Old key | New key |
  |---|---|
  | `persistence.cursors.*` | `stores.settings.cursors.*` |
  | `persistence.rollback_timeout` | `stores.settings.rollback_timeout` |
  | `persistence:` | removed; loading it is a `ConfigError` naming `stores.settings` |
  | `LOOM__PERSISTENCE__CURSORS__*` | `LOOM__STORES__SETTINGS__CURSORS__*` (still refused outside local and test) |
  | `spec.settings()` | `spec.section()` |
  | (new) `stores.settings` | reserved; a store named `settings` is a `ConfigError` |
- **stores:** cursor paging is on only when `stores.settings.cursors` is
  configured, and a store takes no `settings` of its own. Before: a
  `sqlalchemy` or `mongo` store forced a signing key (`signed` by default), so
  an application that never pages by cursor needed unused keys or a permanent
  `loom.cursors.E001`; `stores.<name>.settings` accepted an empty mapping. Now:
  without `stores.settings.cursors` the composition builds and registers
  `CursorCodec.disabled()`, the application starts and `loom.cursors.E001`
  checks nothing; a route that
  declares `pagination: cursor` fails at start-up naming the route and the
  missing section (`InterfaceCompilationError`); a request for cursor mode on a
  route that allows the override answers `400 unsupported_query`; a repository
  call with `PaginationMode.CURSOR` raises `UnsupportedQuery`. Offset paging is
  unchanged. Configuring the section without a key still fails at start-up.
  `stores.<name>.settings` is a `ConfigError` pointing to `stores.settings`.
  `CursorCodec.from_context` and `Recipe.build_cursor_codec(ctx)` return
  `CursorCodec.disabled()` without the section (its `encode` and `decode`
  raise `UnsupportedQuery`, and `is_enabled` is `False`), where
  `Recipe.cursor_codec(ctx)` returned `None`; the repositories, compiler and
  registration modules always take and register a codec,
  `StorePluginContext.cursor_codec` is required, a cursor page is refused when the
  query starts (`CursorCodec.require_enabled()`), not only when a next page
  needs a token,
  and `StoreCapabilities.pages_with_cursors` is removed (nothing reads it). **Migration:** an
  application that pages by cursor keeps its `stores.settings.cursors`
  section; one that does not can delete it (and its unused keys); a custom
  backend's `capabilities()` drops the `pages_with_cursors` argument; code
  building a `StorePluginContext` passes `cursor_codec=` (`CursorCodec.disabled()`
  for none), and code testing a codec for `None` tests `is_enabled`.
- **discovery:** `DiscoveryResult.interfaces` is removed and
  `AppComponents.classes` is added: every concrete class the scan found. Core
  discovery no longer knows `RestInterface`; the REST adapter recognises its
  interfaces (`loom.rest.discovery.interfaces_in`) and folds the use cases their
  routes reference. **Behaviour change:** only the REST adapter folds route use
  cases into the discovered ones, so a Celery worker compiles the use cases of
  an interface only when it is passed to `CeleryRuntime(interfaces=...)`.
  `collect_use_cases_from_interfaces` is removed.
- **composition:** `Project.check` is `CheckedProject.load`
  (`loom.composition.checked`), with the same arguments and behaviour;
  `CheckedProject` is no longer in `loom.composition.project`.
- **streaming:** `DispatchTable` moved to `loom.streaming.core`; it is no longer
  exported by `loom.streaming.kafka`.
- **config:** `config.overridable` cannot open `app.entry_points` or
  `app.agents`, as it already could not open `app.packages`: loading refuses an
  entry that names them.
- **di:** `loom check` validates every literal and nested struct of a
  `ConfiguredInstaller` section that also holds placeholders; a nested keys
  error now names the key path (`acme.vault.pool: unknown keys [...]`).
- **testing:** a lazy `loom.testing` export names its extra only when the
  missing module is one of that export's dependencies; any other
  `ImportError` surfaces as it is.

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
  methods are gone and `ServiceManifest.event` is a `dict` with the same keys
  the removed `Route`, `HttpEvent` and `SqsEvent`
  structs encoded. The JSON does not change. `omegaconf` is bound to `<2.4`:
  the manifest reads its generated grammar (`loom.core.config._interpolations`).
  **Migration:** call `served_routes(source)` without building the interface
  list first, and read `ServiceManifest.event` as a `dict` with the keys of
  the removed structs.

- **lambda:** one runtime, `LambdaRuntime`, serves every Lambda function: it
  binds the handler of the trigger the deployed service declares. Nothing
  of the previous surface remains:

  | Before | Now |
  |---|---|
  | `LambdaHTTPAdapter()` | `LambdaRuntime()` |
  | `LambdaSQSAdapter(jobs=...)` | `LambdaRuntime(jobs=...)` on a service with `trigger: {source: jobs, queue: {name: ...}}` |
  | `app.entry: lambda_http` | `app.entry: lambda` |
  | `app.entry: lambda_sqs` | `app.entry: <service>` with `trigger: {source: jobs, queue: {name: ...}}` |
  | `lambda.functions.<f>.http: [...]` | `services.<name>.trigger: {source: http, interfaces: [...]}` |
  | `lambda.functions.<f>.auth` | `services.<name>.trigger.auth` |
  | `lambda.functions.<f>.sqs: true` | `services.<name>.trigger: {source: jobs, queue: {name: ...}}` |
  | `lambda.functions.<f>.queue`, `batch_size`, `batching_window_s`, `max_concurrency` | The same keys under `trigger.queue` (`queue` becomes `queue.name`) |
  | `lambda.functions.<f>.report_batch_item_failures` | Removed: `ReportBatchItemFailures` is always on |
  | `loom.serverless.aws.lambda_.http` | `loom.serverless.aws.lambda_.triggers.http` |
  | `loom.serverless.aws.lambda_.sqs.SQSBatchFailedError` | Removed: the batch always reports its failures |
  | `loom.serverless.aws.lambda_.sqs.SQSHandler` | `loom.serverless.aws.lambda_.LambdaHandler` |
  | `loom.serverless.aws.lambda_.LambdaHTTPHandler` | `LambdaHandler`; the class is internal |
  | `loom.serverless.aws.lambda_.sqs.DuplicateJobName` | `loom.core.discovery.worker.DuplicateJobName` |
  | `loom.serverless.aws.lambda_.sqs.MALFORMED_JOB`, `TIMEOUT_SAFETY_MARGIN_MS` | Internal |
  | `loom.testing.sqs_record(Job, payload, ...)` | `loom.testing.LambdaEvent.jobs(Job, payload, ...)` |
  | `loom.testing.sqs_raw_record(body, ...)` | `loom.testing.LambdaEvent.sqs_record(body, ...)["Records"][0]` |
  | Deploy manifest `manifest_version: 2` | `manifest_version: 4` describes each entry of `services`, with its runtime settings, and the queue attributes |

  `loom.serverless.aws.lambda_` exports `LambdaRuntime`, `LambdaHandler`,
  `LambdaUnservedConfigError` and `S3Object` only.

- **lambda:** a `jobs` trigger must declare `trigger.queue`, naming the
  `sqs.queues` entry it consumes: without it the configuration is refused at
  load, naming the service, and `loom deploy manifest` refuses it too.
  **Migration:** add `queue: {name: <queue>}` to the trigger.
- **lambda:** `ReportBatchItemFailures` is mandatory: the deploy manifest always
  declares `report_batch_item_failures: true`, and the key is removed from
  `trigger.queue` (it fails to load as an unknown field), with
  `QueueMapping.reports_batch_item_failures`, `JobsTrigger.reports_batch_item_failures`,
  `EventTrigger.reports_batch_item_failures`
  and `loom.serverless.aws.lambda_.SQSBatchFailedError` (with
  `SQSErrorCode.BATCH_FAILED`). **Migration:** drop the key and enable
  `ReportBatchItemFailures` on the event source mapping.

### config

- **config:** a `config.overridable` entry reaching
  `services.defaults.lambda.handler`, `app.discovery` or `services.*.trigger` stops every load, as one
  reaching `aws` or `sqs.queues` does; `app.*` is such an entry.
  **Migration:** remove such an entry from `config.overridable` and set the
  key in the deployed configuration.
- **config:** `LOOM_CONFIG` is renamed `LOOM_CONFIG_DIR` and `CONFIG_VARIABLE`
  is renamed `CONFIG_DIR_VARIABLE`. Before: `LOOM_CONFIG` named a file, a
  directory or a cloud URI and only `load_store_schema` read it. Now:
  `LOOM_CONFIG_DIR` names a directory only, and every entry point loads it
  when no path is given. `loom schema bootstrap` and `verify` take `--config`
  as an option that may be omitted, and the `loom schema bootstrap` success
  line is now `guard is installed and configured` (it named the config path).
  **Migration:** a directory: set `LOOM_CONFIG_DIR` to it. A file or a cloud
  URI: pass the path explicitly (`load_store_schema(path)`, `--config PATH`).

### errors

- **core:** `on_failure` receives the class and message of the error that
  failed a Celery job, whatever `result_serializer` (`json`, the loom default,
  or `pickle`) and whatever result backend. The dispatch carries the failure
  callback task name in the job's keyword arguments, not a Celery `link_error`,
  and the worker sends that task itself, whenever the job task ends with an
  error (a rejection, a worker that could not open its application, a soft time
  limit; not a retried failure), with `exc_type` and
  `exc_msg` taken from the error it raised: nothing is read back from the
  result backend, so an error whose `__init__` takes other arguments, such as
  `PostCommitError(committed=, failures=)`, arrives with its own class and its
  own message. Success keeps the native `link`. The failure callback is
  delivered at least once: a worker that dies between the send and the
  acknowledgement of the job repeats it, and a hard kill (hard time limit,
  out of memory, `SIGKILL`) cannot notify. A send that fails (broker down) is
  logged and the job still stores its own error. Deploy workers before
  dispatchers: a worker older than the dispatcher refuses the new
  `failure_callback` argument. A failure callback task now takes
  `exc_type` and `exc_msg` as arguments, so a dispatch made by an older version
  that still holds a `link_error` calls it with the class `Unknown` until it
  drains. `CodedError` also pickles and copies with its own class, `args` and
  attributes, slots included, without calling `__init__`; a `failures` entry
  that cannot be pickled still makes the whole error unpicklable.
- **errors:** `loom.core.errors` is a package split by area (`base`, `domain`,
  `auth`, `model`, `jobs`, `stores`, `codes`) and re-exports every error, so
  `from loom.core.errors import X` is unchanged. The errors below are
  importable only from `loom.core.errors`; their old paths, and the package
  re-exports that pointed at them, are gone:

  | Old path | New path |
  |---|---|
  | every class of the removed `errors` submodule of `loom.core.errors` | `loom.core.errors` |
  | `loom.core.uow.scope.ScopeOwnershipError`, `UnitOfWorkInsideScope`, `UndeclaredStoreWrite`, `NestedIdentityMismatch`, `NestedElevation`, `StoresNotCommittedError` (also `loom.core.uow.*`) | `loom.core.errors` |
  | `loom.core.uow.coordinator.UncomposedStore` | `loom.core.errors` |
  | `loom.core.job.handle.JobTimeoutError`, `JobFailedError` (also `loom.core.job.*`) | `loom.core.errors` |
  | `loom.core.job.router.MixedJobBackendsError` (also `loom.core.job.*`) | `loom.core.errors` |
  | `loom.core.engine.post_commit.PostCommitError` (also `loom.core.engine.*`) | `loom.core.errors` |
  | `loom.core.model._loom_type.BoundaryValidationError`, `UnsupportedBoundaryType` (also `loom.core.model.*`) | `loom.core.errors` |
  | `loom.core.repository.abc.errors.UnsupportedQuery` (also `loom.core.repository.abc.*`; the module is removed) | `loom.core.errors` |
  | `loom.jobs.aws.sqs.SQSDispatchError` | `loom.jobs.aws.errors` |
  | `loom.rest.auth.abc.AuthenticationUnavailable` | `loom.rest.auth.errors` (also `loom.rest.auth`) |
  | `loom.etl.backends._format_registry.UnsupportedFormatError` | `loom.etl.declarative` |

- **errors:** a `CodedError` code is a catalogue member, never a literal
  string: `CodedError(message, code=)` is typed `StrEnum`, `ErrorCode` gains
  `JOB_TIMEOUT`, `JOB_FAILED`, `JOB_BACKENDS_MIXED` and
  `BOUNDARY_TYPE_UNSUPPORTED` (same string values, mapped to 500 explicitly),
  and the SQS adapters' `sqs_*` codes are the members of
  `loom.jobs.aws.errors.SQSErrorCode`, which `SQSDispatchError(message, code=)`
  now requires. An application catalogue is its own `StrEnum`.
  `AuthenticationUnavailable` is a `SystemError`, so the generic retry and
  circuit-breaker handlers see the outage it reports.
  **Migration:** `CodedError(message, code="my_code")` →
  `CodedError(message, code=MyCodes.MY_CODE)` with `class MyCodes(StrEnum)`;
  `SQSDispatchError(message)` takes `code=SQSErrorCode.<member>`.

- **errors:** every error belongs to a family. `BoundaryValidationError` and
  `UnsupportedFormatError` are `DomainError`s (still `ValueError`s);
  `JobTimeoutError`, `JobFailedError`, `MixedJobBackendsError`,
  `PostCommitError`, `UnsupportedBoundaryType` and `SQSDispatchError` are
  `SystemError`s. HTTP statuses do not change. A
  `DomainError` is never retryable: Celery and the SQS consumers consume a
  job that raises one instead of requeuing it, and the streaming boundary
  files a `BoundaryValidationError` as a business error. `UnsupportedQuery`
  takes `(reason, *, backend=None, model=None)` and its message names the
  model and the reason, never the backend.

### rest

- **rest:** `RestUseCaseDispatcher.handle(use_case, request)` and the
  `loom.core.transport.UseCaseDispatcher` protocol take the use case **class** and
  build it inside its execution, as every other entry point does:
  `RestUseCaseDispatcher(executor, *, factory, error_mapper=None)` runs
  `executor.run(use_case, factory=factory, params=..., payload=...,
  identity=current_identity())`, so constructor ports, `Caller()` and
  per-execution adapters are injected by the container, as the request's
  caller. `ExecutionRequest.dependencies` is removed: repositories for
  `LoadById` / `Load` / `Exists` come from the executor's repository resolver
  (the kernel's executor resolves them from the container). **Migration**, one
  line per route: `RestUseCaseDispatcher(executor)` →
  `RestUseCaseDispatcher(kernel.executor, factory=kernel.factory)`, and
  `await adapter.handle(CreateUser(repo=users), ExecutionRequest(params=p,
  dependencies={User: users}))` → `await adapter.handle(CreateUser,
  ExecutionRequest(params=p))`, with `users` bound in the container.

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
  `worker.container.register(...)`) into an `Installer` in a package listed in
  `app.packages`; to reconfigure, build a new container (in tests, a new
  application, or `Override` on a composed one).
- **di:** sealing a container freezes its execution kinds. Before: a resolver
  could be bound after start-up. Now: after `seal()`,
  declaring a kind on `container.kinds` (`declare_type`, `declare_origin`,
  `refuse`) or binding its resolver (`container.kinds.bind`,
  `UseCaseExecutor.bind_agent_resolver`, `bind_mcp_resolver`) raises
  `ContainerSealed` and changes nothing. A singleton a lenient composition
  left unbuilt for an unbound `Agent()` or `Mcp()` kind therefore fails at
  every resolve; no resolver can be bound for it later.
  **Migration:** bind a resolver made after start-up
  (`application.kernel.executor.bind_agent_resolver(resolver)`) before the
  container is sealed: pass it to `Kernel.create(agent_resolver=...,
  mcp_resolver=...)`, or let the composed application's AI phase bind it.
- **core:** `Kernel.create` refuses a module that binds a key the kernel binds
  itself (`loom.core.bootstrap.kernel.KERNEL_KEYS`: `UseCaseFactory`,
  `UseCaseExecutor`, `UseCaseRegistry`, `ApplicationInvoker`): it raises
  `BootstrapError` naming the module and the key, where the kernel used to
  replace that binding without a word. A composed application also refuses a
  module binding `UseCaseFactory`, with `ReservedBindingError`, as it already
  did for the other three. The container `Kernel.create` returns stays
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
    (new; `stores.settings.rollback_timeout` is read the same way, both checked
    against `loom.core.model.types.PositiveSeconds`): a value that is not a
    finite number above zero is a `ConfigError`. It sets it for the process
    with `loom.core.identity.configure_delegation(seconds)`, which refuses
    the same values (`inf`, `nan`, zero, negative) with a `ConfigError`
    naming `identity.max_delegation_seconds`.
    No constructor takes it, two kernels in one process share it, and a kernel
    built with `Kernel.create` outside the composition uses the default. A caller always has a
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
    writes the identity with `Delegation.from_caller(caller, until).encoded()`.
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
    a caller past its deadline), `Delegation` (`Delegation.from_caller(caller,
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
    `Kernel.create(agent_resolver=..., mcp_resolver=...)` given
    `ExecutionResolver`s.
  - Each declaration resolves to one handle, built on its first resolve; the
    `Mcp()` handle looks its server's grant up on every call. A server that
    no `Mcp()` declaration reached at start-up raises the new
    `AgentRunErrorCode.MCP_SERVER_NOT_GRANTED` (authorization class), and so
    does `AgentHost.use_case_mcp_grant(server)`, which returned `None`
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
  - **Migration (signatures):** `UseCaseExecutor.bind_agent_resolver`,
    `bind_mcp_resolver` and the `agent_resolver=` and `mcp_resolver=`
    arguments of `UseCaseExecutor` and `Kernel.create` now require a
    `loom.core.execution.ExecutionResolver`, as described in the breaking
    change above. In the private `loom.ai.execution._handle` module, the
    `agent_marker_resolver(runtime, ...)` and `mcp_marker_resolver(runtime,
    ...)` functions are replaced by the `AgentMarkerResolver` and
    `McpMarkerResolver` classes, which take the same arguments and accept
    both resolver shapes. Inside an execution, an identity passed to the
    legacy shape must be the execution identity, or `IdentityFixed` is
    raised. `_UnavailableMcpHandle` is removed.
    `loom.ai.execution._grants.McpGrantView` and `SqlGrantView` lose their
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
- **ai (private modules):** `loom.ai.execution._hooks`, `_conversation` and
  `_bounded` merge into `loom.ai.execution._turn`: `TurnCallbacks(plan,
  identity, interaction_id, conversation_id, invoker)` runs the conversation
  loader (`conversation()`) and the output hook (`events()`, `terminal()`),
  and builds both commands (`command()`, `hook_command()`).
  `CompiledOutputHook.step` and `CompiledConversation.step` name the step in
  logs and errors. The fixed client texts and the denial table live in
  `loom.ai.errors` (`HOOK_FAILED_MESSAGE`, `NO_TERMINAL_MESSAGE`,
  `DENIED_MESSAGE`, `DENIALS`).
  `loom.ai.execution._health` merges into `_lifecycle` (`AgentHealth` is still
  exported by `loom.ai.execution`). `loom.ai._roles.bound_query_roles` becomes
  `CompiledSqlCapability.roles_of(identity)`. In the pydantic-ai engine,
  `build_capabilities(plan)` drops `container`, `native_capability(capability)`
  drops `context`, `capability_deps` becomes `bundle_container` (read by the
  `sql` tool only) and `CapabilityDeps` is removed,
  `_failures.classify` becomes `Outcome.from_exception`, and
  `loom.ai.execution._grants.INTERRUPTED_CALL_CODE` is removed
  (`AgentRunErrorCode.MCP_CALL_INTERRUPTED` is the code). **Migration:** code
  importing these private names (tests patching them included) imports the
  new owner listed above.

### stores

- **stores:** `RepoFor` now includes `BulkCreatable`, whose
  `create_many(data, *, on_conflict=OnConflict.ERROR)` the SQLAlchemy, Mongo
  and DynamoDB repositories already implement. **Migration:** a third-party
  repository typed as `RepoFor` must implement `create_many`.
- **stores:** the store ports moved under `loom.core.stores`, with no
  re-exports left at the old paths. **Migration:** update the imports:

  | Old | New |
  |---|---|
  | `loom.core.repository` and `loom.core.repository.abc` | `loom.core.stores.repository` |
  | `loom.core.repository.abc.repo_for` | `loom.core.stores.repository.capabilities` |
  | `loom.core.repository.abc.{checks,cursor,query,query_compiler,repository,session_scope}` | `loom.core.stores.repository.{same name}` |
  | `loom.core.repository.{mutation,record,registration,registry}` | `loom.core.stores.repository.{same name}` |
  | `loom.core.uow` and `loom.core.uow.{abc,alone,coordinator,scope}` | `loom.core.stores.uow` and `loom.core.stores.uow.{same name}` |
  | `loom.core.persistence` | `loom.core.stores` |
  | `loom.core.persistence.abc` | `loom.core.stores.plugin` |
  | `loom.core.persistence.stores` | `loom.core.stores.catalog` |
  | `loom.core.persistence.{audit_checks,database,elevation,none,profile,registry}` | `loom.core.stores.{same name}` |
  | `loom.core.connections.relational` | `loom.core.stores.database` |
  | `loom.core.backend.sqlalchemy` | `loom.stores.sqlalchemy.schema` |
  | `loom.core.backend.{core_model,scoped_ddl}` | `loom.stores.sqlalchemy.{same name}` |
  | `loom.core.backend` and `loom.core.backend.protocol` (`PersistenceBackend` protocol) | removed |
  | `loom.core.repository.sqlalchemy` and every module below it (`backend`, `repository`, `uow`, `session_manager`, `rls`, `migrations`, `query_compiler`, ...) | `loom.stores.sqlalchemy` and the same module below it |
  | `loom.core.repository.sqlalchemy.rls.guard/*.sql` (package data) | `loom.stores.sqlalchemy.rls.guard/*.sql` |
  | `loom.core.locator.load_application` and `loom.core.locator.Application` | `loom.stores.sqlalchemy.alembic.load_store_schema` and `loom.stores.sqlalchemy.alembic.StoreSchema` |
  | `loom.core.locator.{add_code_path,DEFAULT_CODE_PATH}` | unchanged |
  | `loom.core.repository.dynamodb` and every module below it (`backend`, `repository`, `uow`, `registry`) | `loom.stores.dynamodb` and the same module below it |
  | `loom.core.repository.mongo` and every module below it (`backend`, `repository`, `uow`, `ids`, `query_compiler`, `values`, `registry`) | `loom.stores.mongo` and the same module below it |
  | `loom.core.repository.dynamodb.repository.run_in_executor` | `loom.core.concurrency.run_in_executor` |
  | `loom.core._async` (`run_to_completion`, `held_task`, `discard_outcome`) | `loom.core.concurrency` |
  | `loom.core.repository` (the leftover adapter package) | removed |
  | `loom.core.sql` and `loom.core.sql.{abc,caller_bound,config,roles,service}` | `loom.core.stores.sql` and `loom.core.stores.sql.{same name}` |
  | `loom.core.sql.clickhouse` and every module below it (`executor`, `registry`) | `loom.stores.clickhouse` and the same module below it |
  | `loom.core.sql.loader` (`sql_island`, `SqlIsland`) | removed; the composition root loads `loom.stores.clickhouse` itself |
- **stores:** the SQLAlchemy store and its schema loader live under
  `loom.stores.sqlalchemy`, and `loom.core` imports neither `sqlalchemy` nor
  `loom.stores`. The `sqlalchemy` entry point of `loom.stores.plugins`
  now targets `loom.stores.sqlalchemy.plugin:SQLAlchemyStorePlugin`.
  **Migration:**
  - Alembic `env.py` files importing `loom.core.repository.sqlalchemy.migrations`
    or `loom.core.locator.load_application` import
    `loom.stores.sqlalchemy.migrations` and
    `loom.stores.sqlalchemy.alembic.load_store_schema`.
  - Alembic revision files importing `migrations.operations`,
    `ENV_TEMPLATE_PATH` or `alembic_config` take them from
    `loom.stores.sqlalchemy.migrations`.
  - Logger names come from `__name__`, so every `observability`
    `named_levels` key naming `loom.core.repository.sqlalchemy` (or a module
    below it) must name `loom.stores.sqlalchemy` instead, or it stops matching.
- **stores:** the DynamoDB and Mongo stores live under `loom.stores.dynamodb`
  and `loom.stores.mongo`. The `dynamodb` and `mongo` entry points of
  `loom.stores.plugins` now target
  `loom.stores.dynamodb.plugin:DynamoDBStorePlugin` and
  `loom.stores.mongo.plugin:MongoStorePlugin`. `run_in_executor` is public API
  at `loom.core.concurrency`. `loom.core.repository` is gone.
  **Migration:** update the imports in the table above.
- **stores:** the backend contract carries the store vocabulary, and the entry
  point group moves with it. A third-party backend package must re-register
  its entry point under `[project.entry-points."loom.stores.plugins"]`
  (`loom.persistence.backends` lists nothing any more) and implement
  `StorePlugin`.
  **Migration:**

  | Before | After |
  |---|---|
  | `PersistenceBackend` | `StorePlugin` |
  | `PersistenceWiring` | `StoreWiring` |
  | `BackendRuntime` | `StorePluginContext` |
  | `resolve_backend` | `resolve_store_backend` |
  | `unknown_backend_message` | private |
  | `CompositionSource.backend()` | `Project.resolve_store_backend()` |
  | `loom.composition.phases.Stores.backends` | `Stores.store_backends` |
  | `Recipe.default_backend` | `Recipe.default_store_backend` |
  | entry point group `loom.persistence.backends` | `loom.stores.plugins` |
  | `docs/rest/persistence-backends.md` | `docs/rest/stores.md` |
- **stores:** `BulkCreatable.create_many` takes a keyword-only
  `on_conflict: OnConflict = OnConflict.ERROR`, and `CachedRepository`
  always passes it to the repository it wraps. Before: a custom repository
  declaring `BulkCreatable` implemented `create_many(data)`. Now: calling it
  through the cache raises `TypeError`. **Migration:** add
  `*, on_conflict: OnConflict = OnConflict.ERROR` to the custom
  `create_many` (`OnConflict` from `loom.core.stores.repository`) and honour or
  refuse `OnConflict.IGNORE`.
- **stores:** the store and composition names that were nouns or bare
  participles now carry a verb or a role. The behaviour is the same.
  **Migration:** rename every use.

  | Before | After |
  |---|---|
  | `loom.core.locator.Application.guarded` | `StoreSchema.is_guarded` |
  | `loom.core.locator.Application.active_audited` | `StoreSchema.recording_audit_tables` |
  | `StoreCapabilities.serves_models` | `StoreCapabilities.can_serve_models` |
  | `StoreCapabilities.transactional` | `StoreCapabilities.is_transactional` |
  | `Participant.transactional` | `Participant.is_transactional` |
  | `UnitOfWork.transactional` (the `ClassVar` of every unit of work) | `UnitOfWork.is_transactional` |
  | `ScopedElevationSink.of(wirings)` | `ScopedElevationSink.from_wirings(wirings)` |
  | `Recipe.cursor_codec(ctx)` | `Recipe.build_cursor_codec(ctx)` |

  The `application` parameter of `verify`, `check`, `create_schema`,
  `ensure_range_partitions`, `detach_range_partitions`, `rls_session_settings` and
  `scope_protection_hook`, which takes a `StoreSchema`, is now `schema`;
  pass it positionally, or rename the keyword. The messages that said
  "persistence backend" (for example `Unknown persistence backend 'x'`) say
  "store backend".

- **composition:** the composition is composed and served through `Project`.
  Before: `CompositionSource.load(...)` loaded the configuration and
  `build_application(...)`, `compose_application(source, adapter)`
  and `load_source(...)` composed it. Now: `Project.load(...)` loads it,
  `project.compose(adapter)` returns the `Application` and
  `project.serve(adapter)` mounts the adapter's transport on it;
  `create_app` stays the only shortcut. `build_application`, `load_source`
  and `compose_application` no longer exist and nothing is re-exported; the
  module `loom.composition.source` is now `loom.composition.project`. The
  `caller` that names an entry point in a path error defaults to
  `Project.load`.

  | Before | After |
  |---|---|
  | `loom.composition.CompositionSource` | `loom.composition.Project` |
  | `loom.composition.source.CompositionSource` | `loom.composition.project.Project` |
  | `loom.composition.source.AppConfig` | `loom.composition.project.AppConfig` |
  | `build_application(*paths, adapter=a, **load)` | `Project.load(*paths, **load).compose(a)` |
  | `compose_application(source, a)` | `source.compose(a)` |
  | `load_source(*paths, **load)` | `Project.load(*paths, **load)` |
  | `Runtime.recipe(source)` parameter | `Runtime.recipe(project)` parameter |

  **Migration:**

  ```python
  # before
  application = build_application("config/base.yaml", adapter=adapter, environment="test")
  source = load_source("config/base.yaml")
  application = compose_application(source, adapter)

  # after
  application = Project.load("config/base.yaml", environment="test").compose(adapter)
  source = Project.load("config/base.yaml")
  application = source.compose(adapter)
  ```
- **jobs:** one retry model replaces `__retries__`. `Job.__retries__`,
  `JobConfig.retries` and the `jobs.<Job>.retries` key are removed (a
  configuration that still sets `retries` fails composition),
  `loom.core.job.outcome.is_retryable` is removed, and
  `loom.core.job.run.run_job` is replaced by
  `loom.core.job.run.EnvelopeInvocation` driven by `JobRunner`. The event kinds
  `JOB_RETRYING` and `JOB_EXHAUSTED` are now `JOB_FAILED` (an attempt failed and
  another follows) and `JOB_REJECTED` (the job will not run again), `JOB_DEFERRED`
  is new, and `Status.RETRYING` and `Status.EXHAUSTED` are now `Status.DEFERRED`
  and `Status.REJECTED`. A Celery task registers with `max_retries=None`
  and takes a `deferrals` argument; a task name and its other arguments are
  unchanged. **Migration:** replace `__retries__ = 3` with
  `__retry__ = Backoff(first_s=5, factor=2, max_s=300)` for the delay, and set the
  attempt limit in YAML: `jobs.<Job>.retry: {max_attempts: 4}` (attempts include
  the first, so `retries: 3` is `max_attempts: 4`), or for every job
  `jobs.defaults.retry`. Raise `JobRetry(reason, delay_s)` to run again later
  without using an attempt and `JobRejection(reason)` to give up; read the
  attempt with a `delivery: JobDelivery | None = Delivery()` parameter on
  `execute` (`loom.core.use_case.Delivery`, a marker like `Caller()`; a job run
  by another job gets `None`).


## ✨ Features

### jobs

- **jobs:** `jobs.shutdown` sets what stopping the application does with the delayed
  jobs the inline timer holds: `mode: cancel` (default, as before) drops them and logs
  one warning; `mode: wait` runs every pending step, and the steps they schedule, until
  none is left or `timeout_s` is over, then drops and logs the rest. A `timeout_s`
  with `cancel`, a timeout of zero or less and an unknown mode are a `ConfigError` at
  start-up and in `loom check`. `Application.running()` exit stays the only trigger;
  Celery and SQS are unaffected. `ManualTimer(JobShutdown(...))` honours the same
  contract in fake time (`lost`), and `JobTimer` gains `close()`: the application closes
  a timer a test bound like the one it builds.

### model

- **model:** business keys and derived keys. A model declares
  `__business_key__ = BusinessKey("portal", "external_id")`, the fields that identify one
  entity at its grain, unique over all of them; `ColumnField(primary_key=True,
  derived=KeyHash.uuid5(namespace))` (or `KeyHash.sha256()`) makes the single `str` primary key
  a pure function of that key. `Model.key_for(row)` returns the id for a model, a command or a
  mapping, reading only the business-key fields in their declared order, and
  `verify_keys(model, rows)` reports the rows whose id does not match. The model computes its
  id when it is built (constructor, decode, convert) if the id is unset and every business-key
  field is present, and never recomputes a supplied id, so reads do no hashing; an application
  `__post_init__` keeps working without `super()`. The canonical form of each
  value (NFC strings, normalised `Decimal`, UTC `datetime`, and so on) has one owner,
  `loom.core.model.keys`, and golden vectors pin the formula. Startup refuses an unknown or
  nullable key field, a derived field that is not the single `str` primary key, and a model
  field named `key_for`. A business-key field of a derived model that the store sets after the
  insert (`server_default`, `server_onupdate`, `autoincrement`) is refused with `ConfigError`:
  use a business-time field such as `observed_at`, not `created_at`. See the business keys
  guide for when to derive and how to migrate a changed definition.
- **stores:** every repository (SQLAlchemy, Mongo, DynamoDB, `InMemoryRepository`) fills the
  derived id through one choke point, `loom.core.stores.repository.record.creation_values`: it
  completes an unset id, and refuses (`BoundaryValidationError`) a supplied id that does not
  match `Model.key_for(row)`, a row missing a business-key field, and an update that writes a
  business-key field. SQLAlchemy creates a `UNIQUE` over the business key and
  `create_many(on_conflict=IGNORE)` skips the rows whose business key exists, so with a business
  key the conflict target is the key, not the primary key. Mongo does not manage indexes: create
  the unique index yourself. DynamoDB refuses a `BusinessKey` without a derived key at startup
  (`ConfigError`). Writes that bypass the repository (ETL, streaming, raw SQL) do not derive keys
  yet.
- **model:** `CreatedAtField()` and `UpdatedAtField()` declare the timestamp columns one at a
  time; `TimestampedModel` is defined with both and behaves as before. The DynamoDB repository
  now stamps `ServerDefault.NOW` fields on create and `ServerOnUpdate.NOW` fields on update, as
  the Mongo repository does.

### composition

- **composition:** a `ConfiguredInstaller`'s settings inherit the top-level `aws:`
  section as loom's own store plugins do: any field typed `AwsClientConfig` (or
  a subclass), nested anywhere (structs, optional fields, lists, mappings),
  takes the keys it does not set from `aws:`, and the field's own values win.
  `loom check` judges the inherited values, with the `aws:` section as written.
  `AwsInheritance` owns the walk, and `AwsClientConfig.inherit_from` the merge
  that the store plugins' `AwsClientConfig.inherit` shares.
- **composition:** `Recipe.aws` is the application's one `AwsClients`; the
  testing harnesses (`HttpTestHarness`, `LambdaTestClient`, `OverrideRuntime`)
  take `aws=` to supply a recording or fake one that the stores, the job
  transports and the container all use. See `docs/rest/testing.md`.
- **composition:** `Installer.resources(container)` lets an application declare
  what it opens and closes. The resources it returns (default none) are opened
  by `Application.running()` after the stores and before the job timer and get
  the guarantees of loom's own: a failure while opening closes what already
  opened, every resource closes even when another fails, `check` runs right
  before it opens and in `Application.check()`, and `readiness` answers the
  health probe under its `readiness_key`. `Resource`, `ResourceKind` (new
  member `APPLICATION`, the default kind) and `closing` now live in
  `loom.core.resources` (they were `loom.composition.resources`). Two
  resources with the same `kind:name` or readiness key are a `ConfigError`
  naming both owners.
- **composition:** `Installer.from_config(config)` is how composition builds
  every discovered installer; the base returns `cls()`. `ConfiguredInstaller[SettingsT]`
  declares `section` and `settings_type`, decodes that section once with
  `ConfigContext.section` and exposes it as `self.settings`. A missing or invalid
  section is a `ConfigError` naming the section and the installer, at startup and
  in `loom check`, which calls `Installer.check_config` instead: it reads the
  section as written and resolves no placeholder, decoding in full a section
  with none and judging the shape (existence, forbidden keys, required fields)
  of one that holds `${...}` values. A consumer's production modules no longer travel
  through `Recipe.overrides`, which stays test-only.
- **composition:** `app.entry_points: [group, ...]` scans the module of every
  installed entry point in those groups like an `app.packages` entry, so an
  installed plugin's models, use cases, jobs and installers are found without
  the YAML naming its package. A group no installed distribution provides is a
  `ConfigError` at startup and in `loom check`.
- **composition:** `app.packages` recursively scans models, use cases, jobs,
  REST interfaces and `Installer` classes, skipping abstract classes, classes
  imported from elsewhere and models without their own `__tablename__`; two
  models serving one table in a store, or a module that fails to import, are a
  `ConfigError` naming the modules. `app.agents` lists agent artifact globs
  for applications with or without Python components.
- **composition:** `Project.check(*paths, config_dir=, environment=, excluded=)`
  loads the configuration as written, resolving no placeholder, applies the
  structural rules start-up applies (`app.name` required, a `${...}`
  placeholder counting as present; `app.discovery` refused; the backend of
  every declared store registered and installed, with the start-up message),
  runs the deploy checks of the configuration paths it declares and returns a
  `CheckedProject` (`config`, `environment`, `report`, `config_root`,
  `code_path`, `project`, the `Project` of the configuration as written, and
  `discovered`, its scan of `app.packages` with the `app.agents` globs, run once). `loom check --deploy`
  and `loom deploy manifest` run through it and share that one scan; the CLI
  also refuses misdeclared lambda triggers, which no `--skip` leaves out.
- **core:** the entry-point group `loom.deploy_checks` maps a configuration
  path to the `CheckSet` validating it; a package shipping checks registers
  there. A set is imported only when the process uses its path (declared,
  required by the process and not excluded), so a deployment without FastAPI
  that declares no `app.rest` never imports the REST checks. loom registers
  `observability.log`, `stores`, `stores.settings.cursors` and `app.rest`;
  the report lists the paths `checked` and `skipped`, and `loom check` prints
  them, so `loom.audit.W001` now also runs at deployed start-up.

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

- **rest:** a `CodedError` subclass declares its own HTTP answer, so domain code no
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
  or does not return a mapping. FastAPI and the Lambda HTTP runtime give the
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

- **jobs:** `dispatch_now` sends a job immediately, on every backend, outside
  the post-commit channel; inline runs it now. The caveat about the caller's
  writes is in its docstring and docs.
- **jobs:** `app.job_service` (`inline`, `celery` or `module:Class` built with
  a `JobBackendContext`) names the job backend; queues listed in
  `celery.queues`, but Celery's default queue, go to Celery through the new
  `JobRouter`. Use cases keep
  injecting `JobService`.
- **jobs:** `app.job_service: sqs` (extra `loom[aws]`) sends each job to the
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
  `batching_window_s` and `max_concurrency`; the handler reports the failed
  messages alone.
- **jobs:** fix: `loom-kernel[celery]` now installs a redis-py compatible with
  kombu's Redis transport (`celery[redis]`), instead of pinning `redis<6`,
  with which a Redis broker failed at start with
  `kombu.exceptions.VersionMismatch`. This also affects 11.0.0.
- **jobs:** fix: a prefork worker forks its children when
  `worker_pool_start_method` is `fork`, Celery's default. On macOS billiard
  started them as fresh interpreters that had neither the tasks Loom registers
  at start-up nor its lifecycle signals, so every job failed with
  `NotRegistered`. This also affects 11.0.0.
- **jobs:** `JobRunner` is the one place that decides whether a job run
  succeeded, defers (`JobRetry`), fails (retried after the job's `Backoff`, full
  jitter, capped at 900 s) or is rejected (`JobRejection`, an error whose
  `retryable` is `False`, or attempts exhausted: the reason is the error class),
  and it emits `job_started`, `job_succeeded`, `job_deferred`, `job_failed` and
  `job_rejected` to the metrics recorder it is given. The retry policy resolves from
  `jobs.<Job>.retry`, `jobs.defaults.retry`, `__retry__` and the loom default
  (`Backoff(5, 2, 300)`, 3 attempts), each partial section inheriting the layer
  below; each process that runs jobs logs one `Job retry policies` line at
  start-up with each job's policy and the layer it came from, per field when
  the layers differ, naming its `transport` (`inline`, `celery` for a worker,
  `sqs` for a function consuming a queue); a process that only dispatches (a
  Celery or SQS producer) applies no policy and logs none, and one with two
  transports logs two lines. `JobRetry` and `JobRejection` are
  logged as `[SIGNAL]` at INFO and reported as `exec_error` with status
  `deferred` or `rejected`, not as failures. `max_attempts` must be at least 1.
  `JobEnvelope` has an optional `task_id`.

### lambda

- **lambda:** event triggers: `trigger: {source: eventbridge | s3 | sns |
  schedule, job, identity}` runs the job for each event, directly or through
  a `queue:` block, as the configured identity only. A failed job fails the
  event, which Lambda retries, then sends to its on-failure destination;
  through a queue it is reported, then dead-lettered. See "Event triggers" in
  the composition guide.
- **lambda:** `loom deploy manifest <config> [--service x]` prints a
  versioned JSON manifest (`manifest_version: 4`) of each service of
  `services` for a deployment tool: the code path and
  queues once, then per service its runtime, its trigger's `source` and `via`, what its
  event needs deployed (http routes and `auth`, the queue and its event
  source mapping, or a direct trigger's job, identity and `on_failure`), and
  the secret and SSM parameter names it resolves (never values; no resolver
  runs). It runs the deploy checks of `loom check --deploy` first, prints
  their findings to stderr and no manifest when one fails. A trigger that consumes a queue must name its
  entry in `sqs.queues`.
- **rest:** `loom.rest.E001` also fails a `services.<name>.trigger.auth`
  that names no mechanism (`{}`, `jwt: null`, `custom: false`): it replaces
  `app.rest.auth` for that service.
- **lambda:** a Lambda function hosts the `ai` section and manifest `AGENTS`
  on every trigger (`http`, `jobs`, `eventbridge`, `s3`, `sns`, `schedule`). The agent host and every reachable MCP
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

- **testing:** `ManualTimer` replaces the timer of the inline job service:
  `Override.instance(JobTimer, ManualTimer())`. A dispatch with a countdown,
  a `JobRetry` or a failure backoff waits until `await timer.advance(seconds)`
  moves the clock past it, then runs, in order, with the steps it schedules.
  Nothing sleeps.
- **testing:** `loom.testing.Override.repository(Model, double)` and
  `Override.instance(Key, value)`; `HttpTestHarness(overrides=[...])` and
  `LambdaTestClient(..., overrides=[...])` compose once, and
  `with harness.overriding(Override.repository(Model, double)):` swaps the
  singleton of the model's one binding and restores it on exit, with no
  recomposition. It is `LoomContainer.overriding(key, instance)`, usable on
  any `APPLICATION` binding; classes compile again at their next build, and a
  singleton already built from the old value keeps it.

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

- **stores:** a store backend that needs a third-party module that is not
  installed fails with a `ConfigError` naming `stores.<key>.backend`, the module
  and the extras of the distribution that require it (`dynamodb` names
  `loom-kernel[aws]`, `mongo` names `loom-kernel[mongo]`), or only the module
  when no extra provides it; a missing module of loom itself is re-raised
  unchanged instead of being reported as a missing extra.
  `loom.core.plugins.entrypoints.MissingDependency` derives that message from
  the entry point's distribution metadata.
- **stores:** `RepositoryCatalog.from_repositories({Model: repository})`
  builds the model, table and store indexes of a composed catalog, with the
  same `for_table` errors, for unit tests with no composed application.

- **stores:** `RepositoryCatalog` (`loom.core.stores.repository`) looks up a
  repository at run time and is registered by the composition, with its key
  reserved. `catalog[Model]` returns the repository bound for the model, an
  override included, and raises `KeyError` when no store serves it.
  `catalog.for_table(table, store=None)` returns the repository of the model
  stored in that table; it raises `ValueError` naming the stores when two
  serve the table and `KeyError` when none does; it only sees models a store serves. Inject the repository
  instead when the model is known where the component is written.

- **stores:** `create_many(data, *, on_conflict=OnConflict.ERROR)` on the
  SQLAlchemy, Mongo and DynamoDB repositories (`OnConflict` from
  `loom.core.stores.repository`). `OnConflict.IGNORE` skips the rows whose primary
  key already exists and returns only the inserted ones, in input order; any
  other constraint violation still raises `Conflict`. SQLAlchemy splits every
  batch by the dialect's `insertmanyvalues_max_parameters`, one statement per
  chunk inside the same transaction, so callers no longer split large
  batches; `IGNORE` needs PostgreSQL or SQLite. Mongo refuses `IGNORE` inside
  a transaction. A refused `IGNORE` raises `UnsupportedQuery`. DynamoDB now declares `BulkCreatable`: `ERROR` writes
  `TransactWriteItems` chunks of 100 items, atomic per chunk and not across
  chunks; `IGNORE` writes one conditional `PutItem` per item.
- **stores:** an application composes `stores.default` and every store that
  holds a model (`__store__`). Each store gets its own backend, engine,
  repositories, unit of work and readiness probe; its `SessionManager` or
  `MongoSessions` is injected by type for `default` and as
  `(SessionManager, "<store>")` for the others. One invocation enlists the
  stores it uses and commits them one after another (ADR 0008); nothing is
  atomic across stores. When they do not all end the same way the execution
  raises `StoresNotCommittedError` (`stores_not_committed`, HTTP 500) with each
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
- **stores:** `load_store_schema(path, store="audit")` loads one store's models
  and schema section, so `create_schema` and `verify` prepare and check a
  second Postgres store. `StoreSchema.path` is derived
  from the new `StoreSchema.store` and is no longer a constructor argument. A consumer
  `env.py` takes one store's metadata with `load_store_schema(store="audit").metadata`. Migrations still cover `default` only and log
  `StoresNotLoaded` naming the stores they leave out.
- **stores:** `stores.settings.rollback_timeout` (seconds, default 30) bounds the
  rollbacks of one invocation together.
- **stores:** the errors a caller catches have public import paths:
  `StoresNotCommittedError`, `ScopeOwnershipError`, `UnitOfWorkInsideScope`,
  `UndeclaredStoreWrite`, `NestedElevation` and `ForeignSessionError` from
  `loom.core.errors`, and `ReadOnlyElevation` from
  `loom.stores.sqlalchemy.rls`, next to `elevate`.
- **stores:** `async with session_manager.operation_session(write=...)`
  gives raw SQL the session its operation runs in, as a repository's: the
  invocation's when the store is enlisted, else a transaction of its own.
  Repositories now run through it.

### config

- **config:** every entry point finds the configuration the same way when no
  path is given: `LOOM_CONFIG_DIR` if set, else `./config`, layered by
  `LOOM_ENV`. `Project.load()`, `Project.check()`, `create_app()`,
  `bootstrap_worker()`, the Lambda handler, `loom check --deploy [CONFIG]...`,
  `loom deploy manifest [CONFIG]...`, `loom schema bootstrap` and `verify`,
  the Alembic `env.py`, `load_store_schema()` and `LambdaTestClient()` take no
  path. An explicit path or `config_dir=` wins; a missing directory raises
  `ConfigError` naming the path tried, and both sources when the variable is
  unset. `resolve_config_dir()` returns the directory. The project's
  `pyproject.toml` is never read.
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
  `UnsupportedUpsertDeleteFlagError` are exported from `loom.etl.declarative.target`.
- **etl:** `PolarsStepRunner` tests steps that use temps and real Delta
  targets. `FromTemp`/`IntoTemp` work through an in-memory `TempStore`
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
  `FromDynamoDB.on_extra_fields` accept a member or its string value, as
  before, and the specs they build carry the member; an unknown value raises
  the same `ValueError`.

### docs

- **docs:** a ports and adapters guide (`docs/guides/ports-and-adapters.md`):
  ports in use-case constructors, adapters declaring agents and MCP servers,
  autowiring and start-up refusals, the composition pipeline, call-time
  identity and the delegation window, testing with doubles, and a migration
  table for this release.

## ⚠ Behaviour changes

### jobs

- A job no layer configures has the default
  retry policy, 3 attempts (5 s first delay, factor 2, capped at 300 s), or the
  queue's `maxReceiveCount` on a `redrive` SQS queue. A failure beyond it is
  abandoned, logged and counted.
- `CeleryJobTransport.send` publishes from a worker thread instead of blocking the
  event loop; cancelling the awaiting task does not recall a send that started.

### composition

- **composition:** a composed application (`create_app`, `Project.compose`,
  the Celery worker and every Lambda entry) builds one
  `UseCaseExecutor`, not a throwaway one first. An `APPLICATION` provider that
  resolves `UseCaseExecutor`, `ApplicationInvoker`, `UseCaseRegistry`,
  `Observability` or `StoreCatalog` while start-up validates the
  container gets the application's own instances.
- **composition:** a composed application logs one structured info event,
  `loom.composition.composed`, through `loom.core.logger` (logger
  `loom.composition.phases`), with `adapter`, `use_cases`, `jobs`, `backends`
  (each store and the backend that built it), `keys`, `installers`, `overrides`,
  `agents`, `mcp_servers`, `phase_ms` (the milliseconds of `scan`, `plan`,
  `build_stores`, `register`, `analysed`, `wire_ai` and `seal`) and
  `duration_ms` (the total). It keeps the
  `[BOOT]` container and use-case compilation lines of `bootstrap_app`, and
  its `[BOOT] Registering module` line for every module it runs: the
  discovered installers, the overrides, each store's repository module and the cache
  module. It no longer logs the validation and completion lines.
- **composition (new API):** `Project.load(*config_paths, ...)` loads the
  project. `AiWiring.ABSENT`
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
  `UseCaseFactory.graph` is that same graph. `Kernel.create` and the
  composition build their container reading through
  `loom.core.stores.repository.registration.classify_key` and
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
  and `UseCaseExecutor.run` builds the use case or job inside it, before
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
- **engine (new API):** `UseCaseExecutor(builder=...)` builds the class
  `run(type)` executes; `Kernel.create` passes its factory's `build`.
  `run(type, factory=...)` still works and overrides it; `factory` is now
  optional, and `run` raises `TypeError` when neither is given.
- **engine (internal):** `UseCaseExecutor` is split by its reasons to change.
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
- **engine (events):** `ExecutionEvent.status` is typed
  `loom.core.engine.events.Status | None` and `ExecutionEvent.error_kind`
  `loom.core.engine.events.Phase | None`, both string enums with the same
  values as before (`"success"`, `"failure"`, `"rule_failure"`, `"begin"`,
  `"build"`, ...). A plain string still works at run time; a type checker
  flags code building `ExecutionEvent(status="success")`. **Migration:** pass
  `Status.SUCCESS` (and the matching `Phase` member).
- **engine (logs):** every attempted execution logs exactly one line, its
  terminal outcome. The `[EXEC] <use case>` line logged when it started is
  gone (the `EXEC_START` event stays); log pipelines keyed on `[EXEC]` must
  key on `[DONE]` / `[FAIL]`. A run refused before its unit of work opens now
  logs one `[FAIL]` with `error_kind="begin"` where it logged nothing: a plan
  that fails to compile on demand, a caller past its delegation, a writer
  under a read-only execution, and a metrics recorder raising on the start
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
- **core:** `Kernel.create` takes `agent_resolver=` and `mcp_resolver=`, bound
  on its `UseCaseExecutor` as `bind_agent_resolver` / `bind_mcp_resolver`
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
  build on a standalone `Kernel.create`. `register(type)` raises `DependencyGraphError` for a required
  parameter that names nothing the container serves (`X: p: tuple[str, ...]
  names nothing the container can serve`), which failed the first build with
  a `TypeError`; `Kernel.create` and `bootstrap_app` thus fail at start-up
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
- **core:** `Kernel.create` builds one `UseCaseExecutor`, not a throwaway one
  first, and validates its container once, with the kernel's keys bound: an
  `APPLICATION` provider resolving `UseCaseExecutor` while it validates gets
  the one the kernel serves, and resolving `ApplicationInvoker` or
  `UseCaseRegistry` gets the kernel's own instead of failing as unbound.
- **deprecation:** `loom.core.bootstrap.bootstrap_app` warns with a
  `DeprecationWarning`; compose the application with
  `loom.composition.create_app`, or build a kernel with `Kernel.create`, which
  is not deprecated. Its result is unchanged. Like any `DeprecationWarning`
  it is hidden under Python's default filters outside `__main__` and shown by
  test runners. **Migration:** `bootstrap_app(config, use_cases=...,
  modules=...)` → `Kernel.create(config=config, use_cases=...,
  modules=...)` for a bare kernel, or `create_app(...)` for an application.
- **deprecation:** `UseCaseFactory(container)` over a container still on the
  default reading (`LoomContainer()`) warns with a `DeprecationWarning` and
  adopts the use-case reading and the execution kinds once
  (`loom.core.use_case.kinds.declare_kinds`), so `RepoFor[Model]`, a use
  case's main repository and a constructor `Caller()` are injected as on
  `Kernel.create`'s container; before, a constructor `Caller()` received the
  marker object itself. The deprecated `bootstrap_app` builds the same
  container. Over a container that reads another way it
  raises `ValueError`; over a sealed bare container, `ContainerSealed`.
  **Migration:** `UseCaseFactory(LoomContainer())` →
  `Kernel.create(config=..., use_cases=[...], modules=[...]).factory`, or
  the application's factory from `loom.composition.create_app`.
- **cache:** a deployment that binds its own `RepositoryDecorator` without a
  `cache:` section now logs `CacheDecoratorAlreadyRegistered` naming it, as
  it already did with the section; the binding is kept either way.
- **composition:** `loom.composition.build` no longer re-exports
  `configure_job_service`, `reject_manifest_agents_without_ai_section`,
  `load_application_config` or `add_code_path`. A test that patched them there
  patches the module that calls them instead:
  `loom.composition.phases.configure_job_service`,
  `loom.composition.project.load_application_config` and
  `loom.composition.project.add_code_path`. The manifest-agents check has no
  patch target any more: it runs inside the AI wiring and raises
  `ConfigError`.
- **testing:** `HttpTestHarness.build_app` composes its application through
  the same pipeline as `create_app`, with the new `Recipe.lenient` flag: as
  before, it runs no deploy check, does not verify use-case dependencies,
  refuse a store a component cannot write to, or refuse an agent or MCP
  marker; a failing `APPLICATION` binding is still refused. Its container
  binds the `AppConfig` of a `test-harness` application in place of a private
  placeholder config, and also an inline `JobService`, `SqlQueryService`,
  `CallerBoundSql`, `Observability`, `StoreCatalog`,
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
  group (store backends, AI engines, ...) is no longer seen until the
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
  agent host when it starts, for the output hook and the conversation
  loader, and when each engine is built, for `usecase` tools. An invoker
  registered or replaced in the container afterwards is not used. Each call
  still acts as the identity acting where it runs.
- **ai:** the agent host refuses to start with `INVOKER_BOUND` when the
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
  when the agent host starts, sharing the one session per server with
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

- **jobs:** the inline job service honours `countdown`, `JobRetry` and failure
  backoff, which it used to ignore: a delayed job waits on a `JobTimer`
  (`AsyncioTimer` in an application, closed with it, which cancels the jobs
  still waiting and logs them, by name and task id, in one line) and runs again
  with its attempt and deferrals carried. **Any ordinary exception in an
  inline job with a timer now runs the job up to 3 times** on the default
  policy, waiting the backoff between attempts; `on_failure` and the failure of the handle
  arrive only after the last attempt. To keep one attempt, set
  `retryable = False` on the error, `jobs.<Job>.retry.max_attempts: 1`, or, in
  tests, move the clock with `ManualTimer.advance`. A zero countdown still runs
  at once. Starting an application with an `AsyncioTimer` logs a warning:
  delayed jobs live in process memory and are lost when it stops, so
  production uses Celery or SQS. A Lambda function composes no timer
  (`Redelivery.NONE`): its inline service raises `JobDelayRefusedError` for a
  countdown above zero, rejects a job that raises `JobRetry` as one that cannot
  wait, and rejects a failing job at its first attempt with its own error; the
  start-up line "Job retry policies" of that service (`transport=inline`)
  then reports `max_attempts=1 (no redelivery)`. A Lambda function that
  consumes an SQS queue logs a second line for the queue, `transport=sqs`. The
  Lambda host's start-up line naming the job service is now INFO,
  whatever the service.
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
- **jobs:** the Lambda SQS runtime logs the type of its job service instead
  of assuming Celery for anything that is not inline.
- **jobs:** job settings belong to the application:
  `MyJob.__queue__`, `__retries__`, `__countdown__`, `__timeout__` and
  `__priority__` no longer reflect `jobs.<Job>`; read
  `application.job_settings.options_for(MyJob)`. `apply_job_config`,
  `apply_job_overrides`, `read_job_config`, `resolve_binding` and
  `validate_bindings` are removed, and an invalid or unknown `jobs.<Job>` key
  fails composition.
- **jobs:** a job whose error is not `retryable=False` is attempted up to 3
  times (the loom default) on Celery; `__retries__` defaulted to no retry. Set
  `jobs.defaults.retry.max_attempts: 1` to keep one attempt. The Celery
  countdown is now the job's backoff, capped at 900 s, instead of `2 ** retries`.

### stores

- **stores:** a backend serving a store must implement `capabilities()` at
  composition time, as its contract states.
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
  `transactional = True` and `is_phased = True`, which is all a third-party unit
  of work now needs. A write already durable (a store not enlisted, a unit of
  work driven in a single phase, DynamoDB, Mongo without transactions) bumps
  at once, so a later failure of the invocation no longer discards it.
  `set_active_mutations`, `reset_active_mutations` and
  `get_pending_mutations` are removed: `record_mutation` records on
  `InvocationScope.mutations` while an outermost `@transactional` collects
  them.
- **stores:** the unit-of-work log events are the members of
  `loom.core.stores.uow.abc.UowEvent` (`UoWBegin`, `UoWCommit`, `UoWRollback`, ...,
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
  cancellation is still awaited (bounded by `stores.settings.rollback_timeout`),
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
  cache invalidations run. The caller gets `StoresNotCommittedError`, even with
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
- **stores:** wiring API. `UseCaseExecutor(uow_factory=)` and
  `create_kernel(uow_factory=)` become `coordinator=` (`OrderedCommits`);
  `Recipe.default_backend` becomes `Recipe.default_store_backend`, and
  `Project.resolve_store_backend(key, *, default=)` takes the store;
  `Application.persistence` and `require_single_store` are removed. `store`
  is required by `StoreCatalog.served_by`, `StorePluginContext`, `SessionManager`,
  `build_session_manager`, `MongoSessions`, `MongoUnitOfWork` and
  `MongoUnitOfWorkFactory.transactional`;
  `build_repository_registration_module` takes `default_builder=` and
  `store=`. `StoreCatalog.models_by_store` always includes `default`. Binding
  `MongoSessions` unkeyed, or a session manager keyed by store, is refused.
  An invalid `stores` section fails in `Project.compose`.
  `_ROLLBACK_TIMEOUT_S` is now `ROLLBACK_TIMEOUT_S`.
- **stores:** `create` and `create_many` on SQLAlchemy, Mongo and DynamoDB
  store every field of the command, including the ones left at their default
  (and `create_object` on SQLAlchemy builds the row from them). Before, a
  field equal to its default was dropped by `omit_defaults`: a `NOT NULL`
  SQLAlchemy column with no default of its own failed, and a Mongo document
  or DynamoDB item lacked the field, so a filter on it missed. A field holding
  `msgspec.UNSET` is still not stored and updates still write only what the
  caller sent. A field whose default is `None` is now written as `null`
  (Mongo) or a `NULL` attribute (DynamoDB) instead of being absent. `create_many` mutation events list the defaulted fields in
  `changed_fields`. The create input derived by the REST auto-routes now makes
  a field with a `default_factory` optional instead of required.
- **stores:** a PostgreSQL `NOT NULL` violation through asyncpg now raises
  `Conflict("Field '<column>' is required.")` naming the column, instead of
  `unknown`.

### rls

- **rls:** a Postgres role that is a superuser or has `BYPASSRLS` is refused
  at startup in every mode, `create_all` included; local setups running as
  `postgres` need a plain role.
- **rls:** elevation is routed per store. `SQLAlchemyElevationSink` becomes
  `SQLAlchemyStoreElevation`; a hand-built kernel registers
  `ScopedElevationSink({store: SQLAlchemyStoreElevation(session_manager)})`.
  `validate_elevations(product, Mapping[StoreKey, ScopedTables])` runs in the
  composition, and a backend plugin may expose `StoreWiring.elevation`.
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

## 🐛 Fixes

- **model:** a model that derives its id from a business key stores the NFC form of its `str` business-key fields, the form the id hashes. `José` written in NFC and NFD gave one id but two column values, so `create_many(IGNORE)` on SQLAlchemy missed its `ON CONFLICT` target and raised `Conflict` on the primary key, and UNIQUE no longer meant one row per identity. The model normalises at construction (a value already in NFC is not written), and a repository create from a mapping does the same through `DerivedKey.complete`. `InMemoryRepository` now implements `BulkCreatable`: `create_many` raises `Conflict` and stores nothing on an existing or repeated id (`ERROR`), and with `IGNORE` skips by business key, else by primary key, as the SQLAlchemy adapter does.

## [11.1.0](https://github.com/MassiveDataScope/loom-py/compare/v11.0.1...v11.1.0) (2026-12-09)


### Features

* **cache:** `CacheGateway.take(key, type=...)` returns a stored value and deletes its key, so that of several concurrent calls one gets the value and the rest get `None`: the read for single-use entries such as a refresh token or an authorization code. On Redis it is one `GETDEL` (Redis 6.2 or later), atomic across processes; on any other backend it is a read followed by a delete, and only the caller whose delete removed the key keeps the value. `type=` converts as in `get_value`. ([#697](https://github.com/MassiveDataScope/loom-py/pull/697))

## [11.0.1](https://github.com/MassiveDataScope/loom-py/compare/v11.0.0...v11.0.1) (2026-12-04)


### ⚠ BREAKING CHANGES

* **prefect:** Run notification hooks on Prefect 3 `on_crashed` as well as `on_failure`. An entry with `on_failure: true` and no `on_crashed` reports crashes. Crashes leave schedules active. The hooks run in the flow process. Use a Prefect server automation for crashes before the flow loads or that kill its process, including OOM and ECS `SIGKILL`. Set `on_crashed: false` where another channel reports crashes. ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))
* **prefect:** Reject empty flow or deployment names and names containing `/` with `ValueError` at flow creation. Prefect already rejected `/` in flow names. Reject notification flags other than booleans or their text forms with `ValueError`; they formerly read as `false`. In YAML, reject a non-string or empty `etl:` with `ConfigError`; previously it was converted or replaced by the file name. ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))


### Features

* **prefect:** several deployments may group under one flow, e.g. `orders-ledger/daily` and `orders-ledger/replay-model-by-day`. `etl_flow`, `build_etl_flow`, `backfill_flow` and `maintenance_flow` take `deployment=`; a YAML declaration sets `flow:` and `deployment:`. `etl:` with either is a `ConfigError`, and so are `deployment:` without `flow:` and `flow:` alone differing from the file name or the `etls:` key. The deployer registers the deployment under its own name, tagged with the flow and `deployment:<flow>/<deployment>`. Its entrypoint attribute is `<flow>__<deployment>` with `-` replaced, and its correlation ids, manifests and backfill chunk ids start with `<flow>__<deployment>`, so two deployments of one flow never resume each other's steps. Grouped names are words of letters and digits joined by single hyphens, so no two grouped keys collide; anything else raises `ValueError` when the flow is built (a `ConfigError` in YAML). An `etls:` entry next to `flow:` and `deployment:` is keyed by the deployment or `<flow>/<deployment>`. `trigger.after` is checked when read, by Prefect's rules only, so it may still name a deployment loom did not build. A classic name containing `__` still shares its key with the matching grouped pair; keep `_` out of classic names. `FlowIdentity`, exported from `loom.prefect`, holds both names and the names derived from them; `ETLFlowMeta` gains `deployment` and `identity`, and `NotifyEvent` gains `deployment` and `label`, which the hooks fill and which heads Slack posts and SNS subjects. `NotifyFilter`, exported from `loom.prefect.notify`, holds a notifier's state flags; Slack and SNS take one as `notify_filter`. A flow without `deployment`, or with one named after the flow, keeps every name, tag, notification text and correlation id it had. ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))
* **prefect:** a `notifications` entry takes `on_crashed` (`SlackNotifier` and `SnsNotifier` too); unset, it follows `on_failure`, and `false` leaves crashes to a Prefect server automation. `on_failure`, `on_completion` and `on_crashed` accept a boolean written as text (`"false"`), as an `${oc.env:...}` value arrives; any other value is a `ValueError`. ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))

## [11.0.0](https://github.com/MassiveDataScope/loom-py/compare/v10.7.1...v11.0.0) (2026-11-15)


### ⚠ BREAKING CHANGES

* **core:** `create_kernel` now runs `kernel.factory.verify()` before returning. Before: a use case with a missing binding, a dependency cycle or a main model with no repository failed at its first invocation. Now: it fails at start-up with `BootstrapError`, caused by `DependencyGraphError` (naming the path) or `UnservedModelError`. **Migration:** register required ports in a module passed to `create_kernel`; handle start-up failure where the kernel is created rather than waiting for the first invocation. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `RuntimeExecutor.bind_agent_resolver`, `bind_mcp_resolver`, their constructor arguments, and `create_kernel(agent_resolver=, mcp_resolver=)` require an `ExecutionResolver` with `resolve(declaration, annotation)`. Before: positional `(name, identity)` or `(server, include, identity)` callables emitted `DeprecationWarning`. Now: they raise `TypeError`. **Migration:** wrap the resolver in an object implementing `resolve` and read the execution identity when the returned handle is called. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **rest:** `LoomRestAdapter.handle(use_case, request)` and the `loom.core.transport.LoomAdapter` protocol take the use case **class** and build it inside its execution, as every other entry point does: `LoomRestAdapter(executor, *, factory, error_mapper=None)` runs `executor.run(use_case, factory=factory, params=..., payload=..., identity=current_identity())`, so constructor ports, `Caller()` and per-execution adapters are injected by the container, as the request's caller. `AdapterRequest.dependencies` is removed: repositories for `LoadById` / `Load` / `Exists` come from the executor's repository resolver (the kernel's executor resolves them from the container). **Migration**, one line per route: `LoomRestAdapter(executor)` → `LoomRestAdapter(kernel.executor, factory=kernel.factory)`, and `await adapter.handle(CreateUser(repo=users), AdapterRequest(params=p, dependencies={User: users}))` → `await adapter.handle(CreateUser, AdapterRequest(params=p))`, with `users` bound in the container. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a sealed container refuses every change. A composed application's container is sealed once it has started; `register`, `register_default`, `register_instance` and `register_repo` on it (through `Application.kernel.container`, `WorkerBootstrapResult.container` or any container after `seal()`), and a `UseCaseFactory` over a sealed container that does not read constructors as loom builds a use case, raise `loom.core.di.ContainerSealed` (a `ResolutionError`) naming the key and change nothing. `register_default` raises even when the key is already bound, and its check and binding are now one locked step. **Migration:** move a `register*` made after start-up (`application.kernel.container.register(Port, Impl)`, `worker.container.register(...)`) into a module passed to the application (`create_app(..., modules=[...])`, `compose_application(..., modules=...)`); to reconfigure, build a new container (in tests, a new application). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** sealing a container freezes its execution kinds. Before: a resolver could be bound after start-up. Now: after `seal()`, declaring a kind on `container.kinds` (`declare_type`, `declare_origin`, `refuse`) or binding its resolver (`container.kinds.bind`, `RuntimeExecutor.bind_agent_resolver`, `bind_mcp_resolver`) raises `ContainerSealed` and changes nothing. A singleton a lenient composition left unbuilt for an unbound `Agent()` or `Mcp()` kind therefore fails at every resolve; no resolver can be bound for it later. **Migration:** bind a resolver made after start-up (`application.kernel.executor.bind_agent_resolver(resolver)`) before the container is sealed: pass it to `create_kernel(agent_resolver=..., mcp_resolver=...)`, or let the composed application's AI phase bind it. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` refuses a module that binds a key the kernel binds itself (`loom.core.bootstrap.kernel.KERNEL_KEYS`: `UseCaseFactory`, `RuntimeExecutor`, `UseCaseRegistry`, `ApplicationInvoker`): it raises `BootstrapError` naming the module and the key, where the kernel used to replace that binding without a word. A composed application also refuses a module binding `UseCaseFactory`, with `ReservedBindingError`, as it already did for the other three. The container `create_kernel` returns stays unsealed, so a key can still be registered after it returns. **Migration:** drop the binding from the module; the kernel's own instance is the one served. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (execution plan bindings):** `ExecutionPlan.agent_bindings` and `ExecutionPlan.mcp_bindings` are read-only properties derived from `ExecutionPlan.execution_bindings`; they are no longer constructor fields. **Migration:** `ExecutionPlan(agent_bindings=..., mcp_bindings=...)` → `ExecutionPlan(execution_bindings=...)` with `loom.core.execution.ExecutionBinding` entries for the `agent` and `mcp` kinds; reading the two properties is unchanged. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **execution, identity (one acting identity):** the identity a request runs as governs everything that request causes, for its whole life: nested executions, the tasks it starts (even those that outlive it), the jobs and callbacks it dispatches, row-level security and audit. `loom.core.identity` holds the one carrier: the caller, the deadline of its delegation, and the work (the execution) that fixed it. `current_caller()` (new) returns the caller, `None` for no caller, and `current_identity()` still returns `ANONYMOUS` for none. The new `loom.core.execution` package holds the execution's resources: an execution opens with `ExecutionContext.entered(identity, what="execution")` (`what` names the work in a switch report) and ends with its `close()`; `ended` says whether it was closed, and `execution_ended()` whether the current one was. `set_identity` inside an execution, or in a task it started, raises `loom.core.identity.IdentityFixed`. A transport installing a caller (the HTTP middleware, the job worker) never fixes it, so transports may nest. The only way to act as someone else is an explicit switch, which opens work of its own: `executor.run(UseCase, identity=X)`, `invoker.for_identity(X)` or `ExecutionScope(X)`, inside work or under a transport's caller alike. Outside work, a transport replacing a different caller (`set_identity`, e.g. from a FastAPI dependency) is logged as one, with `use_case="transport"`. A switch to the same subject with other roles or attributes keeps the delegation's deadline; another subject starts a delegation of its own. Each is logged at `WARNING` as `identity_switched` (`from_subject`, `to_subject`, `from_roles`, `to_roles`, `attributes_changed`, `use_case`, `trace_id`; never attribute values or credentials), with `from_subject=None` for a switch inside work that had no caller, and recorded on the current span (`loom.identity.switched_from`, `loom.identity.switched_to`). A switched identity never joins its parent's unit of work (`NestedIdentityMismatch`). **Migration:** replace `set_identity(X)` followed by a call inside a use case with `executor.run(UseCase, identity=X)` or `invoker.for_identity(X).invoke(...)`. An execution given no `identity` acts as the identity acting: the enclosing execution's, the transport's, or the one a task inherited; with nothing acting it has no caller (`current_identity()` reads `ANONYMOUS`, a `Caller()` raises `Unauthenticated`). A bare `ApplicationInvoker`, and `InlineJobService.run` / `CeleryJobService.run`, called from a route act as the request's caller; called with nothing acting they have no caller (they used to pass `ANONYMOUS`). **Migration:** where a nested use case must not run as the caller, replace `invoker.invoke(UseCase, ...)` with `invoker.for_identity(system_identity).invoke(UseCase, ...)`. A task that outlives its execution keeps acting as its caller (`execution_identity()`, `Caller()`, `current_identity()`, row-level security), but the execution's resources are gone: a `REQUEST` binding or `ExecutionContext.get` / `store` raises `loom.core.execution.ExecutionClosed` (an `ExecutionRequired`) and logs an `execution_closed` warning with the guidance. `executor.run(UseCase)` from such a task acts as the same caller in an execution, unit of work, post-commit channel and `REQUEST` instances of its own, and `JobService.dispatch` from it goes out at once, detached, carrying the caller. Work awaited inside the execution (`gather`, `TaskGroup`, `asyncio.to_thread`) is unaffected. **Migration:** a background task that needs `REQUEST` bindings runs its work through `executor.run(UseCase)`, which opens an execution of its own. Delegation window: work a request causes acts as its caller for at most `identity.max_delegation_seconds` (default 3600) from the request's start. The composition reads it with `ConfigContext.positive_seconds` (new; `persistence.rollback_timeout` is read the same way, both checked against `loom.core.model.types.PositiveSeconds`): a value that is not a finite number above zero is a `ConfigError`. It sets it for the process with `loom.core.identity.configure_delegation(seconds)`, which refuses the same values (`inf`, `nan`, zero, negative) with a `ConfigError` naming `identity.max_delegation_seconds`. No constructor takes it, two kernels in one process share it, and a kernel built with `create_kernel` outside the composition uses the default. A caller always has a deadline: `set_identity(identity)` starts one (`now + window`, the HTTP request), `set_identity(identity, until=...)` resumes one (a job envelope, a queued dispatch), clamped to `now + window`, so a tampered or skewed deadline never extends past one window. Expiry is checked where work starts (an execution, a job, a callback, `ExecutionScope`, a queued dispatch's job: `loom.core.errors.DelegationExpired`, an `Unauthenticated`; `delegation_expired` warning), once at the start of every SQLAlchemy transaction (any store, row-level security or not), and by `execution_identity()` read from a task whose execution ended (an Agent or MCP handle); never by `current_identity()`, so work started before the deadline may finish. A queued inline dispatch run past its deadline fails as a job whose execution is refused, and its failure callback, acting as the same caller, is refused too. **Migration:** run long background work as a system identity, switching explicitly with `executor.run(UseCase, identity=...)`; a custom transport calls `set_identity(identity)`, which starts the delegation. Wire: the encoded identity in a job envelope gains `until`, the deadline of the caller's delegation (a Unix time), so a deadline never travels without a caller (the new `loom.core.identity.Delegation(caller, until)` value: `.encoded()` writes it, `Delegation.decoded(payload)` reads it; `encode_identity(identity)` keeps its shape and writes no `until`). Celery callback links carry `identity` too. A caller without `until` (a message queued by an earlier version, or built with `LambdaEvent.jobs`) gets `now + window` at the worker, so in-flight messages keep running after a deploy; an infinite, `nan`, `null`, non-numeric or out-of-range `until` has expired (`loom.core.identity.wire.EXPIRED`), and a non-finite deadline is encoded as `EXPIRED`, never as `null`. Links from earlier versions decode to no caller, so a callback declaring `Caller()` fails closed. **Migration:** nothing for loom's own job backends; a custom producer writes the identity with `Delegation.of(caller, until).encoded()`. Signatures: `encode_job_message(..., identity=)` also takes a `Delegation`, whose deadline it writes; `job_context(trace_id, identity)` reads it from the encoded identity. `loom.core.job.callback.notify(factory, callback_type, outcome, **arguments)` builds a callback and calls its hook for a `CallbackOutcome` (`SUCCESS`, `FAILURE`): the callback acts as the caller acting where it runs, which the inline dispatch and the Celery link install. `ExecutionScope(identity, what=...)` names what runs in the switch report. `loom.core.identity` adds `Acting` (the value behind the tokens of `set_identity` and `ExecutionContext.entered`; `Acting.resumed(delegation)` returns what queued work installs to resume a dispatcher's delegation, its deadline the sooner of the captured one and the caller's; `Acting.current().refuse_expired()` refuses a caller past its deadline), `Delegation` (`Delegation.of(caller, until)` keeps only an authenticated caller), `NO_DELEGATION`, `current_caller`, `configure_delegation`, `captured_delegation`, `IdentityFixed` (also in `loom.core.errors`) and `DEFAULT_MAX_DELEGATION_SECONDS`; `loom.core.identity.wire` adds `Delegation` and `EXPIRED`. A dispatched job captures the authenticated caller acting and its deadline (`loom.core.identity.captured_delegation()`) in every backend (inline, Celery, SQS); an anonymous caller is captured as no caller, as the wire always carried it. `RecordingJobService` records the same capture: `DispatchedJob.identity` is `Identity | None`, `None` for an anonymous caller. A dispatch with no caller runs the job with no caller inline as on Celery. A queued inline dispatch drained inside work acting as anyone but its dispatcher is refused (`IdentityFixed`). **Migration:** a test asserting `DispatchedJob.identity == ANONYMOUS` asserts `DispatchedJob.identity is None`. `NoExecution` (singleton construction) acts as no one, fixed: a singleton built lazily inside a request reads `ANONYMOUS`, never that request's caller, and cannot install one. **Migration:** a singleton that needs the caller becomes a `REQUEST` binding, or the use case declares `Caller()`. Known limits: a caller revoked after its request started keeps acting for the work it caused until the window ends (no revocation check); the identity and deadline in a job envelope are not signed; deadlines compare wall clocks across processes; the transaction check covers SQLAlchemy ORM sessions, not `manager.engine` or Core connections. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai (call-time handles):** an `Agent()` or `Mcp()` handle, and the `mcp()` and `sql()` grant views an agent handle returns, hold no identity. Every call acts as the execution identity of that moment (`execution_identity()`), so one handle serves each caller as itself. A handle kept by a task that outlives its request keeps acting as that request's caller until the delegation deadline. After it, every call raises `Unauthenticated` (`delegation_expired`) before reaching the model, the MCP server or the database. Called outside any execution, a handle raises `ExecutionRequired`. **Migration:** call a handle only inside an execution (a use case, job, callback or agent run); a script that drove one outside wraps the calls in `with ExecutionScope(identity):`. An adapter or factory may declare `Agent()` or `Mcp()` as a constructor default; a singleton one is built at start-up, and by a standalone `create_kernel(agent_resolver=..., mcp_resolver=...)` given `ExecutionResolver`s. Each declaration resolves to one handle, built on its first resolve; the `Mcp()` handle looks its server's grant up on every call. A server that no `Mcp()` declaration reached at start-up raises the new `AgentRunErrorCode.MCP_SERVER_NOT_GRANTED` (authorization class), and so does `AgentRuntime.use_case_mcp_grant(server)`, which returned `None` for it before. It still returns `None` for a server tolerated as unreachable, whose calls keep raising `TOOL_UNAVAILABLE`. A caller with no subject keeps `UNAUTHORIZED`, on the `Mcp()` handle too (its `tools()` included), before the grant is looked up, so it never learns whether a server is granted or reachable, and no call is made. **Migration:** code testing `use_case_mcp_grant(server) is None` for a server no declaration reached catches `AgentRunError` with `MCP_SERVER_NOT_GRANTED` instead. An agent run (`run`, `run_stream`) is an execution acting as the run's caller: tools, hooks and marker handles inside it read that caller from `execution_identity()`. The guard of a hand-driven `native()` run opens no execution: it acts as the identity acting where it is entered, no longer the caller of `native()`. Entered outside any execution it raises `ExecutionRequired`; entered past the caller's deadline it raises `DelegationExpired`, so a retained carrier never re-pins its builder. A run for another subject than the one acting is logged as an `identity_switched`, like `ExecutionScope`. The agent HTTP and A2A endpoints open no execution of their own. The A2A `message/stream` response sends heartbeats from when the run starts, as the HTTP stream does, so none is sent while the run loads its conversation (admission refuses at once and never waits). **Migration:** drive a `native()` carrier inside an execution, for example `with ExecutionScope(identity):` around the run. Every agent tool checks the identity acting where it runs (`execution_identity()`), not the caller its dependency bundle was built for. A `NativeAgent` kept past its caller's delegation raises `Unauthenticated` at the first tool call and runs no tool. Driven outside any execution it raises `ExecutionRequired`, and driven by an execution acting as no one it is refused with `UNAUTHORIZED`. The tools of a carrier driven inside another caller's execution act as that caller: the tool span's subject, the `sql` roles and the use case a `usecase` tool invokes. The check is `loom.ai.errors.require_authenticated(who)`: the identity of the execution in progress, refused outside one (`ExecutionRequired`), past its deadline (`DelegationExpired`) or unauthenticated (`UNAUTHORIZED`). `loom.core.execution.live_execution_identity()` returns that identity with the deadline checked in the same read. The AI dependency bundle needs only `container`. `usecase` tools, the output hook and the conversation loader resolve the container's `ApplicationInvoker` and act as the identity acting in the run's execution. `AgentDeps` drops `identity`; an `identity` or `invoker` on a custom bundle is not read. Start-up refuses an agent declaring a hook (`ON_OUTPUT_INVOKER_MISSING`) or a loader (`CONVERSATION_INVOKER_MISSING`) when the container holds no `ApplicationInvoker`. **Migration:** drop `identity=` from `AgentDeps(...)`; a custom bundle or tool reads the caller with `execution_identity()`. **Migration (signatures):** `RuntimeExecutor.bind_agent_resolver`, `bind_mcp_resolver` and the `agent_resolver=` and `mcp_resolver=` arguments of `RuntimeExecutor` and `create_kernel` now require a `loom.core.execution.ExecutionResolver`, as described in the breaking change above. In the private `loom.ai.runtime._handle` module, the `agent_marker_resolver(runtime, ...)` and `mcp_marker_resolver(runtime, ...)` functions are replaced by the `AgentMarkerResolver` and `McpMarkerResolver` classes, which take the same arguments and accept both resolver shapes. Inside an execution, an identity passed to the legacy shape must be the execution identity, or `IdentityFixed` is raised. `_UnavailableMcpHandle` is removed. `loom.ai.runtime._grants.McpGrantView` and `SqlGrantView` lose their `identity=` argument. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `HealthState` is a `StrEnum` (`OK`, `DEGRADED`, `UNAVAILABLE`) instead of a `Literal` alias. Its members compare and encode as the same strings, so `status == "ok"` and the `/health` JSON do not change; code that annotates a bare string as `HealthState` uses the members for a type checker. `HealthState.worst(states)` returns the worst of several states; a state that is no member (an engine reporting its own string) ranks as `UNAVAILABLE`, as the `/health` aggregate did before, instead of failing the probe. **Migration:** for a type checker, replace a string literal typed as `HealthState` (`"ok"`) with its member (`HealthState.OK`). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai (private modules):** `loom.ai.runtime._hooks`, `_conversation` and `_bounded` merge into `loom.ai.runtime._turn`: `TurnCallbacks(plan, identity, interaction_id, conversation_id, invoker)` runs the conversation loader (`conversation()`) and the output hook (`events()`, `terminal()`), and builds both commands (`command()`, `hook_command()`). `CompiledOutputHook.step` and `CompiledConversation.step` name the step in logs and errors. The fixed client texts and the denial table live in `loom.ai.errors` (`HOOK_FAILED_MESSAGE`, `NO_TERMINAL_MESSAGE`, `DENIED_MESSAGE`, `DENIALS`). `loom.ai.runtime._health` merges into `_lifecycle` (`AgentHealth` is still exported by `loom.ai.runtime`). `loom.ai._roles.bound_query_roles` becomes `CompiledSqlCapability.roles_of(identity)`. In the pydantic-ai engine, `build_capabilities(plan)` drops `container`, `native_capability(capability)` drops `context`, `capability_deps` becomes `bundle_container` (read by the `sql` tool only) and `CapabilityDeps` is removed, `_failures.classify` becomes `Outcome.of`, and `loom.ai.runtime._grants.INTERRUPTED_CALL_CODE` is removed (`AgentRunErrorCode.MCP_CALL_INTERRUPTED` is the code). **Migration:** code importing these private names (tests patching them included) imports the new owner listed above. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application validates its container when it is sealed, after the job service, SQL and AI wiring, instead of right after its modules ran. When an `APPLICATION` provider fails and the job backend, the `sql` section, the SQS routing or an agent or MCP marker is also wrong, the latter's error (`JobBackendError`, `ConfigError`, `SQSQueueConfigError`, `AgentCompilationError`) now reaches the caller first; the provider's failure is still a `BootstrapError` wrapping the `ResolutionError`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application analyses its dependency graph at the end of registration, from its use cases, jobs and job callbacks (`Recipe.callbacks`), and refuses it with the path from the root: a key with no binding, a cycle, an `APPLICATION` binding holding a `REQUEST` one or a `Caller()`, an input marker (`Input()`, `Query()`, `LoadById()`, `Load()`, `Exists()`) as a constructor default, or a required constructor parameter of a use case, job or callback that names nothing the container serves. Each is a `BootstrapError` wrapping `loom.core.di.graph.DependencyGraphError` (a `ResolutionError`). A use case injecting an unbound key was refused by the factory's verification, as a bare `ResolutionError` reading `X injects p: K, which is not registered`, after the AI phase; it is now that `BootstrapError`, reading `X -> p: K: no binding is registered for it`, ahead of an agent or MCP marker refusal. A job callback injecting an unbound key, or `RepoFor[M]` for a model with no repository mapping, now fails start-up instead of its first run. `HttpTestHarness` still accepts both. A cycle of constructor parameters is refused; a loop through a call to another use case is not. A singleton holding `Caller()`, or a class with an input marker as a constructor default, used to start with the raw marker stored and only misbehaved when used; it now fails at start-up. A required parameter of a reached binding's class that names nothing servable is refused the same way (it failed at the binding's first build, Python leaving the argument out); `HttpTestHarness` only warns with `loom.core.di.errors.DependencyUnresolvable`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di (behaviour change):** `Scope.REQUEST` (and `Scope.TRANSACTION`) means one instance per execution: everything one execution resolves shares it, and so do the tasks it creates while it runs (see the breaking note on closed executions); a nested execution (the invoker, an inline job) gets its own. Outside any execution each `resolve` still builds a fresh one. The executor builds the use case inside its execution, so the use case, its adapters and the post-commit drain share them. **Migration:** a `REQUEST` binding that relied on a fresh instance per `resolve` inside one execution (mutable per-call state) becomes a factory the caller calls, or keeps that state in method locals. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a class bound with `register(Port, Impl)` gets its required constructor parameters from the container (autowiring): a key, a `RepoFor[Model]` through the repository mapping, or an execution kind (`Caller()`, and `Agent()` / `Mcp()` once their resolvers are bound) resolved through its resolver. A class `Impl()` builds today is built as today; a parameter with a default is left to Python. An execution kind with no resolver bound fails the build naming the parameter and the kind, instead of handing the raw marker to the adapter. Resolution follows a closure compiled once per binding; a missing binding, an unmapped repository, an input marker or a cycle reached while compiling raises `loom.core.di.graph.DependencyGraphError` with the path. A singleton is built outside any execution (`NoExecution`), so a constructor reading the execution identity raises `ExecutionRequired`; a singleton whose provider returns `None` is built once. A required parameter annotated with a primitive, `typing.Any` (a class since Python 3.11) or a class nothing is bound under now raises `DependencyGraphError` naming the path instead of `TypeError`, and `validate()` re-raises it unwrapped rather than as "Failed to instantiate"; an unannotated one still gets Python's `TypeError`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a factory function bound with `register` or `register_default` gets its required parameters from the container, as a class gets its constructor's: `def gateway(client: HttpClient) -> Gateway: ...` then `container.register(Gateway, gateway)`. Its parameters are edges of the dependency graph, so start-up analysis refuses a missing binding, a singleton factory taking a per-execution binding, a cycle, an execution kind or an unannotated parameter with the path (`Desk -> gateway: Gateway -> client: HttpClient: ...`), and seal leaves unbuilt such a singleton nothing reaches. The `provider` parameter is typed `Callable[..., Any]`. A zero-argument function (`lambda: ...`), a bound method or any other callable is still called with no arguments and is opaque to the graph. A factory function with a required parameter used to fail with `TypeError` at its first resolve. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** start-up walks, for each root, every execution-kind declaration it reaches through the dependency graph: those of its own and its dependencies' constructor and factory parameters, and of the `execute()` of the root and of the use cases it reaches through call edges, each named by the path to the parameter. Each root is walked once and each node visited once. It runs at start-up only. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a composed application's seal builds its singletons with no execution: those its use cases, jobs and callbacks reach first, then every other `APPLICATION` binding, as `validate()` does. A singleton the graph reaches that declares an `Agent()`, `Mcp()` or other kind no resolver is bound for is refused at start-up with the path, as a `BootstrapError` wrapping a `DependencyGraphError`. `HttpTestHarness` defers the agent and MCP kinds instead: such a singleton warns with `loom.core.di.errors.DependencyWarning`, is not built, and is built by its first resolve once a resolver is bound. A singleton nothing reaches whose construction would be refused, or that declares an execution kind, is not built: it warns with `loom.core.di.errors.DependencyWarning` and fails with the reason when first resolved. `DependencyUnresolvable` is now a `DependencyWarning`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di (behaviour change):** before seal, registering a key again drops only that key's built instance, and every binding's compiled construction is rebuilt once at its next resolve, so a binding built per execution or per resolve gets the new binding from then on. Every other built instance is kept, so a singleton already built that holds the old binding keeps it. After seal, a `register*` raises `ContainerSealed`. **Migration:** register every replacement (an override, a fake) before anything resolves the singletons that depend on it, for example in `Recipe.overrides` or a module passed to the application, instead of re-registering after a first resolve. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (behaviour change):** each execution opens one execution context, and `RuntimeExecutor.run` builds the use case or job inside it, before `EXEC_START`: a constructor's `Caller()`, a per-execution adapter declaring `Caller()`, and the `Agent()` / `Mcp()` resolvers of `execute()` all read the identity of that execution, and a constructor failure raises as is with no runtime event. `ApplicationInvoker.invoke`, REST routes, `InlineJobService.run` and its inline dispatches, `CeleryJobService.run` and the job worker (Celery, Lambda) build through `executor.run`. A build failure is logged as `[FAIL] <UseCase>` with `error_kind="build"` and raised, with no runtime event (the execution never started). An inline dispatch whose job fails to build is therefore reported like a job whose `execute()` fails: logged, its `on_failure` callback run if any, and dropped, as the Celery worker does; it used to raise into the drain as a `PostCommitError`. `run(type)` executes the plan compiled for `type`, so the builder must return an instance of exactly that class. An execution leaves its context when it ends, so a use case that enters an execution (`ExecutionContext.entered`) and never closes it now makes that end raise `RuntimeError` (misuse) and closes the context. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (steps):** `ComputeStep` and `RuleStep` are one class, `loom.core.engine.plan.CommandStep`; both old names stay as aliases of it, so `ComputeStep is RuleStep` and a compute step compares equal to a rule step with the same function. **Migration:** tell the two apart by the plan field holding them (`compute_steps` or `rule_steps`), not by type. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (events):** `RuntimeEvent.status` is typed `loom.core.engine.events.Status | None` and `RuntimeEvent.error_kind` `loom.core.engine.events.Phase | None`, both string enums with the same values as before (`"success"`, `"failure"`, `"rule_failure"`, `"begin"`, `"build"`, ...). A plain string still works at run time; a type checker flags code building `RuntimeEvent(status="success")`. **Migration:** pass `Status.SUCCESS` (and the matching `Phase` member). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (logs):** every attempted execution logs exactly one line, its terminal outcome. The `[EXEC] <use case>` line logged when it started is gone (the `EXEC_START` event stays); log pipelines keyed on `[EXEC]` must key on `[DONE]` / `[FAIL]`. A run refused before its unit of work opens now logs one `[FAIL]` with `error_kind="begin"` where it logged nothing: a plan that fails to compile on demand, a caller past its delegation, a writer under a read-only execution, and a metrics adapter raising on the start event. With `debug_execution=True`, the `[STEP] <step>` lines are replaced by a `steps` field on the `[DONE]` or `[FAIL]` line, listing the steps run in order. A broken rule no longer logs its own `[RULE] <rule> failed: <field>: <message>` warning: the `[FAIL]` warning of a rule failure carries `broken_rules`, a list of `{"rule", "field", "message"}` entries, `rule` null for violations raised by `execute()` itself. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (logs):** compiling a use case logs one info line with the fixed event `[BOOT] Compiled UseCase` and the fields `usecase`, `detected` (each marker parameter found, such as `"Input: CreateUser"`, `"LoadById: User by user_id"` or `"Agent('triage') -> triage"`), `computes`, `rules` and `steps`. It replaces the `[BOOT] Compiling UseCase: <name>`, `[BOOT]  - Detected ...`, `[BOOT]  - Validated <n> compute steps`, `[BOOT]  - Validated <n> rules` and `[BOOT]  - ExecutionPlan built (<n> steps)` lines. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (errors):** an execution that declares `Caller()`, `Agent()` or `Mcp()` and carries no identity raises `loom.core.errors.MissingCaller`, an `Unauthenticated` naming the use case, the parameter and its marker (`"Report.execute declares 'caller = Caller()' but ..."`), kept as its `use_case`, `parameter` and `marker` attributes. A lookup error names the marker as written (`Load() User`, no longer `LoadById() User`). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **execution:** `ExecutionKinds.resolve` raises `loom.core.execution.UnboundKind` (a `LookupError` carrying `.kind`) for a kind with no resolver bound; the no-resolver errors name the kind as `'agent'` or `'mcp'`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** a writing use case or job run under a read-only execution is refused with `UndeclaredStoreWrite` before it is built, so its constructor no longer runs first. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use cases (behaviour change):** an `Agent()`, `Mcp()` or `Caller()` marker that reaches code unresolved (its class was built by a provider loom does not read, such as a lambda) raises `MarkerNotResolved` on its first attribute use, naming the marker and the remedy (let loom build the class), instead of failing later with a bare `AttributeError` on an anonymous object. `MarkerNotResolved` is an `AttributeError`, so `hasattr`, `getattr` with a default, copy, pickle and `inspect.signature` keep working, and the markers' own fields (`.name`, `.server`, `.include`) read as before. The three markers now have a readable `repr` (`Mcp('acme-crm', include=['find_*'])`). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** `loom.composition.build` no longer re-exports `configure_job_service`, `reject_manifest_agents_without_ai_section`, `load_application_config` or `add_code_path`. A test that patched them there patches the module that calls them instead: `loom.composition.phases.configure_job_service`, `loom.composition.source.load_application_config` and `loom.composition.source.add_code_path`. The manifest-agents check has no patch target any more: it runs inside the AI wiring and raises `ConfigError`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** every entry point checks `Mcp()` declarations before `Agent()` ones, each in an error of its own: where both a server and an agent are unknown, start-up reports the servers (`MCP_MARKER_UNKNOWN`) first and the agents (`AGENT_MARKER_UNKNOWN`) once those are fixed. An entry point without agents (a Celery worker) used to report the agents first. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `StateShape` computes its `defaults` (the decode of an empty object, read-only) when it is built, and `StateShape.resolve(agent, state)` returns the caller's state or those defaults. A run of a shape with a field lacking a default still raises `STATE_REQUIRED`; its message no longer quotes the validation error. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** the agent runtime refuses to start with `INVOKER_BOUND` when the container's `ApplicationInvoker` is bound to an identity (`AppInvoker.for_identity`), and with `USECASE_INVOKER_MISSING`, naming the agents, when a plan grants use cases and the container holds no invoker. Building a pydantic-ai engine for such a plan raises the same `USECASE_INVOKER_MISSING`; before, each tool call answered a refusal. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `McpGrantView.tools()` (an agent handle's `mcp(server).tools()`) requires an authenticated caller inside an execution, as `call()` does. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `AgentHealth.checks` is typed `Mapping[str, HealthState]`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** an interrupted MCP call through an `Mcp()` handle or an agent handle's `mcp()` view raises the session's own `McpCallInterrupted` (`MCP_CALL_INTERRUPTED`, unchanged), no longer a copy whose message is prefixed with `mcp server '<name>':`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** in a use case that declares both `Agent()` and `Mcp()`, the resolvers now run in declaration order, and a missing identity or an unbound resolver names the first-declared marker; before, agents always came first. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** start-up reads every `Agent()` and `Mcp()` the dependency graph reaches, not only those in a use case's `execute()`: one declared by an adapter, a factory or a constructor counts, from each use case, job and callback that reaches it. Its server is opened and its tool filter checked when the agent runtime starts, sharing the one session per server with every other declaration, and its agent is compiled on a Lambda jobs or event function (which compiles only the agents a declaration names) and reported by that agent's health. An unknown server or agent, an `include` matching no tool, and either marker on an entry point without agents (a Celery worker) fail at start-up as before, and the message names the path: `orders.market: parameter 'Market -> quotes: Quotes: gateway' names unknown mcp server 'pricng'`. A port bound with `register_instance(Port, Fake())` hides its adapter's declarations, so nothing is opened or compiled for them. The graph is walked once per start-up (about 2 ms for 200 use cases) and never during an execution. A server reached only through use cases, in `execute()` or through an adapter, is still not an agent health check. The unexported modules `loom.core.use_case.agent_markers` and `loom.core.use_case.mcp_markers` (`declaring_agent_bindings`, `declaring_mcp_bindings`) are removed; the start-up walk of the composition replaces them. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline `JobHandle.wait()` on a failed job raises `JobFailedError` carrying the job's exception as `cause`, as on Celery; it used to raise `IndexError`. Waiting before the dispatch has run raises `JobTimeoutError`. A success callback that raises leaves the job's result in place. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs (logs):** a failed job logs one line, the executor's `[FAIL]`, which now carries `committed` and `failures` when post-commit actions failed. The Celery worker's extra `JobPostCommitFailed` error line is gone. **Migration:** alert on `[FAIL]` with a `committed` field instead of `JobPostCommitFailed`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a dispatch that attaches `on_success` or `on_failure` refuses, with `ValueError` naming the key, a payload holding `job_id`, `result`, `exc_type` or `exc_msg`, in `InlineJobService`, `CeleryJobService` and `RecordingJobService`. Before, the payload overwrote the arguments of a Celery callback, and an inline success callback raised `TypeError` and then ran `on_failure` for a job that succeeded. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery callback whose plain `def` hook returns an awaitable raises `TypeError` and closes it, instead of dropping it unawaited. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **stores:** the unit-of-work log events are the members of `loom.core.uow.abc.UowEvent` (`UoWBegin`, `UoWCommit`, `UoWRollback`, ..., `InvocationOutcome`); the logged strings do not change. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use_case:** `Rule` is a frozen value. `Rule.check`, `Rule.forbid` and `Rule.require_present` keep their call shapes and return a `Rule`, and `from_command`, `from_params` and `when_present` return a new one instead of changing the rule they are called on. `require_present(...)` now also accepts `from_params(...)`. Rules are evaluated as before. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))


### Features

* **testing:** `GoldenHarness.register` and `register_instance` bind adapters and fake ports, and `with_agent` and `with_mcp` bind `Agent()` and `Mcp()` doubles, so a use case whose adapter declares a marker runs under the harness; an adapter marker with no double fails closed. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **etl:** `ExtraFieldsMode` (`IGNORE`, `WARN`, `CAPTURE`, `ERROR`) is exported from `loom.etl.declarative.source`. `FromMongo.on_extra_fields` and `FromDynamoDb.on_extra_fields` accept a member or its string value, as before, and the specs they build carry the member; an unknown value raises the same `ValueError`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **docs:** a ports and adapters guide (`docs/guides/ports-and-adapters.md`): ports in use-case constructors, adapters declaring agents and MCP servers, autowiring and start-up refusals, the composition pipeline, call-time identity and the delegation window, testing with doubles, and a migration table for this release. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application logs one structured info event, `loom.composition.composed`, through `loom.core.logger` (logger `loom.composition.phases`), with `adapter`, `use_cases`, `jobs`, `backends` (each store and the backend that built it), `keys`, `modules`, `overrides`, `agents`, `mcp_servers`, `phase_ms` (the milliseconds of `plan`, `build_stores`, `register`, `analysed`, `wire_ai` and `seal`) and `duration_ms` (the total). It keeps the `[BOOT]` container and use-case compilation lines of `bootstrap_app`, and its `[BOOT] Registering module` line for every module it runs: the caller's, the overrides, each store's repository module and the cache module. It no longer logs the validation and completion lines. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition (new API):** `CompositionSource.load(*config_paths, ...)` loads a source as `load_source` does; `load_source` stays. `AiWiring.ABSENT` is the wiring of an application without agents, `AiWiring.hosted(config, runtime)` the wiring of a built runtime, `AiWiring.build(...)` builds the runtime the `ai:` section configures, `AiWiring.bind_resolvers(kernel)` binds the executor's `Agent()` and `Mcp()` resolvers over its runtime, and `AiWiring.mcp_servers` / `AiWiring.resources` and `SqlWiring.resources` expose the configured servers and the resources each owns. `LoomContainer.resolve_or_none(key)` resolves a key or answers `None` when nothing is bound. `CacheGateways.named()` yields each gateway once with its name. `ExecutionPlan.model_reads()` and `ExecutionPlan.refuse_autocommit_joined(transactional)` expose the plan's lookup reads and its joined-store rule. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** each singleton is built once under a lock of its own, and no container lock is held while a provider runs, so a provider may wait on another thread that resolves from the container. A cycle of providers split across two threads waits forever instead of recursing (a bug either way). A `REQUEST` binding is built once per execution, even by threads sharing it (`asyncio.to_thread`): the others wait for that key's build, while builds of other keys proceed, so a provider may wait on a thread that builds another per-execution value. Two threads each waiting for the other's build of the same key wait forever, as a cycle of providers does. `loop.run_in_executor` copies no context, so its thread resolves outside the execution. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di (new API):** `loom.core.execution.per_execution(key, make)` returns a callable building one value per execution (fresh outside one). `LoomContainer.graph` is the container's `DependencyGraph`; `LoomContainer(*, classify_key=, implicit=)` sets how it reads constructors; `LoomContainer.seal(analysis=None, *, deferred=(), strict=True)` takes the start-up analysis, the execution kinds to defer, and whether a reached binding that does not compile fails the seal or its first resolve. `UseCaseFactory.graph` is that same graph. `create_kernel` and the composition build their container reading through `loom.core.repository.registration.classify_key` and `loom.core.use_case.factory.main_repository`, which gives a use case built through `UseCase.__init__` its main repository, with the execution kinds declared by `loom.core.use_case.kinds.declare_kinds` before any module runs. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `GoldenHarness.run` builds the use case inside its execution, so a constructor `Caller()` receives the `identity` given (and raises `Unauthenticated` without one). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `UseCaseTest` binds its `Agent()` and `Mcp()` doubles through execution resolvers and serves doubles to adapters declaring the markers too. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (new API):** `RuntimeExecutor(builder=...)` builds the class `run(type)` executes; `create_kernel` passes its factory's `build`. `run(type, factory=...)` still works and overrides it; `factory` is now optional, and `run` raises `TypeError` when neither is given. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` takes `agent_resolver=` and `mcp_resolver=`, bound on its `RuntimeExecutor` as `bind_agent_resolver` / `bind_mcp_resolver` bind them, so a standalone kernel serves an adapter declaring `Agent()` or `Mcp()` (a singleton one only with `ExecutionResolver`s). ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **deprecation:** `loom.core.bootstrap.bootstrap_app` warns with a `DeprecationWarning`; compose the application with `loom.composition.create_app`, or build a kernel with `create_kernel`, which is not deprecated. Its result is unchanged. Like any `DeprecationWarning` it is hidden under Python's default filters outside `__main__` and shown by test runners. **Migration:** `bootstrap_app(config, use_cases=..., modules=...)` → `create_kernel(config=config, use_cases=..., modules=...)` for a bare kernel, or `create_app(...)` for an application. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **deprecation:** `UseCaseFactory(container)` over a container still on the default reading (`LoomContainer()`) warns with a `DeprecationWarning` and adopts the use-case reading and the execution kinds once (`loom.core.use_case.kinds.declare_kinds`), so `RepoFor[Model]`, a use case's main repository and a constructor `Caller()` are injected as on `create_kernel`'s container; before, a constructor `Caller()` received the marker object itself. The deprecated `bootstrap_app` builds the same container. Over a container that reads another way it raises `ValueError`; over a sealed bare container, `ContainerSealed`. **Migration:** `UseCaseFactory(LoomContainer())` → `create_kernel(config=..., use_cases=[...], modules=[...]).factory`, or the application's factory from `loom.composition.create_app`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `HttpTestHarness.build_app` composes its application through the same pipeline as `create_app`, with the new `Recipe.lenient` flag: as before, it runs no deploy check, does not verify use-case dependencies, refuse a store a component cannot write to, or refuse an agent or MCP marker; a failing `APPLICATION` binding is still refused. Its container binds the `AppConfig` of a `test-harness` application in place of a private placeholder config, and also an inline `JobService`, `SqlQueryService`, `CallerBoundSql`, `ObservabilityRuntime`, `StoreCatalog`, `UseCaseRegistry`, `ApplicationInvoker` and the unconfigured cache keys, so a use case injecting one of them is served. It logs the `loom.composition.composed` event. It no longer calls the deprecated `bootstrap_app`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `HttpTestHarness.inject_repo` also binds the fake under each capability its class declares, as a store binds its repository: the standard ones (`Readable[Model]`, …) and its own repository `Protocol` bases. A use case injecting a custom repository protocol is served by a fake that subclasses it. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** the application's `ApplicationInvoker` is resolved once: by the agent runtime when it starts, for the output hook and the conversation loader, and when each engine is built, for `usecase` tools. An invoker registered or replaced in the container afterwards is not used. Each call still acts as the identity acting where it runs. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `CompiledOutputHook` and `CompiledConversation` share the base `CompiledUseCaseCall`; `StateShape.decode(body)` decodes state bytes for both the HTTP surface and the runtime's defaults; `AgentEndpointConfig.active` and `AiConfig.active_endpoint(name)` state the one "enabled and named `auth`" rule the HTTP mount, the A2A anonymity opt-out and the JWT audience check share. The A2A task states are `loom.ai.a2a.events.TaskState`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))


### Bug Fixes

* **composition:** a composed application (`create_app`, `build_application`, `compose_application`, the Celery worker and every Lambda entry) builds one `RuntimeExecutor`, not a throwaway one first. An `APPLICATION` provider that resolves `RuntimeExecutor`, `ApplicationInvoker`, `UseCaseRegistry`, `ObservabilityRuntime` or `StoreCatalog` while start-up validates the container gets the application's own instances. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs (behaviour change):** job callbacks (`on_success`, `on_failure`; inline, Celery sync and async) are built and called inside an execution acting as the identity captured when the job was dispatched, which the inline dispatch and the Celery link install (`loom.core.job.callback.notify`), in the task thread for a sync hook or inside the coroutine the worker's async bridge runs for an async one, the link's caller installed there too (no context variable needs to cross the bridge): a constructor `Caller()`, a handle, row-level security and a job the callback dispatches see the dispatcher, where a callback used to run with no caller. A dispatch with no caller gives its callbacks none (`Caller()` raises `Unauthenticated`). `REQUEST` bindings of a callback are built once per callback run. **Migration:** a callback that must not act as the dispatcher runs its work with `executor.run(UseCase, identity=...)`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine (internal):** `RuntimeExecutor` is split by its reasons to change. `loom.core.engine.boundaries` runs each execution in one unit of work (`OpensScope`, `JoinsScope`, `WithoutUnitOfWork` or `ReadsOnItsOwn`) and settles its post-commit actions; `loom.core.engine.preparation` compiles each plan once, on its first execution, into the steps it declares and builds the arguments of `execute()`; `loom.core.engine.observation` reports one terminal outcome per attempted run, a build failure included (`[FAIL]` with `error_kind="build"`, no runtime event, as before). `ParameterBindingError` is defined in `loom.core.engine.preparation` and still importable from `loom.core.engine.executor`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a use case built through `UseCase.__init__` reaches its main repository in the start-up graph: the repository mapped to its model and, when it declares a standard capability (`Listable[Order]`), that capability's key. A missing capability binding was refused by the factory's verification at seal, as a bare `ResolutionError`; it is now refused at the end of registration, as a `BootstrapError` wrapping `DependencyGraphError`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use cases (behaviour change):** `UseCaseFactory` builds a use case or a job through its compiled plan, compiled once from the container's graph (and again after any `register*`), as a binding is: `LoomContainer.compiled(type)` returns it. Inside an execution a build shares that execution's `REQUEST` instances; outside one each is built fresh, as before. A constructor's `Agent()`, `Mcp()` or `Caller()` default is resolved at build instead of passed through as the raw marker, so a `Caller()` one raises `ExecutionRequired` when built outside an execution (the executor builds inside its execution). An `Agent()` or `Mcp()` one with no resolver bound fails every build with `ResolutionError`. An input marker (`Input()`, `Query()`, `LoadById()`, `Load()`, `Exists()`) as a constructor default now fails `verify()` with the start-up refusal message (the composed pipeline already refused it at start-up), and every build on a standalone `create_kernel`. `register(type)` raises `DependencyGraphError` for a required parameter that names nothing the container serves (`X: p: tuple[str, ...] names nothing the container can serve`), which failed the first build with a `TypeError`; `create_kernel` and `bootstrap_app` thus fail at start-up with a `BootstrapError` wrapping it. `verify()` checks the registered classes only (a class merely built before it is no longer verified): the graph refuses a missing binding, a main repository's capability included, or a cycle, then every registered class is compiled, so no build compiles afterwards; a mapped main repository whose capability is not bound still builds unverified, as before; a missing key now reads `X -> p: K: no binding is registered for it` (was `X injects p: K, which is not registered in the container.`), a missing main-repository capability `X -> main_repo: Listable[M]: no binding is registered for it` (was `... (main repository capability), which is not registered ...`), both `DependencyGraphError`. A build reaching an unbound key or an unmapped model raises the same path form (was `No binding registered for: K` / `No repository mapping registered for model: M`). Removed `loom.core.use_case.factory.DepToken`; new `DependencyGraph.unresolvable(node)` and `loom.core.di.graph.BINDING_REFUSALS` (the missing-binding and cycle refusals). **Migration:** match the new error text, and replace `DepToken` with the key itself. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` builds one `RuntimeExecutor`, not a throwaway one first, and validates its container once, with the kernel's keys bound: an `APPLICATION` provider resolving `RuntimeExecutor` while it validates gets the one the kernel serves, and resolving `ApplicationInvoker` or `UseCaseRegistry` gets the kernel's own instead of failing as unbound. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **cache:** a deployment that binds its own `RepositoryDecorator` without a `cache:` section now logs `CacheDecoratorAlreadyRegistered` naming it, as it already did with the section; the binding is kept either way. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** a tool call refused for the caller (past the delegation deadline, `Unauthenticated`, `Forbidden`, a SQL role refusal) that escapes a tool now fails the run with `UNAUTHORIZED` (class `AUTHORIZATION`, never retried); before it was classified `PROVIDER_UNAVAILABLE` and the run was retried. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** a `usecase` tool no longer reads the dependency bundle, so a bundle without `container` only fails the `sql` tool, the one that reads it. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline dispatch drained outside any work while its dispatcher acts again resumes the captured delegation, ending at the earlier of the captured deadline and the deadline of the caller acting, so a later delegation of the same caller never extends it. Drained inside work already acting as its dispatcher, it is refused (`DelegationExpired`) once the captured deadline has passed, even when that work started the dispatcher afresh. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline callback whose sync `on_success` or `on_failure` returns an awaitable has it awaited inside the callback's execution. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery failure callback reads the failed job's exception from the result backend inside its span, once its link's caller has passed the deadline check: a link past its deadline reads nothing. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery callback task decides whether an async hook may fall back to `asyncio.run` per request, like the job task: `request.is_eager` first, then `task_always_eager`. `task.apply()` now falls back without `task_always_eager` set. On the worker, the link's `job_id`, `result`, `exc_type` and `exc_msg` always reach the hook, whatever the link's `context` holds. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **rest:** an agent or MCP handle refusing its caller inside a use case (`AgentRunError` with `UNAUTHORIZED`) answers `401` for an anonymous caller and `403` for an authenticated one, with generic text. It used to answer `500` and log an unhandled error. FastAPI and Lambda answer the same; every other `AgentRunError` code is still a `500`. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))


### Performance Improvements

* **plugins:** `loom.core.plugins.entrypoints.list_entry_points` reads the installed distributions once per entry-point group for the life of the process, instead of on every lookup; each read takes milliseconds. Composing an application whose two stores both host models read them 4 times; the first composition in a process now reads them once and every later one not at all (4 → 1 → 0; with one store, 2 → 1 → 0). A group with no entry point is cached too. A distribution installed after the first lookup of its group (persistence backends, AI engines, ...) is no longer seen until the process restarts; a long-lived process that installs a plugin later calls `list_entry_points.cache_clear()` first. ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))

## [10.7.1](https://github.com/MassiveDataScope/loom-py/compare/v10.7.0...v10.7.1) (2026-11-13)


### Features

* **ai:** `ai.mcp_servers.<name>.allow_private_plaintext` (default `false`) admits an `http://` URL whose host only a private network reaches: a private, loopback or link-local address, or a name under `.internal`, `.local`, `.localdomain`, `.lan` or `.home.arpa`. For an MCP server behind an internal load balancer without TLS. A public host is still refused, the flag is refused under `transport: stdio`, and start-up warns for every URL it admits. ([#493](https://github.com/MassiveDataScope/loom-py/pull/493))

## [10.7.0](https://github.com/MassiveDataScope/loom-py/compare/v10.6.0...v10.7.0) (2026-11-12)


### ⚠ BREAKING CHANGES

* **ai:** an MCP call that may have run on the server and failed (a cut connection, the client's own timeout, any client-made JSON-RPC code even when a server sent it) raises the new `MCP_CALL_INTERRUPTED`, on every path: `Mcp()`, `handle.mcp()`, `remote()` and the model's own call. It is not retriable (`is_retriable` is `False`): an agent endpoint answers `500` with the code, a REST use case that lets it through answers `500` `internal_error` with the code in the log. The call is never repeated; the next call renews the session. A call refused before it was sent carries the same code and says "was not sent". Before, a marker call raised the transport's own exception. ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))
* **ai:** an agent run whose MCP call is interrupted now fails with `MCP_CALL_INTERRUPTED` instead of handing the model a refusal it could act on by calling again; the run is not replayed. A client-made code sent by a server (for example `-32603`) now fails the run the same way instead of reaching the model; a server-sent `-32600` "Session not found" or "Session terminated" is renewed and retried once. ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))


### Features

* **lambda:** a Lambda function hosts the `ai` section and manifest `AGENTS` on every trigger (`http`, `jobs`, `eventbridge`, `s3`, `sns`, `schedule`). The agent runtime and every reachable MCP server's session open once at Init and stay open across warm invocations. Only the agents an `Agent()` marker names are compiled, and only their servers and the `Mcp()` servers are opened. `transport: stdio` is refused with `LambdaUnservedConfigError` naming the key, before discovery and again on the resolved configuration. `ai.endpoints.<name>.enabled` and `ai.a2a.expose` are logged as ignored. `Recipe.agent_endpoints` (default `True`) tells the composition root whether the entry point serves agents over HTTP. See "MCP on AWS Lambda" in the MCP guide and ADR 0011. ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))
* **ai:** one MCP session per server is shared by `Mcp()` markers, `handle.mcp()`, a python factory's `remote()` and the model's own calls, so a renewal any of them makes serves them all, and agent runs now recover from a dead session too. A call the server answered "Session not found" is renewed and sent once more. A streamable-HTTP pool replaces its idle connections after a wall-clock gap of more than 5 seconds, keeping the session, so the first call after a Lambda thaw does not hit a dead connection. Behind a configured proxy the stock transport is kept, with no eviction. ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))


### Bug Fixes

* **ai:** an agent granted a server that did not connect at start-up (`ai.remote_clients: optional`) connects on each listing or tool call, instead of once per run. While it is down, a run fails at the listing with `PROVIDER_UNAVAILABLE`, and a tool call through the session with `MCP_CALL_INTERRUPTED`. ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))

## [10.6.0](https://github.com/MassiveDataScope/loom-py/compare/v10.5.0...v10.6.0) (2026-11-12)


### Features

* **model:** `StrictStruct` (`loom.core.model`): base for contracts the application owns. Frozen, keyword-only, refuses unknown fields, no `rename`, same secret redaction. A subclass may pass `forbid_unknown_fields=False` or `kw_only=False`. ([#490](https://github.com/MassiveDataScope/loom-py/pull/490))
* **model:** type checkers (ty, pyright, mypy) now see that a `LoomFrozenStruct` subclass inherits `frozen`; no need to repeat `frozen=True`. No run-time change. ([#490](https://github.com/MassiveDataScope/loom-py/pull/490))

## [10.5.0](https://github.com/MassiveDataScope/loom-py/compare/v10.4.1...v10.5.0) (2026-11-11)


### Features

* **rest:** a `LoomError` subclass declares its own HTTP answer, so domain code no longer raises `HTTPException`: `http_status` is a registered 4xx or 5xx `HTTPStatus`, or its int. Without it, the lookup by `code` applies as before. `public_detail()` returns extra fields that are merged into `detail`. A field may not override the fields loom writes. A 5xx keeps the fixed message unless the class or the instance sets `public_message = True`. A misdeclaration answers the fixed JSON 500 (`code`, message, `trace_id`, no extra fields) and is logged at `ERROR` without the declared values. It covers an unregistered status, a colliding field, and a `public_detail()` that raises or does not return a mapping. FastAPI and the Lambda HTTP adapter give the same answer. Existing errors are unchanged. ([#489](https://github.com/MassiveDataScope/loom-py/pull/489))

## [10.4.1](https://github.com/MassiveDataScope/loom-py/compare/v10.4.0...v10.4.1) (2026-11-08)


### ⚠ BREAKING CHANGES

* **ai:** the `ai-harness` extra requires `pydantic-ai-harness>=0.66`, which fixes a tool-call limit bypass in nested CodeMode calls (GHSA-3589-pxp7-3gj8). The harness pins its own `pydantic-ai-slim` release, so installing the extra brings `pydantic-ai-slim` 2.66 or newer. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a `skills` grant reads its library through a read-only workspace of its own, rooted at the library directory and never attached to the run: no run tool reaches it, and nothing in it can be written or executed. Harness 0.66 refuses to run `Skills` without a workspace. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a tool call whose engine outcome is `retried`, `failed`, `denied` or `interrupted` streams as `tool_result` with `ok: false` and a fixed summary; with `pydantic-ai-slim` 2.66 such calls streamed as `ok: true`. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** from `pydantic-ai-slim` 2.66, a Bedrock request to a Claude model with no `max_tokens` is streamed behind the scenes (`ConverseStream`), even for a role with `streaming: false`. Set `max_tokens` in the role's `options` to keep one-piece requests; an IAM policy for a streamed request needs `bedrock:InvokeModelWithResponseStream`. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a `UsageLimitUnavailableWarning` (a token or cost limit is set but a response carries no usage) is classified `COST_NOT_MEASURABLE`, like the other unmeasured-spend warnings, instead of a retriable `PROVIDER_UNAVAILABLE`. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))


### Bug Fixes

* **ai:** with `pydantic-ai-slim` 2.66, MCP servers declaring `auth: bearer`, `auth: static` or a deployment's own callable strategy received no credentials, because `MCPToolset` reads a callable `auth` as a function of the run context. The MCP boundary now hands the strategy over as an `httpx2.Auth`, and building a toolset fails with `MCP_AUTH_STRATEGY_INVALID` when a declared strategy does not reach the transport. ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))

## [10.4.0](https://github.com/MassiveDataScope/loom-py/compare/v10.3.0...v10.4.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* **security:** JWT hardening aligned with ISO/IEC 27001:2022 A.8.5 and A.8.24. `loom.rest.E002` and `loom.rest.E003` refuse a deployed JWT authenticator without `audience` or `issuer`; `leeway_seconds` above 300 is a `ConfigError`; an HS secret shorter than the hash (32, 48 or 64 bytes) is refused by the verifier and the issuer, and a secret signs with exactly one algorithm. A blank `audience` or `issuer` is refused, and a deployed start refuses one that resolves to nothing. `JwtAuthConfig.accepted_types` opts in to `typ` checking (for example `at+jwt`), `JwtIssuerConfig.typ` stamps it, and `loom.testing.jwt_test_auth` builds a compliant test configuration. `JwtAuthConfig.for_issuer(issuer, previous_keys=...)` replaces `from_signing_key`: the verifier of a service that also issues reads its key, algorithm, audience, issuer, roles claim and `typ` from the issuer settings instead of thirteen loose arguments that could disagree with them. `JwtIssuerConfig.signing_key` is the key itself as a `Secret` (a PEM private key, or an HS secret), resolved by any placeholder, replacing `private_key_path`, `private_key_ref`, `key_ref_region`, `secret_path` and `allow_symmetric_signing`: choosing an HS `algorithm` is now the whole opt-in to symmetric issuing, with no separate flag. `load_signing_key()` and `KEY_REF_RESOLVERS` are gone. `JwtAuthConfig.verification_key()` is replaced by `keyring()`. A private key in `public_keys` is refused. ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))
* **security:** An RSA key below 2048 bits, a whitespace-only HS secret and an asymmetric key (a PEM block, an OpenSSH key line, a JWK or a base64 DER key) used as an HS secret are refused, on both the verifier and the issuer. A public key that does not parse as PEM or OpenSSH, or whose type or EC curve fits none of its algorithms, is refused when the configuration is built instead of failing every request; with a shared `algorithms` list each key keeps only the algorithms of its own type. The issuer's private key must fit its algorithm the same way (an ES256 key is P-256, an RS256 key is RSA), so it cannot mint tokens a verifier refuses. `JwtIssuerConfig` requires `algorithm`, `audience`, `issuer` and `roles_claim` instead of defaulting them to `""`. `jwt_test_auth()` takes no directory: its secret stays in memory. ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))


### Features

* **security:** each JWT public key verifies only its own algorithm (RFC 8725 §3.1): `public_keys: {kid: {alg: RS256, pem: ...}}` with `JwtPublicKey`, and no `algorithms` list, so a token cannot choose the algorithm and a rotation can change the key type under a new `kid`. PEM-text entries with a shared `algorithms` list still load; one configuration uses one form. `JwtAuthConfig.secret` takes the HS secret as a `Secret`. `algorithms` and `alg` are typed with `JwtAlgorithm`, so an unknown value fails when the configuration is decoded. ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))
* **config:** a built-in `file` resolver: `${file:/run/secrets/jwt.pem}` or `${file:s3://bucket/key.pem}` reads a local file or a cloud object with the reader `load_config` uses. Its errors name the error type only, never the path (it says where secret material lives) nor the file's bytes. The JWT verifier's `secret_path` reads through the same resolver, so it also takes a cloud URI. ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))

## [10.3.0](https://github.com/MassiveDataScope/loom-py/compare/v10.2.0...v10.3.0) (2026-11-08)


### ⚠ BREAKING CHANGES

* **lambda:** `identity` is required on `eventbridge`, `s3`, `sns` and `schedule` triggers: a trigger without one fails to load, so no automatic change runs without an actor. An `identity.attributes` key under the reserved `loom:` prefix fails to load too. **Migration:** add an `identity` block to each such trigger, and rename any `identity.attributes` key that starts with `loom:`. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))


### Features

* **audit:** a model marked `Audited` records every insert, delete and value-changing update in its store's `audit_log`: the person (`subject`, `mechanism`, `on_behalf_of`), the request (`trace_id`), the changed columns, the row's scopes and the connection. Written by a trigger of guard revision 3 in the same transaction, append-only for everyone, readable only by the `<schema>_auditor` role, partitioned by month. Excluded and secret columns are recorded as redacted. Configured under `stores.<name>.schema.audit` (`enabled`, `retention_months`, `reader`). Run `loom schema bootstrap` from this release before marking a table: revision 3 is one-way, and an application with audited tables refuses to start on an older guard. See "Audit" in the Postgres RLS guide and ADR 0009. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** every transaction on an external Postgres store sets `loom.actor.subject`, `loom.actor.mechanism`, `loom.actor.on_behalf_of` and `loom.trace_id`, scoped store or not. A product `SessionSettings` may not set any `loom.` key. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** the identity of an event trigger acts on behalf of the caller AWS recorded: an S3 record's `userIdentity.principalId`, or the `detail.userIdentity.arn` of an EventBridge event from an `aws.` source. `loom:on_behalf_of` is reserved: JWT claims under `loom:` are dropped. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **cli:** `loom schema bootstrap` (as the superuser, sets the migrator's and each login's password from `LOOM_DB_PASSWORD_<USER>`), `loom schema verify` (exit 1 on drift, lists expired audit partitions) and `loom schema audit drop-expired` (one partition past the retention per run). ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** the log's partitions are UTC months kept twelve months ahead by every deploy and by `loom schema audit ensure-partitions`, meant for a scheduler; `verify` fails and startup warns with fewer than three months left. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **check:** `loom check --deploy` warns (`loom.audit.W001`) about a store whose audit is disabled. ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))

## [10.2.0](https://github.com/MassiveDataScope/loom-py/compare/v10.1.0...v10.2.0) (2026-11-06)


### ⚠ BREAKING CHANGES

* **lambda:** the deploy manifest reuses the loader: `served_routes(source, select_interfaces=None)` reads and validates `app.rest.interfaces` and `app.rest.disable_routes` itself, the placeholders are read by OmegaConf's grammar (`loom.core.config.resolver.referenced`; an escaped `\${secrets:...}` is no longer listed, `${secrets:a,b}` names `a`), the resolvers' `.reference()` methods are gone and `FunctionManifest.event` is a `dict` with the same keys the removed `Route`, `HttpEvent`, `QueueEvent`, `OnFailure` and `DirectEvent` structs encoded. The JSON does not change. `omegaconf` is bound to `<2.4`: the manifest reads its generated grammar (`loom.core.config._interpolations`). **Migration:** call `served_routes(source)` without building the interface list first, and read `FunctionManifest.event` as a `dict` with the keys of the removed structs. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** one adapter, `LambdaAdapter`, serves every Lambda function: it binds the handler of the trigger the deployed function declares. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** Replace `LambdaHTTPAdapter()` with `LambdaAdapter()` and `LambdaSQSAdapter(jobs=...)` with `LambdaAdapter(jobs=...)` on a function with `trigger: {source: jobs}`. Change `app.entry: lambda_http` to `app.entry: lambda`, and `app.entry: lambda_sqs` to `app.entry: <function>` with `trigger: {source: jobs}`. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** Replace `lambda.functions.<f>.http: [...]` with `lambda.functions.<f>.trigger: {source: http, interfaces: [...]}` and move `lambda.functions.<f>.auth` to `lambda.functions.<f>.trigger.auth`. Replace `lambda.functions.<f>.sqs: true` with `lambda.functions.<f>.trigger: {source: jobs, queue: {name: ...}}`. Move `queue` (now `name`), `batch_size`, `batching_window_s`, `max_concurrency` and `report_batch_item_failures` under `trigger.queue`. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** Use `loom.serverless.aws.lambda_.triggers.http` in place of `loom.serverless.aws.lambda_.http`. Import `SQSBatchFailedError` from `loom.serverless.aws.lambda_` instead of its old `sqs` module. `sqs.SQSHandler` and `LambdaHTTPHandler` are replaced as public types by `loom.serverless.aws.lambda_.LambdaHandler`. The concrete HTTP handler remains internal. Import `DuplicateJobName` from `loom.core.discovery.worker` instead of the old `sqs` module. `MALFORMED_JOB` and `TIMEOUT_SAFETY_MARGIN_MS` are internal. The Lambda package exports only `LambdaAdapter`, `LambdaHandler`, `LambdaUnservedConfigError`, `S3Object` and `SQSBatchFailedError`. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **config:** a `config.overridable` entry reaching `lambda.handler`, `app.discovery` or `lambda.functions.*.trigger` stops every load, as one reaching `aws` or `sqs.queues` does; `app.*` is such an entry. **Migration:** remove such an entry from `config.overridable` and set the key in the deployed configuration. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **errors:** Split `loom.core.errors` into `base`, `domain`, `auth`, `model`, `jobs`, `stores` and `codes`. Imports from `loom.core.errors` still work. Import the old `loom.core.errors.errors` classes and these names from `loom.core.errors` only: `ScopeOwnershipError`, `UnitOfWorkInsideScope`, `UndeclaredStoreWrite`, `NestedIdentityMismatch`, `NestedElevation` and `StoresNotCommitted` (formerly `loom.core.uow.scope` and `loom.core.uow`), `UncomposedStore` (formerly `loom.core.uow.coordinator`), `JobTimeoutError` and `JobFailedError` (formerly `loom.core.job.handle` and `loom.core.job`), `MixedJobBackendsError` (formerly `loom.core.job.router` and `loom.core.job`), `PostCommitError` (formerly `loom.core.engine.post_commit` and `loom.core.engine`), `BoundaryValidationError` and `UnsupportedBoundaryType` (formerly `loom.core.model._loom_type` and `loom.core.model`), and `UnsupportedQuery` (formerly the removed `loom.core.repository.abc.errors` module and `loom.core.repository.abc`). Import `SQSDispatchError` from `loom.jobs.aws.errors` (formerly `loom.jobs.aws.sqs`), `SQSBatchFailedError` from `loom.serverless.aws.lambda_.errors` or `loom.serverless.aws.lambda_` (formerly `loom.serverless.aws.lambda_.triggers.sqs`), `AuthenticationUnavailable` from `loom.rest.auth.errors` or `loom.rest.auth` (formerly `loom.rest.auth.abc`), and `UnsupportedFormatError` from `loom.etl.runner.errors` or `loom.etl` (formerly `loom.etl.backends._format_registry`). ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **errors:** a `LoomError` code is a catalogue member, never a literal string: `LoomError(message, code=)` is typed `StrEnum`, `ErrorCode` gains `JOB_TIMEOUT`, `JOB_FAILED`, `JOB_BACKENDS_MIXED` and `BOUNDARY_TYPE_UNSUPPORTED` (same string values, mapped to 500 explicitly), and the SQS adapters' `sqs_*` codes are the members of `loom.jobs.aws.errors.SQSErrorCode`, which `SQSDispatchError(message, code=)` now requires. An application catalogue is its own `StrEnum`. `AuthenticationUnavailable` is a `SystemError`, so the generic retry and circuit-breaker handlers see the outage it reports. **Migration:** `LoomError(message, code="my_code")` → `LoomError(message, code=MyCodes.MY_CODE)` with `class MyCodes(StrEnum)`; `SQSDispatchError(message)` takes `code=SQSErrorCode.<member>`. ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **errors:** every error belongs to a family. `BoundaryValidationError` and `UnsupportedFormatError` are `DomainError`s (still `ValueError`s); `JobTimeoutError`, `JobFailedError`, `MixedJobBackendsError`, `PostCommitError`, `UnsupportedBoundaryType`, `SQSDispatchError` and `SQSBatchFailedError` are `SystemError`s. HTTP statuses do not change. A `DomainError` is never retryable: Celery and the SQS consumers consume a job that raises one instead of requeuing it, and the streaming boundary files a `BoundaryValidationError` as a business error. `UnsupportedQuery` takes `(reason, *, backend=None, model=None)` and its message names the model and the reason, never the backend. ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **lambda:** The deployment manifest advances to `manifest_version: 2`. Each function now reports `source` and `via` in place of event `type` (`http` or `sqs`), plus the HTTP routes and auth, queue and event source mapping, or direct trigger job, identity and `on_failure` needed for deployment. `lambda.handler` and a trigger’s queue (a key in `sqs.queues`) are required by the manifest only. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **rest:** `loom.rest.E001` checks `lambda.functions.<name>.trigger.auth` for a configured mechanism after the per-function auth block moves under `trigger`. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **testing:** Replace `loom.testing.sqs_record(Job, payload, ...)` with `loom.testing.LambdaEvent.jobs(Job, payload, ...)` and `loom.testing.sqs_raw_record(body, ...)` with `loom.testing.LambdaEvent.sqs_record(body, ...)["Records"][0]`. `LambdaEvent` builds AWS events with typed constructors such as `.s3([...])`, `.sns({...})` and `.jobs(Job, ...)`, and `.via_sqs()` wraps an event for queue delivery. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))


### Features

* **lambda:** event triggers: `trigger: {source: eventbridge | s3 | sns | schedule, job, identity}` runs the job for each event, directly or through a `queue:` block, as the configured identity only. A failed job fails the event, which Lambda retries, then sends to its on-failure destination; through a queue it is reported, then dead-lettered. See "Event triggers" in the composition guide. ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))


### Bug Fixes

* **deps:** bump oauthlib to 4.0.1 for CVE-2026-49272 ([#475](https://github.com/MassiveDataScope/loom-py/pull/475))

## [10.1.0](https://github.com/MassiveDataScope/loom-py/compare/v10.0.0...v10.1.0) (2026-11-05)


### Features

* **stores:** `async with session_manager.operation_session(write=...)` gives raw SQL the session its operation runs in, as a repository's: the invocation's when the store is enlisted, else a transaction of its own. Repositories now run through it. ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))
* **stores:** a repository read, a `@with_session_scope(write=False)` method or `operation_session(write=False)` on a store the invocation did not enlist (a read-only execution such as a REST `GET`, or no invocation) runs in a transaction of its own that is never committed: a write in it persists nothing. On an enlisted store a `write=False` block still runs, unrecorded, in the invocation's transaction and commits with it; declare writes as `write=True`. ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))
* **stores:** a failed transaction of its own logs `OperationSessionRollback` with `store=` and the exception type only, where it logged `RepositorySessionRollback` with `repository=` and the exception text. ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))


### Bug Fixes

* **deps:** patch 34 Dependabot alerts and gate PRs on a dependency audit (T128) ([#468](https://github.com/MassiveDataScope/loom-py/pull/468))

## [10.0.0](https://github.com/MassiveDataScope/loom-py/compare/v9.2.0...v10.0.0) (2026-11-05)


### ⚠ BREAKING CHANGES

* **rest:** `loom.rest.E001` also fails a `lambda.functions.<name>.auth` that names no mechanism (`{}`, `jwt: null`, `custom: false`): it replaces `app.rest.auth` for that function. ([#462](https://github.com/MassiveDataScope/loom-py/pull/462))
* **stores:** `Application.path` (`loom.core.locator`) is derived from the new `Application.store` and is no longer a constructor argument. ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **ai:** a `5xx` `/run` body carries the fixed message `An unexpected error occurred` instead of the run error's, `HOOK_FAILED` and `CONVERSATION_LOAD_FAILED` included; `code` and `interaction_id` stay, and the error is logged at `ERROR`. ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **jobs:** job settings belong to the application: `MyJob.__queue__`, `__retries__`, `__countdown__`, `__timeout__` and `__priority__` no longer reflect `jobs.<Job>`; read `application.job_settings.of(MyJob)`. `apply_job_config`, `apply_job_overrides`, `read_job_config`, `resolve_binding` and `validate_bindings` are removed, and an invalid or unknown `jobs.<Job>` key fails composition. ([#456](https://github.com/MassiveDataScope/loom-py/pull/456)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** a write to a store the running use case did not declare raises `UndeclaredStoreWrite` (`undeclared_store_write`, HTTP 500) before the driver is called, where it raised `ForeignSessionError`. So does a `@transactional` call inside an invocation that did not enlist its store. ([#453](https://github.com/MassiveDataScope/loom-py/pull/453)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460))
* **stores:** `with_session_scope` takes the method's write intent: `@with_session_scope(write=True)` or `@with_session_scope(write=False)`; a bare `@with_session_scope` fails at import. A repository subclass calling `self._session_scope()` passes `write=` too. A custom write is now refused or joins the invocation like a built-in one, instead of committing on its own when its store was not enlisted. ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#453](https://github.com/MassiveDataScope/loom-py/pull/453))
* **stores:** `loom.core.transaction` is removed (`in_atomic_transaction`, `open_atomic_transaction`, `close_atomic_transaction`). A cache invalidation asks the invocation scope instead (`InvocationScope.owners_of`): it waits for the commit only while the model's store is enlisted and its unit of work declares both `transactional = True` and `phased = True`, which is all a third-party unit of work now needs. A write already durable (a store not enlisted, a unit of work driven in a single phase, DynamoDB, Mongo without transactions) bumps at once, so a later failure of the invocation no longer discards it. `set_active_mutations`, `reset_active_mutations` and `get_pending_mutations` are removed: `record_mutation` records on `InvocationScope.mutations` while an outermost `@transactional` collects them. ([#464](https://github.com/MassiveDataScope/loom-py/pull/464))
* **stores:** `clear_pending_dispatches()` drops the job dispatches and publishes of every store of the running invocation, and never a cache invalidation. ([#455](https://github.com/MassiveDataScope/loom-py/pull/455))
* **stores:** a read-only execution (`read_only = True`, every REST GET) runs in an invocation that writes to no store: a write raises `UndeclaredStoreWrite` instead of committing on its own, and so does a `@transactional` method it calls; `async with uow:` in it raises `UnitOfWorkInsideScope`, with or without a configured unit of work. A use case or job that writes, run from it (a `gather` child or the invoker included), raises `UndeclaredStoreWrite` instead of opening and committing an invocation of its own, and so does one run from a read-only execution nested in a writer. Move the write to a use case that is not read-only. A job it dispatches, with any job service, raises `UndeclaredStoreWrite` too. An invocation that enlists no store closes without an outcome and logs no `InvocationOutcome`. ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `async with uow:` and an outermost `@transactional` run through the coordinator; `async with uow:` inside a running invocation raises `UnitOfWorkInsideScope`. Even with one store, a write from a `gather` child or from a task that outlived its use case raises `ScopeOwnershipError`. A write in an open invocation with no execution running raises `UndeclaredStoreWrite`. SQLAlchemy flushes before it commits, a rollback interrupted by a second cancellation is still awaited (bounded by `persistence.rollback_timeout`), and Mongo never aborts after an attempted commit. The post-commit actions queued inside, a nested use case's job dispatches and cache invalidations included, run once the store has ended and by its outcome, as in an execution; before, a nested use case sent them before the outer commit, and a cache invalidation ran inline. A failed action raises `PostCommitError` from `async with uow:` too. A job dispatched in the block is sent after the commit instead of waiting for `flush_pending_dispatches()`, which raises `RuntimeError` inside the block, as inside `@transactional`. ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** an unknown commit result is `Uncertain`, not a rollback: SQLAlchemy `OperationalError`, `InterfaceError`, an invalidated connection or a transport timeout during `COMMIT`, and Mongo `UnknownTransactionCommitResult`. The connection is invalidated and only the cache invalidations run. The caller gets `StoresNotCommitted`, even with one store, caused by the driver error; job runners never retry it, and REST still answers 500, now with the code `stores_not_committed`. ([#457](https://github.com/MassiveDataScope/loom-py/pull/457)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `SessionManager.active_session` and `MongoSessions.active_session` (properties) are the only public way to read a store's session; `get_active_session()`, `session_to_join()`, `has_caller_scoped_session()` and Mongo `active_session()` are gone. A Mongo `session_provider` is called with the write intent (`Callable[[bool], AsyncClientSession | None]`); one without arguments no longer works. ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** a SQLAlchemy repository refuses a `session=` that is not the invocation's session for its store (`ForeignSessionError`), and `CachedRepository` requires a repository with `model`. ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** DynamoDB writes go through the same checks (`UndeclaredStoreWrite`, `ScopeOwnershipError`) before any call to AWS and report `NonTransactional(wrote=True)`; `delete` is conditional. Its thread pool starts when the store is built, shuts down when the application closes and starts again when it reopens. ([#457](https://github.com/MassiveDataScope/loom-py/pull/457)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** wiring API. `RuntimeExecutor(uow_factory=)` and `create_kernel(uow_factory=)` become `coordinator=` (`OrderedCommits`); `Recipe.backend` becomes `Recipe.default_backend`, and `CompositionSource.backend(key, *, default=)` takes the store; `Application.persistence` and `require_single_store` are removed. `store` is required by `StoreCatalog.served_by`, `BackendRuntime`, `SessionManager`, `build_session_manager`, `MongoSessions`, `MongoUnitOfWork` and `MongoUnitOfWorkFactory.transactional`; `build_repository_registration_module` takes `default_builder=` and `store=`. `StoreCatalog.models_by_store` always includes `default`. Binding `MongoSessions` unkeyed, or a session manager keyed by store, is refused. An invalid `stores` section fails in `compose_application`. `_ROLLBACK_TIMEOUT_S` is now `ROLLBACK_TIMEOUT_S`. ([#411](https://github.com/MassiveDataScope/loom-py/pull/411)) ([#431](https://github.com/MassiveDataScope/loom-py/pull/431)) ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#459](https://github.com/MassiveDataScope/loom-py/pull/459)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** a Postgres role that is a superuser or has `BYPASSRLS` is refused at startup in every mode, `create_all` included; local setups running as `postgres` need a plain role. ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** elevation is routed per store. `SQLAlchemyElevationSink` becomes `SQLAlchemyStoreElevation`; a hand-built kernel registers `ScopedElevationSink({store: SQLAlchemyStoreElevation(session_manager)})`. `validate_elevations(product, Mapping[StoreKey, ScopedTables])` runs in the composition, and a backend plugin may expose `PersistenceWiring.elevation`. A scope that is elevable or listed in `AuthzProduct.elevations` and declared by two stores fails at startup (`ELEVABLE_SCOPE_IN_SEVERAL_STORES`). ([#450](https://github.com/MassiveDataScope/loom-py/pull/450)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** `elevate()` in a read-only execution, REST GET routes included, raises `ReadOnlyElevation`. A failed elevation step rolls back every store of the invocation, even when a parent use case catches the error. ([#450](https://github.com/MassiveDataScope/loom-py/pull/450)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** scope sources are bound when the application is composed: every `schema.scopes` binding is validated at startup, and a source registered after composition does not reach that application. ([#456](https://github.com/MassiveDataScope/loom-py/pull/456)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rest:** a `5xx` body no longer carries the error's message, which could name hosts, databases, stores or classes: it keeps `code`, `trace_id` and `committed`, with the fixed message `An unexpected error occurred` (`503`: `The service is temporarily unavailable`), also for an `HTTPException` whose detail is a string. The message is logged at `ERROR` under the same `trace_id`. FastAPI and Lambda answer the same; `4xx` bodies are unchanged. ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **identity:** the executor binds the identity it is given for the whole execution, so `Caller()` and row-level security always agree. A nested execution joining the caller's unit of work as another identity raises `NestedIdentityMismatch`; any nested execution under an active elevation raises `NestedElevation`. ([#442](https://github.com/MassiveDataScope/loom-py/pull/442))
* **serverless:** pick the adapter from app.entry and serve several Lambdas from one YAML (US8 T061, T062) ([#440](https://github.com/MassiveDataScope/loom-py/pull/440))


### Features

* **jobs:** `app.job_service` (`inline`, `celery` or `module:Class` built with a `JobBackendContext`) names the job backend; queues listed in `celery.queues`, but Celery's default queue, go to Celery through the new `JobRouter`. Use cases keep injecting `JobService`. ([#411](https://github.com/MassiveDataScope/loom-py/pull/411)) ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** `app.job_service: sqs` (extra `loom[sqs]`) sends each job to the SQS queue `sqs.queues` maps its queue to, after the commit, as the `JobEnvelope` the Lambda SQS adapter runs. `sqs:` inherits `aws:`. FIFO queues take the SHA-256 of the new `Job.__group_by__` payload field as `MessageGroupId`. Callbacks, priorities, delays SQS cannot honour and bodies over 256 KiB raise `SQSDispatchError`; unmapped queues stop startup. ([#446](https://github.com/MassiveDataScope/loom-py/pull/446))
* **jobs:** an execution's SQS jobs leave after the commit in `SendMessageBatch` calls per queue, in dispatch order (`sqs.batch`, `sqs.batch_size`, `sqs.max_concurrent_sends`); a standard queue resends the entries SQS refuses once, a FIFO queue stops at its first failure. `lambda.functions.<name>` with `sqs: true` declares `batch_size`, `batching_window_s`, `max_concurrency` and `report_batch_item_failures`; `report_batch_item_failures: false` makes the SQS handler fail the whole batch. The dispatcher defaults to batching enabled, 10 entries per batch and one concurrent send. ([#451](https://github.com/MassiveDataScope/loom-py/pull/451))
* **lambda:** `loom deploy manifest <config> [--function x]` prints a versioned JSON manifest (`manifest_version: 1`) of each function of `lambda.functions` for a deployment tool: the handler, code path and queues once, then per function its http routes and `auth` or its sqs queue and event source mapping, and the secret and SSM parameter names it resolves (never values; no resolver runs). It runs the deploy checks of `loom check --deploy` first, prints their findings to stderr and no manifest when one fails. New keys: `lambda.handler` and `lambda.functions.<name>.queue` (a key of `sqs.queues`), both required by the manifest only. ([#462](https://github.com/MassiveDataScope/loom-py/pull/462))
* **testing:** Lambda functions are tested in process, without AWS: `LambdaTestClient`, an `httpx.Client` like FastAPI's `TestClient`, sends API Gateway HTTP API or REST events to the real handler; `sqs_record` and `sqs_raw_record` drive the SQS handler with the `JobEnvelope` `SQSJobService` sends; `RecordingJobService` (`app.job_service: loom.testing:RecordingJobService`) records each dispatch after the commit. The `testing` extra now includes `httpx`. ([#452](https://github.com/MassiveDataScope/loom-py/pull/452))
* **stores:** an application composes `stores.default` and every store that holds a model (`__store__`). Each store gets its own backend, engine, repositories, unit of work and readiness probe; its `SessionManager` or `MongoSessions` is injected by type for `default` and as `(SessionManager, "<store>")` for the others. One invocation enlists the stores it uses and commits them one after another (ADR 0008); nothing is atomic across stores. When they do not all end the same way the execution raises `StoresNotCommitted` (`stores_not_committed`, HTTP 500) with each store's outcome. ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `Joined[...]` (`loom.core.use_case`) wraps a repository a use case or job injects, such as `Joined[RepoFor[AuditEntry]]`, to declare that it writes to that repository's store as well as to its primary store, the `__store__` of its main model. Composition refuses `Joined` on a store that cannot roll back (`UseCaseErrorCode.JOINED_AUTOCOMMIT_STORE`). ([#453](https://github.com/MassiveDataScope/loom-py/pull/453))
* **stores:** a use case or job without a main model declares its primary store with `__store__ = "<store>"`, as a model does; without it the primary store stays `default`. A store it names that is not declared fails composition, and so does `__store__` beside a main model. ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `load_application(path, store="audit")` loads one store’s models and schema section so `create_schema` and `verify` can prepare and check a second Postgres store. Migrations cover `default` only and log `StoresNotLoaded` naming the stores they leave out. ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `persistence.rollback_timeout` (seconds, default 30) bounds the rollbacks of one invocation together. ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** the errors a caller catches have public import paths: `StoresNotCommitted`, `ScopeOwnershipError`, `UnitOfWorkInsideScope`, `UndeclaredStoreWrite` and `NestedElevation` from `loom.core.uow`, `ForeignSessionError` from `loom.core.errors`, and `ReadOnlyElevation` from `loom.core.repository.sqlalchemy.rls`, next to `elevate`. ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **config:** a top-level `aws:` section (`region`, `url`, `profile`, `pool`, timeouts and retries; no credentials) sets the AWS client defaults every AWS product inherits: `dynamodb` stores, `storage.dynamodb`, the `secrets` and `ssm` resolvers (which read it as written and refuse a placeholder in it) and the SNS notifier (from the flow's YAML; the topic's region wins). A product's own keys override it key by key; without `aws:` nothing changes. No `config.overridable` entry may open `aws` or `sqs.queues`. ([#446](https://github.com/MassiveDataScope/loom-py/pull/446))
* **jobs:** the composition applies `jobs.<Job>.*` once for every entry point, so the API process now honours them too; before, only the Celery and Lambda SQS workers did. ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** without `app.job_service` the job service is still chosen from the `celery` section, now with a `DeprecationWarning` when Celery is installed or configured. Set `app.job_service` to keep the choice explicit. ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** the Lambda SQS adapter logs the type of its job service instead of assuming Celery for anything that is not inline. ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **stores:** post-commit actions run by the outcome of the stores they depend on: a job dispatch or publish on every store of the execution that queued it, a cache invalidation on its repository's store. With one store two outcomes change. A commit whose result is unknown (a lost acknowledgement, a cancellation during the commit) now runs the cache invalidations it queued, and still sends no job. A store without transactions whose use case raised, or whose invocation was poisoned, now runs its cache invalidations too, and sends no job; a poisoned invocation over such stores alone now fails with the poison's cause instead of succeeding. ([#455](https://github.com/MassiveDataScope/loom-py/pull/455))
* **aws-lambda:** SQS adapter on the composed application (US8 T053, T054) ([#436](https://github.com/MassiveDataScope/loom-py/pull/436))
* **aws-lambda:** Lambda HTTP adapter over the RestInterfaces, with Mangum (US8 T050, T051, T061) ([#437](https://github.com/MassiveDataScope/loom-py/pull/437))


### Bug Fixes

* **mongo:** apply the entry point's pool profile to the repository client (T069) ([#434](https://github.com/MassiveDataScope/loom-py/pull/434))
* **jobs:** a cancelled execution no longer loses the broker sends of its commit (T081) ([#441](https://github.com/MassiveDataScope/loom-py/pull/441))
* **serverless:** a Lambda resolves only its own function's secrets (T087) ([#443](https://github.com/MassiveDataScope/loom-py/pull/443))
* **post-commit:** log each failed action after a commit, by job and task (T127) ([#466](https://github.com/MassiveDataScope/loom-py/pull/466))

## [9.2.0](https://github.com/MassiveDataScope/loom-py/compare/v9.1.0...v9.2.0) (2026-10-30)


### ⚠ BREAKING CHANGES

* **etl:** `ETLScenario` is immutable: `with_table` returns a new scenario and no longer changes the one it is called on. Chained calls work as before; code that called `scenario.with_table(...)` without using the result must use it. ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))
* **etl:** `StepRunnerProto` requires `seed(..., *, schema=None)`, `seed_temp` and `run`. `ETLScenario.apply` still calls `seed(ref, data, columns)` positionally when no schema is declared. ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))


### Features

* **etl:** `PolarsStepRunner` tests steps that use temps and real Delta targets. `FromTemp`/`IntoTemp` work through an in-memory `CheckpointStore` that keeps the production checks (an `IntoTemp` step returning a `pl.DataFrame` raises `TypeError`, fan-in aligns to the first schema, RUN then CORRELATION lookup); temps persist across `run()` calls of one runner, which keeps a fixed run context. `seed_temp(name, data, columns, *, schema=)` seeds a temp by `temp_name` from row tuples or a Polars frame; `seed_temp(result)` seeds the `StepResult` of an `IntoTemp` step under the name it wrote. A seeded temp lives in RUN scope, which `FromTemp` reads before CORRELATION scope. A step whose target is `IntoTemp` returns, as its `StepResult`, the temp read from the scope the step wrote (the accumulated temp for fan-in) instead of raising "Step produced no output". `seed` and `ETLScenario.with_table` accept `schema=` (loom types) so empty and all-null columns keep their dtype. `PolarsStepRunner(*scenarios, delta_root=)` applies scenarios at construction; with `delta_root` the real `PolarsSourceReader`/`PolarsTargetWriter` run on that directory, seeds are written as Delta tables (a column left without dtype raises `SchemaError` asking for `schema=`), missing targets are created, and `table(ref)` returns the final state. `StepResult` keeps the step's `target` spec and derives `temp_name` and `delete_flag` from it. `StepResult.deletes` counts the rows the step emitted with its upsert `delete_flag` set, and raises `UpsertDeleteFlagError` when the output lacks the flag column or it is not boolean; `StepResult.merged` returns the `MergeMetrics(inserted, updated, deleted)` the Delta MERGE applied, only with `delta_root` and an upsert or update that merged into an existing table. `ETLScenario` gains `with_temp`, `after(step, params)` and `+`. `after()` runs the `IntoTemp` step once, on a fresh in-memory runner seeded only with the scenario entries before it (not the runner's config or other seeds), and seeds the memoized output on every application. The scenario `repr` lists `tables`, `temps` and `after` separately. `SparkStepRunner.seed_temp` and `SparkStepRunner.seed(..., schema=...)` raise `NotImplementedError`. Cache scenarios and frames, not runners: tests that mutate state need a function-scoped runner on their own `tmp_path`. ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))
* **etl:** the `PolarsStepRunner` reader applies what a `FromTable` or `FromFile` declares, as `PolarsSourceReader` does: `.where()` filters, `.columns()` projects (an unknown column raises `polars.exceptions.ColumnNotFoundError`), `with_schema` casts and `parse_json` decodes. Before, the seeded frame reached the step unchanged; a seed that was already decoded for a `parse_json` column must now hold the JSON text. ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))

## [9.1.0](https://github.com/MassiveDataScope/loom-py/compare/v9.0.0...v9.1.0) (2026-10-29)


### Features

* **etl:** `IntoTable(...).upsert(..., delete_flag=...)` deletes matched rows whose boolean source column is true and does not insert unmatched rows with that flag. A false or null flag keeps the normal update or insert; null is read as false (`coalesce(s.<flag>, false)`). The column is removed before schema alignment, including `SchemaMode.STRICT`, so it is never written and never appears in the update or insert maps. It must exist on the source frame, be boolean, must not be a key, a partition column, or listed in `exclude` or `include`, and must not name a column of the target table; otherwise `UpsertDeleteFlagError` is raised before anything is written. The Polars writer applies it. Any other writer, including Spark, raises `UnsupportedUpsertDeleteFlagError` and does not write. On first write the table is created from the unflagged rows, so a batch where every row is flagged creates an empty table. A key repeated in the source batch (for example a tombstone and a live row) fails the MERGE. With `SchemaMode.EVOLVE` the MERGE does not add new source columns, as before. Omitting `delete_flag` leaves the MERGE byte-for-byte as it was: matched update and unmatched insert, with no delete clause. `UpsertSpec` gains `delete_flag`; `UpsertDeleteFlagError` and `UnsupportedUpsertDeleteFlagError` are exported from `loom.etl`. ([#418](https://github.com/MassiveDataScope/loom-py/pull/418))
* **core:** `loom.core.logger.log_context(**values)` adds fields to every log record emitted inside the block through `get_logger` with its default factory, and to plain stdlib records once `configure_logging` has installed loom's formatter, so an application can bind, say, an audit `request_id` without importing structlog. The values follow the current thread or asyncio task, and each key regains its previous value on exit, even by exception. The block must be entered and exited in the same context. ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))


### Bug Fixes

* **rest:** a request body that is not well-formed JSON — a syntax error, bytes that are not UTF-8, nesting too deep to decode, or an empty body on a route that takes input — now answers `400` with the standard error body (`code: bad_request`, the fixed message `Request body is not valid JSON`, `trace_id`) instead of a generic `500 internal_error` without the `detail` envelope. Well-formed JSON that is not an object (an array, a string, a number, `null`) answers `422 boundary_validation` with the fixed message `Request body must be a JSON object` and one `body` violation, instead of that same `500`. Neither echoes the body. A JSON object that fails validation still answers `422` as before, and the `Content-Type` header is still not checked. ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))
* **rest:** the SQL endpoint answers a body that is not well-formed JSON the same way: `400` with `code: bad_request` and the fixed message `Request body is not valid JSON`, instead of a `422 rule_violation` that carried the decoder's message. Bytes that are not UTF-8 inside a JSON string and nesting too deep to decode, which answered a generic `500 internal_error`, are now that `400` too. A well-formed body that does not fit the schema still answers `422 rule_violation`. ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))
* **etl:** unify step validation and reject unsafe parallel plans ([#404](https://github.com/MassiveDataScope/loom-py/pull/404))
* **persistence:** unify connection config and pool defaults per entry point ([#405](https://github.com/MassiveDataScope/loom-py/pull/405))
* **config:** keep secrets out of repr, logs and dumps ([#407](https://github.com/MassiveDataScope/loom-py/pull/407))

## [9.0.0](https://github.com/MassiveDataScope/loom-py/compare/v8.0.1...v9.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** `RuleViolation` and `RuleViolations` are no longer exported by `loom.core.use_case` or `loom.core.use_case.rule`. Import them from `loom.core.errors`, their only public home. ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **core:** wrapping a repository in `CachedRepository` raises `RuntimeError` when one of its `@cache_query` reads has a missing return annotation, one the defining module cannot resolve, or one outside the supported grammar, naming the repository and the method; a `@cached` repository therefore fails when it is built. Before, wrapping emitted a `DeprecationWarning` and logged `CacheQueryReturnTypeUnusable`, and the cached call returned the decoded payload instead of the declared type. Annotate the read's return type with a struct, a scalar, or a `list`, `tuple` or optional of those. A `@cache_query` coroutine that is not defined on the repository class, such as one set on the instance, raises `RuntimeError` when it is looked up on the wrapper, since no codec was built for it; define it as a method of the class. ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **core:** a field annotated `X | UnsetType` infers `X`'s column type. `UNSET` means "not provided", not another type, so `str | UnsetType` now compiles to `String` and `int | UnsetType` to `Integer` instead of `JSON`, and `Annotated[str, String(20)] | UnsetType` reads its declared type. Such a column is scalar: a REST route may declare it filterable, `like` and `ilike` included for text, and sortable by offset; a cursor sort on it is still refused, since a cursor key must be a bare type. Nullability is unchanged: `str | None | UnsetType` admits `None` and is nullable, `UnsetType` alone keeps the column `NOT NULL`. An undeclared `Decimal | UnsetType`, plain `Enum | UnsetType` or `Literal[...] | UnsetType` now needs a declared column type, as it does without `UnsetType`. On Mongo, a `str | UnsetType` or `UUID | UnsetType` primary key is now accepted, and a range filter or sort on a `Decimal | UnsetType` field is refused, as on a `Decimal` field. Alembic autogenerate will show the type change from `JSON` for existing tables with such columns. ([#393](https://github.com/MassiveDataScope/loom-py/pull/393))
* **core:** a column's nullability follows its field's annotation. A field whose annotation admits `None` (`x: int | None = None`, also inside `Annotated`) compiles to a nullable column; any other field compiles to `NOT NULL`, and a primary key column is `NOT NULL` whatever its annotation. Before, every column was `NOT NULL` unless declared otherwise, so the model accepted `None` and the database refused it on insert. `nullable=` on `ColumnField`, `ScopedField` or `Field` now defaults to `None` (follow the annotation) and a declared `True` or `False` still wins. Alembic autogenerate will propose `nullable` changes for existing tables whose Optional fields were created `NOT NULL`; to keep such a column `NOT NULL`, declare `nullable=False`. ETL schema contracts keep their own rule (a column is nullable unless declared otherwise), which this change does not touch. ([#387](https://github.com/MassiveDataScope/loom-py/pull/387))
* **core:** a `uuid.UUID` field without a declared column type is now a `Uuid` column (`loom.core.model.Uuid`, SQLAlchemy `Uuid`) instead of `JSON`: `UUID` on Postgres, `CHAR(32)` holding the hex form on dialects without a native UUID type, such as SQLite. Such a field is now a scalar column, so REST `filterable`, `sortable` and `ALL` accept it on every backend, `mongo` included; on SQLite a cursor walk sorted by it pages in UUID order and an equality filter on it matches. Streaming `IntoTable` with the SQLAlchemy backend binds a `UUID` field the same way instead of failing to serialise it as JSON. Migration: an existing table with such a column needs a revision changing its type; Alembic autogenerate reports it as a type change from `JSON` to `Uuid`. Postgres does not cast `json` to `uuid`, so the revision needs `postgresql_using="(<column> #>> '{}')::uuid"`. On a dialect without a native UUID type the old rows hold JSON text (the quoted UUID with dashes), which the `Uuid` column cannot read, so after the type change the revision rewrites each value to its 32-character hex. On SQLite: `op.batch_alter_table` for the type change, then `UPDATE <table> SET <column> = replace(json_extract(<column>, '$'), '-', '')`. Rewriting before the type change loses values on SQLite: a hex form made only of digits is stored as a number in the `JSON` column. ([#385](https://github.com/MassiveDataScope/loom-py/pull/385))
* **core:** cursor signing keys are required (ADR 0004). An application whose persistence backend serves repositories (`sqlalchemy`, `mongo`), and a Celery worker that registers repositories, read `persistence.cursors` at startup and fail with a `ConfigError` without a key: For example, set `persistence.cursors.current_key_id: "2026-10"` and map that key ID under `persistence.cursors.keys` to `{env: CURSOR_KEY_2026_10}` or `{path: /run/secrets/...}`. Keys are read from a file or an environment variable, never written in the configuration, as standard base64 decoding to at least 32 random bytes (`openssl rand -base64 32`); a passphrase is refused. Older key ids stay in `keys` to verify the tokens they signed during a rotation. The default is `signed` in every environment; `signing: ephemeral` (a random per-process key, for `development.yaml`) and `signing: unsigned` (for `test.yaml`) are explicit opt-outs, and both log a WARNING at startup. In production and staging the deploy check `loom.cursors.E001` fails startup, and `loom check --deploy` fails, when a `database` or `persistence.mongo` section is set and `signing` is not `signed` or `current_key_id` names no entry of `keys`. No `config.overridable` entry may open a key under `persistence.cursors`. A key's `env` source must not name a `LOOM_*` variable. Tokens issued before this release are refused: clients restart from the first page. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** a cursor page orders only by non-null columns of a type a token carries; a dotted path, a JSON, `bytes` or optional column answers `400 unsupported_query` before the query runs (`require_cursor_sort`), and a page whose last row holds a non-finite number or a value the token cannot carry answers 400 instead of 500. An empty cursor is an invalid token on SQLAlchemy as on Mongo. Tokens bind the model as `module.qualname`; `UnsupportedQuery` and the client's 400 name it by its qualified name alone. `CursorCodec.encode`/`decode`, `require_cursor_sort` and `QuerySpecCompiler(model=...)` take the model class (or a name). Mongo issues the next token in the model's types, so a page sorted by a date or UUID column, or keyed by a UUID, reaches the next page. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** one `CursorCodec` per process: the registration modules register it with `register_cursor_codec`, which raises `ConfigError` when a different codec is already registered, and, in a deployed environment, for an `ephemeral` or `unsigned` codec unless `CursorCodec.from_context` built it from a configuration silencing `loom.cursors.E001`. Without a registered `Environment` the process environment decides (`LOOM_ENV`, else production). ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** the unsigned module functions `encode_cursor` and `decode_cursor` are gone. `CursorCodec` (with `CursorConfig` and `CursorKeySource`, exported from `loom.core.repository.abc`) issues and verifies tokens: `encode(cursor, *, model, query, scope)` and `decode(token, *, backend, model, query, scope, columns, primary_key)`, where `scope` is required and `""` binds a token to no tenant, `columns` maps each column name to its annotation and `primary_key` names the key columns in order. A sort key or primary-key value whose type is not its column's is refused (`400 unsupported_query`), as is a sort field missing from `columns`. The backends register the codec they build in DI, so a service paginating by hand resolves it with `container.resolve(CursorCodec)`. A decoded datetime key is always aware. A `time` sort key is carried too, with the offset it was issued with; before, a page sorted by a column holding `time` values raised `TypeError` when it issued the next cursor. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** `RepositorySQLAlchemy`, `RepositoryMongo`, `QuerySpecCompiler` (with a required `scope` and `columns` too), `SQLAlchemyDefaultRepositoryBuilder`, `MongoDefaultRepositoryBuilder`, `build_sqlalchemy_repository_registration_module`, `build_mongo_repository_registration_module` and `loom.testing.build_repository_harness` take a required keyword-only `cursor_codec`. A custom repository `builder` passes `context.container.resolve(CursorCodec)`. `extract_next_cursor` returns the next `Cursor` position instead of a token, and `SessionManager` gains `current_settings()`. SQLAlchemy repositories bind cursors to the caller's `loom.scope.*` session values. `loom.core.environment` gains `configured_variable(name)`, which reads a variable a configuration names and refuses a `LOOM_*` name. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** `to_column_value` is imported from `loom.core.model.convert`; it is no longer exported by `loom.core.repository.sqlalchemy.values`. ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **ai:** `AgentCompilationError` takes `AgentCompilationIssue` values only; bare strings and the `AgentErrorCode.UNSPECIFIED` code they became are removed. Build an issue from an `AgentErrorCode` member with `.issue()`. The five pydantic-ai engine failures that raised bare strings now carry their own codes, with the same messages: `TOOL_NAME_COLLISION`, `TOOL_NAME_TOO_LONG`, `USECASE_NOT_COMPILED`, `CAPABILITY_KIND_NO_BUILDER` and `MCP_CONNECTION_NOT_OPENED`. ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **ai:** a provider's `credentials_ref` is read through `loom.core.environment.configured_variable` and may not name a `LOOM_*` variable. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** a `sortable` column must be a field of the items the route answers with (`PageResult[T]`, `CursorResult[T]` or `list[T]`); a column the response does not show, or a result type that does not say, fails compilation naming the route and the field, since ordering by it reveals its values. `sortable=ALL` opens every scalar column, hidden ones included, and its startup warning says so. `filterable` follows the same rule, with `filterable=ALL` as its escape hatch. "Shown" is decided by field name; a pydantic field declared `exclude=True` is not shown. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** breaking: a `QuerySpec` route that can serve cursor pages (cursor mode, or the default `allow_pagination_override=True`) must answer with items that show its primary key, which every cursor token carries. A route whose response hides the key, or whose result type is untyped (`str`, `dict[str, Any]`, ...), now fails compilation naming the route and the key. `sortable=ALL` opens it with a warning; a route that must hide its keys serves offset pages only (`pagination_mode` offset and `allow_pagination_override=False`). On such a route the key must also be of a type a token carries, in a scalar column: a key declared in a JSON or array column, which a SQL keyset cannot order, fails compilation instead of on the first cursor request. A bare `UUID` key, a scalar `Uuid` column, compiles and pages on SQLAlchemy and Mongo alike. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** `create_fastapi_app(interfaces=...)` is removed and `routes` is required; use `create_fastapi_app(result, RouteSources(python=[...]))`. ([#396](https://github.com/MassiveDataScope/loom-py/pull/396))
* **rest:** the `QUERY_PARAM_PAGE`, `QUERY_PARAM_LIMIT`, `QUERY_PARAM_PAGINATION`, `QUERY_PARAM_AFTER`, `QUERY_PARAM_CURSOR`, `QUERY_PARAM_SORT`, `QUERY_PARAM_DIRECTION` and `QUERY_PARAM_PROFILE` re-exports of `loom.rest.fastapi.openapi` are removed; use the matching `loom.rest.constants.QueryParam` member (`QueryParam.PAGE`, ...). ([#396](https://github.com/MassiveDataScope/loom-py/pull/396))
* **etl:** `loom.etl.runner.filtering` is removed; use `loom.etl.compiler.filter_plan`. ([#390](https://github.com/MassiveDataScope/loom-py/pull/390))
* **etl:** `InvalidStageError(include=...)` is removed; use `InvalidStageError(unknown=...)` or pass the names positionally. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `WithAgent(max_usd=<float>)` is removed and raises `TypeError`; pass a `Decimal`, such as `Decimal("2.50")`, or an `int`. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `loom.etl.CheckpointCleaner` and `loom.etl.checkpoint.CheckpointCleaner` are removed; use `FsspecTempCleaner`, now exported from `loom.etl` as well. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** the module `loom.etl.declarative.target._schema_mode` is removed; import `SchemaMode` from `loom.core.schema` (or `loom.etl`). ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `FromClickHouse.select(columns)` is removed; use `FromClickHouse.columns(*columns)`. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `ClickHouseSourceSpec.table` is removed; use `ClickHouseSourceSpec.table_ref.ref`. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** Remove the exported compatibility helper `loom.etl.backends.polars._reader._apply_source_schema`. There is no public replacement. ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** the module `loom.etl.runner.errors` is removed, and neither `loom.etl.runner` nor `loom.etl.runner.core` exports `InvalidStageError`; import it from `loom.etl.compiler` (or `loom.etl`). ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `loom.etl.io.sources._clickhouse` no longer re-exports `FromClickHouse` and `ClickHouseSourceSpec`; import them from `loom.etl.declarative.source` (`FromClickHouse` also from `loom.etl`). ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **streaming:** `ConsumerSettings.delivery` is required. A Kafka consumer config without `delivery` fails to decode, so compiling a flow that reads from Kafka raises `CompilationError` with `KAFKA_CONFIG_INVALID` naming the missing field. Before, a missing `delivery` resolved to `at_most_once`. Declare `delivery: at_most_once` to keep that behaviour, or `delivery: at_least_once`. `ConsumerSettings.effective_delivery()` is removed; read `ConsumerSettings.delivery`. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `ConsumerSettings.enable_auto_commit` is removed, together with the `DELIVERY_CONFLICT` compile code. The consumer settings forbid unknown fields, so a config that sets `enable_auto_commit` fails to decode (`KAFKA_CONFIG_INVALID`). Declare `delivery` instead: `enable_auto_commit: false` was `delivery: at_least_once`, and `true` was `delivery: at_most_once`. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `ConsumerSettings.poll_timeout_ms` is removed. The partitioned source ignored it and logged a deprecation warning; a config that sets it now fails to decode (`KAFKA_CONFIG_INVALID`). Remove the key; the partitioned source is tuned with `batch_size` and `poll_backoff_ms`. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompilationError` takes `CompilationIssue` values only; bare strings and the `StreamingErrorCode.UNSPECIFIED` code they became are removed. Build an issue from a `StreamingErrorCode` member with `.issue()`. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompilationError.errors` is removed. Read the messages from `CompilationError.issues` (`[issue.message for issue in error.issues]`). ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** an `IntoTable` sink section (`streaming.sinks.<name>`) with a key its backend does not read fails at compile with `SINK_CONFIG_INVALID`, naming every unknown key; on Delta this covers the keys under `staging` too, and a `staging` or `writer_properties` that is not a mapping is refused. Before, such a key was ignored. A SQLAlchemy sink that references a shared `database` reads no pool keys (`pool_size`, `echo`, ...) from its own section, so they are refused there; set them under `database.<name>`. A SQLAlchemy or ClickHouse sink section that sets both `url` and `database` is refused too, instead of one silently winning: a SQLAlchemy sink sets one or the other, and a ClickHouse sink takes its url from `database.<name>`, so it sets `database` only. Delta's `part_max_records` is removed and therefore refused: it was an alias of `writer_properties.max_row_group_size`, which is the key to set. Without `writer_properties` the row groups still hold at most 10 000 rows. `DeltaSinkConfig` has no `part_max_records` attribute. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompiledSingleSource` and `CompiledMultiSource` take a required `settings_key`, the config key their consumer settings were resolved from (`kafka.consumer` or `kafka.consumers.<ref>`); `KafkaSettings.consumer_key_for(ref)` names it. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `IntoTable` with `Backend.SQLALCHEMY` binds each column with the type core compiles for the field instead of its own map: A `StrEnum` or `IntEnum` field is written as its scalar (`String`, `Integer`) instead of as JSON; A column type declared with `ColumnField` (on a `BaseModel`) or `Annotated[T, <ColumnType>]` is used; A `Decimal`, plain `Enum` or `Literal` field without a declared column type is refused when the partition is built, with core's message, instead of being written as `Numeric()` (a `Decimal`) or as JSON. Declare it, e.g. `Annotated[Decimal, Numeric(precision=12, scale=2)]`, or `Annotated[Decimal, Numeric()]` for an unbounded `NUMERIC`. ([#383](https://github.com/MassiveDataScope/loom-py/pull/383))
* **streaming:** `IntoTable` with `Backend.CLICKHOUSE` hands a `date` field to clickhouse-connect as a `date`, as core keeps it for a column, instead of as its ISO-8601 text. clickhouse-connect writes a `Date` column only from a `date` and refused the text ("unsupported operand type(s) for -: 'str' and 'datetime.date'"); a `String` column now refuses the `date` ("object of type 'datetime.date' has no len()"). A `dict` value is written as compact JSON text from `msgspec.json`, keys still sorted (`{"a":1}`, was `{"a": 1}`). ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **cache:** security: the repository cache keeps each caller's entries apart. The entity key (`get_by_id`, and the rows behind a cached page), the `list_paginated` index key, the `list_with_query` key and the key of a `@cache_query` read (`scope="entity"` and `scope="list"`) now carry the caller's cache scope, so a row, a page of ids, a first page with its next cursor or a custom read's result cached for one caller is no longer served to another that row-level security hides it from. The scope comes from the new, provisional `SupportsCacheScope.cache_scope()` (`""` for a repository without it): `RepositorySQLAlchemy` builds it from every setting the session-settings provider returns, so a policy reading a product setting such as `app.tenant_id` is kept apart too, while cursor tokens stay bound to the `loom.scope.*` settings only. Inside a caller-owned transaction (the unit of work a use case runs in, or a `@transactional` scope) every cached read goes straight to the repository, with no lookup and no store, and so does a call to a `@cache_query` method whose `session` parameter, passed by position or by name, is not `None`. This holds where the backend reports such a transaction, SQLAlchemy and Mongo with transactions; DynamoDB and Mongo with `transactions: false` keep caching, and a read-only use case run outside another unit of work opens none and keeps using the cache. Writes still evict every scope's entries: the scope is not part of the dependency tags, and a write bumps the same generation counters whatever its scope. The scope is read once per cache operation and read again before its writes, which are skipped if it changed. `CachedRepository` implements `cache_scope()` and `has_caller_scoped_session()` by forwarding the wrapped repository's, so a wrapper around it keys by the same scope and stays out of the same transactions, and refuses at construction, with a `RuntimeError`, a repository whose `session_manager` has session settings but which does not implement `cache_scope()`. The list filter, query and `@cache_query` arguments fingerprints in cache keys are now the full SHA-256 instead of its first 64 bits. `entity_key` and `list_index_key` take a required keyword-only `scope`, and the new `query_index_key` and `custom_query_key` build the `list_with_query` and `@cache_query` keys. Existing entity, list, query and `@cache_query` entries are no longer read after the upgrade and expire by their TTL. ([#386](https://github.com/MassiveDataScope/loom-py/pull/386))
* **core:** pagination cursors are signed and decoded strictly (ADR 0004). A cursor token was base64url JSON with no integrity, and a datetime key decoded without a time zone, so a client could forge a position and a consumer comparing it with aware datetimes raised `TypeError` (a 500). A token is now `base64url(payload).base64url(tag)`, the tag an HMAC-SHA256 over a domain-separated input bound to the model, the normalised filters, the sort and the caller's scope, verified with `hmac.compare_digest` before the payload is parsed. A malformed, unsigned, forged or rebound token, a key signed by an unknown key id, a datetime key without a time zone, a key of an unknown type, the wrong number of keys or the wrong backend is `UnsupportedQuery` (`400 unsupported_query`), and the message never echoes the token. A naive datetime key, such as a `DateTime(tz=False)` column, is issued as UTC with an explicit offset and compared as naive UTC against that column, on SQLite and Postgres alike. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))


### Features

* **core:** `loom.core.checks.silenced_checks(config)` returns the ids `checks.silenced` lists, as the deploy-check runner reads them. ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))


### Bug Fixes

* **core:** `RepositoryDynamoDB` reads, updates and deletes by a `UUID` primary key. `get_by_id`, `get_by`, `exists_by`, `update` and `delete` handed the raw key to boto3's `TypeSerializer`, which raised `TypeError: Unsupported type "<class 'uuid.UUID'>"`; `create` already stored the key as a string through `msgspec.to_builtins`. The key is now encoded with that same conversion, so it matches its stored form and round-trips. `update` keeps the key as stored instead of rewriting it from the argument. Attribute values are encoded as before. ([#389](https://github.com/MassiveDataScope/loom-py/pull/389))
* **etl:** the error for a missing destination table names only advice that works under the policy in force. Under `missing_table_policy='error'` it used to suggest `SchemaMode.OVERWRITE`, which that policy ignores; it now suggests `missing_table_policy='create'`, `'schema_mode'` with `SchemaMode.OVERWRITE`, or creating the table first. ([#399](https://github.com/MassiveDataScope/loom-py/pull/399))
* **streaming:** `SINK_CANNOT_TRACK_COMMITS` and `INLINE_SINK_CANNOT_SKIP_COMMITS` point their `field` at the `delivery` of the consumer the source was bound through, `kafka.consumer.delivery` or `kafka.consumers.<ref>.delivery`, instead of `streaming.delivery`, which no config reads. ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `IntoTable` with `Backend.SQLALCHEMY` binds a `bytes` field as `LargeBinary` (`bytea` on Postgres). It bound it as text, which Postgres refused for a `bytea` column ("column is of type bytea but expression is of type character varying"). IntoTable now takes each column's type from core's model introspection (`loom.core.backend.sqlalchemy.sa_table_for`), the type a compiled model declares, and builds each row with core's new `loom.core.repository.sqlalchemy.values.to_column_row`, which converts and checks values as the repository does when it writes them: a plain `Enum` as its value, a struct in a JSON column as a dict, an `UNSET` value left out so the column's database default applies, also when other rows of the batch set it, and a `time` whose UTC offset its column cannot take refused with `BoundaryValidationError` (`boundary_validation`) instead of being written without the offset. Relation and projection fields are no longer columns for any backend: the SQLAlchemy and Delta rows included them and failed on their `UNSET` value, and the ClickHouse insert named them. A `date` or `time` field is bound as `Date` or `Time`, as core infers it, so it is written into a Postgres `date` or `time` column; it was bound as `String` and Postgres refused it ("column is of type date but expression is of type character varying"). ([#383](https://github.com/MassiveDataScope/loom-py/pull/383))
* **streaming:** `IntoTable` with `Backend.DELTA` or `Backend.CLICKHOUSE` refuses an `UNSET` column value when the item is written, with `BoundaryValidationError` (`boundary_validation`) naming the field and the table. Delta failed later, at a mini-batch or flush, with pyarrow's `ArrowInvalid`, and ClickHouse passed the `UNSET` object to clickhouse-connect's `insert`. Neither can leave a column out for one row as `Backend.SQLALCHEMY` does. ([#383](https://github.com/MassiveDataScope/loom-py/pull/383)) ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **streaming:** `IntoTable` with `Backend.DELTA` or `Backend.CLICKHOUSE` converts each column value as `Backend.SQLALCHEMY` and core's repository do, with `loom.core.model.convert.to_column_value`: a plain `Enum` becomes its value and a nested `msgspec.Struct` or `LoomStruct` a dict, also inside a list or a dict, while `bytes`, `datetime`, `date`, `time`, `Decimal` and `UUID` are kept. Delta refused an `Enum` or a struct with pyarrow's `ArrowInvalid` ("did not recognize Python value type when inferring an Arrow data type"); a nested struct is now a Delta struct column, as a `dict` field already was, and keeps its `datetime` and `Decimal` types. clickhouse-connect refused an `Enum` or a struct ("object of type ... has no len()") and `json.dumps` a `dict` holding a `Decimal` or `datetime` ("Object of type Decimal is not JSON serializable"); an `Enum` is now inserted as its value and a struct or `dict` as JSON text from `msgspec.json`, a `datetime` inside it as ISO-8601 text and a `Decimal` as decimal text. `to_column_value` moved to `loom.core.model.convert` (under Behaviour changes), so the Delta and ClickHouse writers use it without SQLAlchemy installed. ([#383](https://github.com/MassiveDataScope/loom-py/pull/383)) ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))

## [8.0.1](https://github.com/MassiveDataScope/loom-py/compare/v8.0.0...v8.0.1) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** a `Decimal` field, plain or optional, declares its column type: a SQLAlchemy model with an undeclared one is refused when it is compiled, naming the field. loom inferred `NUMERIC(10, 2)`, and Postgres silently rounds a value to that scale (`1.2345` is stored as `1.23`) and refuses one past that precision. Migration: declare it, e.g. `Annotated[Decimal, Numeric(precision=20, scale=6)]` or `ColumnField(Numeric(precision=20, scale=6))`; `Numeric()` with no precision is now an unbounded `NUMERIC` instead of `NUMERIC(10, 2)`, and `Numeric(scale=...)` without a precision raises `ValueError`, as SQLAlchemy would drop the scale. ([#384](https://github.com/MassiveDataScope/loom-py/pull/384))
* **streaming:** `FromTopic`, `FromMultiTypeTopic`, `FromMongoCDC` and `IntoTopic` take no `shape`, `CompiledSingleSource`, `CompiledMultiSource` and `CompiledMongoCDCSource` have no `shape` field, and `StreamShape.MANY` is removed. The runtime never read a declared shape: every source emits one record per message, so a source declared `BATCH` was shape-checked as batches while its nodes received records, and an `IntoTopic` writes one record per message whatever it declared. Every flow now starts as a record stream, and an `IntoTopic` ends its path (shape `none`). Migration: drop `shape=`; to work on batches, use `CollectBatch` and, back to records, `ForEach`. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a batch reaching a `Drain` or a `Broadcast` fails compilation with `SHAPE_MISMATCH`, whatever the delivery. Under at-most-once delivery `CollectBatch → Drain` compiled and dropped the batch; under at-least-once the batch's offsets never completed. Under at-least-once a `Broadcast` with more than one route raised `TypeError` (`Expected Message, got list`) on a batch. Put a `ForEach` before the node. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** In a Router branch, a `Broadcast` reports `ROUTER_BRANCH_UNSAFE_NODE`. If another node follows it, compilation also reports `TERMINAL_NOT_LAST` with component `router branch <label> > Broadcast`. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))


### Bug Fixes

* **streaming:** `ForEach` accepts the batch a `BatchStep` produces, so `CollectBatch → BatchStep → ForEach → IntoTopic` compiles; it failed with `shape mismatch: expected many but got batch before ForEach`. Under at-least-once delivery each offset completes once, after its write is flushed. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a batch reaching a node that takes records fails compilation with `SHAPE_MISMATCH`: `IntoTopic`, `IntoTable` (any `IntoSink`), `Fork`, `ExpandRoutes`, `CollectBatch` (it groups records), the flow `output` (component `flow.output`, field `output`) and a Broadcast route `output` (component `broadcast branch <n> > output`, field `output`). Such flows used to compile. `CollectBatch → BatchStep → IntoTopic` raised `'list' object has no attribute 'meta'` at runtime. Put a `ForEach` before the node. `Drain` and `Broadcast` are under Behaviour changes. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a `BatchExpandStep` subclass outputs records to the shape check. The compiler matched step output shapes by exact type, so every step subclass kept the incoming shape and a record step after a `BatchExpandStep` failed with `expected record but got batch`. The shape check reads a step's `input_shape` and `output_shape` from its class, except in a Router branch: there a `BatchStep` runs one record at a time, on a one-message batch, so it is record to record. ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))

## [8.0.0](https://github.com/MassiveDataScope/loom-py/compare/v7.0.0...v8.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **streaming:** `BatchExpandStep.execute` returns one list of payloads per message of its batch, in batch order, instead of one flat list. List `i` holds what `messages[i]` expands into; each output takes that message's metadata, and an empty list filters the message out. A result whose length differs from the batch, a flat list of payloads, a `Message` among the outputs, or a `str`, `bytes`, `bytearray` or mapping in place of the result or of one of its lists raises `TypeError`, and the batch becomes error envelopes. For example, change `execute(..., messages: list[Message[Event]], **kwargs: object) -> list[Score]` returning `[Score(value=m.payload.amount) for m in messages]` to `-> list[list[Score]]` returning `[[Score(value=m.payload.amount)] for m in messages]`. ([#380](https://github.com/MassiveDataScope/loom-py/pull/380))


### Bug Fixes

* **streaming:** a `BatchExpandStep` expands. Every output had to pair with one input message, so a step returning more or fewer outputs than its batch raised and each message of the batch became an error envelope. Under at-least-once delivery each source offset now completes once per output, after that output's write, and a message with no output completes its offset at the step, also when the batch holds several messages of one offset that an earlier expanding node produced. The new return type is under Behaviour changes. ([#380](https://github.com/MassiveDataScope/loom-py/pull/380))

## [7.0.0](https://github.com/MassiveDataScope/loom-py/compare/v6.0.2...v7.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** a `date` field is inferred as a `Date` column and a `time` field as a `Time` column (`loom.core.model.Date`, `loom.core.model.Time`, new), where both used to be inferred as an unbounded `String`; an enum mixed with `date` or `time` follows to `Date` or `Time`. The SQLAlchemy repository binds `date` and `time` values natively, so on Postgres with asyncpg writing either field failed (`expected str, got date`, and the same for `time`). The SQLAlchemy repository now refuses a `time` that carries a UTC offset when it is written to, or compared with, a column that would drop the offset, with a `BoundaryValidationError` (a `ValueError`) naming the column and not the value: `boundary_validation` for a write (REST answers `422`), `query_validation` for a filter, `get_by`, `exists_by` or `list_paginated` value (`400`). Without the check, Postgres and SQLite would store `08:30+02:00` in a `Time` column as `08:30`, and an aware filter value would match the row holding `08:30`. A JSON column and a `Time` column declared with `ColumnType("Time", kwargs={"timezone": True})` accept it; the JSON column keeps the written offset, and so does the `Time` column on Postgres (`timetz`), which takes only a `time` with an offset: one without (naive, or with a zone but no fixed offset) is refused the same way, under `time must carry a UTC offset`, since asyncpg cannot encode it for `timetz`; every refused column of a write is reported, in name order. On any other dialect startup refuses a `Time(timezone=True)` column with a `ConfigError` naming `table.column`, since the dialect would not keep the offset. A `datetime` field (`DateTime(tz=True)`) keeps the instant on Postgres (`timestamptz`) and MongoDB, read back in UTC, not the written offset. `get_by`, `exists_by` and the `filters` of `list_paginated` now convert their value as a write converts it, as `QuerySpec` filters already did, so a plain `Enum` member matches the value the write stored instead of failing to bind. A `list_paginated` filter, `get_by` or `exists_by` on a name that is not a mapped column of the model (a missing field, a relation, an attribute such as `metadata`) raises `ValueError` naming it. An existing Postgres table holding these columns as `varchar` needs a migration: Alembic autogenerate detects the type change, but Postgres refuses it without a cast, so the revision passes `postgresql_using="c::date"` (`"c::time"` for a `time` field) to `op.alter_column`, which is `ALTER TABLE t ALTER COLUMN c TYPE date USING c::date`. `c::time` drops any offset the stored text holds (`'08:30+02'::time` is `08:30`): check first with `SELECT c FROM t WHERE c ~ '[+-]\d{2}(:?\d{2})?$'`, and if offsets are present convert those rows deliberately (for example to UTC with `(c::timetz AT TIME ZONE 'UTC')::time`) before changing the type. MongoDB is unaffected: it stores `date` and `time` values as ISO 8601 strings. ([#379](https://github.com/MassiveDataScope/loom-py/pull/379))

## [6.0.2](https://github.com/MassiveDataScope/loom-py/compare/v6.0.1...v6.0.2) (2026-10-20)


### ⚠ BREAKING CHANGES

* **streaming:** a `Router` requires a record stream. A batch reaching a `Router`, such as after a `CollectBatch`, fails compilation with `SHAPE_MISMATCH` before `Router`. Such flows compiled and raised `TypeError` at the Router when a batch arrived. ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))
* **streaming:** `ROUTER_BRANCH_SHAPE_DIVERGENCE` reads "messages continuing after the router have different shapes: ...", since the unmatched input of a `Router` without a default takes part in the check. It read "router branches produce different shapes: ...". ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))


### Bug Fixes

* **streaming:** a `Router` branch that ends its path in `IntoTopic`, `IntoSink` or `Drain` no longer takes part in the branch shape check, and a `Router` reports the shape of the messages that continue after it: the output of the branches that do not end their path and, without a default branch, the unmatched input. A `Router` with an `IntoTopic` branch and a `Drain` default failed with `ROUTER_BRANCH_SHAPE_DIVERGENCE`, and a step after a `Router` without a default whose branches all end their path failed with `SHAPE_MISMATCH`; both compile now. ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))

## [6.0.1](https://github.com/MassiveDataScope/loom-py/compare/v6.0.0...v6.0.1) (2026-10-20)


### ⚠ BREAKING CHANGES

* **streaming:** `SinkPartition.write_batch` and `close` return an `int`: how many of the oldest events not yet reported durable they made durable, `0` when they only buffered. A custom `IntoSink` partition must report it: a `write_batch` that returns anything else, a `bool` included, fails with `TypeError`, and a bad count from `close()` is logged as `storage_sink_close_count_invalid` and completes nothing. After a call raised or returned a refused count, later counts complete nothing. A storage sink's `terminal:sink_write` spans are emitted for the events a call made durable, not for every event handed to it. A buffering partition migrates like this: For example, have `write_batch(self, items) -> int` buffer the items and return `0`. Have `close(self) -> int` flush the buffer, clear it and return its previous length. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** under at-least-once delivery, a caller-supplied terminal sink written inline by `With(process=...)` or `WithAsync(process=...)` must expose `build_inline_partition()`, which returns a partition that completes no offset and records no death; without it the flow fails at assembly with `RuntimeConfigurationError` (`INLINE_SINK_CANNOT_SKIP_COMMITS`). Its partitions completed offsets at the inline write. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a Delta `IntoTable` whose payload type has no fields fails with `ValueError` when its partition is built. Its items wrote no row. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** an output declared after a node that ends every path fails compilation. A flow `output` after a process that ends in `IntoTopic`, `IntoSink`, `Drain`, `ExpandRoutes`, or a `Router` with a `default` whose branches all end in one of `IntoTopic`, `IntoSink`, `Drain`, fails with `OUTPUT_AFTER_PATH_END`. A Broadcast route `output` after a process that ends in any of those, in a `Broadcast`, or in a `Fork` with a `default` fails with `BROADCAST_OUTPUT_AFTER_PATH_END`. Such flows compiled and wrote the message twice, handed the expanded payload of an `ExpandRoutes` to the output, or never wrote the output. A step or an `IntoTopic` after such a `Router` fails with `TERMINAL_NOT_LAST`, the code an `IntoTopic`, `IntoSink` or `Drain` followed by a node reports. A branch that ends without a sink no longer logs `unrouted_branch_drop_sink`. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a `terminal_sinks` override passed to `build_dataflow` must cover every compiled `IntoTopic` path; a missing one fails with `RuntimeConfigurationError` (`TERMINAL_SINK_MISSING`). The path fell back to a drop sink, so its messages completed without being written. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a failed send or flush to a Kafka sink's DLQ topic fails the run (inside `With` or `WithAsync`, the message becomes an error envelope). It used to be logged as `dlq_send_failed` and the batch's offsets were committed. The fix is under Fixes. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a DLQ record is built from the same send request as the sink record: it keeps the message key (and with it the partition and order), the message type and the headers of the sink record, error envelopes now carry `x-error-reason` and follow the sink's partition policy, and `x-dlq-error` is added. A diverted message keeps its own trace id and parent trace id; an error envelope without an original message gets a new trace id, as on the sink, instead of none. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a sync `With(process=...)` hands on one message at a time, as `WithAsync` does. After a `CollectBatch` it handed on whole batches, so as the last node of a flow without `output` its messages never completed. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))


### Bug Fixes

* **streaming:** a Router branch that ends in `IntoTopic`, `IntoTable` (any `IntoSink`) or `Drain` hands the message to that terminal. The branch's terminal was skipped: with a flow `output` the message went to the output instead, without one it was not written. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** `With`, `WithAsync`, `Router`, `CollectBatch`, `ForEach` and `Explode` inside a Router branch fail compilation with `ROUTER_BRANCH_UNSAFE_NODE`. Such flows compiled and raised `TypeError` when the branch ran. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** under at-least-once delivery each source offset completes once per fork share, and not before the writes on its path are flushed. These shapes broke it: An inline `IntoTopic` in `With(process=...)` or `WithAsync(process=...)` followed by a flow `output` completed the offset at the inline write, before the output write, and again at the output; An `ExpandRoutes` route ending in a scope completed at a drop sink wired beside the route's process, which does not wait for the inline write, and again at the inline write; An `IntoTopic` ending an `ExpandRoutes` route, or a Broadcast route without `output`, completed at its sink and again at a drop sink; A Router branch terminal, and a Router's unmatched messages with nothing after them, never completed; A storage sink (`IntoTable`, any `IntoSink`) never completed; An undecodable record with no `WIRE` error route never completed; A batch diverted to a DLQ topic completed before the DLQ records were flushed. A Router keeps the source order of the messages that continue after it, and an inline write no longer completes an offset: the message completes where its path ends. A storage sink completes the offsets of the events its flush wrote, so events still buffered when a worker dies are consumed again. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a sync `With(process=...)` runs on a record stream. It accepted only batches and raised `TypeError` for every message. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a Kafka sink batch diverted to its DLQ topic commits its offsets only once the DLQ topic received every record. The diversion sent each record without flushing, logged and swallowed per-record failures, and committed anyway, so a batch the DLQ topic never received was lost. The producer is now flushed after the diversion, and a failed DLQ send or flush raises `KafkaDeliveryError` naming the DLQ topic, with the failure the DLQ step observed as its cause. The batch is not committed and is handled like a failed batch on a sink without a DLQ topic: the run fails and, on restart, the batch is consumed again from the recovery snapshot or, without one, from the last committed offset; inside `With` or `WithAsync` the message becomes an error envelope. ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))

## [6.0.0](https://github.com/MassiveDataScope/loom-py/compare/v5.0.0...v6.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** `sql_endpoint.auth` admits only `identity` and `external`; `auth: jwt` is refused when the config is loaded, and the alias and its `DeprecationWarning` are gone. Migration: replace `auth: jwt` with `auth: identity`. ([#378](https://github.com/MassiveDataScope/loom-py/pull/378))

## [5.0.0](https://github.com/MassiveDataScope/loom-py/compare/v4.0.0...v5.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** a model field annotated with an enum and no declared column type takes the column type of the scalar the enum is mixed with, the first class of its MRO with a column rule, as that class itself would: a `StrEnum` (any `str` enum) becomes `String`, honouring `length=`, an `IntEnum` or `IntFlag` becomes `Integer`, a `float` enum `Float`, a `Decimal` enum `Numeric`, instead of `JSON`. The value is stored as a plain string or integer, not JSON-encoded, so the column can be filtered by equality; `Optional` of such an enum behaves the same. An existing table with such a column needs a migration that converts the data with a `USING` clause, which Alembic's autogenerate does not write: on Postgres, `ALTER TABLE t ALTER COLUMN c TYPE varchar USING c #>> '{}'` and `ALTER TABLE t ALTER COLUMN c TYPE integer USING (c #>> '{}')::integer`. On SQLAlchemy models, a plain `Enum` (mixed with no scalar) or a `Literal[...]` field with no declared column type now fails model compilation with a `ValueError` naming the model and the field, instead of becoming a `JSON` column; loom does not infer a type from the values. Declare the column, for example `colour: Colour = ColumnField(String(20))`. Mongo and DynamoDB models keep such fields as they are. Declared column types are unchanged, and an `Annotated[...]` column type or `Field` is now read also when the `Annotated` sits inside `Optional` (`Annotated[T, String(1)] | None`), and is used when a `ColumnField(...)` on the field declares no column type. `ColumnFieldInfo` gains `needs_declared_type`. ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))
* **core:** an `Optional` inside `Annotated` whose metadata carries no column type, such as `Annotated[int | None, msgspec.Meta(ge=0)]`, now takes the column of its scalar type (`Integer` here) instead of `JSON`; an existing table needs the same `USING` migration as above. A `Field(...)` inside `Annotated` with no column type is now read instead of being dropped, so its settings take effect: `primary_key=True` adds the column to the primary key, which can turn a model's key composite, and `nullable=True` makes the column nullable. Review such fields before upgrading. ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))


### Features

* **rest:** In `QuerySpec` filter and sort declarations, inferred `StrEnum` and `IntEnum` columns now qualify as scalar columns. A plain `Enum` or `Literal` still needs an explicit scalar column type. ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))

## [4.0.0](https://github.com/MassiveDataScope/loom-py/compare/v3.0.0...v4.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** with no `LOOM_ENV` and no `environment=`, a process starts as `production` and runs the deploy checks; an API without authentication now fails at startup with `loom.rest.E001` until it configures `app.rest.auth.jwt`, sets `app.rest.auth.custom: true` and passes an `authenticator`, sets `LOOM_ENV=development`, or lists the id under `checks.silenced`. An unknown or empty `LOOM_ENV` is a startup error. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the logger's default changed from development to production: with no explicit `renderer`/`colors`, logs render as JSON without colours unless the process resolved `development` or `test`. `create_kernel`, `bootstrap_app`, `ObservabilityRuntime.from_config`, `configure_logging` and `configure_logging_from_values` take `environment=None` and resolve it (`LOOM_ENV`, else production) when none is passed. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the logger's own environment is removed: `loom.core.logger.Environment`, `LoggerConfig.environment` and `LogConfig.environment` are gone, and the logging functions take `loom.core.environment.Environment`. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** configuration sections refuse keys they do not declare: the logger and its handlers, `checks`, `app.rest` (with `auth`, `jwt`, `cors` and `discovery`), the `observability` log, otel and prometheus structs and `OtelConfig`, `sql`, `celery` and `jobs`, every ETL `storage` struct and lineage, `kafka`, the bytewax runtime, streaming `mongo`, `dynamodb` and the flow config. A leftover `observability.log.config.environment`, or any typo there, is a `ConfigError`. `app`, `database`, `persistence` and the top of `observability`, which several readers decode in part, still accept keys another reader owns. `create_app` and `bootstrap_worker` no longer fall back to the default `observability` section when it fails validation, and `create_app` registers the in-process job service when the `celery` section is absent (with a warning) or the Celery extra is not installed; a `celery` section that fails validation now stops startup instead. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a `LOOM__*` override sets one leaf value. A variable naming no known section, with a malformed level, whose value is or holds a mapping, whose target the files declare as a mapping or a list of mappings, naming `config`, holding `${` however it is written, reaching inside an interpolated key, failing to parse, or colliding with another variable stops startup naming the variable, never the value. In production and staging an override may set only an allowlisted key: loom's operational keys (`loom.core.config.overrides.OVERRIDABLE`: log levels, Celery and streaming worker counts and timeouts, SQL pool sizes and driver timeouts) and the keys the reviewed files list under `config.overridable`. A `config.overridable` entry starting with `*`, or inside `checks` or `config`, stops every load. A placeholder in the `checks` section is a `ConfigError`. A per-flow Prefect YAML is read without overrides. `ConfigKey.LOGGER` and `ConfigKey.METRICS`, read by nothing, are removed. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the SQL `max_execution_time`, `connect_timeout`, `send_receive_timeout`, `pool_size` and `executor_threads`, the Celery `runtime.shutdown_timeout_ms` and the streaming runtime's `epoch_interval_ms` and `force_shutdown_timeout_ms` must be above zero; a `0` fails when the section decodes. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a consumer's test suite must set `LOOM_ENV=test` (loom's own sets it in `tests/conftest.py`), or every application it builds starts as production and runs the deploy checks. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** `loom.core.locator.CONFIG_ENV_VAR` is replaced by `loom.core.environment.CONFIG_VARIABLE`; `LOOM_CONFIG` may name a config directory. `loom.prefect`'s `LOOM_ETL_CONFIG` alias is removed; use `loom.core.environment.ETL_CONFIG_VARIABLE`. `app.code_path` is added to `sys.path` only when the directory exists. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **rest:** `create_app(authenticator=...)` requires `app.rest.auth.custom: true`, `custom: true` requires an `authenticator`, and `custom: true` beside `app.rest.auth.jwt` is refused; `loom.rest.E001` passes on `custom: true`. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** `FlowCtx.environment` is removed; nothing read it. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** the flow parameter `env` and the keys of a flow YAML's `environments` block are loom environments (`production`, `staging`, `development`, `test`); `prod`, `dev`, `local` or any other key or value is a `ConfigError`. A run resolves the worker's environment (`LOOM_ENV`, else production); `env` defaults to `None` and only confirms it, so a run whose `env` differs fails before anything runs. The run hands the environment to the runner, which takes its logger defaults from it and runs the deploy checks when deployed; notifications report it. `deploy_flow` and `discover_and_deploy_etls` take an optional `env` resolved the same way and record it as the deployment's `env` parameter, so a deployment run on a worker in another environment fails. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** one environment selector and deploy checks (ADR 0005). loom had two unconnected notions of environment (the logger's `dev`/`prod`, where an unknown value meant `dev`, and `FlowCtx.environment`) and nothing checked a deployed configuration. `loom.core.environment` now holds `Environment` (`production`, `staging`, `development`, `test`) and `resolve_environment`: the explicit argument, else `LOOM_ENV`, else `production`; an unknown or empty value raises `ConfigError`. REST `create_app`, Celery `create_app` and `bootstrap_worker` take `environment=` and `config_dir=`, which loads `base.yaml` then `<environment>.yaml` when present; explicit file lists keep working, one form or the other. `create_kernel(environment=...)` registers the environment in the container, so a use case can inject `Environment`. `loom.core.checks` adds deploy checks with stable ids (`@deploy_check("<area>.<E|W><nnn>")`), run at startup in production and staging: `E` fails startup with `DeployCheckError`, `W` logs a warning, and `checks.silenced: [ids]` silences by id with a startup warning naming them. Initial checks: `loom.rest.E001` (neither a literal `app.rest.auth.jwt` mapping nor the literal `app.rest.auth.custom: true`), `loom.rest.W001` (docs, redoc or OpenAPI URL not `null`), `loom.logger.W001` (`console` renderer); they read keys as written (`ConfigContext.raw`) and resolve no placeholder. Processes serving no HTTP skip the `loom.rest` checks. `loom check --deploy [--env X] [--skip AREA] <config>` runs them in CI without starting the application and prints the areas it skipped. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** one place tells every loom process its environment and configuration (ADR 0005). `LOOM__SECTION__KEY` variables override any configuration key as the last layer (code defaults < `base.yaml` < `<LOOM_ENV>.yaml` < `LOOM__*`, allowlisted keys only in production and staging), merged as an OmegaConf dotlist; levels match declared keys case-insensitively, a first level naming no known section is a `ConfigError` naming the variable, values are parsed literals (no `${` anywhere in them), an override sets one leaf, and one WARNING line names the overridden keys without their values. `loom.core.config.overrides.load_application_config` is the one loader behind REST and Celery `create_app`, `bootstrap_worker`, `loom check --deploy`, `ETLRunner.from_yaml`, `StreamingRunner.from_yaml`, the migration locator and `load_kafka_settings`; a per-flow Prefect YAML is a flow definition and is read without them. Deploy checks see the final configuration. `ETLRunner`, `StreamingRunner` and the migration locator accept a config directory as the factories do. They take `environment=`, take their logger defaults from it and run the deploy checks when deployed, like the Prefect flows through them; a Prefect run's `env` only confirms the worker's environment. Only `loom.core.environment` names, reads or sets `LOOM_*` variables. `checks.modules` lists the modules registering an application's own checks, imported before every run, at startup and in `loom check --deploy` (which puts `app.code_path` on the import path as `create_app` does). `app.rest.auth.custom: true` declares an authenticator passed in code, so `loom.rest.E001` reads the same answer in CI and at startup. `parse_environment` validates a value naming an environment. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))


### Features

* **core:** the `loom.core.checks` logger sets its own WARNING level, so a parent level (`CRITICAL`, top-level or `named_levels.loom`) cannot hide a deploy check's warning or the silenced ids; name `loom.core.checks` under `named_levels` to quiet it. The handlers `configure_logging` attaches no longer filter by level, so a named level below the top-level level takes effect for stdlib loggers; structlog loggers, loom's own included, still drop events below the top-level level. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the migration locator now resolves `LOOM_ENV` (picking the overlay of a config directory), applies the `LOOM__*` variables and puts `app.code_path` on `sys.path` when the directory exists, as the application does. `loom check --deploy` refuses an `app.code_path` that is not a literal path. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** `ETLRunner` and `StreamingRunner` resolve the environment (`LOOM_ENV`, else production): without one they log JSON and, built from a whole configuration (a file, a directory, or a mapping for `StreamingRunner.from_dict`), run the deploy checks; `ETLRunner.from_dict` and `from_spark` receive no whole configuration and run none. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a non-deployed environment logs one WARNING that the deploy checks were skipped. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** the storage configuration of a flow run may be a config directory. ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))

## [3.0.0](https://github.com/MassiveDataScope/loom-py/compare/v2.22.3...v3.0.0) (2026-10-20)


### ⚠ BREAKING CHANGES

* **rest:** a `QuerySpec` route filters and sorts only on the columns it declares. Before, a client could filter or sort on any field the repository could resolve. Now a filter on an undeclared column answers `400 unsupported_query` naming the field, and so does a sort on one, with the same answer whether or not the column exists. The primary key, which the route orders by when the client names no sort, needs no declaration. Declare `filterable` and `sortable` on the interface (its auto-CRUD `list` route included) or on a route, which overrides it, as field references or column names: For example, on `OrderRestInterface(RestInterface[Order])` with `prefix = "/orders"` and `auto = True`, set `filterable = (F(Order).status, F(Order).total)` and `sortable = (F(Order).created_at,)`. In `app.rest.interfaces` both take column names (`[status, total]`). `ALL` (`all` in YAML) keeps every scalar column and logs a warning naming the route at startup. Only scalar columns of the use case's own model (`UseCase[Model, ...]`) qualify. A related model's column (`warehouse.code`) is refused, and so are JSON, array and text-search columns; lists, dicts and structs, and an `Enum` or `Literal` declared without a column type, are JSON. `InterfaceCompilationError` names the route and the field. It is also raised for a declaration on a use case with no model, and for a route-level declaration on a route without a `QuerySpec`; an inherited one is ignored. `exists` and `not_exists` answer `400 unsupported_query`, and so do `like` and `ilike` on a column that is not `str`. The repository's `allowed_filter_fields` is unchanged: programmatic callers are not restricted. ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))


### Bug Fixes

* **core:** the SQLAlchemy query compiler converts a filter value, and each `in` item, as the repository converts a value it writes (`loom.core.repository.sqlalchemy.values.to_column_value`, now shared by both): an `Enum` member is bound as its value, a JSON column's value is reduced to builtins. A plain `Enum` member as the value of a filter on a string column failed to bind. ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** `?sort=` accepted any column. A cursor page put the sort column's raw value of its last row in `nextCursor` (base64 JSON), so any column, a secret one included, could be read through it, and a forged cursor could range-probe it. Offset pages leaked its order, and an unknown column answered `400 unsupported_query` (`Unknown filter field path`) while a known one answered `200`, so the model's columns could be enumerated. A route now sorts only by its declared `sortable` columns and its primary key, so a cursor carries only those values. ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** a `page` whose offset, `(page - 1) * limit`, exceeds the largest signed 64-bit integer answers `400 query_validation` on `page` before any query runs. ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** a `QuerySpec` filter value was typed by its spelling: `true` and `false` became booleans, text with a `.` a float and digits an integer, whatever the filtered field declared. `?code=0123` on a `str` field compared against `123`, and on Postgres a number bound to a text column answered `500`. Values of `eq`, `ne`, `gt`, `gte`, `lt`, `lte` and each item of `in` are now converted by the type of the declared filterable field, with the strict grammar of `Query()`: a `str` field keeps the text as sent, a boolean accepts only `true` or `false`, an `Enum` or `Literal` only its values, and a value its field's type refuses answers `400 query_validation` with `violations` naming the field. The field's constraints (`msgspec.Meta`) do not apply to a filter value, so `rank__gt=0` is valid on a column declared `ge=1`. `like` and `ilike` keep their pattern as text. ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))

## [2.22.3](https://github.com/MassiveDataScope/loom-py/compare/v2.22.2...v2.22.3) (2026-10-20)


### ⚠ BREAKING CHANGES

* **core:** `Rule.check(..., via=fn)` takes the violation from `fn`: a `str` (the message) or a `RuleViolation` fails the rule, `None` passes it. A `bool` or any other result raises `TypeError` naming the field, instead of `True` failing the rule and `False` passing it. The `message=` parameter of `Rule.check` is removed. `Rule.forbid` keeps its boolean condition; a `str` or `RuleViolation` it returns no longer fails the rule. Migrate `Rule.check(F(Order).total, via=lambda v: v <= 0, message="total must be > 0")` to `Rule.check(F(Order).total, via=lambda v: "total must be > 0" if v <= 0 else None)`. ([#374](https://github.com/MassiveDataScope/loom-py/pull/374))

## [2.22.2](https://github.com/MassiveDataScope/loom-py/compare/v2.22.1...v2.22.2) (2026-10-19)


### ⚠ BREAKING CHANGES

* **ai:** compile issues come from the code catalogue, and the 89 issue factory functions of `loom.ai.errors` are removed, without aliases: for example `spec_malformed`, `engine_not_found` and `mcp_server_unreachable`. Build an issue with `AgentErrorCode.X.issue(...)` and keyword arguments, such as `AgentErrorCode.ENGINE_NOT_FOUND.issue(component="openai-agents", available=["pydantic-ai"])`. `loom.ai.errors.from_message` is removed too: `AgentCompilationError` still turns a bare string into an `UNSPECIFIED` issue. Messages keep their text; a list that is empty renders `none`. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **ai:** `AgentCompilationIssue` is a type alias of `CompileIssue[AgentErrorCode]` from `loom.core.errors.codes`, not a class. It has the same fields, but `isinstance` against it raises `TypeError` (check `CompileIssue` instead), and it no longer derives from `LoomFrozenStruct`, so `loom_message_type()` is gone. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **ai:** an `Mcp()` include filter on a use case that matches no tool aborts start-up with the new code `USECASE_TOOL_FILTER_MATCHES_NOTHING` instead of `TOOL_FILTER_MATCHES_NOTHING`, which is now raised only by an agent artifact's filter. The message and the `parameters.<name>` field are unchanged. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** compile errors come from the code catalogue, and the 34 class-method factories of `ETLCompilationError` are removed, without aliases: for example `upsert_no_keys`, `missing_target` and `unknown_source_table`. Raise `ETLCompilationError.from_issue(ETLErrorCode.X.issue(...))`; the `ETLCompilationError(code, component, message, field)` constructor is unchanged. Messages keep their text. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** each `IntoHistory` compile check has its own code instead of `INVALID_TARGET_TYPE`: `HISTORIFY_KEYS_EMPTY`, `HISTORIFY_KEYS_TRACK_OVERLAP`, `HISTORIFY_EFFECTIVE_DATE_IN_TRACK`, `HISTORIFY_BOUNDARY_IN_KEYS`, `HISTORIFY_BOUNDARY_IN_TRACK`, `HISTORIFY_LOG_EFFECTIVE_DATE_NOT_COLUMN`, `HISTORIFY_DELETE_MARKER_REQUIRES_LOG` and `HISTORIFY_DELETE_MARKER_DECLARED_COLUMN`. Messages and fields are unchanged; code that matched `INVALID_TARGET_TYPE` for these checks must match the new codes. `INVALID_TARGET_TYPE` now means only a `target` that is not an `IntoTable`, `IntoFile` or `IntoTemp`. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** `ETLErrorCode.INVALID_SOURCES_TYPE` is removed. No step could raise it: a step's sources are grouped only when `sources` is a `Sources` or a `SourceSet`, and both are valid. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** compile issues come from the code catalogue (`StreamingErrorCode.X.issue(...)`), and the compiler's private issue factories are removed. `loom.streaming.compiler.CompilationIssue` is a type alias of `CompileIssue[StreamingErrorCode]`, not a class: it has the same fields, but `isinstance` against it raises `TypeError` (check `CompileIssue` instead), `loom_message_type()` is gone, and `CompilationIssue.prefixed()` is removed. Messages keep their text. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** a `Broadcast` followed by another node reports `BROADCAST_NOT_LAST` with component `broadcast`, at the top level, in a branch and in a Router branch. It used to report `TERMINAL_NOT_LAST` with component `Broadcast`. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))


### Features

* **core:** compile-issue catalogues as data (ADR 0003, part B). `loom.core.errors.codes` gains `IssueCode`, `Template` and `CompileIssue`. An `IssueCode` member is declared as `NAME = "NAME", Template(text, field=..., component=...)`, and `Code.NAME.issue(**params)` builds its `CompileIssue` (`code`, `message`, `component`, `field`). Each part of the template is a `str.format` template. A sequence parameter is joined with `", "` and renders `none` when empty, a set is ordered by the text of its items, and a type renders as its `__qualname__`. A missing or unknown parameter raises a `TypeError` naming the code. `AgentErrorCode`, `StreamingErrorCode` and `ETLErrorCode` are such catalogues, and `ETLCompilationError.from_issue(issue)` raises the ETL error for an issue. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))


### Bug Fixes

* **streaming:** a `Broadcast` is validated as a `Broadcast`. The compiler treated it as a plain terminal, so the nodes of its branches were never shape-checked. A branch with a shape mismatch, such as a record step after `CollectBatch`, now fails compilation with `SHAPE_MISMATCH` scoped under `broadcast branch <n>`; such flows used to compile. The code a misplaced `Broadcast` reports is under Behaviour changes. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** a bare `ErrorEnvelope` among the `payloads` of `FromMultiTypeTopic` is refused with `ERROR_ENVELOPE_UNPARAMETERIZED`. The check only matched `ErrorEnvelope[X]`, which always has a parameter, so the bare class compiled as a plain payload and its messages never reached the error dispatch. Declare `ErrorEnvelope[OrderEvent]` instead; such flows used to compile. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** an `ExpandRoutes` is validated. Its routes were never shape-checked and nothing stopped a node from following it, although the node is terminal and hands the expanded payloads, not rows, to whatever follows. Each route is now checked on the record stream it receives, with issues scoped under `expand_routes branch <type>`, and a node after an `ExpandRoutes` fails with `TERMINAL_NOT_LAST`; such flows used to compile. ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))

## [2.22.1](https://github.com/MassiveDataScope/loom-py/compare/v2.22.0...v2.22.1) (2026-10-19)


### Bug Fixes

* **rest:** the OpenAPI document of a route whose request or response holds a tagged union published `discriminator.mapping` values as `#/$defs/<Name>`, which the document does not contain, while each `$ref` already pointed at `#/components/schemas/<Name>`, so code generators and OpenAPI validators could not resolve them. Mapping values now follow the same rewrite as `$ref` wherever they occur, for msgspec tagged structs and pydantic discriminated unions alike, an optional (`X | Y | None`) union included. ([#372](https://github.com/MassiveDataScope/loom-py/pull/372))

## [2.22.0](https://github.com/MassiveDataScope/loom-py/compare/v2.21.0...v2.22.0) (2026-10-19)


### Features

* **etl:** delete_marker tombstones close LOG-mode history vectors ([#368](https://github.com/MassiveDataScope/loom-py/pull/368))

## [2.21.0](https://github.com/MassiveDataScope/loom-py/compare/v2.20.2...v2.21.0) (2026-10-19)


### ⚠ BREAKING CHANGES

* **core:** the `LoomType` protocol gains `from_query(params)`, which validates query-string values strictly. A number takes the JSON number grammar and must be finite, an integer its integer subset within `[-2**63, 2**64)`, a boolean `true` or `false`; `null` is never `None` and a date or time field refuses a number instead of reading a timestamp. Both implementations are private to `loom.core.model`; a class of your own declared as a `LoomType` must add the method. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** every route now resolves its request parameters and decodes its body before the use case is built, so a request refused at that point never runs the use case's constructor. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** `build_success_response_schema` reads `CompiledRoute.result_type` instead of the use case's annotations; a `CompiledRoute` built by hand without it documents no success body. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** an error whose `code` is `"query_validation"` now answers `400`, and one coded `"insufficient_authentication"` answers `401` with the plain `Bearer` challenge unless it is an `InsufficientAuthentication`. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** an error whose `code` is `"rate_limited"` now answers `429` instead of `500`; only a `RateLimited` carries `Retry-After`. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))


### Features

* **rest:** a use case says it created. `loom.core.use_case.Created[T]` wraps the result of a use case declared `T | Created[T]`. The REST route answers `Created(v)` with `201` and body `v`, and any other result with the route's `status_code` as before; OpenAPI documents both statuses with the same schema. `Created(v, location="/items/1")` also sends `Location` (RFC 9110 §15.3.2), which OpenAPI declares on the `201`; a location that is empty or holds a character not allowed in an RFC 3986 URI reference raises `ValueError`. `LoomRestAdapter.handle` answers a `Created` the same way. Compilation refuses a `Created` that wraps a type other than another member of the result, appears twice or is not parameterised, and a `Created` on a route whose `status_code` is already `201`. The invoker, jobs and Celery receive the wrapper and read `.value`; the use case imports nothing from HTTP. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** `429` with `Retry-After`. `ErrorCode.RATE_LIMITED` (`"rate_limited"`) and `loom.core.errors.RateLimited(retry_after)`, a `DomainError` holding the delay in whole seconds, rounded up and at least 1; a non-finite `retry_after` raises `ValueError`. `HttpErrorMapper` answers it with `429`, the standard body and `Retry-After: <seconds>`. loom ships no limiter: the consumer decides who is limited and raises `RateLimited`. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** declared query parameters. `loom.core.use_case.Query()` marks an `execute` parameter typed with a strict `msgspec.Struct` or pydantic model whose fields are each a string, integer, number, boolean, enum or `Literal`, optionally `None`. The REST route accepts exactly its wire names, plus `profile` where the route exposes it and `execute` declares an annotated `profile` parameter, the condition OpenAPI publishes it under. An unknown or repeated parameter, `profile` included, answers `400 unsupported_query`. A bad value answers `400 query_validation` (`ErrorCode.QUERY_VALIDATION`), with the body and `violations` of `boundary_validation`; `422` stays for bodies. A `profile` the route does not allow answers the same 400, on field `profile` and without the value. Values are spelled strictly: a number follows the JSON number grammar and is finite, an integer its integer subset within `[-2**63, 2**64)` (an `IntEnum` or an int `Literal` is coerced the same way), a boolean is `true` or `false`, `null` is never `None`, and a date or time field refuses a number. A refused query never builds the use case. OpenAPI publishes one parameter per field, with `required`, its constraints and description and no `title`; named enums go to `components.schemas`. List, object and multi-type fields, a field named like a path parameter or `profile`, a `QuerySpec` next to it and a second `Query()` are refused at startup. A caller other than REST must pass an instance of the query type; any other value raises `ParameterBindingError` naming the parameter and the type received, never the value. A `Job` that declares `Query()` fails to compile with a `CompilationError`: a job is dispatched with primitive parameters, so the query struct could never reach it. An agent granted a use case that takes `Query()` fails to compile with `USECASE_DECLARES_QUERY`. New: `ExecutionPlan.query_binding` (`QueryBinding`), `CompiledRoute.query_fields` (`QueryField`), `CompiledRoute.result_type` and `created_type`, `build_success_responses`, `LoomType.from_query`, `names_query_spec`, `created_response`, `RETRY_AFTER_HEADER`, `LOCATION_HEADER`, and a keyword-only `code` on `BoundaryValidationError` (default `boundary_validation`). `build_query_parameters_schema` takes an optional `component_registry`. `QuerySpec` routes are unchanged. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** step-up authentication (RFC 9470). `loom.core.errors.InsufficientAuthentication(message, *, max_age=None, acr_values=())`, an `Unauthenticated` with its own code `ErrorCode.INSUFFICIENT_AUTHENTICATION` (`"insufficient_authentication"`), answers `401` with `WWW-Authenticate: Bearer error="insufficient_user_authentication", error_description="…"`, plus `max_age="N"` and `acr_values="…"` when given. In the description each character RFC 6750 §3 does not allow becomes a space, runs of spaces collapse, an empty result falls back to the default message, and the text is cut at 256 characters. A non-`str` message, a negative or non-int `max_age`, `acr_values` that is a single `str` or `bytes`, or an ACR value that is not a `str`, is empty, or holds anything but visible ASCII other than a double quote or a backslash raise `ValueError`. Every other 401 keeps the plain `Bearer` challenge. ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))


### Bug Fixes

* **core:** a `BoundaryValidationError` no longer echoes the rejected value. msgspec's `Invalid enum value 'x'` (an `Enum`, `IntEnum` or `Literal` field or dict key) and `Invalid value 'x'` (a tagged-union tag) become `Invalid enum value` and `Invalid value`, in the message and the violation, with the field path kept: ``Invalid enum value - at `$.colour` ``. pydantic's `union_tag_invalid`, `uuid_parsing` and `bytes_invalid_encoding` reasons become `Input tag does not match any of the expected tags`, `Input should be a valid UUID` and `Data should be valid in its declared encoding`. A message raised by the type's own validator keeps its text. ([#350](https://github.com/MassiveDataScope/loom-py/pull/350))
* **rest:** the OpenAPI `limit` parameter of a `QuerySpec` route published `maximum: 1000` and `default: 50` whatever `RestApiDefaults.max_limit` said, while the router clamped `?limit=` to `max_limit`. The schema now publishes `max_limit` as its `maximum` and `min(50, max_limit)` as its `default`, the values the router applies. A larger `?limit=` is still clamped, not refused. ([#348](https://github.com/MassiveDataScope/loom-py/pull/348))
* **rest:** a `QuerySpec` filter or sort on a field the SQLAlchemy compiler cannot resolve, or a filter the repository's allow-list refuses, answered `500 internal_error`. `FilterPathError` and `UnsafeFilterError` are now `DomainError`s with code `unsupported_query`, so the route answers `400` with the standard error body, whose message names the field and never its value. Both remain `ValueError` subclasses with unchanged constructors and messages. ([#349](https://github.com/MassiveDataScope/loom-py/pull/349))

## [2.20.2](https://github.com/MassiveDataScope/loom-py/compare/v2.20.1...v2.20.2) (2026-10-19)


### ⚠ BREAKING CHANGES

* **rest:** a `RestInterface` whose `prefix` contains `{` now raises `InterfaceCompilationError` at compile time, naming the interface and the prefix; declare the placeholder in the route `path` instead (a catch-all `prefix="/{tenant}"` becomes `prefix="/"` with `path="/{tenant}"`). ([#342](https://github.com/MassiveDataScope/loom-py/pull/342))


### Bug Fixes

* **rest:** a path placeholder in `RestInterface.prefix` was dropped. The route was registered on prefix + path, but path parameters were read from the route `path` only, so the use case never received the prefix parameter (a required one answered `500`) and OpenAPI did not list it. Such a prefix is now refused at compile time. ([#342](https://github.com/MassiveDataScope/loom-py/pull/342))

## [2.20.1](https://github.com/MassiveDataScope/loom-py/compare/v2.20.0...v2.20.1) (2026-10-19)


### Bug Fixes

* **core:** the relation steps and the `load_many` projection steps of a read profile run one after another on the request's session. They ran with `asyncio.gather` on that one session: when one step failed while another was still waiting, on Postgres with asyncpg the caller got `InterfaceError: cannot perform operation: another operation is in progress` instead of the step's error, and the pooled connection was left in a manually started transaction, so the next request on it failed until `engine.dispose()`. The number of statements is unchanged, at most one per step. ([#341](https://github.com/MassiveDataScope/loom-py/pull/341))

## [2.20.0](https://github.com/MassiveDataScope/loom-py/compare/v2.19.0...v2.20.0) (2026-10-16)


### ⚠ BREAKING CHANGES

* **core:** on a model with a composite primary key, the SQLAlchemy repository's `get_by_id`, `exists`, `update` and `delete` take the key as a tuple of every key value in declaration order (`repo.get_by_id((account_id, entry_id))`) and raise `ValueError` for anything else, a scalar included, instead of matching the first key column. A `Load` step and a cached repository's `get_by_id`, `update` and `delete` pass the id unchanged, so a scalar id raises there too; a cached `@cache_query(scope="entity")` read takes the tuple as its first argument and raises `TypeError` for anything else. A cursor token issued for such a model before this release is refused with `UnsupportedQuery`, `400 unsupported_query`; clients restart from the first page. `decode_cursor` takes `id_count`, the number of key columns, and `get_id_attributes` returns every key column name. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** `compile_all` raises `ValueError` for a model with a composite primary key that declares a relation or a projection whose loader runs `load_many`, naming the model, its key and those fields. The backend loads them by the first key column only, so a many-to-one relation attached another owner's row and a one-to-many relation grouped children by that column; load them by hand until they are matched by the full key. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** the `RepositoryMongo`, `RepositoryDynamoDB` and `loom.testing.InMemoryRepository` constructors raise `ConfigError` for a model with a composite primary key, naming the model and its key. Each keys an item by one field (Mongo's `_id` and the DynamoDB partition key by the first key column, the in-memory store by its `id_field`), so a second row sharing that field's value raised `Conflict` on Mongo and DynamoDB and replaced the first row in memory. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **rest:** auto-CRUD mounts no `/{id}` route (get, update, delete) for a model with a composite primary key, since one path segment cannot carry the key; naming one of them in `include` raises `ValueError` when the routes are built. Those routes matched the first key column only. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))


### Bug Fixes

* **core:** cursor pagination and the by-id operations of the SQLAlchemy repository use the full primary key of a model whose key is composite, such as a `RowScoped` model keyed by its boundary column and its own id. They used only the first key column: a cursor walk ordered and compared on it alone and skipped the rows sharing that column's value with the last row of each page, and `get_by_id`, `exists`, `update` and `delete` matched that column only. The cursor now orders and compares on every key column after the sort keys and carries every key value in the token; offset pages and `list_paginated` order by every key column too. Tokens of single-column keys are unchanged. A cached repository over such a model keyed its entries by the first key column too, so a warm `list_paginated` or first cursor page served the rows sharing a first key value as copies of one of them; it now caches and reloads every row by its full key, one `get_by_id` per missing row. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** a `MANY_TO_MANY` relation joins the target table on the column the secondary table's foreign key references. It joined on the target model's first key column, so a target with a composite key, or whose link references a unique non-key column, loaded the rows whose first key column held the linked value instead of the linked rows. ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))

## [2.19.0](https://github.com/MassiveDataScope/loom-py/compare/v2.18.0...v2.19.0) (2026-10-16)


### ⚠ BREAKING CHANGES

* **ai:** `AgentPlan.fingerprint`, and so the ETL `agent_version` column, changes once for every existing agent. It no longer covers any policy, so changing `retries`, a timeout, `max_iterations`, `max_tool_calls`, `max_requests`, a token cap, `max_usd`, `on_unpriced_spend` or `max_history_bytes` keeps it; and it now covers the `include`/`exclude` filters of `mcp` and `a2a` capabilities, so changing a filter changes it. A step that keeps `agent_version` in its upsert keys and its anti-join re-runs, and pays for, every row of the anti-join window on its next execution after the upgrade. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** in `PolarsAgentRunner.map`, a field of a pydantic output whose type is another pydantic model is now a `Struct` column of that model's fields, named by alias, instead of a `String` holding its JSON. Writing it into a Delta table created before fails with `SchemaError` naming the column (see the `etl` entry on casts between text and nested types). To keep writing to that table, rewrite it once with the column decoded through the model, `pl.Series(name, [None if c is None else Model.model_validate_json(c).model_dump(by_alias=True) for c in frame[name]], dtype=<the Struct type>)`, and `schema=SchemaMode.OVERWRITE` (delta-rs `schema_mode="overwrite"`). `pl.col(name).str.json_decode(<the Struct type>)` fails with `ComputeError` when the model has a `date` field (Polars 1.39.3). ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** in `PolarsAgentRunner.map`, a `String` column holding a value's JSON now holds the JSON of a string too: `"5"` is written `"\"5\""` and `5` is written `5`, where both were `5`. This covers a field typed as a union of several types, `Any` or a `Literal` mixing value types whose answer is a string. A `UUID`, `time`, `timedelta` or `bytes` field keeps its plain text (`P1D` is written `P1D`). Rows written before hold the raw string and rows written after hold its JSON encoding. A cell alone does not always tell them apart (an old `5` may have been the string `"5"`), but `agent_version` does: every agent's fingerprint changes with this release, so the old rows carry the old version. Re-run the old rows of such a field, or rewrite each old cell whose answer was a string as the JSON encoding of its text. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** the `agent_cost_usd` column `PolarsAgentRunner.map` writes is `Decimal(38, 12)` instead of `Float64`, carrying `AgentUsage.cost` without a float conversion, rounded half to even to 12 decimal places. Writing into a Delta table created before does not fail: an append, upsert or replace with `SchemaMode.STRICT` or `EVOLVE` casts the column back to the table's `Float64`. To keep the decimal, rewrite the table once with the column cast to `pl.Decimal(38, 12)` and `schema=SchemaMode.OVERWRITE` (delta-rs `schema_mode="overwrite"`); the costs already stored keep the precision of the float they were written as. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** an `ai:` section with `max_concurrent_runs` below 1 fails to load with `MAX_CONCURRENT_RUNS_INVALID`, naming the key and the minimum. Before, it loaded; with `0` the runtime refused every run with `TOO_MANY_RUNS` and `PolarsAgentRunner.map` on a frame with a prompt waited on a semaphore of zero slots and did not return, and a negative value failed when the runtime was built. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** a `WithAgent` compiled by a runner whose config has no `ai:` section fails with the new code `AGENT_RUNNER_NOT_CONFIGURED` instead of `AGENT_NOT_FOUND`, which now means only that no artifact declares the name. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** the Polars writer refuses, under `SchemaMode.STRICT` and `EVOLVE`, a frame column that is a `Struct` or `List` where the Delta table has `String`, or `String` where the table has a `Struct` or `List`, at any depth of a `Struct` or `List`, with `SchemaError` naming the column and both types; nothing is written. The check is by dtype, so an all-null `String` column written into a `List` column is refused too. Before, a `Struct` was cast to its Polars display text (`{1.0}` for a `Float64` field) and a `String` to a `List` wrapped or nulled each value, both written without an error; a `List` to `String` and a `String` to `Struct` failed inside Polars. The Spark writer does not refuse these casts: it writes a `Struct` or `List` into a `String` column as text (`{1.0}`, `[1]`). To change the column's type, rewrite the table once with the column converted and `schema=SchemaMode.OVERWRITE` (delta-rs `schema_mode="overwrite"`). ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** `WithAgent(max_usd=...)` keeps the budget as a `Decimal`. An `int`, or another `numbers.Integral` such as `numpy.int64`, is converted exactly. A `float` emits a `DeprecationWarning`, is converted through its `str()` (`0.1` becomes `Decimal("0.1")`) with removal planned for 3.0 at the time. A `bool`, accepted before, and any other type, such as `str`, raise `TypeError`. `NaN`, `sNaN` and `Infinity`, as a `Decimal` or a `float`, raise `ValueError`, like zero and a negative amount; a `Decimal` `NaN` or `sNaN` used to raise `decimal.InvalidOperation`, and a `Decimal` `Infinity`, a `float` `inf` and a `float` `nan` were accepted. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))


### Features

* **ai:** `AiConfig` logs a warning for every key of `ai.prices` that no binding of `ai.models` names, a price no run is priced with (a misspelt model id, for instance). ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **prefect:** a flow can notify an AWS SNS topic. The `notifications` list takes `kind: sns` with `topic_arn` and the same `on_failure` (default `true`) and `on_completion` (default `false`) filters as `kind: slack`; an empty `topic_arn` skips the entry. Matching terminal states are published through boto3 (`prefect` extra) in the topic's region with subject `[<state>] <flow>` and a plain-text message with the run details, the end of the error message and the Prefect link. A failed publish is logged and does not fail the run. `SnsNotifier` is exported from `loom.prefect.notify`. ([#331](https://github.com/MassiveDataScope/loom-py/pull/331))
* **prefect:** `discover_and_deploy_etls(flows_package=...)` checks every flow of the package, its work pool and that its module exposes it under its attribute name as `deploy_flow` does, before it registers the first deployment. A flow without a work pool for the environment, one its module exposes under another attribute name, or one whose source file cannot be imported raises `ValueError` and no deployment of the package is registered. Flows used to be registered one by one: a flow without a work pool raised after the flows before it were registered, and a flow exposed under another name or not importable from its source file was registered with an entrypoint the worker cannot import. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** `ThreadDispatcher` runs each task in a copy of the caller's context, as `asyncio.to_thread` does, so a step of a parallel group sees the `ContextVar` values of the run that dispatched it (the Prefect flow run among them) and its OpenTelemetry context. A parallel group's step spans therefore nest under their process span instead of starting a trace of their own. `ParallelDispatcher` lists running each task in a copy of the caller's context among the requirements on an implementation. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))


### Bug Fixes

* **etl:** `replace(allow_empty=False)` on Spark writes the rows it checked. The writer ran `DataFrame.isEmpty()` and then let the write compute the frame again, so a source that changed in between, or a nondeterministic plan, could still replace the table with no rows. The frame is now computed once with `localCheckpoint(eager=True)`, and the check and the write both read that result. Those rows are kept in executor storage, not in reliable storage: losing an executor before the write ends fails the write instead of recomputing the frame. Once the write ends, whether it succeeded or failed, and when the check refuses the frame, the writer unpersists the checkpointed RDD, so its blocks do not stay on the executors for the rest of the session. A Spark Connect DataFrame has no `localCheckpoint()` in pyspark 3.5: it is persisted with `MEMORY_AND_DISK`, counted, written and unpersisted. That is weaker: Spark recomputes a cached block it loses, so the write may read rows other than the ones counted. Persisting and unpersisting go through Spark's shared cache manager, which matches cached data by plan, so a frame with a plan equivalent to the written frame's, cached before the write, is unpersisted too. Freeing the rows is best effort: a failure is logged as a warning and never replaces the outcome of the write, its error or `EmptyReplaceError`. The write policy's `_is_empty` hook becomes `_pin_rows`, which returns the frame to write along with whether it is empty, and gains `_release_pinned`, which frees what `_pin_rows` kept and must not raise. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** the Polars checkpoint store memory-maps only a local checkpoint. It recognised cloud URIs by a lower-case prefix list without `r2://`, so a checkpoint under `r2://` or an upper-case scheme such as `S3://` was read with `memory_map=True`; it now uses the scheme set of `loom.etl._uri`, compared case-insensitively. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** documentation states what the writers do. `replace(streaming=...)` and `ReplaceSpec.streaming` claimed a streaming Arrow write on Polars; no backend reads the flag for a full replace, and the collect engine follows the step's `streaming` attribute. `vacuum(full=True)` warns, in the guide and in `VacuumSpec`, `MaintainTable.vacuum` and `MaintenanceVacuumConfig`, that it deletes every unreferenced file under the table directory older than the retention, whoever wrote it. The pipelines page states that `replace_where` with an empty frame deletes the rows matching its predicate. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **ai:** `PolarsAgentRunner.map` runs at most `ai.max_concurrent_runs` worker tasks, which take the rows in order, instead of creating one task per row up front; the order of the output rows is unchanged. A run cancelled while the batch was not raises a `RuntimeError` naming how many rows were left without an outcome and the first of them, where the run's `asyncio.CancelledError` reached the caller. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** `PolarsAgentRunner.validate` reports an output with a field no column can hold (a union of two models, for instance) as `OUTPUT_MISMATCH` instead of raising its `TypeError`, and checks the output columns before asking whether the model is priced. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** an agent output type that contains itself, directly (`children: list[Node]`) or through another type, no longer makes `PolarsAgentRunner.validate` and `map` fail with `RecursionError`: the repeated struct or pydantic model is a `String` column holding its JSON. ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **prefect:** every log line the bridge sends carries the run's `flow_run_id`, and a step's line its `task_run_id` as well. A step's lines went out with `task_run_id` only, so a reader scoping a run's logs by flow run, such as Prefect's flow run view, missed every step line; a step of a parallel group now keeps the flow run too, through `ThreadDispatcher`'s context copy. A line emitted inside a step with no flow run bound omits `flow_run_id` instead of sending `null`. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **prefect:** `deploy_flow` refuses a flow built from a YAML declaration with a `TypeError` naming `discover_and_deploy_etls(config=...)`, which deploys it, instead of the entrypoint module's `ConfigError`. When the flow module's `__getattr__` raises anything but `AttributeError` while the flow is looked up, `deploy_flow` raises its documented `ValueError`, chained to that exception. ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **errors:** Forbidden takes any iterable of missing; review follow-ups in rest ([#328](https://github.com/MassiveDataScope/loom-py/pull/328))

## [2.18.0](https://github.com/MassiveDataScope/loom-py/compare/v2.17.3...v2.18.0) (2026-10-16)


### Features

* **rest:** a `403` can say why and what is missing. `Forbidden` takes two optional keyword arguments, `reason` (a machine-readable cause such as `"mfa_required"`) and `missing` (the permissions the caller lacks, kept as a tuple); `HttpErrorMapper` adds `reason` and `missing` to the body only when the refusal carries them, so existing 403 bodies do not change. Both are public: never put token claims or tenant data in them. An empty `reason`, a single string as `missing` or an empty permission raise `ValueError`. ([#327](https://github.com/MassiveDataScope/loom-py/pull/327))

## [2.17.3](https://github.com/MassiveDataScope/loom-py/compare/v2.17.2...v2.17.3) (2026-10-16)


### Features

* **etl:** `vacuum(full=True)` (`MaintainTable`, `MaintainSchema`, `maintenance.vacuum.full`) also deletes files the Delta log does not reference, such as the output of an aborted write, older than the retention and honouring `dry_run`. It lists the whole table directory on each run. Defaults to `False`. ([#326](https://github.com/MassiveDataScope/loom-py/pull/326))


### Bug Fixes

* **etl:** `upsert` and `update` on the Polars backend write with the route's `writer` and `commit` settings. The delta-rs MERGE received neither, so the Parquet files it rewrote came out with delta-rs defaults (SNAPPY, row groups of 1,048,576 rows) whatever the route declared, and its commit carried no `custom_metadata`. The MERGE now takes the same `WriterProperties` and `CommitProperties` as `append`, `replace`, `replace_partitions` and `replace_where`. delta-rs MERGE takes no target file size: its files follow the table property `delta.targetFileSize`, not the route's `target_file_size`. Existing files keep their old settings until rewritten. ([#326](https://github.com/MassiveDataScope/loom-py/pull/326))

## [2.17.2](https://github.com/MassiveDataScope/loom-py/compare/v2.17.1...v2.17.2) (2026-10-16)


### Bug Fixes

* **prefect:** a step's log lines also carry their flow run ([#325](https://github.com/MassiveDataScope/loom-py/pull/325))

## [2.17.1](https://github.com/MassiveDataScope/loom-py/compare/v2.17.0...v2.17.1) (2026-10-15)


### Bug Fixes

* **etl:** historify collapses lazy runs without a `PerformanceWarning`. ([#322](https://github.com/MassiveDataScope/loom-py/pull/322))

## [2.17.0](https://github.com/MassiveDataScope/loom-py/compare/v2.16.0...v2.17.0) (2026-10-14)


### ⚠ BREAKING CHANGES

* **prefect:** the private `_deploy_single(flow, meta, work_pool, env)` of `loom.prefect.deploy._discovery` now takes `(flow, meta, plan)`; callers migrate to the public `deploy_flow(flow, env=..., work_pool=...)`. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `InvalidStageError` names what it reports: its message reads `Unknown step or process names: [...]` instead of `No steps or processes match include=[...]`, the constructor's parameter is `unknown`, and the names are kept on the new `unknown` attribute. Positional construction is unchanged; `InvalidStageError(include=...)` still works, emits a `DeprecationWarning` with removal planned for 3.0 at the time. The error survives pickle with its `unknown` names, so it crosses process boundaries intact. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))


### Features

* **prefect:** `deploy_flow(flow, *, env, work_pool=None)`, exported from `loom.prefect` and `loom.prefect.deploy`, registers the deployment of one flow built by `etl_flow`, `backfill_flow` or `maintenance_flow`, with the same name, tags, parameters, schedule, trigger and work-pool settings `discover_and_deploy_etls(flows_package=...)` gives it, and returns its id. Flows built on demand, such as by a module `__getattr__`, or a single ETL deployed by name no longer need the private `_deploy_single` and metadata attribute. `env` is required; `work_pool` is used when the YAML names no pool for `env`, and with neither it raises `ValueError`. Before registering it checks that the flow's `source_file` exposes the flow under its attribute name (the flow name with `-` replaced by `_`), as the worker imports it, and raises `ValueError` otherwise; a module not yet imported is imported from that file. Any other object raises `TypeError`. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `MaintenanceSpec`, `VacuumSpec`, `CompactSpec` and `ZOrderSpec` are exported from `loom.etl.maintenance`, next to `OpSpec` and `OperationDeclaration`, so a custom maintenance op (an `OpSpec` appended to each `MaintenanceSpec` by a wrapping `OperationDeclaration`) and a custom `DeltaTableMaintainer` are written without the private `_ops` module. The ETL guide and the package docstring show how to write one. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `loom.etl.schema.annotation_to_loom_type(ann)` converts one Python type annotation to the `LoomType` it declares, as `resolve_schema` does for each field of a contract (`X | None` maps as `X`; an unsupported annotation raises `TypeError`), and `loom.etl.backends.polars` exports `loom_type_to_polars` and `polars_to_loom_type`, so the Polars dtype of a contract field is `loom_type_to_polars(annotation_to_loom_type(ann))`. The private names `loom.etl.schema._contract._annotation_to_loom_type` and `loom.etl.backends.polars._dtype.*` keep working. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))


### Bug Fixes

* **etl:** On Spark, `replace(allow_empty=False)` raises `ValueError` on a streaming DataFrame before writing. Spark cannot count the rows of a streaming frame in advance, and the target table is left as it was. ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))

## [2.16.0](https://github.com/MassiveDataScope/loom-py/compare/v2.15.1...v2.16.0) (2026-10-13)


### ⚠ BREAKING CHANGES

* **etl:** Deprecate `loom.etl.runner.filtering` helpers `_filter_plan`, `_filter_process`, `_collect_all_names`, `_map_pipeline_nodes` and `_map_process_nodes`, with removal planned for 3.0 at the time. Each emits `DeprecationWarning` naming its replacement, `loom.etl.compiler.filter_plan` or, for `_collect_all_names`, `iter_processes` and `iter_all_steps`. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))


### Features

* **prefect:** `FlowTrigger`, the decoded `trigger` block, is exported from `loom.prefect` and `loom.prefect.flow`, and `check_inherited_params(trigger, params_type, *, name)` from `loom.prefect.flow`, so CI can check that every inherited parameter is a field declared `str`, `date` or `datetime` without building the flow. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `loom.etl.compiler.filter_plan(plan, include)` returns the plan `ETLRunner.run(..., include=...)` executes: a process name keeps the whole process, a step name keeps that step, and a name that is neither raises `InvalidStageError`, listing the unknown names sorted, so a deployment's selection can be checked without running it. A bare string as `include` raises `TypeError`. The runner now filters through it. `InvalidStageError` is exported from `loom.etl.compiler` as well; it is the same class as `loom.etl.runner.InvalidStageError` and `loom.etl.InvalidStageError`. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `iter_processes`, `iter_steps_in_process` and `iter_all_steps` are exported from `loom.etl.compiler`. They flatten a compiled plan in execution order, parallel groups in declaration order, so code that walks a plan no longer reimplements them over the private `_plan` module. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `loom.etl.backends.polars.decode_json_columns(frame, json_columns)` decodes JSON text columns exactly as the Polars reader does for a source declared with `parse_json`, normalising fields whose JSON type changes between rows, and returns a frame of the same kind, eager or lazy. The reader decodes through it. `FromTable.json_columns` and `FromFile.json_columns` expose the declarations it takes, so a test can decode a seed as the step would receive it. Spark keeps its `from_json` decoding, which has no normalisation to share. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `IntoTable(...).replace(allow_empty=False)` refuses to wipe a table with an empty frame: the writer raises `EmptyReplaceError` (a `ValueError`, exported from `loom.etl`, carrying `table_ref`) before it creates or writes anything, so a dimension rebuilt from a read that came back empty keeps its rows and the step fails. Polars checks the row count of the frame the replace already collects, at no extra cost; Spark runs `isEmpty()`, one job that stops at the first row, before the write recomputes the frame. On Polars a `Null`-typed column still fails first, with `SchemaError`. The default, `allow_empty=True`, keeps today's behaviour, and `ReplaceSpec` gains the `allow_empty` field. ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))

## [2.15.1](https://github.com/MassiveDataScope/loom-py/compare/v2.15.0...v2.15.1) (2026-10-09)


### Bug Fixes

* **ai:** a configured `ai.prices` rate prices runs again with pydantic-ai 2.54. That release records a response's usage before the `after_model_request` hook loom priced it in, so every run reported `AgentUsage.cost=None`: `policies.max_usd` stopped binding, a reported cost was summed instead of replaced, and the ETL budget ledger kept each run's whole reservation. The price is now applied by a model wrapper as the model returns each response, in both run modes, before any engine release records it. The lock moves to pydantic-ai-slim 2.54.0, which sends `tool_choice: auto` for a `tool` output with adaptive thinking, so Anthropic models reason again (2.47 forced the tool). `UsageExtractionFailedWarning`, new in 2.52, is classified `COST_NOT_MEASURABLE` like its siblings. Every `ai-*` extra now declares `pydantic-ai-slim>=2.45`, the oldest release loom imports and passes its agent suites with, and CI runs those suites against that floor. ([#309](https://github.com/MassiveDataScope/loom-py/pull/309))

## [2.15.0](https://github.com/MassiveDataScope/loom-py/compare/v2.14.0...v2.15.0) (2026-10-09)


### ⚠ BREAKING CHANGES

* **ai:** `load_specs`, and so `ai.specs`, refuses a glob that leaves the root it resolves against — a `..` segment, an absolute pattern or a match that resolves outside the root through a symlink — with `AGENT_SPECS_ESCAPE_ROOT`, before reading any artifact. A deployment whose `ai.specs` climbs out of the application root with `..` must move its artifacts under it. Absolute patterns already failed. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))


### Features

* **ai:** `ai.prices` declares model prices in USD per million tokens (`input`, `output`, optional `cache_read`/`cache_write`, `source`, `as_of`), keyed by the vendor model id (`loom.ai.ModelPrice`). The compiler carries the bound model's price on the plan (`AgentPlan.price`) and the pydantic-ai engine prices every response with it before genai-prices, so `AgentUsage.cost`, `policies.max_usd` and `on_unpriced_spend: refuse` work for a model the catalogue does not know (a Bedrock inference profile such as `eu.anthropic.claude-haiku-5-5`): `refuse` no longer fails after paying, and `serve` enforces the cap. The start-up notice is skipped for a priced model. Engines may expose a `prices_model(target)` oracle, read with `loom.ai.registry.engine_prices_model`. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `loom.ai.build_agent_runtime(config, *, root, names=None, ...)` assembles an unentered `AgentRuntime` from an `ai:` section: engine, artifacts under `root`, compilation. `create_app` now builds its runtime through it. `AgentRuntime.plans` exposes the compiled plans. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `AgentPlan.fingerprint`, a stable sha256 of what decides an agent's answers: compiled instructions, output schema, output check (by import path), policies, `spec_version`, the kind and name of every capability and the bound provider, model, `output_mode` and `options`; not the name, metadata, price, where a capability is served from, region, endpoint, credentials or `streaming`. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `loom.ai.etl.PolarsAgentRunner` runs an agent over a Polars frame for ETL steps (see `etl`): a runtime of its own per call that also sees the caller's context variables, concurrency that waits instead of refusing, one output row per input row with errors as rows (an unexpected exception is an `UNEXPECTED_ERROR` row, never an aborted batch, and an answer value its column cannot hold an `OUTPUT_UNREPRESENTABLE` row that keeps its cost), answer columns typed by the declared output (`date` as `Date`, `datetime` as UTC `Datetime`, `Decimal` as `Decimal(38, 9)`, string choices as `String`, ...) even for a batch without rows or with errors only, tokens, cost and version per row, and a budget per call that reserves `policies.max_usd` per run and is exceeded only by the elastic excess of the last response of each run in flight (at most `max_concurrent_runs` responses); a budget without `policies.max_usd` raises `ValueError`. A frame without rows compiles nothing; `validate` and `version` compile each agent once per runner, and each `map` recompiles it and leaves that compilation for `version`, so `version` always equals the `agent_version` the last `map` wrote. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **etl:** a step may map rows through an agent of the runner's `ai:` section. `WithAgent("seller_reply", output=SellerReply, max_usd=None)` declared as a class attribute is passed to `execute()` as an `AgentMapper` whose `map(frame, keys=..., prompt=...)` returns, per input row, the keys, the fields of `output` and `agent_version`, `agent_status`, `agent_error`, `agent_input_tokens`, `agent_output_tokens`, `agent_cache_read_tokens`, `agent_cache_write_tokens` and `agent_cost_usd`; `version` is the agent's fingerprint, for the anti-join. A failed run is an error row; with `max_usd`, the rows past the budget come back as `BUDGET_EXHAUSTED` unsent; a step budget needs `policies.max_usd` on the artifact and room for one run's `policies.max_usd`, and is overshot only by the elastic excess of the last response of each run in flight (at most `max_concurrent_runs` responses). `ETLRunner.from_yaml` resolves `ai.specs` against `ai.root`, a path relative to the YAML's directory (the directory itself when absent), so a config kept in a subfolder reaches artifacts elsewhere in the repository while no glob may leave that root, and loads `loom.ai.etl` by module path only when `ai:` is present and the engine is Polars: `loom.etl` never imports `loom.ai`. `ETLRunner.run` validates every declaration through the new `AgentBatchRunner` port before any step runs, with new codes `AGENT_NOT_FOUND`, `AGENT_COMPILATION_FAILED`, `AGENT_OUTPUT_MISMATCH`, `AGENT_UNPRICED_BUDGET`, `AGENT_BUDGET_UNENFORCEABLE` (a step budget with no `policies.max_usd`, or below it), `AGENT_COLUMN_COLLISION` (an output field named like an `agent_*` column) and `AGENT_UNSUPPORTED_ENGINE` (a Spark runner); the shape reuses `MISSING_CONFIG_PARAMS`, `CONFIG_ALIAS_CONFLICT` and `UNSUPPORTED_CONFIG_VALUE`. `ETLRunner`, `ETLRunner.from_config`, `ETLCompiler` and `ETLExecutor` take `agents=`. Polars only. ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))

## [2.14.0](https://github.com/MassiveDataScope/loom-py/compare/v2.13.0...v2.14.0) (2026-10-05)


### Features

* **rest:** a single `RuleViolation(field, message)` now answers its `field`. `HttpErrorMapper` dropped it, so two `rule_violation` 422s could only be told apart by their message text. The body adds `field` (`ErrorField.FIELD`, the key each `violations` item of `RuleViolations` already carries) next to the unchanged `code`, `message` and `trace_id`; the status stays `422`. This includes the SQL endpoint's 422s, whose `field` is `sql` or `body`. Every other error body is unchanged. ([#296](https://github.com/MassiveDataScope/loom-py/pull/296))


### Bug Fixes

* **rest:** an authenticator can report an outage instead of answering `500`. An exception raised inside `AuthenticationMiddleware` never reached Starlette's exception handlers, so a custom authenticator whose identity provider was unreachable answered a bare `500`. An authenticator now raises `loom.rest.auth.AuthenticationUnavailable` and the request answers `503` with the standard error body (`code: service_unavailable`, a fixed message, `trace_id`) and no `WWW-Authenticate` challenge; the exception's message and cause are logged at `WARNING`, never sent. `ErrorCode` gains `SERVICE_UNAVAILABLE`, which `HttpErrorMapper` maps to `503`. Any other exception from the authenticator, and the `401` refusal, are unchanged. ([#294](https://github.com/MassiveDataScope/loom-py/pull/294))
* **deps:** bump lock past open Dependabot advisories ([#295](https://github.com/MassiveDataScope/loom-py/pull/295))

## [2.13.0](https://github.com/MassiveDataScope/loom-py/compare/v2.12.0...v2.13.0) (2026-10-03)


### ⚠ BREAKING CHANGES

* **core:** two column types. `Bytes` (`loom.core.model.Bytes`, also inferred from a `bytes` annotation, which used to fall back to `JSON`) compiles to `LargeBinary`, `bytea` on Postgres; `Postgres.INET` compiles to Postgres `inet`. The SQLAlchemy repository binds `bytes` as they are instead of base64 text, and a network address the driver returns for `inet` reaches a `str` field as its text form (`10.0.0.1`, `2001:db8::1/64`). ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))


### Features

* **core:** range-partitioned row-scoped tables. `__partition_by__ = ("RANGE", "<column>")` on a `RowScoped` model compiles to `postgresql_partition_by`; the column must be a `DateTime` column of the primary key and every unique key must contain it, LIST and HASH are refused, all at compile time. Partitions are created ahead of time by the migrator through guard revision 2 (`0002.sql`, new functions `create_range_partition` and `detach_partition`, `EXECUTE` for the owner only), which creates, registers and protects each partition with its parent's scopes in the caller's transaction: `op.ensure_range_partitions(table, start, end, interval=...)` in a revision, or `loom.core.repository.sqlalchemy.rls.ensure_range_partitions(url_or_connection, application, model, start, end, interval=...)` at runtime. Partitions are named `<table>_p<YYYYMM>` (`_p<YYYY>`, `_p<YYYYMMDD>` for year and day) with midnight-UTC bounds. Retention uses `op.detach_range_partitions(..., drop=...)` or `detach_range_partitions(...)`, which unprotects, detaches and optionally drops. Dropping a partitioned table in an autogenerated revision drops its partitions first (`op.drop_partitions`). `check` and `verify` count registered partitions with their parent; `verify` reports `partition.registration` for a partition registered unlike its parent. Re-apply the bootstrap to install revision 2; partition calls on an older guard raise `guard revision pending`. `ScopedTable` gains `partition_by`, and `require_guard_revision(_sync)` take an optional `minimum`. ([#287](https://github.com/MassiveDataScope/loom-py/pull/287))
* **core:** a model declares named checks and partial unique indexes. `__checks__ = {rule: sql_expression}` compiles one `CHECK` constraint per rule, named by the rule; `__partial_unique__ = {rule: (columns, where)}` compiles a unique index `uq_<table>_<rule>` restricted to the rows matching `where`, and on a row-scoped table its columns must contain the boundary (C5, refused at compile time as the guard refuses it with `LG002`). The expression and the predicate are product code with the trust of a hand-written Alembic revision and must be static literals with no runtime input; loom checks only that each is a non-empty string. The static-SQL lint exempts exactly the two calls that compile them and now also watches `CheckConstraint`. Alembic's autogenerate does not compare checks or index predicates, so adding, changing or removing a check on an existing table, or changing a predicate, is a hand-written revision. ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))
* **core:** `database.schema.naming_convention` hands a SQLAlchemy `naming_convention` (`pk`, `fk`, `uq`, `ck`, `ix`) to the application metadata of the migration path and to the metadata the REST runtime and the Celery worker compile, so all of them name constraints alike; absent, nothing changes. Use `fk_%(table_name)s_%(column_0_N_name)s`: every composite FK of a scoped table starts with the boundary column. Compilation now refuses two constraints or indexes of one table resolving to the same name, and a check, `__indexes__` or `__partial_unique__` name over Postgres's 63 bytes, instead of failing or truncating at DDL time. `reset_registry` takes the convention as `naming_convention=`; called without it, it leaves the convention as it is, and `None` restores SQLAlchemy's default. ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))
* **rest:** `create_app` accepts `modules: Sequence[Callable[[LoomContainer], None]]`, mirroring the Celery `create_app`. Each module is called with the container, in order, before repositories are registered and before use cases are verified, so a use case can inject a port no repository provides (a clock, an identity verifier, a bridge to another bounded context). Without the module, startup still fails with the same `ResolutionError`. ([#288](https://github.com/MassiveDataScope/loom-py/pull/288))


### Bug Fixes

* **core:** the RLS guard refuses, in the same statement, a drop outside the hatch that breaks its invariants. `DROP POLICY` or `DROP TRIGGER loom_deny_owner_dml` on a scoped table used to commit, because drops are not reported to `ddl_command_end`; the schema then failed the assertion (`LG002`) only at the next DDL. The `sql_drop` trigger now runs the assertion when the drop removes an object of the application schema and the hatch is closed; dropping a plain index still succeeds. Shipped in guard revision 2 (`0002.sql`, `CREATE OR REPLACE FUNCTION on_sql_drop`); re-apply the bootstrap to install it. ([#287](https://github.com/MassiveDataScope/loom-py/pull/287))

## [2.12.0](https://github.com/MassiveDataScope/loom-py/compare/v2.11.1...v2.12.0) (2026-10-01)


### Features

* **core:** declare row-scoped tables in the model and protect them ([#285](https://github.com/MassiveDataScope/loom-py/pull/285))

## [2.11.1](https://github.com/MassiveDataScope/loom-py/compare/v2.11.0...v2.11.1) (2026-10-01)


### Bug Fixes

* **streaming:** Mongo CDC no longer drops multi-document transaction events ([#284](https://github.com/MassiveDataScope/loom-py/pull/284))

## [2.11.0](https://github.com/MassiveDataScope/loom-py/compare/v2.10.0...v2.11.0) (2026-10-01)


### Features

* **core:** add session settings for Postgres row-level security ([#283](https://github.com/MassiveDataScope/loom-py/pull/283))

## [2.10.0](https://github.com/MassiveDataScope/loom-py/compare/v2.9.0...v2.10.0) (2026-09-29)


### Features

* **core:** let grants expire ([#267](https://github.com/MassiveDataScope/loom-py/pull/267))

## [2.9.0](https://github.com/MassiveDataScope/loom-py/compare/v2.8.0...v2.9.0) (2026-09-28)


### Features

* **packaging:** support Python 3.11 to 3.14 and test every version ([#261](https://github.com/MassiveDataScope/loom-py/pull/261))
* **benchmarks:** add a streaming benchmark and ship only sources in the sdist ([#262](https://github.com/MassiveDataScope/loom-py/pull/262))
* **core:** add authorization primitives ([#266](https://github.com/MassiveDataScope/loom-py/pull/266))


### Bug Fixes

* reference the repositories under MassiveDataScope ([#263](https://github.com/MassiveDataScope/loom-py/pull/263))

## [2.8.0](https://github.com/MassiveDataScope/loom-py/compare/v2.7.0...v2.8.0) (2026-09-25)


### Features

* **core:** `section(cfg, key, T)` and `ConfigContext.section` accept a key naming a scalar leaf (`"api.token"`) and convert that value; before, they failed on anything but a mapping. ([#260](https://github.com/MassiveDataScope/loom-py/pull/260))
* **etl:** a step may receive values from the runner's config without reading the environment or taking them as params. `FromConfig("respondio.api_token")` (a `str`) or `FromConfig("respondio", RespondioSettings)` (a type `msgspec.convert` accepts; a null or absent key is reported as not set) declared as a class attribute is passed to `execute()` as the keyword argument of the same name, next to the frames, on `ETLStep` and `ClientStep`. The key is a path into the YAML `ETLRunner.from_yaml` loads, so `${oc.env:...}` and resolvers such as `${secrets:...}` apply. The value is resolved when the step runs: `${oc.env:...}` on every resolution, a resolver's result once per runner, since the config caches it. `ETLCompiler()` checks the shape, with new error codes: `MISSING_CONFIG_PARAMS` (no keyword-only parameter for an attribute), `CONFIG_ALIAS_CONFLICT` (a name shared with a source or with `client`) and `UNSUPPORTED_CONFIG_VALUE` (declared on a `StepSQL`). `ETLCompiler(config_context=...)`, which `ETLRunner.run` uses, checks every key before any step runs (`UNRESOLVED_CONFIG_VALUE`). A plan carries the key and the type only, and loom writes the value to no log, event or checkpoint. A resolution failure names the key and the type, and `ConfigValueError` and `ETLCompilationError` carry no chained exception, since a `msgspec` message may quote the value. `ETLRunner`, `ETLRunner.from_config` and `ETLExecutor` take `config_context=`; `PolarsStepRunner` and `SparkStepRunner` take `with_config(mapping)` for fake values in tests. ([#260](https://github.com/MassiveDataScope/loom-py/pull/260))

## [2.7.0](https://github.com/MassiveDataScope/loom-py/compare/v2.6.0...v2.7.0) (2026-09-24)


### ⚠ BREAKING CHANGES

* **prefect:** a placeholder counts from the run's scheduled start instead of the wall clock. `${today-1d}`, `${yesterday}` and `${now±N}` counted from `datetime.now()` inside the flow, so a queued run that started after midnight, or a retry the next day, processed another day than its slot's. `etl_flow`, `maintenance_flow` and `backfill_flow` (`start_from` included) and the run name now resolve against the run's scheduled start (`prefect.runtime.flow_run.scheduled_start_time`, read in UTC): the slot of a scheduled run, the same slot on every retry, the creation time of a manual run. A late run's `${now}` therefore covers up to its scheduled time, not up to the moment it started. Outside a flow run the wall clock still applies. The backfill finalize pass still pins `window_end` to the current chunk. ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))


### Features

* **prefect:** a deployment may run each time another one completes, inheriting some of its parameters. The per-flow YAML takes an optional `trigger` block: `after`, the upstream deployment as `<flow>/<deployment>` or, for a loom ETL whose flow and deployment share its name, that name; and `inherit_params`, a list of parameter names. The deployer registers it as a Prefect `DeploymentEventTrigger` on `prefect.flow-run.Completed` whose related resources must include both that flow and that deployment, since a deployment name is only unique within its flow. Each inherited parameter is rendered, as text, from the completed run's stored parameters, which loom records resolved, so `${today-1d}` upstream reaches the downstream run as the concrete date. Only fields declared exactly `str`, `date` or `datetime` can be inherited (a null would render as `"None"`), and each must be stored on the upstream run, that is declared under its YAML `params` or submitted: a value it only took from a signature default renders as empty text, which a `str` field takes as `""` and a `date` field fails to decode. Every other parameter takes the deployment's default, and a placeholder among them resolves against the downstream run's creation time. The block is decoded strictly (an unknown key, a wrong type or an `after` with spaces around either part is refused) when the flow is built and, for YAML declarations, as a `ConfigError` before any deployment is registered. A trigger coexists with `schedule`, in which case the ETL runs on both. If the upstream run failed to record its parameters, the downstream run inherits the placeholder text and resolves it against its own creation time. Without `trigger` the deployment is registered exactly as before. ([#259](https://github.com/MassiveDataScope/loom-py/pull/259))
* **prefect:** the run records the parameters it resolved. Prefect stored and showed the placeholder text, so nothing told which days a run processed. After decoding, the flow updates its own run: the parameters the API stored for it, with each placeholder replaced by its value (dates and datetimes in ISO 8601, a backfill's `start_from` included); nothing is added. The UI shows the concrete window, a run resubmitted from the UI ("Retry") or copied reproduces it, and an automation reading `flow_run.parameters` gets dates. A run that stores no placeholder makes no call, so a resubmitted run makes none. A retry inside the same process (`retries`) still holds the placeholders it started with and repeats the call with the same values, which is harmless. The update is one attempt with a 10-second timeout; if it fails, the flow logs it at `ERROR` in the run's logs and goes on. ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))


### Bug Fixes

* **prefect:** resuming from the manifest now works for placeholder parameters. The correlation id was computed from the resolved value, so with `${now}` it carried the seconds of the clock and a retry never found the manifest of the attempt before it; anchored, every attempt of a run computes the same id. The id is now also computed from the decoded parameters rather than the submitted ones, so a value and its recorded ISO string key the same manifest. Two ids change: a `date` field submitted as an ISO string (`"2026-09-21"` now keys `20260921T000000`, as the `date` itself always did), and a `correlation_field` typed as a plain `Enum`, which now keys the member's sanitised name (`Color_RED`) instead of its submitted value (`red`); a `StrEnum` renders as its value and keeps its id. Do not upgrade across a run you intend to resume from its manifest. ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))

## [2.6.0](https://github.com/MassiveDataScope/loom-py/compare/v2.5.0...v2.6.0) (2026-09-23)


### Features

* **ai:** `provider: typesafe` binds TypeSafe's Jev, a decision model that fills a typed output from the state it is given and never writes text, so a role whose answer is a choice or a verdict can run on it. Extra `ai-typesafe` (pydantic-ai 2.45 or later); `credentials_ref` names the variable holding the API key, `endpoint` overrides the base URL. pydantic-ai fills a TypeSafe output by tool alone, so a binding pinning `output_mode: native` fails start-up with the new `OUTPUT_MODE_UNSUPPORTED`, instead of being refused by the model on every request. ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **core:** `loom.core.plugins.optional.import_optional` is the one way loom loads a module that needs an optional extra: the island imports its SDK at the top, the selector loads the island by name, and the island's `ImportError` becomes a `MissingExtraError` naming the extra. The rule is written in `docs/architecture/clean-architecture.md`. ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **ai:** each pydantic-ai provider is an island under `loom.ai.engines.pydantic_ai.providers` (`bedrock`, `openai`, `anthropic`, `gateway`, `typesafe`), and each optional extra of the engine one under `loom.ai.engines.pydantic_ai.extras` (`mcp`, `a2a`, `skills`, `handlebars`): the one module importing its SDK. `_models.py` keeps the binding table and loads the island through `require_provider_sdk`, now a reading of `import_optional`; the MCP toolset, the A2A client, the skills capability and the templating check load theirs the same way. No behaviour change: `PROVIDER_UNKNOWN`, `PROVIDER_NOT_INSTALLED`, `PROVIDER_SETTING_MISSING` and `TEMPLATE_EXTRA_MISSING` fire exactly as before. ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **core:** boto3 is an island too, `loom.core.config._boto3`: the SSM and Secrets Manager resolvers load it on first use and fail with `ConfigError` naming `config-ssm` when it is absent, instead of a module-level `None` sentinel checked later. `aiocache` and `prometheus-client` are required dependencies, so `CacheGateway` and `ObservabilityRuntime` import them at the top like any other, dropping an `importlib.import_module("aiocache")` and a `None` sentinel that guarded nothing. Tests that stood in for an absent or stubbed SDK now go through `tests/helpers/extras.py`. ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **ai:** `AgentAnswer`, `AgentResult` and the `final` event carry `provider_details`: what the provider reported about the final answer beyond the answer itself, verbatim — Jev's confidence and probabilities per field, another provider's finish reason — or `None`. In process only: the `/run` body and the `final` frame keep their four keys, as `messages` taught them to. ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))


### Bug Fixes

* **etl:** `storage.temp.storage_options` reaches the checkpoint write. A pipeline declaring `aws_server_side_encryption` / `aws_sse_kms_key_id` / `aws_sse_bucket_key_enabled` for its temporaries wrote them with the bucket default encryption and said nothing: the filter guarding the fsspec cleanup returned an empty mapping unless an `endpoint_url` was set, and forwarded only endpoint and credentials when it was. The encryption options now survive that filter with or without an endpoint, in either spelling (lowercase or uppercase), and reach both halves of the atomic write — the `sink_ipc` through object_store under their own names, and the rename, a server-side copy, as `s3_additional_kwargs` botocore parameters. The read path is untouched, decryption being server-side. Any other key of the delta-rs mapping is still dropped, now logged at debug; the Spark checkpoint backend cannot take them at all (it reads SSE from Hadoop's S3A conf) and logs a warning when encryption is declared. The declared mapping is parsed once, so the two halves never disagree: `aws_sse_bucket_key_enabled: "false"` (or `"yes"`, `"on"`, `"1"`) yields the same flag on either side. ([#257](https://github.com/MassiveDataScope/loom-py/pull/257))

## [2.5.0](https://github.com/MassiveDataScope/loom-py/compare/v2.4.0...v2.5.0) (2026-09-23)


### Features

* **core:** a memory cache alias can be bounded. `cache: max_size` (entries) and the new `cache: max_bytes` (stored payload bytes) serve every `aiocache.SimpleMemoryCache` alias through `loom.core.cache.memory.BoundedMemoryCache`, which evicts least-recently-used entries past either bound. Before, `max_size` failed at boot (aiocache's class does not accept it) and a memory alias grew without limit. Redis and the other server backends are unaffected. ([#256](https://github.com/MassiveDataScope/loom-py/pull/256))

## [2.4.0](https://github.com/MassiveDataScope/loom-py/compare/v2.3.1...v2.4.0) (2026-09-21)


### Features

* **ai:** an application may drive pydantic-ai itself when loom's surface does not reach ([#253](https://github.com/MassiveDataScope/loom-py/pull/253))

## [2.3.1](https://github.com/MassiveDataScope/loom-py/compare/v2.3.0...v2.3.1) (2026-09-19)


### Bug Fixes

* **ai:** a model binding may ask for whole answers instead of streamed ones ([#251](https://github.com/MassiveDataScope/loom-py/pull/251))

## [2.3.0](https://github.com/MassiveDataScope/loom-py/compare/v2.2.1...v2.3.0) (2026-09-18)


### Features

* **ai:** a prompt may carry attachments, so an agent can read an image ([#250](https://github.com/MassiveDataScope/loom-py/pull/250))

## [2.2.1](https://github.com/MassiveDataScope/loom-py/compare/v2.2.0...v2.2.1) (2026-09-17)


### Bug Fixes

* **ai:** an MCP session that dies after it opened no longer fails every later call until the worker restarts. The worker holds one session per server for its whole life, and that holder kept the dead client from ever being re-entered: after a transport error under an in-flight call, a redeploy of the server or a stdio child that exited, each call through `Mcp()` failed in a millisecond while the health probe answered `ok`. `_ToolsetSession` now treats an exception out of a call's round trip as the transport failing: that call is raised as it is and never repeated, and the next call opens a new session first, once even under concurrency. A renewal that cannot connect raises and is tried again by the following call. An agent's own `mcp` capability does not recover yet; see "A session that died after it opened is replaced by the next call" in `docs/ai/mcp.md`. ([#249](https://github.com/MassiveDataScope/loom-py/pull/249))

## [2.2.0](https://github.com/MassiveDataScope/loom-py/compare/v2.1.4...v2.2.0) (2026-09-16)


### ⚠ BREAKING CHANGES

* **core:** the miss path of a cached `@cache_query`/`@cache_call` read, `McpHandle.call` and `CacheGateway.get_value`/`multi_get_values` now raise `BoundaryValidationError` — a `ValueError` — on a stale or malformed cached payload or MCP result, instead of `msgspec.ValidationError` or `pydantic.ValidationError` directly; an `except ValueError` keeps catching it. A `@cache_query` argument that is a pydantic instance now contributes its builtins rendering to the cache key rather than the instance's own `repr`, a one-time key change. ([#247](https://github.com/MassiveDataScope/loom-py/pull/247))
* **ai:** `CompiledOutput.decoder` and `StateShape.decoder` are gone, replaced by `loom_type: LoomType` (`LoomType | None` on `StateShape`); a reader of either field must move to `loom_type.type` / `.decode_json()` / `.to_builtins()`. `AgentRuntime.output_type(name) -> LoomType` is added next to `state_shape(name)`. A pydantic `output.type_ref` is now validated by pydantic-ai itself, not by loom, and a rejected answer retries within `policies.retries` instead of failing the run on the first attempt; a `msgspec.Struct` output is unchanged (strict decode, fail fast). The root `title` is dropped from a pydantic output's `CompiledOutput.schema`, to match the untitled document a Struct output always produced. Three residuals, documented rather than closed: `bytes` needs `ser_json_bytes`/`val_json_bytes = "base64"` set on the pydantic model to reach parity with msgspec's default base64 rendering, strictness is still checked on the root type only, for either library, and an artefact that declares both a pydantic `type_ref` output and `output_check` serialises an accepted answer twice per attempt — once for the check's own builtins projection, once for the wire — accepted rather than optimised away. ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **rest:** a JSON object body that fails `Command` validation now answers `422 boundary_validation` with a `violations` list (`{field, message}` pairs, `field` being the wire name the client sent, the same shape `rule_violations` already uses) instead of a generic `500`; malformed JSON and a non-object body are unchanged. `Command.from_payload` now raises `BoundaryValidationError` — a `ValueError` — instead of `msgspec.ValidationError`. The root `title` is dropped on pydantic OpenAPI schemas for request bodies and responses alike, matching the untitled document a Struct always produced. ([#248](https://github.com/MassiveDataScope/loom-py/pull/248))


### Features

* **core:** `loom.core.model` (module `_loom_type`) is the one module that decides whether a boundary type is a `msgspec.Struct` or a strict `pydantic.BaseModel`. `loom_type(symbol)` resolves an authored symbol by `issubclass`, `msgspec_type(annotation)` wraps a compiler-generated annotation, and both return a `LoomType` (`type`, `schema()`, `decode_json()`, `to_builtins()`). Strictness (`forbid_unknown_fields=True` or `model_config["extra"] == "forbid"`) is required and checked once, in the factory, for either library, raising `UnsupportedBoundaryType`; a decode or validation failure raises `BoundaryValidationError`. `pydantic` stays optional: the module gates on `sys.modules` and imports it locally, so a process that never declares a pydantic type never loads it. ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **core:** `LoomType` gains `from_builtins(payload)`, the entry point for a value that already arrived as Python builtins — a cache hit, an MCP tool result — rather than as raw JSON. `CachedRepository`, `CacheGateway.get_value`/`multi_get_values`, `@cache_call`/`@cache_query` and `McpHandle.call(expect=...)` accept a strict `pydantic.BaseModel` next to a `msgspec.Struct`; an annotation mixing both libraries is rejected. ([#247](https://github.com/MassiveDataScope/loom-py/pull/247))
* **ai:** `output.type_ref` and `deps_type` accept a strict `pydantic.BaseModel` (`model_config["extra"] == "forbid"`) wherever they accept a `msgspec.Struct`. A pydantic output is handed to pydantic-ai as its own `output_type`, so pydantic-ai builds its schema, validates the answer with its own coercion, feeds a rejection back to the model and retries within `policies.retries`, unlike a Struct output, which loom keeps decoding strictly and failing fast on the first rejection. Whichever library produced the answer, the hook payload, `/agents/{name}/run`, the SSE `final` frame and the A2A output artifact all carry it as plain JSON builtins, built from the plan's `LoomType`. ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **rest:** a strict `pydantic.BaseModel` result, a `list` of them or an envelope holding one now renders directly on a REST route, through `MsgspecJSONResponse`'s `enc_hook`, and documents in OpenAPI (`_safe_pydantic_schema`) through the same `LoomType` the cache and MCP boundaries already use; `LoomRestAdapter`'s Struct projection goes through it too. ([#248](https://github.com/MassiveDataScope/loom-py/pull/248))

## [2.1.4](https://github.com/MassiveDataScope/loom-py/compare/v2.1.3...v2.1.4) (2026-09-14)


### Bug Fixes

* **etl:** `IntoHistory(..., mode="snapshot")` no longer reopens a row on every run when a tracked column is null. Classification joined existing and incoming rows on `keys + track`, and a plain equi-join never matches two nulls (SQL semantics): an entity whose tracked value was null looked "changed" forever, closed its open version and opened an identical one on every write, stamping `valid_to` each time even though nothing changed. The same null-mismatch broke `overwrite` — the refreshed value silently never landed on the open row. The Polars and Spark join now treat two nulls as equal (`nulls_equal` on Polars, `eqNullSafe` on Spark) for both the SNAPSHOT classification joins and the overwrite join; LOG mode was already null-safe and is unaffected. The `etl-polars` extra now requires `polars>=1.24`, the release that named that join option `nulls_equal`. ([#245](https://github.com/MassiveDataScope/loom-py/pull/245))

## [2.1.3](https://github.com/MassiveDataScope/loom-py/compare/v2.1.2...v2.1.3) (2026-09-14)


### ⚠ BREAKING CHANGES

* **etl:** the reader registry is gone. Nothing registered a per-kind reader: the Mongo, ClickHouse and DynamoDB readers are built from configuration and injected into the Polars reader, so the registry wrapped one reader and forwarded to it. `PolarsProvider.create_backends` now returns that reader directly, as the Spark provider already did. The executor's own `StreamingSourceReader` check consequently inspects the reader instead of the wrapper, which satisfied the protocol whatever it wrapped, and a step that asks for a streaming read its reader cannot serve is now refused by that check, naming the reader.


### Bug Fixes

* **core:** a model with a relation or projection field imports again on Python 3.12.4 and later when its module uses `from __future__ import annotations`. It failed with `TypeError: ForwardRef._evaluate() missing 1 required keyword-only argument: 'recursive_guard'`, because the string annotation went through a private `typing` API whose signature changed; it is now evaluated with `typing.get_type_hints`. ([#244](https://github.com/MassiveDataScope/loom-py/pull/244))
* **core:** a model keeps its fields on Python 3.14. Class annotations are lazy there, so the model metaclass found no `__annotations__` in the class body and replaced them with an empty mapping: the struct had no fields and `compile_model` failed with `could not assemble any primary key columns`. The metaclass now evaluates them with `annotationlib` when the class is created, so an undefined name still fails at import; the model class carries the evaluated `__annotations__` and no `__annotate__` function. ([#244](https://github.com/MassiveDataScope/loom-py/pull/244))
* **etl:** the writer registry names the `TargetWriter` protocol instead of `Any`. That surfaced `ClickHouseTargetWriter.write` declaring a narrower spec type than the protocol it is dispatched through; it now accepts the protocol's type and refuses a spec of another kind with a `TypeError`, which the registry's dispatch by kind already made unreachable.

## [2.1.2](https://github.com/MassiveDataScope/loom-py/compare/v2.1.1...v2.1.2) (2026-09-11)


### Bug Fixes

* **prefect:** a correlation id renders its datetime's UTC instant instead of its wall clock. `strftime` printed the local reading and dropped the offset, so `2026-06-03T00:00+02:00` and `2026-06-03T00:00Z` — two instants two hours apart — produced the same id, and therefore the same manifest store key: the second run opened the first one's manifest and could treat processes it never ran as done. A naive value still means UTC and is unaffected by the machine's zone. The id of a run whose `correlation_field` carries a non-UTC offset changes (`2026-06-03T00:00+02:00` now keys `20260602T220000`), so do not upgrade across a run you intend to resume from its manifest. ([#238](https://github.com/MassiveDataScope/loom-py/pull/238))

## [2.1.1](https://github.com/MassiveDataScope/loom-py/compare/v2.1.0...v2.1.1) (2026-09-11)


### Bug Fixes

* **prefect:** `backfill_flow` resumes from a `start_from` submitted as a string. A flow's run parameters are not validated against its signature (`validate_parameters=False`), so `start_from` reached the chunk algebra exactly as the Prefect API delivered it and an ISO string failed the run with `AttributeError: 'str' object has no attribute 'tzinfo'`. It now goes through the same placeholder resolution and datetime coercion as every other parameter: a `datetime`, a `date`, an ISO string (naive read as UTC, offset-bearing keeping its instant) or a placeholder. A value that resolves to none of those raises `ValueError` naming the parameter instead of `AttributeError`. ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))
* **prefect:** a `${today}` placeholder reaches a parameter declared `datetime`, read as its midnight in UTC. It used to fail the run with `ValidationError: Expected datetime, got date`, because the placeholder resolves to a `date` and only `date`-declared parameters accepted one. Applies to `etl_flow`, `maintenance_flow` and `backfill_flow` alike. A parameter declared `date` still receives a `date`. ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))
* **prefect:** a `datetime` parameter submitted as an offset-bearing ISO string is parsed into a `datetime` before the flow decodes its parameters, where the string used to travel on unparsed. Two consequences, both in `etl_flow` as well as `backfill_flow`. A string that Python's ISO parser accepts but msgspec rejects — an offset carrying seconds, say — now decodes instead of failing the run. And a flow whose `correlation_field` is such a parameter gets a different correlation id: the compact `20260603T000000` form the naive-string path already produced, instead of the raw string. Since the correlation id keys the manifest store, do not upgrade across a run you intend to resume from its manifest — start it again instead. ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))

## [2.1.0](https://github.com/MassiveDataScope/loom-py/compare/v2.0.0...v2.1.0) (2026-09-11)


### Features

* **ai:** an `on_output` hook receives the run's tool traffic. `messages` used to be `None` unless the run carried a conversation, so a hook could compose only from the answer; it now carries the run's serialised messages either way, bounded by `policies.max_history_bytes` — over that bound the hook receives `None` and the run logs the artifact, the measured size and the bound. ([#235](https://github.com/MassiveDataScope/loom-py/pull/235))
* **ai:** `policies.retries` states both axes it governs wherever an author reads it — the field's docstring and the published JSON Schema description. It retries a failed tool call and an answer `output_check` rejects inside one run, always; it retries a failed provider call across runs only when the plan holds no capability. The number itself is unchanged. ([#235](https://github.com/MassiveDataScope/loom-py/pull/235))

## [2.0.0](https://github.com/MassiveDataScope/loom-py/compare/v1.19.0...v2.0.0) (2026-09-11)


### ⚠ BREAKING CHANGES

* **ai:** `instructions` and `description` no longer travel through `AgentSpec.instructions`/`AgentSpec.description`. Those fields compile any string containing `{{` into a Handlebars template and render it against the agent's whole dependency bundle — the caller's identity, the application container and the bound invoker included. An artifact whose prose happened to contain `{{` used to fail every request once the templating extra was installed (`PydanticSchemaGenerationError` from the engine's own render path), or, for `description`, could render a real leak — the caller's subject on the `gen_ai.agent.description` span attribute. Both are closed by the same change: `instructions` and `description` reach `Agent.from_spec` as keywords instead, and a literal `{{` in either one now reaches the model and the span **verbatim**, exactly as authored. This is the one place an operator can observe a change in the text a model receives — see `docs/ai/artifacts.md#instructions--a-literal-string-or-named-blocks`. ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** an agent may declare a state shape a caller supplies per invocation (`deps_type` or `deps_schema`), rendered into templated instruction blocks. New request field `state` on `/run` and `/stream`; new configuration field `ai.max_state_bytes`. `DepsFactory.build` (`loom.ai.abc`) gains a third, optional parameter, `state: Mapping[str, Any] | None = None`, passed only when an artifact declares a shape — any third-party implementation that never declares one keeps working unchanged, so the break is theoretical rather than effective; no implementors outside this tree's own production implementer (`loom.rest.fastapi.auto._AgentDepsFactory`) and its test doubles (`loom.testing.runner`) are known. Filed as a minor per OD-2. This parameter addition is itself a signature change to a published Protocol, so it is recorded here alongside the release-pipeline gap tracked in #222: the pipeline computes the version bump from the branch prefix, not from a commit's `!` marker, so a real contract break can ship as a minor without the marker forcing a major — as it did for v1.17.0. See `docs/ai/artifacts.md#the-artifacts-state--deps_type-and-deps_schema`. ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** a stateful artifact (`deps_type` or `deps_schema` declared) cannot be published over A2A; a deployment listing one in `ai.a2a.expose` fails start-up naming both the artifact and the conflict. See `docs/ai/artifacts.md#the-artifacts-state--deps_type-and-deps_schema`. ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))


### Features

* **ai:** `instructions` accepts a non-empty sequence of named blocks, each literal or explicitly templated (`template: handlebars`), alongside the string form it already accepted. A block's `{{` is never inferred as a template: `template:` opts in explicitly, or the text reaches the model unchanged. See `docs/ai/artifacts.md#instructions--a-literal-string-or-named-blocks`. ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** an artefact may declare `output_check`, a `module:Symbol` reference to an `OutputCheck` — aliased publicly as `loom.ai.OutputCheck` (`Callable[[Mapping[str, Any]], str | None]`) — a pure, synchronous predicate over the mapping the engine parsed from the model's answer. `None` accepts the answer; a non-empty string is the text the model must read to correct itself, driving a real retry inside the engine's own run, bounded by `policies.retries`. It is a predicate, not a transformer: a mapping the check builds and returns is discarded, never substituted for the answer, which loom always decodes independently from the model's own bytes. Declaring `output_check` changes how a run streams: loom withholds the answer's deltas until they pass the check, then emits them, instead of relaying them token by token as an artifact with no check does — the trade-off is no partial text on the wire until the check accepts, in exchange for never streaming an answer the check goes on to reject. See `docs/ai/artifacts.md#output_check--demanding-the-shape-of-the-answer`. ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))

## [1.19.0](https://github.com/MassiveDataScope/loom-py/compare/v1.18.1...v1.19.0) (2026-09-10)


### ⚠ BREAKING CHANGES

* **ai:** the MCP handshake deadline is now `ai.startup_timeout_ms` instead of the engine's own undocumented five seconds. Two consequences ship silently unless you read this: a server whose `initialize` takes between five seconds and `ai.startup_timeout_ms` now **succeeds** where it used to fail `MCP_SERVER_UNREACHABLE`; and the use-case path's MCP calls now obey the server's documented `timeout_ms` instead of the engine's 300-second default, which is a **tightening** for any such call that used to take between `timeout_ms` and 300 seconds. An agent's own MCP tool calls were never bound by that 300-second default: `policies.tool_timeout_ms` (default `20000` ms) already bounded them before this change, and still does, racing the server's `timeout_ms` on every call — see `docs/ai/mcp.md#the-handshake-deadline-vs-the-call-deadline` for which deadline wins and what each outcome does to the run. Neither `ai.startup_timeout_ms` nor the server's `timeout_ms` was ever configurable before this change. Under the SSE transport, a server declaring `headers_ref` or `auth` also has its `timeout_ms` reach `SSETransport.sse_read_timeout` — the deadline of its *idle event stream*, not of one call — so a stream that today survives 300 seconds of silence between events can be cut off at the shorter `timeout_ms` a deployment names for "one call"; raise `timeout_ms` for an SSE server whose stream legitimately idles longer than that. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** a run that hits the engine's own `request_limit` (every deployment has run with `request_limit=50` since this pillar shipped) now fails coded `USAGE_LIMIT_EXCEEDED` instead of `MAX_ITERATIONS_EXCEEDED`. The HTTP status is unchanged (`422`), so this does not show up as a status-code regression — only as a changed `code` field for a consumer that branches on it. `MAX_ITERATIONS_EXCEEDED` is now exclusively loom's own reason/act-iteration supervisor; the engine's request-count and every declared spend cap (`policies.max_usd` and friends) report `USAGE_LIMIT_EXCEEDED`. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** `AgentDescription.policies` is now typed `Mapping[str, int | float | str | None]`, widened from `Mapping[str, int]` to carry `max_usd` (as a JSON number, matching the published schema's `policies.max_usd` (`type: number`); this `float` projection is a wire-friendly approximation for display, not a lossless one — the engine always enforces the exact `Decimal` carried on `PolicySpec.max_usd`, never this projection) and `on_unpriced_spend` (a string) alongside the existing integer caps. A consumer typed against the old, narrower annotation will not type-check against the new one. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))


### Features

* **ai:** `policies.max_requests` is a new field with a default of `50`, but this is not a new bound: the engine has always substituted `request_limit=50` whenever loom passed no usage limits, so every run has always carried this cap. The field only makes the number visible and authorable — see `docs/ai/artifacts.md#policies--execution-limits`. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** `policies.max_usd` is a new, elastic cap: a run whose cost cannot be fully computed does not fail by default. `policies.on_unpriced_spend` (default `serve`) answers with the gap recorded in the run's own usage and in the engine's health instead of discarding an answer the provider already billed for. Declare `on_unpriced_spend: refuse` for fail-closed behaviour instead, coded `COST_NOT_MEASURABLE` rather than `USAGE_LIMIT_EXCEEDED` — the cap was never evaluated, not exceeded. A deployment with `max_usd` declared against an unpriceable model boots regardless of either setting; the start-up probe only logs a warning, because a per-run gap is what `on_unpriced_spend` governs. The `/run` and `/stream` endpoints report `COST_NOT_MEASURABLE` as HTTP `500` (not `503`: `503` is what meshes and gateways retry by default, and the provider call it reports on has already returned and already been billed, so loom never spends again on its own to retry it). See `docs/ai/artifacts.md#spend-caps`. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))


### Bug Fixes

* **ai:** `CostCalculationFailedWarning` (raised by `genai-prices` pricing an unexpected failure, distinct from its sibling `CostNotFoundWarning`) now classifies `COST_NOT_MEASURABLE`, same as its sibling — previously it fell through to the unclassified default, `PROVIDER_UNAVAILABLE`, which is retriable and would bill an already-priced-or-not response up to `policies.retries + 1` times. Both siblings subclass `Warning` directly, not `UserWarning`, so a deployment run under `-W error` (or pytest's `filterwarnings = error`) turns either one into an exception and, as a consequence, turns `policies.on_unpriced_spend: serve` into `refuse` no matter what the artifact declares — see "Spend caps" in `docs/ai/artifacts.md` for the mechanism and the remedy. ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))

## [1.18.1](https://github.com/MassiveDataScope/loom-py/compare/v1.18.0...v1.18.1) (2026-09-10)


### Bug Fixes

* **ai:** let a grant's calls run in parallel over its shared session ([#223](https://github.com/MassiveDataScope/loom-py/pull/223))

## [1.18.0](https://github.com/MassiveDataScope/loom-py/compare/v1.17.0...v1.18.0) (2026-09-10)


### Features

* **rest:** declare use-case endpoints in configuration ([#220](https://github.com/MassiveDataScope/loom-py/pull/220))
* **ai:** let a use case reach an MCP server it declares ([#221](https://github.com/MassiveDataScope/loom-py/pull/221))

## [1.17.0](https://github.com/MassiveDataScope/loom-py/compare/v1.16.1...v1.17.0) (2026-09-09)


### ⚠ BREAKING CHANGES

* **ai:** let a use case run a declared agent as one typed step. McpSession changed both its methods in v1.17. list_tools returns tool descriptors instead of names so a caller can see which tools publish an output schema, and call_tool returns a result carrying the server's own failure flag instead of folding a failure into a successful-looking return. A third-party session implementing this protocol updates both methods. ([#219](https://github.com/MassiveDataScope/loom-py/pull/219))

## [1.16.1](https://github.com/MassiveDataScope/loom-py/compare/v1.16.0...v1.16.1) (2026-09-09)


### Bug Fixes

* **sql:** bind a use case's query roles to the verified caller ([#215](https://github.com/MassiveDataScope/loom-py/pull/215))

## [1.16.0](https://github.com/MassiveDataScope/loom-py/compare/v1.15.0...v1.16.0) (2026-09-09)


### Features

* **ai:** continue a conversation over A2A through the message contextId ([#209](https://github.com/MassiveDataScope/loom-py/pull/209))
* **cache:** read the cache section at boot and wrap the repositories that ask for it ([#210](https://github.com/MassiveDataScope/loom-py/pull/210))
* **cache:** cache any coroutine, not only a repository read ([#211](https://github.com/MassiveDataScope/loom-py/pull/211))


### Bug Fixes

* **cache:** keep an argument's type in the cache_call key ([#213](https://github.com/MassiveDataScope/loom-py/pull/213))

## [1.15.0](https://github.com/MassiveDataScope/loom-py/compare/v1.14.0...v1.15.0) (2026-09-07)


### Features

* **ai:** bound the loaded conversation and name a loader timeout ([#205](https://github.com/MassiveDataScope/loom-py/pull/205))
* **cache:** invalidate per row, not per entity ([#206](https://github.com/MassiveDataScope/loom-py/pull/206))
* **ai:** give kind: python toolsets a context and parameters ([#208](https://github.com/MassiveDataScope/loom-py/pull/208))


### Performance Improvements

* **cache:** bump generation counters concurrently, not one round trip at a time ([#207](https://github.com/MassiveDataScope/loom-py/pull/207))

## [1.14.0](https://github.com/MassiveDataScope/loom-py/compare/v1.13.0...v1.14.0) (2026-09-07)


### Features

* **ai:** conversation memory through an artifact-declared loader use case ([#203](https://github.com/MassiveDataScope/loom-py/pull/203))
* **cache:** publish invalidations after the commit, never before ([#204](https://github.com/MassiveDataScope/loom-py/pull/204))

## [1.13.0](https://github.com/MassiveDataScope/loom-py/compare/v1.12.0...v1.13.0) (2026-09-07)


### Features

* **ai:** propagate every usage counter the engine reports, including on failure ([#202](https://github.com/MassiveDataScope/loom-py/pull/202))


### Bug Fixes

* **ai:** one MCP connection per server per worker, not one per agent ([#201](https://github.com/MassiveDataScope/loom-py/pull/201))

## [1.12.0](https://github.com/MassiveDataScope/loom-py/compare/v1.11.0...v1.12.0) (2026-09-07)


### Bug Fixes

* **cache:** a cached read returns its declared type on every call ([#200](https://github.com/MassiveDataScope/loom-py/pull/200))

## [1.11.0](https://github.com/MassiveDataScope/loom-py/compare/v1.10.0...v1.11.0) (2026-09-07)


### Features

* **persistence:** backend plugins, capability gate, bulk create, cursor contract and /health ([#186](https://github.com/MassiveDataScope/loom-py/pull/186))
* **persistence:** MongoDB backend with query compiler, transactions and contract suite ([#190](https://github.com/MassiveDataScope/loom-py/pull/190))
* **engine:** the executor owns the execution lifecycle ([#192](https://github.com/MassiveDataScope/loom-py/pull/192))
* **cache:** jittered TTLs and in-process single-flight on cached reads ([#199](https://github.com/MassiveDataScope/loom-py/pull/199))


### Bug Fixes

* **streaming:** wait for a topic to appear in cluster metadata ([#185](https://github.com/MassiveDataScope/loom-py/pull/185))
* **etl:** refuse an unpartitioned table on the streaming replace path too ([#189](https://github.com/MassiveDataScope/loom-py/pull/189))


### Performance Improvements

* **testing:** replay a Delta log snapshot in one task for test sessions. `SparkTestSession` changes the default from Delta’s 50 snapshot partitions to `snapshot_partitions=1`. Callers can override it. ([#184](https://github.com/MassiveDataScope/loom-py/pull/184))
* **cache:** refill a warm list index with one query, not one per entity ([#196](https://github.com/MassiveDataScope/loom-py/pull/196))

## [1.10.0](https://github.com/MassiveDataScope/loom-py/compare/v1.9.3...v1.10.0) (2026-09-06)


### Features

* **prefect:** validate job variables at read time and export FlowSettings ([#179](https://github.com/MassiveDataScope/loom-py/pull/179))
* **prefect:** deploy ETLs to Prefect from YAML declarations ([#178](https://github.com/MassiveDataScope/loom-py/pull/178))
* **config:** resolvers on every factory with AWS defaults ([#177](https://github.com/MassiveDataScope/loom-py/pull/177))
* **config:** compose configuration across local and cloud files ([#168](https://github.com/MassiveDataScope/loom-py/pull/168))
* **ai:** Add the `native` capability for tools run by the model provider ([#164](https://github.com/MassiveDataScope/loom-py/pull/164))
* **ai:** Accept MCP servers over stdio in the deployment configuration ([#163](https://github.com/MassiveDataScope/loom-py/pull/163))


### Bug Fixes

* **streaming:** derive every branch index from one place ([#174](https://github.com/MassiveDataScope/loom-py/pull/174))
* **streaming:** Allow a sink node to be used without a cast ([#165](https://github.com/MassiveDataScope/loom-py/pull/165))
* **extras:** Install only each extra’s required dependencies and allow an empty project to start ([#162](https://github.com/MassiveDataScope/loom-py/pull/162))


### Performance Improvements

* **prometheus:** cache instruments once for every metric owner ([#170](https://github.com/MassiveDataScope/loom-py/pull/170))

## [1.9.3](https://github.com/MassiveDataScope/loom-py/compare/v1.9.2...v1.9.3) (2026-09-04)

## [1.9.2](https://github.com/MassiveDataScope/loom-py/compare/v1.9.1...v1.9.2) (2026-09-04)


### Bug Fixes

* **ai:** make outbound auth work for MCP and let a grant boot offline ([#157](https://github.com/MassiveDataScope/loom-py/pull/157)) ([3b32161](https://github.com/MassiveDataScope/loom-py/commit/3b32161dfcfe12fe25fe05ff7ccb4d6a71a6b64a))

## [1.9.1](https://github.com/MassiveDataScope/loom-py/compare/v1.9.0...v1.9.1) (2026-09-04)


### Features

* **rest:** let an application whose only content is agents boot. Reported from downstream: an app whose manifest declares only AGENTS failed six times in a row on `create_app`, each message naming a symptom rather than the cause ("no module named 'sqlalchemy'", "No UseCase classes discovered.", "the greenlet library is required..."). `persistence.backend: none`: no unit of work, no repositories, no model compilation, `database:` ignored. `sqlalchemy` stays the default and its no-models error now names the way out. `create_app` imports the SQLAlchemy backend lazily, inside the wiring that needs it, so the `sqlalchemy` extra is no longer required to import it. One discovery guard instead of three: an app fails only when it has no use case, no interface and no agent, and every discovery error now names `app.discovery.mode: manifest` and `AGENTS`. `ai.models.<role>.output_mode: tool | native` pins the structured-output mode a deployment needs; absent keeps the engine's own resolution. The AWS resolvers log and report the key as written, never the `%VAR%` expanded path, and split dot-notation before expanding so an environment value can never introduce a JSON separator or reach an error message. Fetch errors carry the AWS error code instead of the client's message. ([#155](https://github.com/MassiveDataScope/loom-py/pull/155)) ([587affc](https://github.com/MassiveDataScope/loom-py/commit/587affcfbf46301ccd3e02a5edeb34e63b460628))

## [1.9.0](https://github.com/MassiveDataScope/loom-py/compare/v1.8.1...v1.9.0) (2026-09-04)


### Features

* **ai:** run a deployment use case on every completed agent run (on_output). An agent artifact may declare `on_output: {usecase: <key>}`. The runtime then executes that use case exactly once per run that completes with a validated output, as the caller, through the normal use-case path (executor, rules, unit of work), with a command carrying the output under `output` plus runtime context (interaction_id, conversation_id, subject, mechanism, agent, provider, model). The use case's return value comes back as `hook_result`; a failing hook fails the run with HOOK_FAILED (500), an authorization denial with UNAUTHORIZED (403); the model never sees the hook. Every admitted run now carries an `interaction_id` on its result, its SSE `final`/`error` frame and its HTTP error body, and the request accepts an opaque `conversation_id` (1..128) propagated verbatim to the hook. Compile-time refusals: unknown use case, unsatisfiable Input, a use case that is both a `kind: usecase` grant and the hook, and a deps bundle whose invoker is missing or unbound (checked at start-up before any client opens). The hook is shielded from client disconnects and bounded by tool_timeout_ms; RuntimeExecutor now rolls back its unit of work on cancellation as well as on exceptions, and the SSE transport settles the frame task before closing the event generator. pyright now resolves imports against the project venv when invoked directly, so a globally installed dependency cannot shadow the pinned one. ([#154](https://github.com/MassiveDataScope/loom-py/pull/154)) ([22d9a89](https://github.com/MassiveDataScope/loom-py/commit/22d9a894c766d2414ee6607e990b6473dd5ebfe3))


### Bug Fixes

* **ai:** clear the SonarCloud findings of the on_output hook. The quality gate of #154 failed on a single reliability finding (S7497): the hook runner's `except asyncio.CancelledError` turned an internal cancellation into `RuntimeError` instead of re-raising. Wait on the hook task with `asyncio.wait` instead of `asyncio.shield`, which returns once the task ends, cancelled included; the consumer's cancellation is then the only `CancelledError` reaching the handler, always re-raised, and the internal cancel is detected after the wait. `_consumer_cancelled` and its `cancelling()` probe go away. `_settle` bounds its wait with `asyncio.timeout` (S7483). ([#154](https://github.com/MassiveDataScope/loom-py/pull/154)) ([22d9a89](https://github.com/MassiveDataScope/loom-py/commit/22d9a894c766d2414ee6607e990b6473dd5ebfe3))

## [1.8.1](https://github.com/MassiveDataScope/loom-py/compare/v1.8.0...v1.8.1) (2026-09-03)

## [1.8.0](https://github.com/MassiveDataScope/loom-py/compare/v1.7.1...v1.8.0) (2026-09-03)


### ⚠ BREAKING CHANGES

* **ai:** Rename the plugin entry-point group `loom.ai.mcp_auth` to `loom.ai.remote_auth` and the module `mcp_auth.py` to `remote_auth.py`. Plugins registered under the old group stop being discovered. Update entry-point declarations and imports. ([#147](https://github.com/MassiveDataScope/loom-py/pull/147))


### Features

* **ai:** Authenticate to remote A2A agents using `A2AAgentConfig.headers_ref`, which previously had no effect. The shared outbound registry serves A2A and MCP using `httpx.Auth` strategies (`bearer`, `oauth` and `static`). Credentials are scoped by transport, and the A2A card fetch carries the credentials on the first request. ([#147](https://github.com/MassiveDataScope/loom-py/pull/147))


### Bug Fixes

* **ai:** give a plugin the setting types its signature declares. Auth settings arrive as strings, because each passes the inline-credential refusal, which admits no spaces. A strategy declaring `timeout: int` got `"30"`, and one declaring `verify: bool` got `"false"` — which is truthy, so a deployment asking to turn verification off got it turned on. A setting whose parameter declares `str`, `int`, `float` or `bool` is now converted to it; a custom type or an unannotated parameter is passed exactly as before, so no existing strategy changes behaviour. ([#150](https://github.com/MassiveDataScope/loom-py/pull/150))

## [1.7.1](https://github.com/MassiveDataScope/loom-py/compare/v1.7.0...v1.7.1) (2026-09-02)


### Bug Fixes

* **streaming:** emit a terminal span for outbound topic writes. `TerminalReason.SINK_WRITE` has documented "written to a storage sink or an outbound topic" since 1.7.0, but the outbound half was never true: the Kafka sink partition had no observability runtime in reach, so a flow ending in `IntoTopic` produced a trace that stopped at its last node span. A message written to an outbound topic now emits one terminal span in its own trace, plus the same N+1 batch shape as the storage sink. Failed writes close failed and carry `terminal.failure_scope="batch"`, because the producer keeps one delivery error for a whole batch — without the marker a trace would claim that messages the broker acknowledged had failed. A batch diverted to a DLQ also closes failed: `send_batch_to_dlq` never flushes, so at span-close time the landing is unverified. The untraced path gained no branch: tracing is a wrapper returned only when bound, so a flow without observability runs exactly the code it ran before. Three of five death paths are now traced. Drop sinks and `Drain` still emit no terminal span. ([#143](https://github.com/MassiveDataScope/loom-py/pull/143))

## [1.7.0](https://github.com/MassiveDataScope/loom-py/compare/v1.6.0...v1.7.0) (2026-09-02)


### Features

* **ai:** pluggable MCP server authentication. Loom could only reach MCP servers with no authentication at all: the engine refused the `headers_ref` the rest of the stack already carried. A new entry-point group `loom.ai.mcp_auth` ships `bearer`, `oauth` and `static`, and anyone registers their own strategy from their own package. The contract is `httpx.Auth` itself, so any existing implementation works with no adapter. An unregistered strategy fails at compile time; every setting in the `auth` block is held to the same inline-credential refusal as `headers_ref`. ([#139](https://github.com/MassiveDataScope/loom-py/pull/139))
* **streaming:** trace a message from ingestion to death. A streaming message can now be followed under one trace id from the inbound Kafka header, through every node, to where it dies — written to a sink, converted to an error envelope, or dropped with no route. The trace id was already carried faithfully in the data and discarded at the span layer. Batch operations emit N+1 spans: a participation span in each message's own trace carrying `loom.batch_id`, plus one batch span linking back, with links added only for participations that actually recorded. Two limits are documented rather than hidden: batch spans are roots in their own trace, so a ratio sampler judges them independently and batch visibility is not guaranteed at low ratios; and `IntoTopic` sinks still end a message's trace at its last node span. ([#142](https://github.com/MassiveDataScope/loom-py/pull/142))

## [1.6.0](https://github.com/MassiveDataScope/loom-py/compare/v1.4.0...v1.6.0) (2026-09-02)


### ⚠ BREAKING CHANGES

* **observability:** open real OTel spans and delete the hand-rolled parenting. **Breaking change to trace shape.** Loom reconstructed spans after the fact from a two-call event stream, which structurally forbids `start_as_current_span`, so it hand-rolled parenting, span identity and trace-id derivation — and got all three wrong: nesting never happened, spans carried a fabricated parent that was never exported, and concurrent runs of the same scope collided. Spans now open through OTel and nest by context. `OtelLifecycleObserver`, `_SpanRegistry`, `PARENT_SCOPES`, `span_parent_key` and `_trace_parent_context` are removed with no shim. New public API: `ObservabilityRuntime.open_span` and `LoomSpan`, for spans whose lifetime is not lexically scoped (SSE streaming across `asend`). Migration: dashboards, alerts and sampling rules keyed on flat root spans will see nested trees. Under a host sampler, a non-sampled inbound request now drops loom spans, where the old code always forced them sampled. Parallel ETL groups remain flat for now. ([#138](https://github.com/MassiveDataScope/loom-py/pull/138))


### Features

* **ai:** engine-agnostic agent layer with multi-provider models and A2A ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))
* **observability:** declare opentelemetry-api and pin current tracing behaviour. `import loom.core.observability` failed on a core-only install: the SDK was imported at module scope but was in no core dependency. `opentelemetry-api` joins core dependencies and the SDK moves behind lazy guards. ([#136](https://github.com/MassiveDataScope/loom-py/pull/136))
* **core:** describe_app introspection with a data-driven contributor registry. `describe_app()` projects compiled application sections, and `describe_fastapi_app` reads the projection mounted by `create_app`. The agent projection includes its version, output schema, capabilities, policies and provenance while excluding instructions, credentials and resolved inference targets. ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))
* **ai:** allow plaintext on loopback, audibly. Accept HTTP on `localhost`, `127.0.0.0/8` and `::1` with a startup warning naming the component. Continue to refuse plaintext on other hosts, including private LAN addresses. ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))


### Bug Fixes

* **ai:** refuse an A2A `base_url` that is unsafe to publish. Validate the URL before putting it on the public capability card and redact userinfo and query parameters in errors. ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))

## [1.5.0](https://github.com/MassiveDataScope/loom-py/compare/v1.4.0...4b5047d826eae710eba6d16964a991afe2aa40e6) (2026-08-26)


### ⚠ BREAKING CHANGES

* **streaming:** partitioned Kafka source with group-offset delivery. Replaces the singleton SimplePollingSource (~10 msg/s ceiling, one worker) with KafkaPartitionedSource: one Bytewax input partition per Kafka partition, lazy assign-mode consumers (no group membership — the group is purely an offset store), real batching, and empty-poll backoff. Partition keys "{topic}:{index}" are the durable recovery-state contract. Delivery (at-least-once via the commit tracker, opt-in per the dual-mode spec) is hardened end to end, with every fix adversarially reviewed before commit: Gap-tolerant watermark: offsets are not contiguous (transactional control records, compaction); the watermark waits only for registered offsets. Coalesced commits: complete() never talks to Kafka; the source partition flushes once per cycle with asynchronous commits (librdkafka coalesces) and a synchronous final flush on close. Commit failures re-mark partitions dirty so the next flush retries. Commit floor: build_part always reads the committed group offset, seeds the watermark and suppresses commits strictly below it — recovery replays can never rewind the group; re-committing the floor stays idempotent and doubles as the retention keep-alive for idle partitions (commit_keepalive_ms, default 30 min, KIP-211 expiry). Start-offset precedence resume_state > committed > auto_offset_reset, with snapshot() seeded from the resolved position so empty epochs never overwrite a prior resume_state; loud warning when resume lags committed. committed() per-partition errors are startup failures, never silent fallbacks; compacted-topic tombstones are skipped (they decode to nothing and unregistered offsets are gaps, so commits never freeze). Every terminal path completes: unrouted-error drop sinks are now tracker-aware, and a terminal Fork without default under at_least_once is a compile error (FORK_UNMATCHED_UNROUTED). Fail-fast guard DELIVERY_KEYED_MULTIPROCESS: at_least_once + keyed nodes (CollectBatch) on a multi-process cluster is rejected at startup — keyed operators reroute records across processes where completions cannot reach the source tracker; the guard also covers run(runtime=...) overrides and allows single-address clusters. Consumption observability finally wired: the runner passes the ObservabilityRuntime through to every partition consumer. walk_process_nodes promoted to the public compiler API; KafkaPartitionedSource exported from loom.streaming.bytewax. 465 streaming unit tests (decode-parity contract included) green; mypy strict and ruff clean. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** Remove `KafkaCommitTracker.bind()` and its default committer. Use `attach_partition(topic, partition, committer, committed_offset)` and `flush_partition(topic, partition)` for per-partition commits. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** stop reporting a runtime rejection as a compilation error. _guard_keyed_multiprocess runs while the dataflow is assembled, where nothing is being compiled, yet it raised CompilationError — whose message literally reads "Compilation failed". The name sent the reader looking for a mistake in their flow definition when the flow is fine: what fails is pairing that plan with a multi-process runtime. RuntimeConfigurationError says that, and carries the same structured issues, so StreamingErrorCode.DELIVERY_KEYED_MULTIPROCESS and the streaming.runtime.addresses field pointer are unchanged. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))


### Features

* **streaming:** explicit delivery semantics config and assign-mode consumer client. Slice 1 of the partitioned-source plan (spec §4.1/§4.7, non-breaking dual mode): ConsumerSettings gains delivery ("at_least_once" | "at_most_once" | None), tri-state enable_auto_commit (deprecated alias, honored for 1.x), batch_size and poll_backoff_ms (fail-fast validated). effective_delivery() implements the legacy resolution so configs that set neither field behave exactly as before (regression-tested); to_confluent_config derives enable.auto.commit from it. New validate_delivery compiler pass emits DELIVERY_CONFLICT (with field=kafka.consumer.enable_auto_commit) when both fields are explicitly contradictory. Use `KafkaConsumerClient.unassigned()`, read `committed_offset()` and then call `assign_partition()` to pin the client to one `TopicPartition` without subscribing or joining a group. `consume_batch()` reads buffered records without blocking and validates per-message broker errors. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** delivery, scaling, and recovery guide. Documents the partitioned-source operating model (spec deliverable): explicit delivery semantics and the legacy resolution, the structural rules enforced under at_least_once (fork default, keyed multi-process restriction), the gap-tolerant coalesced commit model with retention keep-alive, the scaling rules (grow the Bytewax cluster, never free replicas; stable group_id), recovery precedence with the commit floor, and runtime tuning knobs. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** state what at-least-once requires and where batching stops. The guide promised at-least-once without saying what the guarantee rests on or where it stops, which is how the fan-out accounting gaps stayed invisible. Adds the rule every node and sink has to honour — one completion per record, after the write — and the contract custom sinks must implement. Adds the keyed-node constraint: batch stages distribute by key hash, a different split from the source's partition assignment, so batching across processes is rejected under at-least-once and scales with threads instead. The measured 2-process/3-partition split is included, since it is the evidence for both the supported case and the rejected one. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))


### Bug Fixes

* **streaming:** retry transient Kafka coordinator errors on offset ops. Consumer-group offset operations are answered by the group's coordinator, which is elected lazily, must load its __consumer_offsets partition, and moves on broker restart or partition reassignment. While that settles the broker answers NOT_COORDINATOR — a retriable protocol error. committed_offset() turned it into a hard KafkaCommitError with no retry, and build_part() calls it while constructing every partition, so a flow reading from a cluster whose coordinator was still settling died at startup with an opaque error. Reproduced against a virgin Apache Kafka cluster: attempt 1 raises NOT_COORDINATOR, attempt 2 succeeds. Redpanda never reproduces it, which is why the integration suite runs against both brokers. Adds with_coordinator_retry: bounded exponential backoff around a single coordinator round-trip, applied to committed_offset, commit and commit_offset. Zero cost on the happy path, and non-coordinator errors still fail on the first attempt rather than after a backoff. Classification uses an explicit code set, never KafkaError.retriable() — that flag reports whether librdkafka retries internally, a different question, and it is False for NOT_COORDINATOR. A unit test pins that distinction so the bug cannot silently return. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** release the Kafka consumer when the closing flush fails. _KafkaSourcePartition.close() flushed the final watermark and then closed the client. That flush is synchronous and re-raises by design — a broker rejecting the closing commit must not fail silently — so a broker that is down at shutdown skipped the close entirely, leaking the consumer along with its sockets and group state. A try/finally keeps both properties: the error still surfaces, the client is always released. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** make the commit-port narrowing true on every path. Third-party review found the previous commit's claim was only half kept: the tracker still travelled as `Any` through build_dataflow_with_shutdown, the duck-typed binder, _BuildContext and the four scope helpers, and the two functions sink threads actually call (_drop_and_commit, _register_broadcast_fanout) took `tracker: Any`. A protocol declared at one end of an `Any` pipeline checks nothing, so the single-writer rule was still prose. Types are now CommitCompletionPort end to end. mypy --strict passes, which is the point: the claim is verified rather than asserted. Also from the same review: _message_to_send was dead — a two-line wrapper around _message_to_send_with_policy(message, None) with no references anywhere. The exact species of leftover this cleanup was about; it was simply missed. RuntimeConfigurationError was documented as raised by StreamingRunner but exported from nowhere, so callers could not catch it without importing a private module — as the branch's own test was doing. It is now in loom.streaming.bytewax.__all__ and the test imports it publicly. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** account for real fan-out so at-least-once holds. Third-party review found the delivery guarantee did not survive contact with the DSL's own fan-out nodes. Every node that changes the record count shares one hazard: all outputs carry the same source offset and each completes it at its terminal, while the tracker expects exactly one completion per record. Five ways that broke, all silent: Expand / BatchExpand / Explode never forked. The first of N outputs released the offset while N-1 were still in flight, so a crash lost them for good, and a record that produced nothing was never completed at all — that partition stopped committing forever. ExpandRoutes forked by the number of declared routes and completed by the number of rows produced. The two are unrelated: fewer rows than routes froze the partition, more rows than routes released the offset early. A Broadcast branch with no terminal sink was discarded silently, leaving the fork that created it outstanding forever. Unrouted *error* branches already fell back to a drop sink for exactly this reason; branches now do too. WithAsync completed the record at its inline sink and then returned it into the stream, releasing an offset still in flight. Its synchronous sibling never completed — the asymmetry was the tell. A sink that could not receive the tracker was skipped without a word, which is the default outcome for any sink a user registers themselves. It is now a RuntimeConfigurationError naming the sink and the method it lacks. _reconcile_fanout derives the expectation from what a node actually produced, counting error envelopes too since they reach terminals that complete the offset. Nodes read it once, before any output can have been completed. Tests assert committed offsets from a real KafkaCommitTracker rather than spy calls, and each was confirmed to fail against the previous behaviour: the fan-out cases go red without _reconcile_fanout, the route cases go red with the route-count accounting restored. Three existing tests asserted the old behaviour and were rewritten — including one literally named test_execute_inner_process_completes_without_sink_partition. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** surface asynchronous offset commit failures. commit_offset(asynchronous=True) returns before the broker answers, so a rejection can only arrive through librdkafka's on_commit callback. The docstring said failures surfaced there — but no callback was registered anywhere in the repository, so they were discarded in silence. The hot commit path had no failure signal at all. This does not weaken delivery, and the docstring now says so: a commit that never lands leaves the group offset where it was, so those records are reprocessed on the next run, which is what at-least-once permits. The retention keep-alive re-commits the watermark later, so the failure is transient — provided it is visible, which is what this restores. The callback logs the rejection with the affected topic-partition-offsets and states the consequence, because the previous symptom was consumer lag with no explanation anywhere in the logs. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** clear the Sonar findings on this branch's new code. Five findings, plus every other instance of the same three patterns so this does not need a second visit. Blocker — _register_row_fanout returned `message` from every path (S3516). The row counting moves into _expanded_row_total and the function has one return. Same rule, same fix, in _drop_and_commit: it returned the empty tuple twice. Major — the `tracker` parameter of _execute_inner_process became unused when that function stopped completing records mid-pipeline. It was threaded through the whole WithAsync chain only to be discarded, and the synchronous sibling had been doing `del tracker` to hide the same thing. The parameter is gone from all five functions and from ctx.commit_tracker reads that existed only to feed it. The guarantee it used to carry is now structural: WithAsync has no tracker to complete through, so the three tests that asserted "does not complete" now assert what they actually verify and say so. Major — a composite assertion in the transport-contract test is two assertions, and five `pytest.raises` blocks invoked two things that could throw. The construction is hoisted out in each so the block tests one call. Sonar reported two of those five; a scan of the branch found the other three before they surfaced. Drive-by, pre-existing and outside the new-code gate: _has_kafka_topic_output branched on `isinstance(nodes, tuple)` and both branches were character-for-character identical. Not a smell but a no-op; removed rather than left in a file this branch already reworks. Flagged here in case you want it separate. ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))

## [1.4.0](https://github.com/MassiveDataScope/loom-py/compare/v1.3.0...v1.4.0) (2026-08-26)


### Features

* **streaming:** structured compiler error codes and public compiler exports. Replace the compiler's bare list[str] failures with structured issues so a guided platform can map compilation errors to form fields, mirroring loom.etl's ETLErrorCode: New loom.streaming.compiler._errors with StreamingErrorCode (StrEnum covering the binding, validation, and plan-building phases, plus codes reserved for the delivery-semantics phase) and CompilationIssue (LoomFrozenStruct with code, message, component, field). All message formatting lives in per-code factory functions; validator call-sites stay intention-revealing. CompilationError now aggregates issues (`.issues`) while keeping the legacy `.errors` accessor and the exact aggregated message format. The constructor still accepts bare strings, normalized to code UNSPECIFIED. Branch validation scopes nested issues via CompilationIssue.prefixed(), preserving the historical "fork/router/broadcast branch X: ..." messages. Two previously uncoded build-phase failures now raise CompilationError with codes: STORAGE_SINK_UNSUPPORTED (was a bare ValueError) and PAYLOAD_TYPE_INVALID (was an unguarded AttributeError). validate.py no longer constructs UnsupportedNodeError/MissingSinkError just to str() them; the exception classes remain runtime errors of the adapter. Import `CompilationError`, `CompiledPlan`, `CompilationIssue`, `StreamingErrorCode` and the newly exported `CompiledMongoCDCSource` from `loom.streaming.compiler`. `compile_flow` remains available from `loom.streaming`. ([#129](https://github.com/MassiveDataScope/loom-py/pull/129)) ([71520ce](https://github.com/MassiveDataScope/loom-py/commit/71520ce4840f8a3b9b914081704520f90d46b31e))

## [1.3.0](https://github.com/MassiveDataScope/loom-py/compare/v1.2.2...v1.3.0) (2026-08-25)


### Features

* **etl:** update() — matched-only MERGE, the insert-less sibling of upsert. IntoTable(...).update(keys=..., include=/exclude=) issues the upsert MERGE WITHOUT when_not_matched_insert: source rows whose keys match are updated, rows without a match are IGNORED — nothing is ever inserted, by construction. This is the mode for repairing columns of an existing table (re-attribution), where an insert would be a bug that until now had to be guarded with row-count assertions outside the write. UpdateSpec keeps neutral public field names (keys/exclude/include) and exposes upsert_* read-only aliases that satisfy the shared _UpsertLike merge protocol, so the MERGE plan, the partition pre-filter and the compile-time key/exclude/include validators are reused untouched; compilation errors name update() instead of upsert(). A new compile guard rejects an include= fully absorbed by keys/partition_cols — in update() that write is a guaranteed no-op. At write time there is no creation path: a missing table is an error, never a create. Implemented in the Polars and Spark writers by factoring the shared merge up to when_matched_update. ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **etl:** IntoHistory joins the declared target union of ETLStep. It worked at runtime but mypy rejected the assignment on every step with a historified target. One line in the ClassVar (mirrored in ClientStep, which redeclares the same union — pyright requires the override to be identical) and a test pinning union membership via get_type_hints. ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **etl:** param exprs and path templates accept read-only params properties. A computed @property (e.g. partition_day) resolves at runtime through the same getattr chain as a struct field, but compile-time validation only looked at msgspec.structs.fields — forcing the filter down to runtime and losing the declarative pushdown. Now names resolving to a property on the CLASS (public properties only — no methods, no private names) count as known fields, symmetrically in validate_param_exprs and validate_file_path_templates; an unknown name still fails with the same error. ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **prefect:** "year" chunk in backfill_flow for overhead-dominated backfills. When backfill cost is dominated by per-chunk overhead rather than data volume (real case: 135 monthly chunks x ~2.5 min ≈ 6 h for a fact that resolves each chunk in seconds), a multi-year window drops to a handful of calendar-year chunks. Same algebra as month: floor to January 1, calendar-year advance, %Y label for correlation/run ids, and start_from resume intact. The docstrings call out that both documented window edges — the start floor and the finalize window_end pin — operate at year scale at this granularity. ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))

## [1.2.2](https://github.com/MassiveDataScope/loom-py/compare/v1.2.1...v1.2.2) (2026-08-21)


### Features

* **etl:** Add `replace_matching(*cols)` for value-based replacement. It collects the selected column values from the frame and uses them in a Delta `replaceWhere` predicate, including on unpartitioned tables. The existing `replace_partitions(*cols)` has the same behavior and documents the alias. ([#124](https://github.com/MassiveDataScope/loom-py/pull/124)) ([ced8b6a](https://github.com/MassiveDataScope/loom-py/commit/ced8b6ab8bba62b7d34e57ad334d26f29af1e0c2))
* **etl:** Add `replace_physical_partitions(*cols)`. It uses the same value predicate and checks Delta metadata at write time, rejecting tables that are not physically partitioned by those columns. Backends without partition metadata, including Spark at this release, also reject the operation. `replace_partitions(*cols)` retains its behavior and documents both alternatives. ([#124](https://github.com/MassiveDataScope/loom-py/pull/124)) ([ced8b6a](https://github.com/MassiveDataScope/loom-py/commit/ced8b6ab8bba62b7d34e57ad334d26f29af1e0c2))

## [1.2.1](https://github.com/MassiveDataScope/loom-py/compare/v1.2.0...v1.2.1) (2026-08-17)


### Bug Fixes

* **prefect:** let a flow declare its retry policy beside its schedule ([#122](https://github.com/MassiveDataScope/loom-py/pull/122)) ([797f134](https://github.com/MassiveDataScope/loom-py/commit/797f134ebf64378a0af54f89d8fbac10e033553c))

## [1.2.0](https://github.com/MassiveDataScope/loom-py/compare/v1.1.1...v1.2.0) (2026-08-12)


### Features

* **etl:** resolve {field} path templates in FromFile/IntoFile from params. FromFile and IntoFile docstrings promised {field_name} placeholders resolved from params at runtime, but no substitution existed: readers dropped params_instance on the file branch and writers passed the path through verbatim, so a templated path either crashed or silently overwrote the same file on every run. New loom.etl.backends._path_template: extract_template_fields + resolve_path_template, str.format semantics (attribute access and format specs work: {run_date:%Y%m%d}, {run_date.month}). Polars and Spark readers/writers resolve alias first (storage.files), then substitute placeholders — env URI templates can be parameterized. _WritePolicy._write_file now receives params_instance. Compile-time validation: literal source/target file paths whose placeholders reference fields missing from the params type fail with UNKNOWN_TEMPLATE_FIELD; alias paths stay runtime-checked. ([#119](https://github.com/MassiveDataScope/loom-py/pull/119)) ([5afa8ff](https://github.com/MassiveDataScope/loom-py/commit/5afa8ff5f1d3c87e0cef82095a86bc9d400a0782))

## [1.1.1](https://github.com/MassiveDataScope/loom-py/compare/v1.1.0...v1.1.1) (2026-08-07)


### Bug Fixes

* **auth:** the derived kid cannot be silently overridden ([#117](https://github.com/MassiveDataScope/loom-py/pull/117))

## [1.1.0](https://github.com/MassiveDataScope/loom-py/compare/v1.0.1...v1.1.0) (2026-08-06)


### Features

* **auth:** Accept `private_key_ref` (`secrets:/...` or `ssm:/...`) as a third mutually exclusive `JwtIssuerConfig` key source. The issuer resolves it once when loading the signing key. The key stays out of disk and configuration dumps. Set `key_ref_region` when the region is outside boto3’s provider chain. ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))
* **auth:** derive the verifier from the signing key. JwtAuthConfig.from_signing_key builds the verifying side of the same key, from a file path or a managed-store ref: two configured values that must match are two values that can disagree, and a stale public key does not fail loudly — it accepts nothing, or accepts what a rotated key signed. additional_public_keys keeps the previous kid published for one rotation window. ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))


### Bug Fixes

* **cache:** refuse a declared alias missing from the config at startup. A declared alias absent from aiocache_config only surfaced on the first cache hit, as a KeyError far from the typo that caused it. apply_config now refuses it before touching aiocache. The default alias keeps the sanctioned fallback. ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))
* **config:** name the real distribution in the install hints. The hints said 'pip install loom[config-ssm]', but the distribution is loom-kernel — copying the command installs an unrelated PyPI package. ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))

## [1.0.1](https://github.com/MassiveDataScope/loom-py/compare/v1.0.0...v1.0.1) (2026-08-05)


### Features

* **rest:** log an authentication refusal, and fix two stale config examples. A refused request left no trace any production log level keeps: the mechanism's own line is DEBUG, and the middleware said nothing at all. So a replayed token, or someone walking the endpoints, was invisible after the fact -- measured against a consumer, where a rejected refresh was logged by the use-case executor but a rejected *token* was not logged anywhere. The 401 body stays generic on purpose, and that is not in tension with logging: the response and the log have different audiences, and only the response has an attacker in it. The log carries method, path and client address, and never the credential -- a log holding a bearer token turns log access into API access, which a test pins. Also updates two docstring examples that still built `JwtAuthConfig(secret=...)`, the field renamed to `secret_path` in 1.0.0. They would raise if copied. ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))
* **sql:** accept explicit username/password on a SQL connection. A DSN credential is URL-parsed, so a password holding '#' is truncated at the fragment delimiter and the driver does not unescape a quoted one; it also rides the connection string into any config dump or driver exception. Explicit fields bypass parsing entirely, take precedence over whatever the DSN carries, and never appear in repr. ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))


### Bug Fixes

* **cache:** make a named-alias config appliable and a YAML one survive section(). Two failures that only surfaced at runtime, found while wiring a consumer. `apply_config` forwarded the alias mapping verbatim to `aiocache.caches.set_config`, which rejects any mapping without a literal `default` entry. So a config that names its aliases could not be applied at all -- including the example in `CacheConfig`'s own docstring, which uses `cache`/`counters` and raised `ValueError: default config must be provided`. `default` is now filled in from the data alias rather than an invented backend, so a gateway built with no alias reaches the configured cache and not an unserialized one. The docstring also documented the backend block as `aiocache:`, while the field is `aiocache_config`. `section()` and `msgspec.convert` go by field name, so a config loaded that way lost every backend definition in silence, and the miss showed up as `ValidationError: Expected object, got str` on the first cached read -- never at startup, because an empty mapping is valid. The examples now use the field name and `from_mapping` accepts either key, so configs already written against the old docs keep working. ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))

## [1.0.0](https://github.com/MassiveDataScope/loom-py/compare/v0.18.2...v1.0.0) (2026-08-03)


### ⚠ BREAKING CHANGES

* **rest:** Mint identity-bound JWTs through `TokenIssuer` in `loom.core.identity` and its PyJWT adapter `JwtIssuer`. Attributes use the `attr_` namespace and cannot become reserved or role claims. `roles_claim` is required on the issuer and defaults to `None` on the verifier. Signing keys and shared secrets are file paths. Public keys remain inline. A malformed PEM or a signing key that cannot serve the algorithm fails at startup. Replace `JwtAuthConfig.public_key: str` with `public_keys: dict[str, str]` keyed by `kid`, and `secret: str` with `secret_path: str`. `verification_key(kid)` replaces the property. Shared-secret verification uses the configured secret directly. With one public key, an absent `kid` selects that key. With multiple public keys, a matching `kid` is required. An explicit unknown `kid` is rejected even with a sole public key, and verification never tries other keys. Keep old verification keys during rotation. Mount the secret as a file and point `secret_path` to its location, for example via `${oc.env:LOOM_JWT_SECRET_PATH}`. ([#106](https://github.com/MassiveDataScope/loom-py/pull/106)) ([f8fe343](https://github.com/MassiveDataScope/loom-py/commit/f8fe3433a841711f2393c0def0c1796c1f3b05d8))

## [0.18.2](https://github.com/MassiveDataScope/loom-py/compare/v0.18.1...v0.18.2) (2026-08-03)

## [0.18.1](https://github.com/MassiveDataScope/loom-py/compare/v0.18.0...v0.18.1) (2026-08-03)


### Bug Fixes

* **lineage,tests:** drop the two defects the cleanup introduced. for_process built its copy with dataclasses.replace, which analysers still model as returning an untyped dataclass; constructing the context explicitly states the type the signature promises. The determinism test compared two textually identical expressions again, which is the very shape it was meant to leave behind. ([#103](https://github.com/MassiveDataScope/loom-py/pull/103)) ([c15f1b5](https://github.com/MassiveDataScope/loom-py/commit/c15f1b55439a272d09ecfbd17a78bfa353f29d1b))
* **rest,core,etl,release:** cut cognitive complexity and fix real type/shape smells. Cognitive complexity (SonarCloud python:S3776, limit 15): rest/fastapi/router_runtime._make_handler 27 -> 0: the per-route facts resolved at startup move into a frozen _RouteRuntime, and profile resolution, parameter building, payload decoding, execution, failure mapping and signature building become named module-level functions instead of closures. core/model/introspection.get_column_fields 22 -> 4: the three ways a column can be described (declared, Annotated, inferred) move to _resolve_column_field. scripts/release/checkout_merged_release._wait_for_merge 22 -> 10: state and merge-state refusals become dispatch maps behind two named guards. core/backend/sqlalchemy._configure_relationships 16 -> 3: relationship building splits into _attach_relations and _relationship_kwargs. Other src smells: python:S8495: _parse_sort and _field_tuple now return one tuple shape. msgspec.NODEFAULT as the third element keeps defstruct fields required. python:S5890/S5655: RunContext.for_process replaces the bare dataclasses.replace, so the process context is typed as RunContext at every call site. pythonenterprise:S7181: the dedup_priority window states its frame explicitly. It is the frame Spark already used (verified identical on a live session); an orderBy added later would otherwise silently turn it into a running max. python:S7504: neither loop mutates the container it iterates, so the defensive list() copies go; the metaclass now collects defaults and applies them after. python:S7500: pass the iterable straight to tuple(). ([#103](https://github.com/MassiveDataScope/loom-py/pull/103)) ([c15f1b5](https://github.com/MassiveDataScope/loom-py/commit/c15f1b55439a272d09ecfbd17a78bfa353f29d1b))

## [0.18.0](https://github.com/MassiveDataScope/loom-py/compare/v0.17.1...v0.18.0) (2026-08-03)


### Features

* **etl,prefect:** warn on empty writes and group processes as tasks ([#99](https://github.com/MassiveDataScope/loom-py/pull/99)) ([90d0bd9](https://github.com/MassiveDataScope/loom-py/commit/90d0bd95845e1b7c67b4e6d9476f9450faa401a6))

## [0.17.1](https://github.com/MassiveDataScope/loom-py/compare/v0.17.0...v0.17.1) (2026-08-03)

## [0.17.0](https://github.com/MassiveDataScope/loom-py/compare/v0.16.1...v0.17.0) (2026-08-02)


### ⚠ BREAKING CHANGES

* **sql:** Move `sql_endpoint.roles_claim` to `app.rest.auth.jwt.roles_claim` for JWT authentication. Pass `authenticator=` to `bind_sql_endpoints` when binding manually. An enabled endpoint with non-empty `allowed_roles` requires identity authentication and an authenticator whose `provides_roles` is true, or raises `ConfigError` at startup. A custom authenticator that provides verified roles needs no JWT claim setting. Intersect verified roles with the allowlist. The request body can only narrow the result, and a denial returns 403 without falling back to `default_role`. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **sql:** Derive SQL roles from the verified claims and intersect them with `allowed_roles`. The REST body changes from `role` to `roles` and can only narrow that set. `SqlExecutionOptions.role: str | None` becomes `roles: tuple[str, ...]`, and `SqlQueryService.execute(role=...)` becomes `roles=...`. Requests run with the union of the selected roles. Refuse access with 403 when the claims are absent, empty or malformed, or the intersection is empty. A mounted JWT-authenticated endpoint requires an audience and cannot match an authentication exclusion. The JWT middleware requires `sub`. Spans record the effective roles and subject, and denials log at WARNING. A startup capability probe checks that the ClickHouse driver supports multiple roles. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** make authentication pluggable and drop the jwt_claims scope key. Authorization was reading raw JWT claims out of `scope["state"]["jwt_claims"]`, which nailed every downstream rule to one mechanism and kept a second, transport-shaped source of truth for a security decision next to the identity context. Two sources of truth for who the caller is was the actual defect. The REST layer now speaks one contract: an `Authenticator` turns `RequestCredentials` (headers, path, peer) into an `Identity` or refuses. `AuthenticationMiddleware` owns the request-scoped concerns — exclusions, the 401 with its challenge, and the set/reset of the identity context in a `finally` so a reused task cannot inherit the previous caller. `JwtAuthenticator` verifies the token and projects its claims; `JwtAuthMiddleware` stays as a thin composition with the same public signature. `_sql_roles` now consumes an `Identity`: it no longer knows what a claim is, while every invariant holds unchanged — intersection with the allowlist, body narrowing only, no `default_role` fallback, 403 fail-closed, and an audit WARNING now carrying the mechanism as well as the subject. A malformed roles claim still grants nothing rather than a filtered subset. `sql_endpoint.auth: jwt` becomes `identity` — the contract was never "a JWT", it was "the framework knows the caller"; `jwt` keeps working as a deprecated alias. `create_app(authenticator=...)` wires any other mechanism and is mutually exclusive with `app.rest.auth.jwt`. BREAKING CHANGE: `scope["state"]["jwt_claims"]` is gone. Read the caller with `loom.core.identity.current_identity()`: `jwt_claims["email"]` becomes `current_identity().attribute("email")`. The 401 error code is now `unauthenticated`, matching `ErrorCode`. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Harden the request boundary by validating authentication exclusions, capping request bodies, bounding pagination, sanitizing trace IDs and standardizing error responses. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Validate authentication exclusions against the router’s actual route matches and refuse to start if a business route captures one. Exemptions follow the configured `docs_url`, `redoc_url`, `openapi_url` and metrics paths. Narrow the route or exclusion list to migrate. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Log the trace ID for uncaught 500 errors and sanitize incoming trace IDs before logging or returning them. Clamp `limit` above `RestApiDefaults.max_limit`. Non-positive or non-numeric pagination values return 400. Configure `openapi_url` independently and warn at startup when an authenticated app publishes its schema anonymously. Reject wildcard CORS origins with credentials during config parsing. Validation errors use the framework error format with a trace ID and omit the rejected input and Pydantic documentation links. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))


### Features

* **identity:** add the Identity value object, its context guard and 401 mapping. The framework had no way to name the caller of an execution: authorization decisions were taken from raw JWT claims left in the ASGI scope, a transport-specific shape that only the HTTP layer could produce. `loom.core.identity` introduces the domain-level answer to "who is running this?": an immutable `Identity` (subject, roles, verified string attributes, mechanism), the explicit `ANONYMOUS` instead of `None`, and a contextvar guard mirroring `loom.core.tracing.context`. `require_subject()` and `require_attribute()` fail closed, and `__repr__` exposes attribute *names* but never their values, which are personal data. `Unauthenticated` completes the error taxonomy — the caller can fix it by authenticating, unlike `Forbidden` — and maps to 401 with the `WWW-Authenticate: Bearer` challenge RFC 9110 §11.6.1 requires. Additive only: no existing behaviour changes. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **engine:** declare the caller identity with the Caller() marker. Reading the identity from a global inside `execute()` is hidden state, and taking it in `__init__` breaks the moment the use case runs behind a broker: use cases are built per request, but a contextvar does not cross Celery. `Caller()` joins `Input()`/`LoadById()` as a declarative marker: the compiler turns it into a `CallerBinding` and the executor injects the identity the transport handed it for that single execution. Being its own binding, it never falls through to `ParamBinding`, so the caller can neither supply nor forge it from the request. Binding is fail-closed: a plan declaring `Caller()` with no identity raises `Unauthenticated` naming the use case and the parameter, instead of quietly substituting ANONYMOUS. A transport that wants an anonymous execution must say so explicitly. `router_runtime` becomes the single ambient identity read of the REST layer. Two contained refactors keep the added binding from inflating signatures: `_SignatureBindings` in the compiler and `_ExecutionInputs` in the executor replace the growing positional accumulator lists. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** declarative route authorization and per-connection role binding. Two things land together because the review found the second while the first was being wired. `requires_roles` on `RestRoute` and `RestInterface` states which roles reach a route, resolved at compile time with the route → interface precedence the other policy fields already use. The router enforces it before `factory.build`, so a denied caller never causes a use case — or the repositories its constructor resolves — to exist. Holding any declared role is enough; no identity is a 403 like any other denial, because whether authenticating would have helped is part of the route's policy and the response must not say. Per-connection role binding fixes a real deployment trap: the authentication mechanism is application-wide but `allowed_roles` is per connection, so a single-role connection (empty allowlist plus `default_role`) sitting next to a multi-role one was intersecting against an empty allowlist and returning 403 forever. The binding is now decided per connection, and the audit span names the effective roles including the `default_role` actually applied. The ClickHouse multi-role workaround no longer mutates the driver namespace at import time — a process-wide side effect hitting consumers that never touch Loom. The registry enables it explicitly, only for a connection that can apply more than one role, and the capability probe now checks the encoder seam still exists instead of re-reading what it just assigned. The duplicated "allowlist without a binding" predicate becomes one shared `roles_need_identity_binding`; both guards stay, since they run at different moments and the binder one is load-bearing. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **jobs:** propagate the caller identity through the job envelope. A context variable does not cross a broker, so a job dispatched by an authenticated caller arrived at the worker with no idea who asked for it. The identity now travels inside the envelope, as an explicit part of the wire contract — designed now, because adding it later would be a second break. `encode_identity`/`decode_identity` speak plain JSON types so any broker serializer carries them. Decoding treats the envelope as untrusted: a blank or non-string subject, a tampered role list or a non-string attribute yields no identity rather than a partially decoded one. `CeleryJobService.dispatch` captures the caller at registration time, when it is still known, and the worker publishes it for the whole task — so a job that dispatches another job propagates the same caller onward — resetting it in a `finally` because worker processes reuse their threads. Old envelopes stay compatible: without the field the job simply runs with no caller, and a job declaring `Caller()` fails closed with a message naming what is missing. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **identity:** document the caller contract and teach the harnesses about it. `UseCaseTest.with_caller` and `GoldenHarness.run(identity=...)` let an authorization test state whose request it is, and the plan snapshot records the caller binding so a golden pins that a use case reads its caller. Neither harness softens the fail-closed rule: omitting the caller on a use case that declares `Caller()` raises, because an authorization test that forgot to say who is calling would be vacuous. `docs/rest/identity.md` walks the whole contract — reading an attribute from a use case, narrowing a QuerySpec to the caller's own rows, declarative `requires_roles`, and a non-JWT authenticator — plus the `jwt_claims` migration table. `docs/rest/sql.md` follows the rename to `auth: identity` and stops promising raw claims. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **reference:** publish the identity wire codec and the request-edge modules. The job envelope codec and the middlewares that now guard the request edge are part of the public contract: an application implementing its own transport needs `encode_identity`/`decode_identity`, and an operator configuring CORS or the trace-id header needs their reference pages. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))


### Bug Fixes

* **sql:** enforce the identity binding in the binder, not only in create_app. Moving the rule to the startup gate left the unsafe shape representable through the public bind_sql_endpoints: a connection with several allowed roles and no claim binding them would mount an endpoint where the caller picks their own privilege. The binder is where the route becomes reachable, so the invariant is enforced there too — create_app still reports it earlier and with more context. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **identity:** use default_factory for the empty attribute mapping. Python 3.11 dataclasses reject an unhashable default and a mappingproxy is unhashable, so importing loom.core.identity crashed on the minimum supported interpreter — caught by the strict docs build in CI, which runs 3.11 while the local venv is 3.12. The factory returns the same frozen empty mapping, so nothing is allocated per instance. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Cap request bodies on every route, including app-mounted routes. Reject an oversized declared `Content-Length` and stop reading if the streamed body exceeds the cap. Return 413 even if FastAPI would turn the parsing error into a 400. ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))

## [0.16.1](https://github.com/MassiveDataScope/loom-py/compare/v0.16.0...v0.16.1) (2026-07-31)


### Features

* **sql+rest:** add clickhouse sql api, per-query roles and jwt auth ([#91](https://github.com/MassiveDataScope/loom-py/pull/91))

## [0.16.0](https://github.com/MassiveDataScope/loom-py/compare/v0.15.1...v0.16.0) (2026-07-29)


### Features

* add DynamoDB repository backend behind persistence.backend. Add a DynamoDB backend for the Repository contract, selectable via persistence.backend: dynamodb. Apps using it start with no database: section and without SQLAlchemy — credentials come from boto3's default chain (task role on ECS; endpoint_url + dummy creds locally), never from config. RepositoryDynamoDB implements key-scoped ops (get_by_id, create, update, delete, key-only get_by/exists_by); scan-only ops (count, list_paginated, list_with_query, non-key get_by/exists_by) raise an explicit DynamoCapabilityError instead of degrading silently. DynamoUnitOfWork/Factory: no-op UoW (writes autocommit via PutItem). build_dynamodb_repository_registration_module mirrors the SQLAlchemy registry; every model maps to the single configured table. auto.py: new _dynamodb_wiring + elif branch in _resolve_persistence; _PersistenceWiring structure unchanged. ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))


### Bug Fixes

* **dynamodb:** thread-safe client, insert/update conditions, resource-leak guard. Address review feedback on the pluggable DynamoDB repository backend. Thread-safety: migrate from boto3 `resource`/`Table` (not thread-safe under `asyncio.to_thread`) to the low-level `client("dynamodb")`. Items now cross the wire as AttributeValue dicts; `TypeSerializer`/`TypeDeserializer` wrap the existing float<->Decimal / Decimal->int/float conversion. boto3/botocore and the serializers are imported lazily to preserve the `loom[dynamodb]` optional dependency. `RepositoryDynamoDB(client, table_name, model)`; registry and `_dynamodb_wiring` pass the shared client. Connection pool: add `_DynamoDBConfig.max_pool_connections` (default 32, mirroring `_DatabaseConfig.pool_size`), applied via `botocore.config.Config`. `create` is now an insert, not an upsert: `ConditionExpression` `attribute_not_exists(pk)`; a failed condition maps to `Conflict`. `update` carries `attribute_exists(pk)` to prevent resurrecting a concurrently-deleted item; a failed condition maps to `None`, matching the contract's "does not exist" return. Resource leak: enforce the "No BaseModel classes discovered" guard before `_resolve_persistence` allocates a SQLAlchemy engine, so the error path no longer leaks an engine. Docs: correct the obsolete `_resolve_persistence` docstring (the two-branch if/elif is deliberate; promote to a dispatch dict at a third backend) and document that DynamoDB `count`/`list_paginated`/`list_with_query` raise `DynamoCapabilityError`, so REST listing endpoints error on this backend. Tests: `FakeClient` replaces `FakeTable`/`FakeResource` with the client-shaped API and honours the conditions by raising a real botocore `ClientError`; adds coverage for create-on-existing-id (Conflict) and update losing the conditional race (None). Note (from commit 1): discovery now runs before the `database` `ConfigError`, changing error precedence when both discovery and database config are invalid. ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))
* **rest:** SQLAlchemy remains the default persistence backend. Discovery validates against the repository protocol, and total counts for offset pagination are optional across backends. ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))

## [0.15.1](https://github.com/MassiveDataScope/loom-py/compare/v0.15.0...v0.15.1) (2026-07-27)


### Features

* **prefect:** Add `backfill_flow()` alongside `etl_flow()` and `maintenance_flow()`. It slices the half-open time window into hour, day or month chunks (default day) and runs `per_chunk_processes` in chronological order. Each chunk has its own correlation ID and manifest. For finalization, pin `window_end` to the start of the current chunk. ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **prefect:** `backfill_flow` requires `window_start_field` and `window_end_field` and validates both `per_chunk_processes` and `finalize_processes` against the compiled pipeline when the flow is built. Type `chunk=` as `BackfillChunk`, exported from `loom.prefect` and `loom.prefect.flow`. The accepted `env` is logged and does not route the flow. Manifests are for observability, `start_from` resumes at chunk granularity, finalization runs once after all chunks, and the flow registers without Prefect retries. `loom.prefect.flow._runtime` exposes the shared helpers as `load_or_init_manifest`, `build_observers` and `maybe_delete_manifest`. ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **historify:** Document inclusive zero-width `[T, T]` history intervals in `IntoHistory` and `HistorifySpec`. At the collision instant a point-in-time query matches both the zero-width row and the row that opens there. ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))


### Bug Fixes

* **deps:** floor deltalake >=1.6.2 (MERGE correctness regression). deltalake (delta-rs) 1.6.0/1.6.1 raise "matched a target row with multiple source rows that satisfy duplicate relevant WHEN MATCHED clauses" on clean, unique data once a target file is read in more than one DataFusion batch — breaking the only MERGE path in loom (IntoTable.upsert / _writer._upsert). Upstream delta-io/delta-rs #4471/#4475/#4572, fixed in 1.6.2. Raise the etl-polars / etl extras floor from >=1.5 to >=1.6.2 so no consumer resolves a MERGE-broken delta-rs, and re-lock (deltalake 1.5.0 -> 1.6.2). ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **historify:** clamp LOG boundaries to zero-width on same-instant events. Two events sharing an effective instant (e.g. a task created and flipped to true in the same snapshot millisecond, task_created_at == task_updated_at) land on the same effective_ts. build_log_boundaries then computes valid_to = next_eff - offset < valid_from, an inverted (negative) interval. Clamp valid_to to never fall below valid_from via greatest(valid_from, next_eff - offset) in both backends, collapsing such collisions to a zero-width [T, T] vector. The last event per entity has a null next_eff and must stay open: max_horizontal/greatest skip nulls, so an explicit null guard preserves the open row. Normal boundaries (next_eff - offset > valid_from) are unchanged. ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))

## [0.15.0](https://github.com/MassiveDataScope/loom-py/compare/v0.14.3...v0.15.0) (2026-07-17)


### Features

* **dynamodb:** add FromDynamoDb source connector for the polars backend ([#84](https://github.com/MassiveDataScope/loom-py/pull/84)) ([c3581bd](https://github.com/MassiveDataScope/loom-py/commit/c3581bdc28255935c5658a15b9b64c035cf3cc96))

## [0.14.3](https://github.com/MassiveDataScope/loom-py/compare/v0.14.2...v0.14.3) (2026-07-16)


### Bug Fixes

* **mongo:** preserve sparse fields beyond schema sample ([#82](https://github.com/MassiveDataScope/loom-py/pull/82)) ([02bdbc4](https://github.com/MassiveDataScope/loom-py/commit/02bdbc4345805748dc2bb57f8f7c54c0517fb160))

## [0.14.2](https://github.com/MassiveDataScope/loom-py/compare/v0.14.1...v0.14.2) (2026-07-14)


### Features

* **mongo:** opt-in flattening of literal Extended JSON wrappers. Legacy writers sometimes store serialized Extended JSON back as data: a field holds the dict {"$date": "..."} instead of a BSON date. The BSON normalizer is blind to plain dicts, so the wrapper reaches the lake verbatim and typed decoders downstream either null the value or abort. In production this first dropped business subdocuments silently and later crashed a nightly load on a single poisoned document. FromMongo(...).normalize_extended_json() flattens single-key wrapper dicts to plain values inside the existing normalization walk — an O(1) probe per dict node, no extra traversal. Off by default: reinterpreting stored data is a consumer decision. Mongo forbids $-prefixed field names in stored documents, so no legitimate data matches the probe; malformed wrappers degrade per-value. ([#80](https://github.com/MassiveDataScope/loom-py/pull/80)) ([74e626d](https://github.com/MassiveDataScope/loom-py/commit/74e626d9d58ed703d54449ad078d652dc2779ce2))

## [0.14.1](https://github.com/MassiveDataScope/loom-py/compare/v0.14.0...v0.14.1) (2026-07-13)


### Bug Fixes

* **mongo:** count and surface serialization failures, never abort a scan on a bad document ([#78](https://github.com/MassiveDataScope/loom-py/pull/78)) ([b616857](https://github.com/MassiveDataScope/loom-py/commit/b6168572dd2bcd2789992369bb715798bdd97dfa))

## [0.14.0](https://github.com/MassiveDataScope/loom-py/compare/v0.13.0...v0.14.0) (2026-07-03)


### Features

* **historify:** idempotent reruns and rewind-based backfill. Replace rollback_same_day_run with rewind_to: discard rows with valid_from >= eff_date and reopen rows closed at prev(eff_date), clearing valid_to and deleted_at. Covers same-day reruns and makes SNAPSHOT backfills with allow_temporal_rerun=True safe (rewind + replay) instead of corrupting intervals. Materialize HistorifyRepairReport on backfill (affected keys, dates requiring downstream rerun) and log it from both writers. Make LOG-mode corrections converge: dedup by keys + effective_date with explicit origin priority (incoming wins), replacing the non-deterministic Spark dedup ordering. Document the idempotency contract in IntoHistory. ([#76](https://github.com/MassiveDataScope/loom-py/pull/76)) ([18c274d](https://github.com/MassiveDataScope/loom-py/commit/18c274d20bb5da0f15b1f00b642aad950c22cf3e))

## [0.13.0](https://github.com/MassiveDataScope/loom-py/compare/v0.12.3...v0.13.0) (2026-07-02)


### Features

* **historify:** honor `overwrite` in LOG mode (same-track run collapse) ([#73](https://github.com/MassiveDataScope/loom-py/pull/73)) ([bd19527](https://github.com/MassiveDataScope/loom-py/commit/bd195275a7395fcf512177bce6c80b1f6cd1c750))

## [0.12.3](https://github.com/MassiveDataScope/loom-py/compare/v0.12.2...v0.12.3) (2026-07-02)


### Bug Fixes

* **prefect:** configure maintenance observability ([#70](https://github.com/MassiveDataScope/loom-py/pull/70)) ([1964d8b](https://github.com/MassiveDataScope/loom-py/commit/1964d8b36e1402a63d7e46ff70d41d460a8e9812))

## [0.12.2](https://github.com/MassiveDataScope/loom-py/compare/v0.12.1...v0.12.2) (2026-07-01)


### Bug Fixes

* **prefect:** observe maintenance logs in flow runs ([#68](https://github.com/MassiveDataScope/loom-py/pull/68)) ([4f067d0](https://github.com/MassiveDataScope/loom-py/commit/4f067d060347334128455503d6a4975c1bcc6285))

## [0.12.1](https://github.com/MassiveDataScope/loom-py/compare/v0.12.0...v0.12.1) (2026-06-20)


### Bug Fixes

* **runner:** wire ClickHouseClientExecutor in from_config for ClientStep ([#66](https://github.com/MassiveDataScope/loom-py/pull/66)) ([f3c045e](https://github.com/MassiveDataScope/loom-py/commit/f3c045ec6b9e915e5d2c9f55d7134a7be37c1475))

## [0.12.0](https://github.com/MassiveDataScope/loom-py/compare/v0.11.4...v0.12.0) (2026-06-19)


### Features

* **etl:** add ClientStep for side-effect engine commands. Introduces a new step type for executing ClickHouse DDL, OPTIMIZE, ALTER TABLE DROP PARTITION, and similar commands that need the native engine client but produce no DataFrame output. New public API: `ClientStep[ParamsT]` — base class; implement `execute(params, *, client)` `IntoClient` / `ClientSpec` — target sentinel that bypasses read-write path `ClientCommandExecutor` protocol — injected capability; method is `command(fn)` `ClickHouseClientExecutor` — standalone executor with lazy thread-safe client `ETLRunner(client_executor=...)` / `ETLExecutor(client_executor=...)` params Architecture decisions: `ETLExecutor.run_step` short-circuits to `client_executor.command(fn)` before any source reads when `target_binding.spec` is `ClientSpec` Compiler skips execute-signature validation for `ClientStep` subclasses `_write_policy` and `ClickHouseTargetWriter.write()` raise on `ClientSpec` as a defence-in-depth guard `ETLStep._log` class variable set by `__init_subclass__` gives every step a structured logger named after the concrete step class Module-level `try/except` imports replace lazy function-level imports; `threading.Lock` guards lazy client init under parallel step execution Also fixes a pre-existing return type annotation in `_historify.py`: `pl.Datetime("us", "UTC")` is an instance, not `type[pl.Datetime]`. ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))
* **etl:** ClickHouseSourceReader implements ClientCommandExecutor. Allows passing the existing ClickHouseSourceReader as client_executor to ETLRunner / ETLExecutor, reusing the same connection for both DataFrame reads and ClientStep side-effect commands — no second ClickHouse connection opened. Changes: `ClickHouseSourceReader` now inherits `ClientCommandExecutor` and exposes `command(fn)` which lazily resolves the client via the same `_get_client()` path used by `read()` and `read_streaming()` `threading.Lock` and double-check pattern protect the shared lazy client init against concurrent access under `ParallelStepGroup` Module-level `try/except` imports for `clickhouse_connect` and `pyarrow` replace lazy function-level imports Usage: ch_reader = ClickHouseSourceReader(url="clickhouse://...") runner = ETLRunner( reader=ch_reader, writer=ch_writer, client_executor=ch_reader,  # reuses the same connection ) ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))
* **prefect:** wrap ETLProcess instances as Prefect subflows. Each ETLProcess now runs inside a nested @prefect.flow, giving the Prefect UI a process-level hierarchy instead of a flat list of 300 tasks. PrefectTaskRunObserver resolves the active flow_run_id at task-creation time via prefect.runtime, so task runs attach to the correct subflow automatically. Fallback to the stored flow_run_id keeps unit tests intact. ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))

## [0.11.4](https://github.com/MassiveDataScope/loom-py/compare/v0.11.3...v0.11.4) (2026-06-17)


### Bug Fixes

* **historify:** tz-aware UTC SCD2 boundaries ([#62](https://github.com/MassiveDataScope/loom-py/pull/62)) ([92904c2](https://github.com/MassiveDataScope/loom-py/commit/92904c20b99b7a4659a6658f3c29af46ac3887f3))

## [0.11.3](https://github.com/MassiveDataScope/loom-py/compare/v0.11.2...v0.11.3) (2026-06-17)


### Bug Fixes

* **historify:** align tz-aware Delta read-back in LOG-mode union ([#60](https://github.com/MassiveDataScope/loom-py/pull/60)) ([ae40236](https://github.com/MassiveDataScope/loom-py/commit/ae40236b2706ccd30924267ea87294de6a76ad1b))

## [0.11.2](https://github.com/MassiveDataScope/loom-py/compare/v0.11.1...v0.11.2) (2026-06-17)


### Bug Fixes

* **historify:** allow recurring tracked values in LOG mode ([#58](https://github.com/MassiveDataScope/loom-py/pull/58)) ([54b6069](https://github.com/MassiveDataScope/loom-py/commit/54b6069e4b012e1ad64e8da3baaf18afe735afc9))

## [0.11.1](https://github.com/MassiveDataScope/loom-py/compare/v0.11.0...v0.11.1) (2026-06-12)


### Bug Fixes

* **config:** resolve interpolations in includes paths. `_load_local_file` was calling `omega_conf.to_container(raw_includes)` without `resolve=True`, so paths like `includes: [pool.${oc.env:VARIANT,local}.yaml]` were treated literally and raised ConfigError on the next load attempt. Aligns the call with `loader.py:325`, which already passes `resolve=True` when materialising the resolved config. The facade default stays `resolve=False` to preserve other callers that need unresolved data. ([#56](https://github.com/MassiveDataScope/loom-py/pull/56)) ([817a6c4](https://github.com/MassiveDataScope/loom-py/commit/817a6c48c6d377ca21bf60cede1c16126a8fdcfb))
* **polars:** skip create on empty frame missing partition cols. `replace_partitions` already skips writing when the frame is empty on the update path (existing table). The create path (target does not exist yet) did not, so a fallback that produced an empty frame without the partition columns surfaced a cryptic delta-rs `SchemaMismatchError: Unable to get field named "<col>"`. Two changes in `PolarsTargetWriter._create`: 1. If partition cols are missing AND the frame is empty: skip with a warning. Mirrors `_replace_partitions` / `_streaming_replace_partitions` so create and update behave consistently. 2. If partition cols are missing AND the frame has rows: raise a clear loom `ValueError` instead of letting delta-rs fail with an opaque schema error. The message lists the missing cols and the frame schema so the caller can diagnose without inspecting tracebacks. ([#56](https://github.com/MassiveDataScope/loom-py/pull/56)) ([817a6c4](https://github.com/MassiveDataScope/loom-py/commit/817a6c48c6d377ca21bf60cede1c16126a8fdcfb))

## [0.11.0](https://github.com/MassiveDataScope/loom-py/compare/v0.10.4...v0.11.0) (2026-06-11)


### Features

* **maintenance:** add loom.etl.maintenance — agnostic Delta vacuum/optimize. New module providing a declarative, backend-agnostic API for running Delta table maintenance operations (vacuum, compact, z-order) via delta-rs. Core abstractions: MaintenanceStep[ParamsT] base class (mirrors ETLStep pattern) MaintainTable fluent builder for explicit per-table ops MaintainSchema for autodiscovery by schema prefix from StorageConfig MaintenanceRunner.from_config() wired to StorageConfig.to_path_locator() MaintenanceReport with per-table error isolation + raise_if_errors() operations_for(params) hook enabling Prefect-parameter-driven operations Storage config: MaintenanceConfig + MaintenanceVacuumConfig added to StorageConfig run_from_config() for config-only maintenance without any Python class Prefect integration: maintenance_flow() factory in loom.prefect.flow (mirrors etl_flow) _common.coerce_tags extracted from _factory — no more private cross-import Deployable via same YAML pattern as ETL pipelines (step_class key) Safety defaults: vacuum dry_run=True everywhere; production must opt-in with dry_run=False continue-on-error per table; MaintenanceReport.raise_if_errors() for gates missing_table_policy="skip" by default 42 unit tests covering builder, step, runner (StubMaintainer), and DeltaRsMaintainer backend against real local Delta tables. ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **notify:** enrich NotifyEvent with duration + env; fix loggers. NotifyEvent: duration_seconds: float | None — wall-clock time from Prefect's flow_run.total_run_time. Displayed as '2m 03s', '1h 05m 12s', etc. env: str | None — forwarded from the flow's 'env' parameter so ops teams know which environment triggered the alert. _hooks.py: _duration_from_run() extracts total_run_time.total_seconds() _env_from_params() reads the 'env' param (present in all loom flows) correlation_id stays empty for maintenance flows (no business key) — the run name already carries the timestamp identifier Replace stdlib logging with loom get_logger; convert %s → kwargs SlackNotifier._render: Header: icon + flow_name + state Meta line: run name  env (when set)  correlation (when set)  duration Omits empty fields — maintenance messages stay clean without correlation _fmt_duration() helper: 45s / 2m 03s / 1h 05m 12s dry_run indicator is in the run name for maintenance (Prefect shows params in the UI); a future iteration can surface it in the message field via MaintenanceReport summary. ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **notify:** add run summary to Slack — ETL steps + maintenance table count ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **maintenance:** iter-1 SOLID — OperationDeclaration protocol (LSP/OCP). Introduce OperationDeclaration as a @runtime_checkable Protocol that both MaintainTable and MaintainSchema implement, replacing the isinstance branch in _resolve_specs with a uniform op.resolve(config) call. _protocol.py: add OperationDeclaration Protocol _builder.py: add resolve() to MaintainTable (returns [_to_spec()]) and MaintainSchema (delegates to _expand) _step.py: operations ClassVar typed as list[OperationDeclaration]; __init_subclass__ validates via isinstance(op, OperationDeclaration) _runner.py: _resolve_specs simplified to a single list comprehension __init__.py: export OperationDeclaration Fixes LSP (MaintainTable/MaintainSchema now substitutable) and OCP partial (new operation declaration types no longer require touching the runner). ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))


### Bug Fixes

* **maintenance:** Emit maintenance runner and Delta backend events through Loom’s `StructLogger` using keyword fields in place of positional format arguments. Log a full traceback on maintenance failure. ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **maintenance:** iter-3 SOLID — polymorphic OpSpec dispatch (OCP). Eliminate the if-chain in _run_one and make the module extensible to new operation types (RESTORE, CHECKPOINT…) without touching runner or builders. Design: _ops.py: VacuumSpec/CompactSpec/ZOrderSpec each gain a ClassVar name and execute(maintainer, uri, location) method — self-dispatching Strategy pattern. MaintenanceSpec replaces three nullable fields with ops: tuple[OpSpec, ...]. _protocol.py: add OpSpec @runtime_checkable protocol (`name: ClassVar[str]` and `execute()`). TableMaintenanceResult switches to op_results: dict[str, result] with @property vacuum/compact/z_order accessors for backwards compatibility. _builder.py: internal _ops list replaces three separate fields; _to_spec / _expand build the tuple. _expand_for_schemas takes an ops tuple instead of three params — one call site, one contract. _runner.py: _run_one becomes a single loop: for op in spec.ops: op_results[op.name] = op.execute(maintainer, uri, loc) Zero if-chain; adding a new OpSpec type requires zero changes here. To add a new operation (e.g. RESTORE): 1. Create RestoreSpec(name="restore") with execute() → RestoreResult 2. Add `.restore()` fluent method to MaintainTable / MaintainSchema 3. Done — runner, protocol, and tests need no changes. ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))

## [0.10.4](https://github.com/MassiveDataScope/loom-py/compare/v0.10.3...v0.10.4) (2026-06-10)


### Features

* **storage:** add MissingTablePolicy.ERROR to block auto-creation. Tables must be pre-created via the catalog process. With schema_mode, steps using SchemaMode.OVERWRITE could silently create tables bypassing catalog governance. ERROR unconditionally blocks creation regardless of the step's schema_mode. ([#52](https://github.com/MassiveDataScope/loom-py/pull/52)) ([3bf88be](https://github.com/MassiveDataScope/loom-py/commit/3bf88bee9210893dbf9522c1cf5c0424c069e43e))


### Bug Fixes

* **runner:** cleanup RUN-scope checkpoints in ETLRunner.run() finally block. CheckpointScope.RUN promises cleanup 'in the finally block of every pipeline run' but ETLRunner.run() never called cleanup_run(). RUN-scope checkpoint files accumulated in S3 indefinitely after every run. Wrap flush_runner in its own try/finally so cleanup always executes even if the observability flush raises. Cleanup errors are caught and logged as warnings to avoid masking the original pipeline exception. ([#52](https://github.com/MassiveDataScope/loom-py/pull/52)) ([3bf88be](https://github.com/MassiveDataScope/loom-py/commit/3bf88bee9210893dbf9522c1cf5c0424c069e43e))

## [0.10.3](https://github.com/MassiveDataScope/loom-py/compare/v0.10.2...v0.10.3) (2026-06-10)


### Performance Improvements

* **clickhouse:** compress streaming IPC spool with lz4. The read_streaming path spooled Arrow IPC files without compression, producing ~10-15 GB temporary files for large ClickHouse result sets (e.g. 19M-row CDC tables). Combined with a second lz4-compressed spool from the downstream streaming Delta write, total ephemeral disk usage exceeded 20 GB on Fargate tasks. Adding lz4 compression to the CH spool reduces it ~3x (~4-5 GB), bringing the combined footprint to ~8-10 GB — within the Fargate default ephemeral limit without requiring task definition changes. ([#48](https://github.com/MassiveDataScope/loom-py/pull/48)) ([15c54d0](https://github.com/MassiveDataScope/loom-py/commit/15c54d09d74297bac63508a11b23ec5048b8128a))

## [0.10.2](https://github.com/MassiveDataScope/loom-py/compare/v0.10.1...v0.10.2) (2026-06-10)


### Features

* **polars:** Add the `streaming` target option to `AppendSpec`, `ReplaceSpec`, `ReplacePartitionsSpec` and `ReplaceWhereSpec`. `UpsertSpec` has no streaming source path for delta-rs MERGE. For `replace_partitions` on an existing Polars target, check schema alignment and Null dtypes lazily, spool the LazyFrame to lz4-compressed Arrow IPC, scan that spool with column projection to compute the partition predicate and pass a `pyarrow.RecordBatchReader` to `write_deltalake`. Peak memory is roughly one batch plus delta-rs internals. Other modes accept the option and still materialize the frame. Set `LOOM_SPOOL_DIR` to use disk when `/tmp` is a tmpfs. ([#46](https://github.com/MassiveDataScope/loom-py/pull/46)) ([0fa17f5](https://github.com/MassiveDataScope/loom-py/commit/0fa17f5735be843e68ba446993bb41f2d107c33b))

## [0.10.1](https://github.com/MassiveDataScope/loom-py/compare/v0.10.0...v0.10.1) (2026-06-08)


### Bug Fixes

* **testing:** implement read_streaming on _PolarsStubReader ([#44](https://github.com/MassiveDataScope/loom-py/pull/44))

## [0.10.0](https://github.com/MassiveDataScope/loom-py/compare/v0.9.2...v0.10.0) (2026-06-08)


### Features

* **prefect:** add loom.prefect observer module for ETL observability. Introduces loom.prefect as an optional integration layer that exposes each ETLStep as an observable Prefect @task, giving Prefect full step-level visibility into ETL pipelines rather than treating the whole run as a single opaque process. Key additions: FlowCtx: typed operational contract (correlation_id, run_id, processes, force, dry_run) RunManifest + ManifestStore: ephemeral S3-backed retry state — zero S3 writes on happy path S3JsonManifestStore: fsspec-backed implementation with correlation_id path validation PrefectObserver: LifecycleObserver forwarding loom events to Prefect UI logs/artifacts FlowConfig + _load_flow_config: per-flow retry policy from YAML build_etl_flow(): factory that compiles a PipelinePlan once at build time, creates the runner once per Fargate container, and submits each step as @task respecting ParallelStepGroup topology and skipping SUCCESS steps from the manifest ETLRunner.run() now accepts optional run_id so Prefect and loom lineage share the same traceability identifier ([#41](https://github.com/MassiveDataScope/loom-py/pull/41)) ([099de38](https://github.com/MassiveDataScope/loom-py/commit/099de38b47cd7002a9c36fc56c9c85f673431022))
* **prefect:** add Fargate/Docker launcher + deploy_etl() for ETL flow generation ([#41](https://github.com/MassiveDataScope/loom-py/pull/41)) ([099de38](https://github.com/MassiveDataScope/loom-py/commit/099de38b47cd7002a9c36fc56c9c85f673431022))
* **etl:** Reduce the default `FromMongo` batch size from 10,000 to 2,000. ([#41](https://github.com/MassiveDataScope/loom-py/pull/41))

## [0.9.2](https://github.com/MassiveDataScope/loom-py/compare/v0.9.1...v0.9.2) (2026-06-03)


### Features

* **config:** add SecretsManagerResolver + shared resolver utilities ([#39](https://github.com/MassiveDataScope/loom-py/pull/39)) ([f1a482d](https://github.com/MassiveDataScope/loom-py/commit/f1a482d03f8b83f8e0c7725e7af6160466ac6126))

## [0.9.1](https://github.com/MassiveDataScope/loom-py/compare/v0.9.0...v0.9.1) (2026-06-03)


### Features

* **streaming:** add register_sink to StreamingRunner. Allows applications to declare sinks once via register_sink(cls) and let the runner resolve them from YAML config at startup, eliminating manual sink wiring in entrypoints. New public API: runner = StreamingRunner() runner.register_sink(ClickHouseErrorTableSink) runner.run(flow=build_flow(), config_path=streaming_config_path()) Sink classes satisfy the RegisteredSink protocol (sink_type, config_type, build_binding). The runner matches YAML entries by type field, deserializes each section with config_type, and calls build_binding(cfg, ctx). Adds DuplicateErrorSinkError for conflicting ErrorKind assignments. Adds STREAMING_SINKS to ConfigKey. StreamingRunner.__init__ is now no-arg; factory methods unchanged. prepare_run(error_sinks=...) remains supported for tests and overrides. ([#36](https://github.com/MassiveDataScope/loom-py/pull/36)) ([5c420c9](https://github.com/MassiveDataScope/loom-py/commit/5c420c9dd4efe0f697affb8a921054bc6504358f))
* **config:** add SSM dot-notation key navigation and resolve logging. _split_ssm_key splits /path/param.key into SSM path + JSON key list _navigate_json parses SSM value as JSON and traverses key path resolve() emits INFO log with expanded SSM path (never the value) ConfigResolver.resolve() widened to -> object (str <= object, LSP-safe) Guard against empty key with explicit ConfigError ([#36](https://github.com/MassiveDataScope/loom-py/pull/36)) ([5c420c9](https://github.com/MassiveDataScope/loom-py/commit/5c420c9dd4efe0f697affb8a921054bc6504358f))
* **config:** add `SsmResolver` with env-var path expansion. It fetches AWS Systems Manager parameters when config resolves, expanding `{VAR_NAME}` from the environment before requesting the parameter. The resolver reuses a lazily created boto3 client, uses boto3’s default region lookup when no region is specified and is available through the `config-ssm` extra. ([#35](https://github.com/MassiveDataScope/loom-py/pull/35))

## [0.9.0](https://github.com/MassiveDataScope/loom-py/compare/v0.8.0...v0.9.0) (2026-06-02)


### Features

* **streaming:** add Mongo CDC source ([#32](https://github.com/MassiveDataScope/loom-py/pull/32))

## [0.8.0](https://github.com/MassiveDataScope/loom-py/compare/v0.7.0...v0.8.0) (2026-05-22)


### ⚠ BREAKING CHANGES

* **streaming:** improve _SQLAlchemyTablePartition with typed columns and pool config. Extract _require_sa_url, _sa_engine_kwargs, _sa_type_for, _sa_table_from_struct, _structs_to_rows helpers for readability and single responsibility Map Python types to SA column types (_sa_type_for) with Optional unwrapping and collection → JSON fallback; mirrors _SCALAR_TYPE_MAP from introspection.py Mirror SessionManager pool defaults: pool_pre_ping, echo, pool_size, max_overflow, pool_timeout, pool_recycle, connect_args from config Replace msgspec.structs.asdict cast hack with direct call via _structs_to_rows Drop connection_string fallback — config contract is url only ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** merge sink config from dsl and yaml ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** move table sink into package ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** enforce typed table sink config ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))


### Features

* **streaming:** add IntoSink/SinkPartition protocols and Decompose node. Introduces the two-level contract that makes storage sinks extensible at the node level. Any frozen dataclass satisfying IntoSink is a first-class terminal node — no registration, no inheritance, no framework coupling. core/schema/: new shared module; SchemaMode promoted from ETL (ETL re-exports for backwards compat) nodes/_sink.py: SinkPartition (contravariant per-worker protocol) and IntoSink (runtime-checkable terminal protocol) nodes/_decompose.py: EntityDecomposer protocol and Decompose transformation node validate.py: _is_leaf_terminal() helper unifies all terminal checks; IntoSink recognised as terminal in shape and output validation; _node_output_shape refactored to dispatch map exports: IntoSink, SinkPartition, Decompose, EntityDecomposer in public API ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** add IntoTable sink node and rename EntityDecomposer to PayloadExpander. IntoTable: frozen dataclass implementing IntoSink for SQLAlchemy and Delta backends Backend enum: SQLALCHEMY and DELTA variants _SQLAlchemyTablePartition: bulk-insert via engine.begin() per epoch batch _DeltaTablePartition: write via deltalake + polars with validated write mode Rename EntityDecomposer -> PayloadExpander, decompose() -> expand(), targets -> outputs Update both streaming.__init__ and streaming.nodes.__init__ public exports ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/compiler:** teach compiler to resolve IntoSink nodes. Add CompiledStorageSink to _plan: holds the IntoSink node and its pre-fetched streaming.sinks.<name> config section Add terminal_storage_sinks field to CompiledPlan (default empty dict keeps all existing tests green) Refactor _build_terminal_sinks and all branch builders to return (kafka_sinks, storage_sinks) tuple in a single walk — no duplicate traversal Add _build_storage_sink: resolves config by node.name or passes {} when name is empty (self-configured sinks) Add validate_storage_sinks phase: reports a clear error for every named IntoSink whose streaming.sinks.<name> section is absent Wire validate_storage_sinks into the compiler pipeline ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/compiler:** add Decompose shape and structural validation. Import Decompose in validate.py Add RECORD to _node_input_shape for Decompose — enforces that it receives individual events, not batches Add Decompose: StreamShape.RECORD to _FIXED_OUTPUT_SHAPES — its output feeds the Router as per-type records Add structural check in _validate_shape_sequence: Decompose must be immediately followed by a Router; clear error message when it is not ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/bytewax:** wire IntoSink nodes to Bytewax output operators. Add handlers/storage.py: _StorageSinkPartition wraps loom SinkPartition, extracting payload from Message envelopes; _StorageDynamicSink calls node.build_partition(config, worker_index, worker_count) once per Bytewax worker at startup; _apply_into_sink registers the DynamicSink via bw_output for any IntoSink node found in the compiled plan Register IntoSink in _NODE_HANDLERS dispatch map (dispatcher.py) so _wire_process routes any IntoSink node to _apply_into_sink Add IntoSink pass-through in _execute_router_node (routing.py) consistent with the IntoTopic/Drain pattern for inline Router execution ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** resolve table sink config via context ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))

## [0.7.0](https://github.com/MassiveDataScope/loom-py/compare/v0.6.0...v0.7.0) (2026-05-18)


### ⚠ BREAKING CHANGES

* **model:** migrate public config structs to LoomFrozenStruct ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** homogenize config and runner boundaries ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **etl:** make flush an optional runner capability ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))


### Features

* **config:** add StructBinder and migrate streaming binding resolution. Introduces StructBinder in core/config/binder.py — a Strategy that injects constructor arguments from a config mapping via msgspec.convert, covering primitives, Literal constraints, and LoomFrozenStruct subclasses. Migrates streaming _instantiate_binding to use it, removing ~30 lines of private helpers and adding typed ConfigError on resolution failures. ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **config:** add ConfigContext for typed section extraction and binding resolution. Single entry-point for runner and bootstrap code to read config: section() extracts typed sub-trees, bind() injects constructor args from a config path + overrides, resolve() materializes ConfigBinding declarations. Accepts an optional StructBinder for strict-mode control. ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** add runner and compiler protocols ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))


### Bug Fixes

* **core:** clean async bridge timeout and celery typing ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **etl:** align missing storage error with config contract ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** harden runner lifecycle abstraction. shutdown_runner/flush_runner now catch and log exceptions instead of propagating, preserving the original exception when called from finally blocks; contract updated in docstrings and covered by new tests CompilerProtocol drops @runtime_checkable — no production isinstance usage existed; Protocol remains valid for static typing StreamingRunner.prepare_run() calls shutdown_runner(self) before overwriting self._shutdown, preventing resource leaks on double calls _build_backend_options extracted from loom.celery.config into loom.core.async_bridge.build_backend_options, eliminating duplication between the Celery and streaming domains _CeleryAsyncRuntime._signals_connected ClassVar removed; the module-level _SIGNALS_CONNECTED flag is the single source of truth for the process-level signal guard ETLRunner.flush() delegates to ETLExecutor.flush(), which checks SupportsFlush via isinstance instead of getattr duck-typing TypeVars in compiler.py renamed to _RequestT/_PlanT to signal they are implementation details of the Protocol, not public API ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **celery:** replace _SIGNALS_CONNECTED sentinel with dispatch_uid. Eliminates the module-level mutable boolean that violated the no-global- mutable-state architecture rule. Idempotency is now handled by Celery's dispatch_uid mechanism: disconnect+connect on each call ensures the most- recently registered closure is always active, so a second bootstrap_worker call wires up fresh dependencies rather than leaving stale closures from the first call. This is strictly better than the sentinel: no global state, no race condition between threads calling bootstrap_worker concurrently, and correct closure replacement when called multiple times in tests. ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **rest:** use observability config directly ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))

## [0.6.0](https://github.com/MassiveDataScope/loom-py/compare/v0.5.0...v0.6.0) (2026-05-08)


### ⚠ BREAKING CHANGES

* **streaming:** migrate to unified ObservabilityRuntime. Replace StreamingObservabilityConfig and the manual observer construction in _load_observability_runtime() with ObservabilityRuntime.from_config(). Observability config now lives under streaming.runtime.observability in YAML, eliminating the separate streaming.observability section. Delete src/loom/streaming/_observability.py (StreamingObservabilityConfig) Delete src/loom/streaming/observability/ directory (old observer stack) Add observability: ObservabilityConfig field to BytewaxRuntimeConfig StreamingRunner.from_config() calls ObservabilityRuntime.from_config() directly StreamingTestRunner defaults to ObservabilityRuntime.noop(); callers pass observability_runtime= explicitly when needed Update tests to use new config shape and ObservabilityRuntime([observer]) ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** replace KafkaStreamingObserver with LifecycleEvent/TRANSPORT. Eliminates the parallel KafkaStreamingObserver protocol hierarchy (NoopKafkaObserver, StructlogKafkaObserver) and models all Kafka transport events as LifecycleEvent with Scope.TRANSPORT. KafkaPrometheusMetrics now implements the LifecycleObserver protocol via a single on_event() dispatcher instead of four typed callback methods. ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **prometheus:** add KafkaMetricName enum and drop loom_ prefix. Extracts Prometheus metric names into a public KafkaMetricName StrEnum so callers can reference metric names without magic strings. Removes the loom_ namespace prefix from all four Kafka instruments (produced_total, consumed_total, encode_duration_seconds, decode_duration_seconds). ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **prometheus:** drop loom prefix from lifecycle metrics ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **rest:** read prometheus from observability config ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **celery:** adopt async bridge and runtime config ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **etl:** make spark pytest plugin opt-in ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))


### Features

* **core:** add unified ObservabilityRuntime. Introduces the core observability package: LifecycleEvent, LifecycleObserver protocol, ObservabilityConfig, and ObservabilityRuntime as a single fan-out engine replacing the fragmented per-module observer wiring. Adds StructlogLifecycleObserver, OtelLifecycleObserver, NoopObserver, and PrometheusLifecycleAdapter (with Pushgateway support for ETL batch jobs). Backward-compat re-exports (safe_observe, notify_observers) kept for the streaming composite observer until the legacy cleanup commit. ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **observability:** Export `ObservabilityRuntime` and `LifecycleStatus` from `loom.core.observability`. Document `RuntimeError` on `bootstrap_worker` and correct the `TraceIdMiddleware` example. ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **observability:** unify runtime across services ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))


### Bug Fixes

* **observability:** restore default bootstraps ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **rest:** correct camel-to-snake conversion for acronyms in filter fields ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** propagate trace ids through bytewax paths ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** keep input trace ids through the micro ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** bridge otel trace ids from messages ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* align yaml config and dummy repo links ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* restore dummy repo urls ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* fix markdown links for streaming dummies ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **prometheus:** update KafkaPrometheusMetrics docstring metric names ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** preserve trace lineage across boundaries ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **rest:** use core observability runtime ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **deps:** bump click to 8.3.3 ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))

## [0.5.0](https://github.com/MassiveDataScope/loom-py/compare/v0.4.0...v0.5.0) (2026-05-05)


### Features

* **core:** add shared expression routing primitives ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **streaming:** add process DSL and routing ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **streaming:** add kafka transport and observability ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **streaming:** allow task resource kwargs ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **streaming:** add scoped dependency nodes ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **streaming:** make tasks configurable ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))
* **config:** add declarative config bindings ([#20](https://github.com/MassiveDataScope/loom-py/pull/20)) ([70f7cf8](https://github.com/MassiveDataScope/loom-py/commit/70f7cf85275fcc1f590e06f980dfac91cad50893))

## [0.4.0](https://github.com/MassiveDataScope/loom-py/compare/v0.3.0...v0.4.0) (2026-04-21)


### Features

* **etl:** add IntoHistory builder and SCD Type 2 domain contracts ([#18](https://github.com/MassiveDataScope/loom-py/pull/18)) ([09e5aa3](https://github.com/MassiveDataScope/loom-py/commit/09e5aa340f88e0488daca2bf10320aad7aebbe1d))

## [0.3.0](https://github.com/MassiveDataScope/loom-py/compare/v0.2.1...v0.3.0) (2026-04-14)


### Features

* **config:** add cloud URI support and pluggable resolver extension point. Add fsspec as a hard dependency of loom[config] load_config() now accepts s3://, gs://, abfss://, r2:// URIs via fsspec Add ConfigResolver protocol for pluggable ${prefix:key} resolution at parse time (enables SSM, Key Vault, etc. without baking secrets into images) Resolver registration is idempotent; resolvers are evaluated at job startup so secret rotation takes effect on the next run Migrate loom.etl.runner.config_loader to use core load_config, removing the parallel OmegaConf implementation ETL _load_yaml inherits cloud URI and resolver support transparently ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** add FileLocator with explicit alias API for file routes. Introduces `FileLocator` protocol and `MappingFileLocator` so that `FromFile.alias("name")` / `IntoFile.alias("name")` specs resolve at runtime through `storage.files` config rather than hard-coded URIs. `FileLocation` / `FileLocator` / `MappingFileLocator` in `storage/_file_locator.py` `StorageConfig.to_file_locator()` returns `MappingFileLocator | None` (None when `files` is empty — no conditional needed at call sites) `FromFile.alias()` / `IntoFile.alias()` classmethods set `is_alias=True` on the emitted spec `is_alias: bool` added to `FileSourceSpec` and `FileSpec` Polars and Spark backends resolve aliases via injected `file_locator` Both providers wired: `file_locator = config.to_file_locator()` Full test coverage across io, storage, and backend layers ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** keep only user guide and drop refactor docs ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** expand ETL documentation and update directory table. Add dummy-loom-etl companion repo link in README and etl guide Expand README subpaths table with loom.etl and loom.core.config entries Add FileLocator/alias API, cloud config URI, and ConfigResolver sections to etl guide Add loom.etl.backends (polars + spark) to etl.rst API reference Add loom.core.config to core.rst API reference ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** core contracts — step/process/pipeline authoring model + compiler ([#14](https://github.com/MassiveDataScope/loom-py/pull/14))


### Bug Fixes

* **observability:** honor missing table policy for record store writers ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **stepsql:** delegate SQL execution to backend readers ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))

## [0.2.1](https://github.com/MassiveDataScope/loom-py/compare/v0.2.0...v0.2.1) (2026-03-19)


### ⚠ BREAKING CHANGES

* **rest:** serialize pagination envelopes in camel case. `PageResult` and list-envelope responses were serialized in snake_case. All envelope fields now follow the camelCase contract of the HTTP layer. ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))


### Features

* **logger:** support per-logger levels from config. `LoomConfig` now accepts a `loggers` mapping to override the log level per named logger. Resolves `structlog` / stdlib incompatibility when mixing loom-managed and third-party loggers. ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))
* **repository:** generalize main repo registration for loom structs. `repository_for` is now importable from `loom.core.repository` (top-level). The SQLAlchemy-specific import path still works but is no longer the canonical one. ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))


### Bug Fixes

* **prometheus:** expose metrics at exact path. Metrics endpoint was registered with a trailing-slash variant that did not match the documented `/metrics` path. ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))
* **docs:** Restore the Read the Docs build by mocking `starlette`, `celery`, `kombu` and `redis` in `autodoc_mock_imports`. Restore the logo’s natural proportions with a dark-mode-safe background, add status badges to the index and use named predicates in the `Rule` and `Compute` examples. ([#10](https://github.com/MassiveDataScope/loom-py/pull/10)) ([#11](https://github.com/MassiveDataScope/loom-py/pull/11))

## [0.2.0](https://github.com/MassiveDataScope/loom-py/compare/v0.1.0...v0.2.0) (2026-03-11)


### Features

* **cache:** aiocache gateway with auto-inferred invalidation specs. CachedRepository wraps any repository with read-through/write-through caching. ONE_TO_MANY depends_on specs are auto-generated from field annotations — no explicit declaration needed. Explicit depends_on always wins. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** production-ready Celery integration layer. CeleryJobService, persistent worker event loop, trace propagation, eager fallback, and task_default_queue routing so callbacks land on the correct consumed queue. bootstrap_worker compiles use cases, repositories, and registers Celery tasks in a single call. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** worker job discovery from modules or manifest. bootstrap_worker discovers and registers Job classes automatically from module include paths (mode: modules) or from a typed WorkerManifest (mode: manifest). WorkerManifest replaces scattered JOBS/USE_CASES/INTERFACES module attributes with a single typed contract. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** interfaces= and use_cases= on bootstrap_worker. Callbacks that call ApplicationInvoker need matching use-case keys compiled in the worker. interfaces= extracts use-case types from RestInterface route declarations (including AutoCRUD-generated ones). use_cases= handles non-AutoCRUD scenarios. Both can be combined with discovery mode. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** typed repository abstractions and SQLAlchemy backend. Async repository protocol (RepositoryRead, RepositoryWrite, RepoFor) backed by SQLAlchemy 2.0 async session. Struct-based model system using msgspec.Struct as the single source of truth — models compile to SA mapped classes at startup via compile_all(). count() and UPDATE RETURNING included as first-class operations. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** use-case DSL with field refs, compute, rules and typed markers. Declarative use-case definition via Input, Load, LoadById, Exists, Compute and Rule markers. Signature inspection runs once at compile time; RuntimeExecutor drives execution from an immutable ExecutionPlan. No per-request reflection. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** ApplicationInvoker and named use-case registry. Use cases and job callbacks invoke other use cases by type through ApplicationInvoker without direct coupling. A named registry maps use-case keys to compiled instances at bootstrap, providing a stable cross-invocation contract. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** compiled model artifact and cache entity keys. compile_all() produces a typed CompiledCore artifact exposing stable entity keys used by the cache layer for deterministic repository-level invalidation across reads and writes. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** executor skips UoW for read-only use cases and GET routes. UseCase.read_only=True and all GET routes bypass UoW.begin/commit, removing at minimum one BEGIN+COMMIT round-trip from every read request on PostgreSQL. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **job:** async job domain model and orchestration primitives. Job[ResultT] base class with Celery routing ClassVars. JobHandle / JobGroup with dual-mode waiting (Celery + inline). JobCallback lifecycle with on_success/on_failure. Dispatch is transactionally safe — jobs flush on UoW commit and are cleared on rollback. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **observability:** trace_id propagation and Prometheus adapter. trace_id injected into every request context and propagated to job callbacks. MetricsAdapter protocol emits execution events; PrometheusAdapter records latency histograms and error counters with low cardinality labels. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **projection:** compiler-driven memory/SQL routing. Projections are source-agnostic at declaration time. The backend compiler decides at compile_all() whether each projection runs in-memory (relation already loaded in the active profile) or via SQL. Users declare only CountLoader, ExistsLoader, or JoinFieldsLoader — no source= parameter. Internal _Memory* and _Sql* loaders are synthesized at compile time. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **rest:** AutoCRUD and FastAPI adapter. RestInterface.auto=True generates full CRUD routes at class definition time via build_auto_routes(). OpenAPI contracts expose query params, pagination defaults, and decoupled CreateInput/UpdateInput write DTOs. Discovery engine mounts all declared interfaces at bootstrap. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* Sphinx documentation platform with full public guides. Quickstart, use-case DSL reference, AutoCRUD guide, Celery integration guide (job definition, dispatch, callbacks, YAML reference, bootstrap options, ApplicationInvoker, Docker-compose stack), and dummy-loom examples-repo walkthrough. Deployed to Read the Docs. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))


### Performance Improvements

* **engine:** UPDATE RETURNING replaces SELECT + flush + refresh. SQLAlchemyUpdateMixin.update() issues a single UPDATE ... RETURNING round-trip. Server-side onupdate expressions are pre-computed at init time and injected into the SET clause automatically. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **repository:** single-query total count for offset pagination. list_with_query with PaginationMode.OFFSET issues a single SELECT COUNT(*) instead of a separate full-table scan, eliminating one round-trip per paginated list operation. ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
