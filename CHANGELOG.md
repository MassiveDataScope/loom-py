# Changelog

## [12.6.0](https://github.com/MassiveDataScope/loom-py/compare/v12.5.1...v12.6.0) (2027-01-02)


### Features

* **streaming:** let sinks write what they hold on demand ([#1030](https://github.com/MassiveDataScope/loom-py/issues/1030)) ([5e847a4](https://github.com/MassiveDataScope/loom-py/commit/5e847a4c943bc31404efd8f74237d49e52607474))


### Bug Fixes

* **streaming:** keep node spans in their message's trace ([#1028](https://github.com/MassiveDataScope/loom-py/issues/1028)) ([01096df](https://github.com/MassiveDataScope/loom-py/commit/01096df1f5237e15d8b131673973a67191de5a54))
* **tracing:** make trace ids random in the bits samplers read ([#1026](https://github.com/MassiveDataScope/loom-py/issues/1026)) ([fa0d8c4](https://github.com/MassiveDataScope/loom-py/commit/fa0d8c49b616c534e0be3436fff8a1526718433e))


### Performance Improvements

* **observability:** build no span or event that nobody receives ([#1022](https://github.com/MassiveDataScope/loom-py/issues/1022)) ([8409e45](https://github.com/MassiveDataScope/loom-py/commit/8409e45d873bdff0fa04122d239f280fe8fa1121))
* **observability:** skip the spans the sampler drops ([#1027](https://github.com/MassiveDataScope/loom-py/issues/1027)) ([a9ab472](https://github.com/MassiveDataScope/loom-py/commit/a9ab47236cf89a23a3ce37341736d30b078c19d8))
* **streaming:** bound the memory of the Kafka consumer queue ([#1023](https://github.com/MassiveDataScope/loom-py/issues/1023)) ([5090cca](https://github.com/MassiveDataScope/loom-py/commit/5090cca835d25d918fff1638e8b3a4857195eaa9))

## [12.5.1](https://github.com/MassiveDataScope/loom-py/compare/v12.5.0...v12.5.1) (2027-01-01)


### Bug Fixes

* **deps:** require a pyarrow without the Brotli out-of-bounds write ([#1020](https://github.com/MassiveDataScope/loom-py/issues/1020)) ([6b0c2fc](https://github.com/MassiveDataScope/loom-py/commit/6b0c2fc66299fa6869a16ee95ab0f02f73a42403))


### Performance Improvements

* **rest:** start without alembic or unserved OpenAPI schemas ([#1016](https://github.com/MassiveDataScope/loom-py/issues/1016)) ([7044c7f](https://github.com/MassiveDataScope/loom-py/commit/7044c7fe63aee9125fb15f40fca23b66c0f66c75))

## [12.5.0](https://github.com/MassiveDataScope/loom-py/compare/v12.4.0...v12.5.0) (2026-12-29)


### Features

* **auth:** Lambda services trust the claims API Gateway verified ([#1002](https://github.com/MassiveDataScope/loom-py/issues/1002)) ([53bac5f](https://github.com/MassiveDataScope/loom-py/commit/53bac5f0bb0f5fd17f723ec08805f87ba4a51239))
* **auth:** people sign in from a browser through an OpenID provider ([#1010](https://github.com/MassiveDataScope/loom-py/issues/1010)) ([6f53a61](https://github.com/MassiveDataScope/loom-py/commit/6f53a619963ede99cffa3faabca0a22854296266))
* **auth:** provider cognito accepts the access tokens of an app client ([#1013](https://github.com/MassiveDataScope/loom-py/issues/1013)) ([2f3182f](https://github.com/MassiveDataScope/loom-py/commit/2f3182f04e9d53143a54e77b62681c5c939e01da))
* **auth:** the page gets tokens from its session and signs out ([#1011](https://github.com/MassiveDataScope/loom-py/issues/1011)) ([b90e90e](https://github.com/MassiveDataScope/loom-py/commit/b90e90e3c6e0d0c9ba62c6d612e9fb01dca88457))
* **auth:** verify tokens with the keys an identity provider publishes ([#1008](https://github.com/MassiveDataScope/loom-py/issues/1008)) ([2cd6c1e](https://github.com/MassiveDataScope/loom-py/commit/2cd6c1eddc00974d1b5c65d469a468a7d9d49793))
* **testing:** a test client can state who is calling ([#1004](https://github.com/MassiveDataScope/loom-py/issues/1004)) ([0213729](https://github.com/MassiveDataScope/loom-py/commit/0213729403cd5e400a1556524ff0bafa91c90347))
* **testing:** ApiTestClient tests the API as deployed ([#1005](https://github.com/MassiveDataScope/loom-py/issues/1005)) ([379ae42](https://github.com/MassiveDataScope/loom-py/commit/379ae42b2d4a6f3b1d7061a5ae4d2237f635a334))


### Bug Fixes

* **testing:** a Lambda under test opens only the secrets of its service ([#1007](https://github.com/MassiveDataScope/loom-py/issues/1007)) ([2ba74a7](https://github.com/MassiveDataScope/loom-py/commit/2ba74a7fcf2d99810f96603e5926d0055f40c5ca))

## [12.4.0](https://github.com/MassiveDataScope/loom-py/compare/v12.3.0...v12.4.0) (2026-12-28)


### Features

* **stores:** a database user per service, and the schema in the deploy manifest ([#1000](https://github.com/MassiveDataScope/loom-py/issues/1000)) ([9a8f12f](https://github.com/MassiveDataScope/loom-py/commit/9a8f12f4157f32e38db604985cad6f3a8cbb3180))
* **stores:** a migration checks the schema against the models before it commits ([#985](https://github.com/MassiveDataScope/loom-py/issues/985)) ([2cbe344](https://github.com/MassiveDataScope/loom-py/commit/2cbe344f8867ecaa819bf144dc3785a653005d83))
* **stores:** a migration refuses changes its review cannot undo ([#986](https://github.com/MassiveDataScope/loom-py/issues/986)) ([350068b](https://github.com/MassiveDataScope/loom-py/commit/350068bb0641326e668bf0c473a35a051928a3ee))
* **stores:** a Postgres store logs in to RDS with an IAM token ([#983](https://github.com/MassiveDataScope/loom-py/issues/983)) ([450b0fd](https://github.com/MassiveDataScope/loom-py/commit/450b0fdee447656e3b8955d6c02398c47c5bf2f8))
* **stores:** apply every migration group in one call ([#999](https://github.com/MassiveDataScope/loom-py/issues/999)) ([2550482](https://github.com/MassiveDataScope/loom-py/commit/2550482723ab8014eaaecce1e545fcd1f76e2494))
* **stores:** autogenerate protects tables that already hold data ([#988](https://github.com/MassiveDataScope/loom-py/issues/988)) ([dacfd23](https://github.com/MassiveDataScope/loom-py/commit/dacfd23a49d5de14999e5060734d8ac60465602e))
* **stores:** database users that reach every row without a guard ([#991](https://github.com/MassiveDataScope/loom-py/issues/991)) ([e525912](https://github.com/MassiveDataScope/loom-py/commit/e52591274a418654e9eafb1ce59ea4e4fbb2678e))
* **stores:** encrypt marked model fields at rest ([#990](https://github.com/MassiveDataScope/loom-py/issues/990)) ([17b7335](https://github.com/MassiveDataScope/loom-py/commit/17b7335f3cbffe1450a2a5b8abf5fbbff31f73ac))
* **stores:** grants on unscoped tables follow the model ([#989](https://github.com/MassiveDataScope/loom-py/issues/989)) ([50a78c8](https://github.com/MassiveDataScope/loom-py/commit/50a78c876e8901b767d968e299987ef38ef6dd8d))
* **stores:** loom schema bootstrap prepares a store without a guard ([#994](https://github.com/MassiveDataScope/loom-py/issues/994)) ([a341201](https://github.com/MassiveDataScope/loom-py/commit/a341201c7bc7143b889a45251f9211d22df8198c))
* **stores:** migrate a store without scoped tables ([#997](https://github.com/MassiveDataScope/loom-py/issues/997)) ([27f92f1](https://github.com/MassiveDataScope/loom-py/commit/27f92f170191ced827982d45fa0a0683e164b8bc))
* **stores:** protect scoped tables without a guard ([#987](https://github.com/MassiveDataScope/loom-py/issues/987)) ([5c3134d](https://github.com/MassiveDataScope/loom-py/commit/5c3134d106ab023785fb529d68b75a94a721708f))
* **stores:** range-partitioned scoped tables without a guard ([#996](https://github.com/MassiveDataScope/loom-py/issues/996)) ([9a74f54](https://github.com/MassiveDataScope/loom-py/commit/9a74f5460b82695aacb84aed7dbce8e0502e9268))
* **stores:** several migration trees on one store ([#998](https://github.com/MassiveDataScope/loom-py/issues/998)) ([205f824](https://github.com/MassiveDataScope/loom-py/commit/205f824a933b3535430be53c964a8c5090ccabe1))

## [12.3.0](https://github.com/MassiveDataScope/loom-py/compare/v12.2.0...v12.3.0) (2026-12-26)


### Features

* **core:** the error of a missing package names app.code_path ([#962](https://github.com/MassiveDataScope/loom-py/issues/962)) ([0cd1bf0](https://github.com/MassiveDataScope/loom-py/commit/0cd1bf07e1edf670f5f2784292e90b0f87c5a01f))
* **devtools:** docs_get returns a section with those below it ([#963](https://github.com/MassiveDataScope/loom-py/issues/963)) ([582c100](https://github.com/MassiveDataScope/loom-py/commit/582c10074419eaafe1bad347f4a342a778c24d8c))
* **dynamodb:** a model declares the partition key, sort key and expiry of its table ([#971](https://github.com/MassiveDataScope/loom-py/issues/971)) ([2ec99e5](https://github.com/MassiveDataScope/loom-py/commit/2ec99e55c662437ae88ccc7764c9f12a21d8970d))
* **etl:** a model declares its lake partition columns ([#974](https://github.com/MassiveDataScope/loom-py/issues/974)) ([6dad509](https://github.com/MassiveDataScope/loom-py/commit/6dad5090737dbc3d23d427d973b4391ad838f8c6))
* **etl:** FromTable reads the Mongo collections a route sends to a store ([#977](https://github.com/MassiveDataScope/loom-py/issues/977)) ([0e0d689](https://github.com/MassiveDataScope/loom-py/commit/0e0d68905cd32c8ed9abfba6e48dcd290d6953d5))
* **etl:** FromTable reads the Postgres tables a route sends to a store ([#976](https://github.com/MassiveDataScope/loom-py/issues/976)) ([641bba1](https://github.com/MassiveDataScope/loom-py/commit/641bba146ce8cb53788b905a69a596c846b1509f))
* **etl:** IntoTable.upsert writes Postgres tables ([#980](https://github.com/MassiveDataScope/loom-py/issues/980)) ([6cb223a](https://github.com/MassiveDataScope/loom-py/commit/6cb223a416e9b0f1fa7238391aea5d0971107909))
* **etl:** loom check compiles the discovered pipelines ([#960](https://github.com/MassiveDataScope/loom-py/issues/960)) ([70cbd30](https://github.com/MassiveDataScope/loom-py/commit/70cbd30bfb57677544e82b6ab53faaa356a0928a))
* **serverless:** the deploy manifest publishes the shape of a DynamoDB table ([#972](https://github.com/MassiveDataScope/loom-py/issues/972)) ([84ab7e1](https://github.com/MassiveDataScope/loom-py/commit/84ab7e182934394e11460bbba7a6f9520090d6ae))


### Bug Fixes

* **etl:** a history partition scope must be part of the keys ([#967](https://github.com/MassiveDataScope/loom-py/issues/967)) ([a395669](https://github.com/MassiveDataScope/loom-py/commit/a3956695fa58dce40bfb3fc326a8e605e0ea98d1))
* **etl:** a history write clears the partitions it empties ([#968](https://github.com/MassiveDataScope/loom-py/issues/968)) ([c57d44e](https://github.com/MassiveDataScope/loom-py/commit/c57d44e69b53275226000c798a4d96dfc72dc8c5))
* **etl:** a Mongo read keeps a decimal stored as text ([#982](https://github.com/MassiveDataScope/loom-py/issues/982)) ([435a6e2](https://github.com/MassiveDataScope/loom-py/commit/435a6e2d63582a53cff32ec6f0d730ce9699a5ba))
* **etl:** generated predicates quote column names ([#973](https://github.com/MassiveDataScope/loom-py/issues/973)) ([d942c39](https://github.com/MassiveDataScope/loom-py/commit/d942c39697548840495c92c97f6d70b4e63f6d11))
* **etl:** Spark predicates match the exact text of a value ([#970](https://github.com/MassiveDataScope/loom-py/issues/970)) ([3b19dfc](https://github.com/MassiveDataScope/loom-py/commit/3b19dfc403be3a99b8e6bf1b262d17ad66e60a39))
* **etl:** upsert and update keep the Delta columns the frame lacks ([#981](https://github.com/MassiveDataScope/loom-py/issues/981)) ([2249342](https://github.com/MassiveDataScope/loom-py/commit/2249342c0c4f8e3f43ccbcd547fcffee6043a5d7))

## [12.2.0](https://github.com/MassiveDataScope/loom-py/compare/v12.1.0...v12.2.0) (2026-12-25)


### Features

* **core:** start-up and loom check refuse use cases that read missing names ([#954](https://github.com/MassiveDataScope/loom-py/issues/954)) ([aeba62c](https://github.com/MassiveDataScope/loom-py/commit/aeba62c0fcaa399db67f8cca8459ccf423a0aa94))
* **devtools:** api_get lists the members a class defines ([#950](https://github.com/MassiveDataScope/loom-py/issues/950)) ([32cbaf4](https://github.com/MassiveDataScope/loom-py/commit/32cbaf4e7a5aa05186933dbdadf3a79ccefd5ca4))
* **devtools:** ship a Claude Code plugin with the skill and the server ([#948](https://github.com/MassiveDataScope/loom-py/issues/948)) ([59b57a2](https://github.com/MassiveDataScope/loom-py/commit/59b57a22e00ef4412df072bba42ce29194560ee8))
* **devtools:** the project instructions start from the recipes ([#959](https://github.com/MassiveDataScope/loom-py/issues/959)) ([6af3669](https://github.com/MassiveDataScope/loom-py/commit/6af3669e6d7ffcf14c79112ab55339ed6cddf1d8))
* **etl:** run on Polars 2.2 ([#952](https://github.com/MassiveDataScope/loom-py/issues/952)) ([851368e](https://github.com/MassiveDataScope/loom-py/commit/851368e590ad5d73e7fe2f3e03e283c857cce1fd))
* **testing:** ScopedPostgres runs a TestApp under row-level security ([#957](https://github.com/MassiveDataScope/loom-py/issues/957)) ([5bba63a](https://github.com/MassiveDataScope/loom-py/commit/5bba63a8fff253873209eff762e9e8e77833837d))


### Bug Fixes

* **devtools:** docs_get returns the code of included examples ([#949](https://github.com/MassiveDataScope/loom-py/issues/949)) ([f046995](https://github.com/MassiveDataScope/loom-py/commit/f046995f7fc68c62e8e6c8c74a7a6ac02ad40e86))

## [12.1.0](https://github.com/MassiveDataScope/loom-py/compare/v12.0.0...v12.1.0) (2026-12-23)


### Features

* add loom-devtools, an MCP server that answers from the installed loom ([#944](https://github.com/MassiveDataScope/loom-py/issues/944)) ([0e98679](https://github.com/MassiveDataScope/loom-py/commit/0e9867916dc20b5bf808c14d191c58a47617d3fe))
* **cli:** loom check reports as JSON with --format json ([#941](https://github.com/MassiveDataScope/loom-py/issues/941)) ([2d31aba](https://github.com/MassiveDataScope/loom-py/commit/2d31abafd08c5f831245d40338e79709abdfd362))
* **cli:** other packages add loom subcommands through loom.cli.commands ([#942](https://github.com/MassiveDataScope/loom-py/issues/942)) ([1ff9f0c](https://github.com/MassiveDataScope/loom-py/commit/1ff9f0cc05b77aa9b70fcbf798157682979a7ae5))


### Bug Fixes

* **devtools:** report an extra this Python is too new for as missing ([#946](https://github.com/MassiveDataScope/loom-py/issues/946)) ([7ac505e](https://github.com/MassiveDataScope/loom-py/commit/7ac505eeebde6c70fc41f891a23bf3775b3dc5cd))

## [12.0.0](https://github.com/MassiveDataScope/loom-py/compare/v11.1.0...v12.0.0) (2026-12-23)

**Upgrading from 11.x:** every breaking change and what to do is in the [upgrade guide](https://github.com/MassiveDataScope/loom-py/blob/v12.0.0/docs/migration/12.0.md).


### ⚠ BREAKING CHANGES

* **stores:** move the ports to loom.core.stores and every backend to loom.stores
* **stores:** replace the persistence section with stores.settings
* **stores:** turn cursor paging on by configuring stores.settings.cursors
* **stores:** pin the transaction isolation of a store with isolation_level
* **stores:** relations are read-only projections and writes refuse relation values
* **stores:** store errors name fields and never row values
* **repository:** one write contract decides what every store writes
* **core:** Kernel is the only builder of the application core
* **composition:** compose, check and serve an application through Project
* **discovery:** find components by scanning app.packages
* **config:** load every application configuration one way
* **rest:** application creation goes through configuration
* **rest:** a generated operation its store cannot serve refuses start-up
* **rest:** FastAPI and Lambda honour one REST defaults declaration
* **http:** move auth, errors, CORS and headers to loom.http, and FastAPI to loom.http.fastapi
* **aws:** build AWS clients from AwsClientConfig behind one aws extra
* **jobs:** one outcome model and one runner for every job transport
* **jobs:** rename dispatch to dispatch_after_commit and add dispatch_now
* **jobs:** discover job callbacks as JobCallback subclasses
* **celery:** record a rejected job as failed, without requeue
* **lambda:** settle each SQS message by the outcome of its job
* **logging:** log with the standard library and name every event loom.*
* **logging:** security events name the caller by a keyed hash
* **etl:** loom.etl exports nothing; import each name from its sub-package
* **etl:** rename checkpoint to temp for the data one step leaves another
* **etl:** a run takes its attempt as one RunAttempt with a run key
* **etl:** locate every table through one StorageLocator
* **etl:** a retried step replaces its fan-in temp instead of adding rows
* **prefect:** name the run key as the ETL core does and run one at a time per key
* **testing:** rename the test factories and give each model one repository source
* **rest:** a deployed application that authenticates declares the routes added by hand
* **jobs:** a job that declares __retries__ is refused
* **core:** a Patch field takes no default
* **sql:** SQL errors and logs hide the values of the query
* **ai:** a hook or loader that expects run data in an Internal or Computed field is refused
* require Python 3.12

### Features

* **celery:** record a rejected job as failed, without requeue ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **cli:** loom deploy verify composes each Lambda function as at start-up ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **cli:** loom serve starts the application of a configuration directory ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **config:** find the configuration in LOOM_CONFIG_DIR or ./config ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **config:** open only the stores and secrets a service declares ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **discovery:** find components by scanning app.packages ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** a loom model is the schema of an ETL table ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** a run takes its attempt as one RunAttempt with a run key ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** maintenance checkpoints and cleans the Delta log ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** one coordinator runs a deployment for any launcher ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **http:** decide authentication at the matched route ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **http:** serve and advertise A2A 0.3 ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **jobs:** discover job callbacks as JobCallback subclasses ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **jobs:** one outcome model and one runner for every job transport ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **jobs:** rename dispatch to dispatch_after_commit and add dispatch_now ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **lambda:** settle each SQS message by the outcome of its job ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **logging:** publish the log names contract ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **logging:** security events name the caller by a keyed hash ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **model:** business keys and derived keys ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **model:** partial non-unique indexes with __partial_indexes__ ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **prefect:** name the run key as the ETL core does and run one at a time per key ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* require Python 3.12 ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **rest:** a deployed application that authenticates declares the routes added by hand ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **rest:** a generated operation its store cannot serve refuses start-up ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **rest:** FastAPI and Lambda honour one REST defaults declaration ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **serverless:** declare every service, queue and job in one section ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** create_many skips existing rows by primary or business key ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** look up a repository by model or table through RepositoryCatalog ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** pin the transaction isolation of a store with isolation_level ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** turn cursor paging on by configuring stores.settings.cursors ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **testing:** build valid test instances with make ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **testing:** TestApp runs a test on the real composed application ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))


### Bug Fixes

* **ai:** a hook or loader that expects run data in an Internal or Computed field is refused ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **core:** a Patch field takes no default ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **errors:** loom messages never copy the text of a foreign failure ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** a retried step replaces its fan-in temp instead of adding rows ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** an attempt that lost its run key starts no other step or write ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** chained FromTable.where() calls add their predicates ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** ClickHouse sources bind predicate values as parameters ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** read DynamoDB numbers of up to 38 digits ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **jobs:** a job that declares __retries__ is refused ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **model:** mask secret-named entries in every struct display ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **sql:** SQL errors and logs hide the values of the query ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** store errors name fields and never row values ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))


### Performance Improvements

* **etl:** run the step plan once on every Polars write ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))


### Code Refactoring

* **aws:** build AWS clients from AwsClientConfig behind one aws extra ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **composition:** compose, check and serve an application through Project ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **config:** load every application configuration one way ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **core:** Kernel is the only builder of the application core ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** locate every table through one StorageLocator ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** loom.etl exports nothing; import each name from its sub-package ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **etl:** rename checkpoint to temp for the data one step leaves another ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **http:** move auth, errors, CORS and headers to loom.http, and FastAPI to loom.http.fastapi ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **logging:** log with the standard library and name every event loom.* ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **repository:** one write contract decides what every store writes ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **rest:** application creation goes through configuration ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** move the ports to loom.core.stores and every backend to loom.stores ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** relations are read-only projections and writes refuse relation values ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **stores:** replace the persistence section with stores.settings ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))
* **testing:** rename the test factories and give each model one repository source ([f43bdae](https://github.com/MassiveDataScope/loom-py/commit/f43bdaebeb6c5325db6b64034190eec2505858a1))

## [11.1.0](https://github.com/MassiveDataScope/loom-py/compare/v11.0.1...v11.1.0) (2026-12-09)

### Features

* **cache:** `CacheGateway.take()` returns a stored value and deletes its key, so only one of several concurrent calls gets it ([#697](https://github.com/MassiveDataScope/loom-py/pull/697))

## [11.0.1](https://github.com/MassiveDataScope/loom-py/compare/v11.0.0...v11.0.1) (2026-12-04)

### ⚠ BREAKING CHANGES

* **prefect:** Run notification hooks on Prefect 3 `on_crashed` as well as `on_failure` ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))
* **prefect:** Reject empty flow or deployment names and names containing `/` with `ValueError` at flow creation ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))

### Features

* **prefect:** several deployments may group under one flow, e.g. `orders-ledger/daily` and `orders-ledger/replay-model-by-day` ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))
* **prefect:** a `notifications` entry takes `on_crashed`; unset, it follows `on_failure` ([#639](https://github.com/MassiveDataScope/loom-py/pull/639))

## [11.0.0](https://github.com/MassiveDataScope/loom-py/compare/v10.7.1...v11.0.0) (2026-11-15)

### ⚠ BREAKING CHANGES

* **core:** `create_kernel` now runs `kernel.factory.verify()` before returning ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `bind_agent_resolver`, `bind_mcp_resolver` and `create_kernel` require an `ExecutionResolver` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **rest:** `LoomRestAdapter.handle()` and `LoomAdapter` take the use case class and build it inside its execution ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a sealed container refuses every change ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** sealing a container freezes its execution kinds ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` refuses with `BootstrapError` a module that binds a key the kernel binds itself ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `ExecutionPlan.agent_bindings` and `mcp_bindings` are read-only properties, no longer constructor fields ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **execution, identity:** the identity a request runs as governs everything that request causes, for its whole life ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** an `Agent()` or `Mcp()` handle, and the `mcp()` and `sql()` grant views an agent handle returns, hold no identity ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `HealthState` is a `StrEnum` (`OK`, `DEGRADED`, `UNAVAILABLE`) instead of a `Literal` alias ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `loom.ai.runtime._hooks`, `_conversation` and `_bounded` merge into `loom.ai.runtime._turn` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application validates its container when it is sealed, not right after its modules ran ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application analyses its dependency graph after registration and refuses it with the path from the root ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** `Scope.REQUEST` means one instance per execution, shared by its tasks; a nested execution gets its own ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a class bound with `register(Port, Impl)` gets its required constructor parameters from the container ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a factory function bound with `register` or `register_default` gets its required parameters from the container ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** start-up walks, for each root, every execution-kind declaration reached through the dependency graph ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** a composed application's seal builds its singletons with no execution ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** before seal, registering a key again drops only that key's built instance ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `RuntimeExecutor.run` builds the use case or job inside its execution context, before `EXEC_START` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `ComputeStep` and `RuleStep` are one class, `CommandStep`; both old names stay as aliases ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `RuntimeEvent.status` and `error_kind` are typed as the `Status` and `Phase` string enums, with the same values ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** every attempted execution logs exactly one line, its terminal outcome ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** compiling a use case logs one info line, `[BOOT] Compiled UseCase` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** an execution declaring `Caller()`, `Agent()` or `Mcp()` with no identity raises `MissingCaller` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **execution:** `ExecutionKinds.resolve` raises `UnboundKind` for a kind with no resolver bound ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** a writing use case or job run read-only is refused with `UndeclaredStoreWrite` before it is built ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use cases:** an unresolved `Agent()`, `Mcp()` or `Caller()` marker raises `MarkerNotResolved` on first attribute use ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** `loom.composition.build` no longer re-exports `configure_job_service`, `add_code_path` and other helpers ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** every entry point checks `Mcp()` declarations before `Agent()` ones, each in an error of its own ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `StateShape` computes its `defaults` when built, and `resolve()` returns the caller's state or those defaults ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** the agent runtime refuses to start with `INVOKER_BOUND` or `USECASE_INVOKER_MISSING` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `McpGrantView.tools()` (an agent handle's `mcp(server).tools()`) requires an authenticated caller inside an execution, as `call()` does ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `AgentHealth.checks` is typed `Mapping[str, HealthState]` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** an interrupted MCP call through an agent or `Mcp()` handle raises the session's own `McpCallInterrupted` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** with both `Agent()` and `Mcp()`, resolvers run in declaration order; agents no longer go first ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** start-up reads every `Agent()` and `Mcp()` the dependency graph reaches, not only those in `execute()` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline `JobHandle.wait()` on a failed job raises `JobFailedError`; it used to raise `IndexError` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a failed job logs one line, the executor's `[FAIL]`, which now carries `committed` and `failures` when post-commit actions failed ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a dispatch with `on_success` or `on_failure` refuses a payload holding a reserved key such as `job_id` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery callback whose plain `def` hook returns an awaitable raises `TypeError` and closes it, instead of dropping it unawaited ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **stores:** the unit-of-work log events are the members of `UowEvent`; the logged strings do not change ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use_case:** `Rule` is a frozen value ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))

### Features

* **testing:** `GoldenHarness` binds adapters, fake ports and `Agent()` and `Mcp()` doubles ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **etl:** `ExtraFieldsMode` (`IGNORE`, `WARN`, `CAPTURE`, `ERROR`) is exported from `loom.etl.declarative.source` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **docs:** a ports and adapters guide, `docs/guides/ports-and-adapters.md` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a composed application logs one structured info event, `loom.composition.composed` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** `CompositionSource.load(*config_paths, ...)` loads a source as `load_source` does; `load_source` stays ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** each singleton is built once under its own lock, and no container lock is held while a provider runs ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **di:** `loom.core.execution.per_execution(key, make)` returns a callable building one value per execution (fresh outside one) ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `GoldenHarness.run` builds the use case inside its execution, so a constructor `Caller()` gets the `identity` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `UseCaseTest` binds its `Agent()` and `Mcp()` doubles through execution resolvers, for adapters too ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `RuntimeExecutor(builder=...)` builds the class `run(type)` executes; `create_kernel` passes its factory's `build` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` takes `agent_resolver=` and `mcp_resolver=` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **deprecation:** `bootstrap_app` warns with a `DeprecationWarning`; use `create_app` or `create_kernel` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **deprecation:** `UseCaseFactory` over a default `LoomContainer()` warns as deprecated and adopts the use-case reading ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `HttpTestHarness.build_app` composes through the same pipeline as `create_app`, with `Recipe.lenient` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **testing:** `HttpTestHarness.inject_repo` also binds the fake under each capability its class declares ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** the application's `ApplicationInvoker` is resolved once ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** `CompiledOutputHook` and `CompiledConversation` share the base `CompiledUseCaseCall` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))

### Bug Fixes

* **composition:** a composed application builds one `RuntimeExecutor`, not a throwaway one first ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** job callbacks run inside an execution acting as the identity captured when the job was dispatched ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **engine:** `RuntimeExecutor` is split by its reasons to change ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **composition:** a use case built through `UseCase.__init__` reaches its main repository in the start-up graph ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **use cases:** `UseCaseFactory` builds a use case or job through its plan, compiled once from the container's graph ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **core:** `create_kernel` builds one `RuntimeExecutor` and validates its container once, with the kernel's keys bound ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **cache:** binding your own `RepositoryDecorator` with no `cache:` section now logs `CacheDecoratorAlreadyRegistered` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** a tool call refused for the caller now fails the run with `UNAUTHORIZED`, never retried ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **ai:** a `usecase` tool no longer reads the dependency bundle, so a bundle without `container` only fails the `sql` tool, the one that reads it ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline dispatch drained outside any work resumes the captured delegation, never extending it ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** an inline callback whose sync `on_success` or `on_failure` returns an awaitable has it awaited inside the callback's execution ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery failure callback reads the failed job's exception only after its caller passes the deadline check ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **jobs:** a Celery callback task decides per request whether an async hook may fall back to `asyncio.run` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))
* **rest:** an agent or MCP handle refusing its caller in a use case answers `401` if anonymous, else `403` ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))

### Performance Improvements

* **plugins:** `list_entry_points` reads installed distributions once per group per process ([#494](https://github.com/MassiveDataScope/loom-py/pull/494))

## [10.7.1](https://github.com/MassiveDataScope/loom-py/compare/v10.7.0...v10.7.1) (2026-11-13)

### Features

* **ai:** `ai.mcp_servers.<name>.allow_private_plaintext` admits an `http://` URL only a private network reaches ([#493](https://github.com/MassiveDataScope/loom-py/pull/493))

## [10.7.0](https://github.com/MassiveDataScope/loom-py/compare/v10.6.0...v10.7.0) (2026-11-12)

### ⚠ BREAKING CHANGES

* **ai:** a failed MCP call that may have run on the server raises the new `MCP_CALL_INTERRUPTED` ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))
* **ai:** an agent run whose MCP call is interrupted now fails with `MCP_CALL_INTERRUPTED` and is not replayed ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))

### Features

* **lambda:** a Lambda function hosts the `ai` section and manifest `AGENTS` on every trigger (`http`, `jobs`, `eventbridge`, `s3`, `sns`, `schedule`) ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))
* **ai:** one MCP session per server is shared by `Mcp()`, `handle.mcp()`, `remote()` and model calls ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))

### Bug Fixes

* **ai:** an agent granted a server that did not connect at start-up connects on each listing or tool call ([#491](https://github.com/MassiveDataScope/loom-py/pull/491))

## [10.6.0](https://github.com/MassiveDataScope/loom-py/compare/v10.5.0...v10.6.0) (2026-11-12)

### Features

* **model:** `StrictStruct` (`loom.core.model`): base for contracts the application owns ([#490](https://github.com/MassiveDataScope/loom-py/pull/490))
* **model:** type checkers (ty, pyright, mypy) now see that a `LoomFrozenStruct` subclass inherits `frozen`; no need to repeat `frozen=True` ([#490](https://github.com/MassiveDataScope/loom-py/pull/490))

## [10.5.0](https://github.com/MassiveDataScope/loom-py/compare/v10.4.1...v10.5.0) (2026-11-11)

### Features

* **rest:** a `LoomError` subclass declares its own HTTP answer through `http_status` ([#489](https://github.com/MassiveDataScope/loom-py/pull/489))

## [10.4.1](https://github.com/MassiveDataScope/loom-py/compare/v10.4.0...v10.4.1) (2026-11-08)

### ⚠ BREAKING CHANGES

* **ai:** the `ai-harness` extra requires `pydantic-ai-harness>=0.66`, which fixes a tool-call limit bypass ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a `skills` grant reads its library through its own read-only workspace, never attached to the run ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a tool call ending `retried`, `failed`, `denied` or `interrupted` streams as `tool_result` with `ok: false` ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** from `pydantic-ai-slim` 2.66, a Bedrock Claude request with no `max_tokens` is streamed behind the scenes ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))
* **ai:** a `UsageLimitUnavailableWarning` is classified `COST_NOT_MEASURABLE`, not `PROVIDER_UNAVAILABLE` ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))

### Bug Fixes

* **ai:** MCP servers with `bearer`, `static` or callable `auth` receive their credentials again with `pydantic-ai-slim` 2.66 ([#481](https://github.com/MassiveDataScope/loom-py/pull/481))

## [10.4.0](https://github.com/MassiveDataScope/loom-py/compare/v10.3.0...v10.4.0) (2026-11-08)

### ⚠ BREAKING CHANGES

* **security:** JWT hardening aligned with ISO/IEC 27001:2022 A.8.5 and A.8.24 ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))
* **security:** RSA keys under 2048 bits, blank HS secrets and asymmetric keys used as HS secrets are refused ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))

### Features

* **security:** each JWT public key verifies only its own algorithm, declared in `public_keys` ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))
* **config:** a built-in `file` resolver, `${file:...}`, reads a local file or a cloud object ([#479](https://github.com/MassiveDataScope/loom-py/pull/479))

## [10.3.0](https://github.com/MassiveDataScope/loom-py/compare/v10.2.0...v10.3.0) (2026-11-08)

### ⚠ BREAKING CHANGES

* **lambda:** `identity` is required on `eventbridge`, `s3`, `sns` and `schedule` triggers ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))

### Features

* **audit:** a model marked `Audited` records inserts, deletes and value-changing updates in its store's `audit_log` ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** every transaction on an external Postgres store sets `loom.actor.subject`, `loom.trace_id` and related ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** the identity of an event trigger acts on behalf of the caller AWS recorded ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **cli:** `loom schema bootstrap`, `loom schema verify` and `loom schema audit drop-expired` ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **audit:** audit log partitions are UTC months kept twelve months ahead; fewer than three fails `verify` ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))
* **check:** `loom check --deploy` warns (`loom.audit.W001`) about a store whose audit is disabled ([#477](https://github.com/MassiveDataScope/loom-py/pull/477))

## [10.2.0](https://github.com/MassiveDataScope/loom-py/compare/v10.1.0...v10.2.0) (2026-11-06)

### ⚠ BREAKING CHANGES

* **lambda:** the deploy manifest reuses the loader through `served_routes`, and `FunctionManifest.event` is a `dict` ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** one adapter, `LambdaAdapter`, serves every Lambda function: it binds the handler of the trigger the deployed function declares ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** replace `LambdaHTTPAdapter` and `LambdaSQSAdapter` with `LambdaAdapter` ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** replace `lambda.functions.<f>.http` with `lambda.functions.<f>.trigger`, and move `auth` under it ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **lambda:** Use `loom.serverless.aws.lambda_.triggers.http` in place of `loom.serverless.aws.lambda_.http` ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **config:** a `config.overridable` entry reaching `lambda.handler`, `app.discovery` or a trigger stops every load ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **errors:** Split `loom.core.errors` into `base`, `domain`, `auth`, `model`, `jobs`, `stores` and `codes` ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **errors:** a `LoomError` code is a catalogue member typed `StrEnum`, never a literal string ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **errors:** every error belongs to a family ([#476](https://github.com/MassiveDataScope/loom-py/pull/476))
* **lambda:** The deployment manifest advances to `manifest_version: 2` ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **rest:** `loom.rest.E001` checks `lambda.functions.<name>.trigger.auth` for a configured mechanism ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))
* **testing:** replace `sqs_record` and `sqs_raw_record` with `LambdaEvent.jobs` and `LambdaEvent.sqs_record` ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))

### Features

* **lambda:** event triggers run a job for each event, as the configured identity only ([#473](https://github.com/MassiveDataScope/loom-py/pull/473))

### Bug Fixes

* **deps:** bump oauthlib to 4.0.1 for CVE-2026-49272 ([#475](https://github.com/MassiveDataScope/loom-py/pull/475))

## [10.1.0](https://github.com/MassiveDataScope/loom-py/compare/v10.0.0...v10.1.0) (2026-11-05)

### Features

* **stores:** `operation_session()` gives raw SQL the session its operation runs in, as a repository's ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))
* **stores:** reads on a store the invocation did not enlist run in their own transaction, never committed ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))
* **stores:** a failed own transaction logs `OperationSessionRollback`, not `RepositorySessionRollback` ([#472](https://github.com/MassiveDataScope/loom-py/pull/472))

### Bug Fixes

* **deps:** patch 34 Dependabot alerts and gate PRs on a dependency audit (T128) ([#468](https://github.com/MassiveDataScope/loom-py/pull/468))

## [10.0.0](https://github.com/MassiveDataScope/loom-py/compare/v9.2.0...v10.0.0) (2026-11-05)

### ⚠ BREAKING CHANGES

* **rest:** `loom.rest.E001` also fails a `lambda.functions.<name>.auth` that names no mechanism ([#462](https://github.com/MassiveDataScope/loom-py/pull/462))
* **stores:** `Application.path` (`loom.core.locator`) is derived from the new `Application.store` and is no longer a constructor argument ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **ai:** a `5xx` `/run` body carries a fixed message instead of the run error's ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **jobs:** job attributes such as `__queue__` no longer reflect `jobs.<Job>`; read `application.job_settings` ([#456](https://github.com/MassiveDataScope/loom-py/pull/456)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** a write to an undeclared store raises `UndeclaredStoreWrite`, where it raised `ForeignSessionError` ([#453](https://github.com/MassiveDataScope/loom-py/pull/453)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460))
* **stores:** `with_session_scope` takes `write=True` or `write=False`; bare `@with_session_scope` fails at import ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#453](https://github.com/MassiveDataScope/loom-py/pull/453))
* **stores:** `loom.core.transaction` is removed (`in_atomic_transaction`, `open_atomic_transaction`, `close_atomic_transaction`) ([#464](https://github.com/MassiveDataScope/loom-py/pull/464))
* **stores:** `clear_pending_dispatches()` drops the invocation's pending job dispatches, never a cache invalidation ([#455](https://github.com/MassiveDataScope/loom-py/pull/455))
* **stores:** a read-only execution writes to no store: a write raises `UndeclaredStoreWrite` instead of committing ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `async with uow:` inside a running invocation raises `UnitOfWorkInsideScope` ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** an unknown commit result is `Uncertain`, not a rollback ([#457](https://github.com/MassiveDataScope/loom-py/pull/457)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** the `active_session` properties are the only public way to read a store's session ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** a SQLAlchemy repository refuses a `session=` that is not the invocation's session for its store ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** DynamoDB writes pass the same checks before any call to AWS, and `delete` is conditional ([#457](https://github.com/MassiveDataScope/loom-py/pull/457)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** in the wiring API, `uow_factory=` becomes `coordinator=` and `Recipe.backend` becomes `Recipe.default_backend` ([#411](https://github.com/MassiveDataScope/loom-py/pull/411)) ([#431](https://github.com/MassiveDataScope/loom-py/pull/431)) ([#432](https://github.com/MassiveDataScope/loom-py/pull/432)) ([#438](https://github.com/MassiveDataScope/loom-py/pull/438)) ([#459](https://github.com/MassiveDataScope/loom-py/pull/459)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** a Postgres role that is a superuser or has `BYPASSRLS` is refused at startup in every mode ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** elevation is routed per store ([#450](https://github.com/MassiveDataScope/loom-py/pull/450)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** `elevate()` in a read-only execution, REST GET routes included, raises `ReadOnlyElevation` ([#450](https://github.com/MassiveDataScope/loom-py/pull/450)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rls:** scope sources are bound at composition: every `schema.scopes` binding is validated at startup ([#456](https://github.com/MassiveDataScope/loom-py/pull/456)) ([#460](https://github.com/MassiveDataScope/loom-py/pull/460)) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **rest:** a `5xx` body no longer carries the error's message, only a fixed one ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **identity:** the executor binds the identity it is given for the whole execution, so `Caller()` and row-level security always agree ([#442](https://github.com/MassiveDataScope/loom-py/pull/442))
* **serverless:** pick the adapter from app.entry and serve several Lambdas from one YAML (US8 T061, T062) ([#440](https://github.com/MassiveDataScope/loom-py/pull/440))

### Features

* **jobs:** `app.job_service` names the job backend; queues in `celery.queues` go to Celery through `JobRouter` ([#411](https://github.com/MassiveDataScope/loom-py/pull/411)) ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** `app.job_service: sqs` sends each job to SQS after the commit, as a `JobEnvelope` ([#446](https://github.com/MassiveDataScope/loom-py/pull/446))
* **jobs:** an execution's SQS jobs leave after the commit in `SendMessageBatch` calls per queue, in dispatch order ([#451](https://github.com/MassiveDataScope/loom-py/pull/451))
* **lambda:** `loom deploy manifest` prints a versioned JSON manifest of each function of `lambda.functions` ([#462](https://github.com/MassiveDataScope/loom-py/pull/462))
* **testing:** Lambda functions are tested in process, without AWS, with `LambdaTestClient` and related helpers ([#452](https://github.com/MassiveDataScope/loom-py/pull/452))
* **stores:** an application composes `stores.default` and every store that holds a model (`__store__`) ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `Joined[...]` declares that a use case or job also writes to an injected repository's store ([#453](https://github.com/MassiveDataScope/loom-py/pull/453))
* **stores:** a use case or job without a main model declares its primary store with `__store__` ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `load_application(path, store=...)` loads one store's models and schema section ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** `persistence.rollback_timeout` (seconds, default 30) bounds the rollbacks of one invocation together ([#461](https://github.com/MassiveDataScope/loom-py/pull/461))
* **stores:** the store errors a caller catches, such as `StoresNotCommitted`, have public import paths ([#465](https://github.com/MassiveDataScope/loom-py/pull/465))
* **config:** a top-level `aws:` section sets the AWS client defaults every AWS product inherits ([#446](https://github.com/MassiveDataScope/loom-py/pull/446))
* **jobs:** the composition applies `jobs.<Job>.*` for every entry point, so the API process honours them too ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** choosing the job service from the `celery` section, without `app.job_service`, is now deprecated ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **jobs:** the Lambda SQS adapter logs the type of its job service instead of assuming Celery for anything that is not inline ([#444](https://github.com/MassiveDataScope/loom-py/pull/444))
* **stores:** post-commit actions run by the outcome of the stores they depend on ([#455](https://github.com/MassiveDataScope/loom-py/pull/455))
* **aws-lambda:** SQS adapter on the composed application (US8 T053, T054) ([#436](https://github.com/MassiveDataScope/loom-py/pull/436))
* **aws-lambda:** Lambda HTTP adapter over the RestInterfaces, with Mangum (US8 T050, T051, T061) ([#437](https://github.com/MassiveDataScope/loom-py/pull/437))

### Bug Fixes

* **mongo:** apply the entry point's pool profile to the repository client (T069) ([#434](https://github.com/MassiveDataScope/loom-py/pull/434))
* **jobs:** a cancelled execution no longer loses the broker sends of its commit (T081) ([#441](https://github.com/MassiveDataScope/loom-py/pull/441))
* **serverless:** a Lambda resolves only its own function's secrets (T087) ([#443](https://github.com/MassiveDataScope/loom-py/pull/443))
* **post-commit:** log each failed action after a commit, by job and task (T127) ([#466](https://github.com/MassiveDataScope/loom-py/pull/466))

## [9.2.0](https://github.com/MassiveDataScope/loom-py/compare/v9.1.0...v9.2.0) (2026-10-30)

### ⚠ BREAKING CHANGES

* **etl:** `ETLScenario` is immutable: `with_table` returns a new scenario and no longer changes the one it is called on ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))
* **etl:** `StepRunnerProto` requires `seed(..., *, schema=None)`, `seed_temp` and `run` ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))

### Features

* **etl:** `PolarsStepRunner` tests steps that use temps and real Delta targets ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))
* **etl:** the `PolarsStepRunner` reader applies what a `FromTable` or `FromFile` declares ([#422](https://github.com/MassiveDataScope/loom-py/pull/422))

## [9.1.0](https://github.com/MassiveDataScope/loom-py/compare/v9.0.0...v9.1.0) (2026-10-29)

### Features

* **etl:** `upsert(..., delete_flag=...)` deletes matched rows flagged true and does not insert unmatched ones ([#418](https://github.com/MassiveDataScope/loom-py/pull/418))
* **core:** `log_context()` adds fields to every log record emitted inside the block ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))

### Bug Fixes

* **rest:** a request body that is not well-formed JSON now answers `400`, not a generic `500` ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))
* **rest:** the SQL endpoint answers a body that is not well-formed JSON with `400`, not `422` ([#410](https://github.com/MassiveDataScope/loom-py/pull/410))
* **etl:** unify step validation and reject unsafe parallel plans ([#404](https://github.com/MassiveDataScope/loom-py/pull/404))
* **persistence:** unify connection config and pool defaults per entry point ([#405](https://github.com/MassiveDataScope/loom-py/pull/405))
* **config:** keep secrets out of repr, logs and dumps ([#407](https://github.com/MassiveDataScope/loom-py/pull/407))

## [9.0.0](https://github.com/MassiveDataScope/loom-py/compare/v8.0.1...v9.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** `RuleViolation` and `RuleViolations` are no longer exported by `loom.core.use_case` or `loom.core.use_case.rule` ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **core:** `CachedRepository` raises `RuntimeError` for a `@cache_query` read with an unusable return annotation ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **core:** a field annotated `X | UnsetType` infers `X`'s column type ([#393](https://github.com/MassiveDataScope/loom-py/pull/393))
* **core:** a column's nullability follows its field's annotation ([#387](https://github.com/MassiveDataScope/loom-py/pull/387))
* **core:** a `uuid.UUID` field with no declared column type is now a `Uuid` column instead of `JSON` ([#385](https://github.com/MassiveDataScope/loom-py/pull/385))
* **core:** cursor signing keys are required (ADR 0004) ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** a cursor page orders only by non-null columns of a type a token carries, else answers `400` ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** one `CursorCodec` per process, registered with `register_cursor_codec` ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** the unsigned module functions `encode_cursor` and `decode_cursor` are gone ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** repositories, their registration modules and related builders require a keyword-only `cursor_codec` ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **core:** `to_column_value` is imported from `loom.core.model.convert`; it is no longer exported by `loom.core.repository.sqlalchemy.values` ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **ai:** `AgentCompilationError` takes `AgentCompilationIssue` values only ([#394](https://github.com/MassiveDataScope/loom-py/pull/394))
* **ai:** a provider's `credentials_ref` is read through `loom.core.environment.configured_variable` and may not name a `LOOM_*` variable ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** a `sortable` column must be a field of the items the route answers with, or compilation fails ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** a `QuerySpec` route that can serve cursor pages must answer items showing their primary key, or compilation fails ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))
* **rest:** `create_fastapi_app(interfaces=...)` is removed and `routes` is required; use `create_fastapi_app(result, RouteSources(python=[...]))` ([#396](https://github.com/MassiveDataScope/loom-py/pull/396))
* **rest:** the `QUERY_PARAM_*` re-exports of `loom.rest.fastapi.openapi` are removed; use `QueryParam` ([#396](https://github.com/MassiveDataScope/loom-py/pull/396))
* **etl:** `loom.etl.runner.filtering` is removed; use `loom.etl.compiler.filter_plan` ([#390](https://github.com/MassiveDataScope/loom-py/pull/390))
* **etl:** `InvalidStageError(include=...)` is removed; use `InvalidStageError(unknown=...)` or pass the names positionally ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `WithAgent(max_usd=<float>)` is removed and raises `TypeError`; pass a `Decimal`, such as `Decimal("2.50")`, or an `int` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `CheckpointCleaner` is removed; use `FsspecTempCleaner` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** the module `loom.etl.declarative.target._schema_mode` is removed; import `SchemaMode` from `loom.core.schema` (or `loom.etl`) ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `FromClickHouse.select(columns)` is removed; use `FromClickHouse.columns(*columns)` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `ClickHouseSourceSpec.table` is removed; use `ClickHouseSourceSpec.table_ref.ref` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** Remove the exported compatibility helper `loom.etl.backends.polars._reader._apply_source_schema` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `loom.etl.runner.errors` is removed; import `InvalidStageError` from `loom.etl.compiler` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **etl:** `FromClickHouse` and `ClickHouseSourceSpec` are no longer re-exported by `_clickhouse` ([#395](https://github.com/MassiveDataScope/loom-py/pull/395))
* **streaming:** `ConsumerSettings.delivery` is required ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `ConsumerSettings.enable_auto_commit` is removed, together with the `DELIVERY_CONFLICT` compile code ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `ConsumerSettings.poll_timeout_ms` is removed ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompilationError` takes `CompilationIssue` values only ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompilationError.errors` is removed ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** an `IntoTable` sink section with a key its backend does not read fails with `SINK_CONFIG_INVALID` ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `CompiledSingleSource` and `CompiledMultiSource` take a required `settings_key` ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `IntoTable` with `Backend.SQLALCHEMY` binds each column with the type core compiles for the field ([#383](https://github.com/MassiveDataScope/loom-py/pull/383))
* **streaming:** `IntoTable` with `Backend.CLICKHOUSE` hands a `date` field as a `date`, not as ISO-8601 text ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **cache:** security: the repository cache keeps each caller's entries apart ([#386](https://github.com/MassiveDataScope/loom-py/pull/386))
* **core:** pagination cursors are signed and decoded strictly (ADR 0004) ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))

### Features

* **core:** `loom.core.checks.silenced_checks(config)` returns the ids `checks.silenced` lists, as the deploy-check runner reads them ([#371](https://github.com/MassiveDataScope/loom-py/pull/371))

### Bug Fixes

* **core:** `RepositoryDynamoDB` reads, updates and deletes by a `UUID` primary key ([#389](https://github.com/MassiveDataScope/loom-py/pull/389))
* **etl:** the error for a missing destination table names only advice that works under the policy in force ([#399](https://github.com/MassiveDataScope/loom-py/pull/399))
* **streaming:** `SINK_CANNOT_TRACK_COMMITS` and a related error point their `field` at the consumer's `delivery` ([#397](https://github.com/MassiveDataScope/loom-py/pull/397))
* **streaming:** `IntoTable` with `Backend.SQLALCHEMY` binds a `bytes` field as `LargeBinary` (`bytea` on Postgres) ([#383](https://github.com/MassiveDataScope/loom-py/pull/383))
* **streaming:** `IntoTable` with `Backend.DELTA` or `Backend.CLICKHOUSE` refuses an `UNSET` column value ([#383](https://github.com/MassiveDataScope/loom-py/pull/383)) ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))
* **streaming:** `Backend.DELTA` and `Backend.CLICKHOUSE` sinks convert column values with `to_column_value` ([#383](https://github.com/MassiveDataScope/loom-py/pull/383)) ([#400](https://github.com/MassiveDataScope/loom-py/pull/400))

## [8.0.1](https://github.com/MassiveDataScope/loom-py/compare/v8.0.0...v8.0.1) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** a `Decimal` field declares its column type: a SQLAlchemy model with an undeclared one is refused ([#384](https://github.com/MassiveDataScope/loom-py/pull/384))
* **streaming:** the source classes and `IntoTopic` take no `shape`, and `StreamShape.MANY` is removed ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a batch reaching a `Drain` or a `Broadcast` fails compilation with `SHAPE_MISMATCH`, whatever the delivery ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** In a Router branch, a `Broadcast` reports `ROUTER_BRANCH_UNSAFE_NODE` ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))

### Bug Fixes

* **streaming:** `ForEach` accepts the batch a `BatchStep` produces; it failed with `shape mismatch` ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a batch reaching a node that takes records fails compilation with `SHAPE_MISMATCH` ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))
* **streaming:** a `BatchExpandStep` subclass outputs records to the shape check ([#382](https://github.com/MassiveDataScope/loom-py/pull/382))

## [8.0.0](https://github.com/MassiveDataScope/loom-py/compare/v7.0.0...v8.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **streaming:** `BatchExpandStep.execute` returns one list of payloads per message of its batch, in batch order, instead of one flat list ([#380](https://github.com/MassiveDataScope/loom-py/pull/380))

### Bug Fixes

* **streaming:** a `BatchExpandStep` may return more or fewer outputs than its batch holds messages ([#380](https://github.com/MassiveDataScope/loom-py/pull/380))

## [7.0.0](https://github.com/MassiveDataScope/loom-py/compare/v6.0.2...v7.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** `date` and `time` fields are inferred as `Date` and `Time` columns, not unbounded `String` ([#379](https://github.com/MassiveDataScope/loom-py/pull/379))

## [6.0.2](https://github.com/MassiveDataScope/loom-py/compare/v6.0.1...v6.0.2) (2026-10-20)

### ⚠ BREAKING CHANGES

* **streaming:** a `Router` requires a record stream ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))
* **streaming:** `ROUTER_BRANCH_SHAPE_DIVERGENCE` has a new message about messages continuing after the router ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))

### Bug Fixes

* **streaming:** `Router` branches ending in `IntoTopic`, `IntoSink` or `Drain` skip the branch shape check ([#381](https://github.com/MassiveDataScope/loom-py/pull/381))

## [6.0.1](https://github.com/MassiveDataScope/loom-py/compare/v6.0.0...v6.0.1) (2026-10-20)

### ⚠ BREAKING CHANGES

* **streaming:** `SinkPartition.write_batch` and `close` return how many of the oldest events they made durable ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** an inline terminal sink under at-least-once delivery must expose `build_inline_partition()` ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a Delta `IntoTable` whose payload type has no fields fails with `ValueError` when its partition is built ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** an output declared after a node that ends every path fails compilation ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a `terminal_sinks` override passed to `build_dataflow` must cover every compiled `IntoTopic` path ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a failed send or flush to a Kafka sink's DLQ topic fails the run ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a DLQ record is built from the same send request as the sink record, and adds `x-dlq-error` ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a sync `With(process=...)` hands on one message at a time, as `WithAsync` does ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))

### Bug Fixes

* **streaming:** a Router branch that ends in `IntoTopic`, `IntoTable` (any `IntoSink`) or `Drain` hands the message to that terminal ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** nodes such as `With`, `Router` and `ForEach` inside a Router branch fail with `ROUTER_BRANCH_UNSAFE_NODE` ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** under at-least-once delivery each source offset completes once per fork share, and not before the writes on its path are flushed ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a sync `With(process=...)` runs on a record stream ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))
* **streaming:** a Kafka sink batch diverted to its DLQ topic commits its offsets only once the DLQ topic received every record ([#376](https://github.com/MassiveDataScope/loom-py/pull/376))

## [6.0.0](https://github.com/MassiveDataScope/loom-py/compare/v5.0.0...v6.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** `sql_endpoint.auth` admits only `identity` and `external`; the `jwt` alias is gone ([#378](https://github.com/MassiveDataScope/loom-py/pull/378))

## [5.0.0](https://github.com/MassiveDataScope/loom-py/compare/v4.0.0...v5.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** an enum model field with no declared column type takes its scalar's column type, instead of `JSON` ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))
* **core:** an `Optional` inside `Annotated` with no column type takes its scalar column, not `JSON` ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))

### Features

* **rest:** In `QuerySpec` filter and sort declarations, inferred `StrEnum` and `IntEnum` columns now qualify as scalar columns ([#377](https://github.com/MassiveDataScope/loom-py/pull/377))

## [4.0.0](https://github.com/MassiveDataScope/loom-py/compare/v3.0.0...v4.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** with no `LOOM_ENV` and no `environment=`, a process starts as `production` and runs the deploy checks ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** logs render as JSON without colours by default, unless the environment is `development` or `test` ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the logger's own environment is removed; logging functions take `loom.core.environment.Environment` ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** configuration sections refuse keys they do not declare ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a `LOOM__*` override sets one leaf value ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** several SQL, Celery and streaming timeout and pool settings must be above zero ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a consumer's test suite must set `LOOM_ENV=test`, or its applications start as production ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** `loom.core.locator.CONFIG_ENV_VAR` is replaced by `loom.core.environment.CONFIG_VARIABLE`; `LOOM_CONFIG` may name a config directory ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **rest:** `create_app(authenticator=...)` and `app.rest.auth.custom: true` now require each other ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** `FlowCtx.environment` is removed; nothing read it ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** Prefect `env` and `environments` keys must be loom environments; any other is a `ConfigError` ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** one environment selector and deploy checks (ADR 0005) ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** one place tells every loom process its environment and configuration (ADR 0005) ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))

### Features

* **core:** the `loom.core.checks` logger sets its own WARNING level, so a parent level cannot hide deploy checks ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** the migration locator resolves `LOOM_ENV`, `LOOM__*` and `app.code_path` as the application does ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** `ETLRunner` and `StreamingRunner` resolve the environment, by default production ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **core:** a non-deployed environment logs one WARNING that the deploy checks were skipped ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))
* **prefect:** the storage configuration of a flow run may be a config directory ([#373](https://github.com/MassiveDataScope/loom-py/pull/373))

## [3.0.0](https://github.com/MassiveDataScope/loom-py/compare/v2.22.3...v3.0.0) (2026-10-20)

### ⚠ BREAKING CHANGES

* **rest:** a `QuerySpec` route filters and sorts only on the columns it declares ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))

### Bug Fixes

* **core:** the SQLAlchemy query compiler converts filter values as the repository converts written values ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** a route sorts only by its declared `sortable` columns and its primary key, so `?sort=` no longer accepts any column ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** a `page` whose offset exceeds the largest signed 64-bit integer answers `400 query_validation` ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))
* **rest:** a `QuerySpec` filter value is converted by the declared type of the filtered field, not by its spelling ([#375](https://github.com/MassiveDataScope/loom-py/pull/375))

## [2.22.3](https://github.com/MassiveDataScope/loom-py/compare/v2.22.2...v2.22.3) (2026-10-20)

### ⚠ BREAKING CHANGES

* **core:** `Rule.check(..., via=fn)` takes the violation from `fn`: a `str` (the message) or a `RuleViolation` fails the rule, `None` passes it ([#374](https://github.com/MassiveDataScope/loom-py/pull/374))

## [2.22.2](https://github.com/MassiveDataScope/loom-py/compare/v2.22.1...v2.22.2) (2026-10-19)

### ⚠ BREAKING CHANGES

* **ai:** compile issues come from the code catalogue; the `loom.ai.errors` issue factories are removed ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **ai:** `AgentCompilationIssue` is a type alias of `CompileIssue[AgentErrorCode]` from `loom.core.errors.codes`, not a class ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **ai:** an unmatched `Mcp()` include filter on a use case now fails with `USECASE_TOOL_FILTER_MATCHES_NOTHING` ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** compile errors come from the code catalogue; the `ETLCompilationError` factories are removed ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** each `IntoHistory` compile check has its own code instead of `INVALID_TARGET_TYPE` ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **etl:** `ETLErrorCode.INVALID_SOURCES_TYPE` is removed ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** compile issues come from the code catalogue; the compiler's private issue factories are removed ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** a `Broadcast` followed by another node reports `BROADCAST_NOT_LAST` ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))

### Features

* **core:** compile-issue catalogues as data (ADR 0003, part B) ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))

### Bug Fixes

* **streaming:** the nodes in `Broadcast` branches are shape-checked, so a mismatched branch fails compilation with `SHAPE_MISMATCH` ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** a bare `ErrorEnvelope` among the `payloads` of `FromMultiTypeTopic` is refused with `ERROR_ENVELOPE_UNPARAMETERIZED` ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))
* **streaming:** an `ExpandRoutes` is validated ([#370](https://github.com/MassiveDataScope/loom-py/pull/370))

## [2.22.1](https://github.com/MassiveDataScope/loom-py/compare/v2.22.0...v2.22.1) (2026-10-19)

### Bug Fixes

* **rest:** OpenAPI `discriminator.mapping` values of tagged unions point at `#/components/schemas/<Name>`, as `$ref` does ([#372](https://github.com/MassiveDataScope/loom-py/pull/372))

## [2.22.0](https://github.com/MassiveDataScope/loom-py/compare/v2.21.0...v2.22.0) (2026-10-19)

### Features

* **etl:** delete_marker tombstones close LOG-mode history vectors ([#368](https://github.com/MassiveDataScope/loom-py/pull/368))

## [2.21.0](https://github.com/MassiveDataScope/loom-py/compare/v2.20.2...v2.21.0) (2026-10-19)

### ⚠ BREAKING CHANGES

* **core:** the `LoomType` protocol gains `from_query(params)`, which validates query-string values strictly ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** routes resolve parameters and decode the body before the use case is built ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** `build_success_response_schema` reads `CompiledRoute.result_type`, not the use case's annotations ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** code `query_validation` now answers `400` and `insufficient_authentication` answers `401` ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** an error whose `code` is `"rate_limited"` now answers `429` instead of `500`; only a `RateLimited` carries `Retry-After` ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))

### Features

* **rest:** a use case returns `Created[T]` to make its REST route answer `201`, with an optional `Location` ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** raising `RateLimited(retry_after)` answers `429` with a `Retry-After` header ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** `Query()` declares an `execute` parameter as the route's query parameters, refusing unknown or repeated ones ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))
* **rest:** step-up authentication (RFC 9470) ([#359](https://github.com/MassiveDataScope/loom-py/pull/359))

### Bug Fixes

* **core:** a `BoundaryValidationError` no longer echoes the rejected value ([#350](https://github.com/MassiveDataScope/loom-py/pull/350))
* **rest:** the OpenAPI `limit` of a `QuerySpec` route publishes `max_limit` as its `maximum`, the value the router applies ([#348](https://github.com/MassiveDataScope/loom-py/pull/348))
* **rest:** an unresolvable or disallowed `QuerySpec` filter or sort answers `400 unsupported_query` ([#349](https://github.com/MassiveDataScope/loom-py/pull/349))

## [2.20.2](https://github.com/MassiveDataScope/loom-py/compare/v2.20.1...v2.20.2) (2026-10-19)

### ⚠ BREAKING CHANGES

* **rest:** a `RestInterface` whose `prefix` contains `{` now raises `InterfaceCompilationError` ([#342](https://github.com/MassiveDataScope/loom-py/pull/342))

### Bug Fixes

* **rest:** a `RestInterface.prefix` holding a path placeholder is refused at compile time instead of dropping the parameter ([#342](https://github.com/MassiveDataScope/loom-py/pull/342))

## [2.20.1](https://github.com/MassiveDataScope/loom-py/compare/v2.20.0...v2.20.1) (2026-10-19)

### Bug Fixes

* **core:** the relation steps and the `load_many` projection steps of a read profile run one after another on the request's session ([#341](https://github.com/MassiveDataScope/loom-py/pull/341))

## [2.20.0](https://github.com/MassiveDataScope/loom-py/compare/v2.19.0...v2.20.0) (2026-10-16)

### ⚠ BREAKING CHANGES

* **core:** with a composite primary key, `get_by_id`, `exists`, `update` and `delete` take the whole key as a tuple ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** `compile_all` raises `ValueError` for a composite-key model with `load_many` relations or projections ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** the Mongo, DynamoDB and in-memory repositories raise `ConfigError` for a composite primary key ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **rest:** auto-CRUD mounts no `/{id}` route for a model with a composite primary key ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))

### Bug Fixes

* **core:** cursor pagination and by-id operations of the SQLAlchemy repository use the full composite key ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))
* **core:** a `MANY_TO_MANY` relation joins the target table on the column the secondary table's foreign key references ([#337](https://github.com/MassiveDataScope/loom-py/pull/337))

## [2.19.0](https://github.com/MassiveDataScope/loom-py/compare/v2.18.0...v2.19.0) (2026-10-16)

### ⚠ BREAKING CHANGES

* **ai:** `AgentPlan.fingerprint`, and so the ETL `agent_version` column, changes once for every existing agent ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** in `PolarsAgentRunner.map`, a nested pydantic model field is now a `Struct` column, not JSON text ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** in `PolarsAgentRunner.map`, a `String` column holding JSON now holds the JSON of a string too ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** the `agent_cost_usd` column of `PolarsAgentRunner.map` is `Decimal(38, 12)` instead of `Float64` ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** an `ai:` section with `max_concurrent_runs` below 1 fails to load with `MAX_CONCURRENT_RUNS_INVALID`, naming the key and the minimum ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** a `WithAgent` run with no `ai:` section fails with `AGENT_RUNNER_NOT_CONFIGURED` ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** the Polars writer refuses a `String` versus `Struct` or `List` column mismatch under `STRICT` and `EVOLVE` ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **etl:** `WithAgent(max_usd=...)` keeps the budget as a `Decimal` ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))

### Features

* **ai:** `AiConfig` logs a warning for every key of `ai.prices` that no binding of `ai.models` names ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **prefect:** a flow can notify an AWS SNS topic ([#331](https://github.com/MassiveDataScope/loom-py/pull/331))
* **prefect:** `discover_and_deploy_etls()` checks every flow before it registers the first deployment ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** `ThreadDispatcher` runs each task in a copy of the caller's context ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))

### Bug Fixes

* **etl:** `replace(allow_empty=False)` on Spark writes the rows it checked ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** the Polars checkpoint store memory-maps only a local checkpoint ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **etl:** correct the documentation of `replace(streaming=...)`, `vacuum(full=True)` and `replace_where` with an empty frame ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **ai:** `PolarsAgentRunner.map` runs at most `ai.max_concurrent_runs` worker tasks, not one task per row ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** `PolarsAgentRunner.validate` reports an output no column can hold as `OUTPUT_MISMATCH` ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **ai:** a self-containing agent output type no longer fails `PolarsAgentRunner` with `RecursionError` ([#332](https://github.com/MassiveDataScope/loom-py/pull/332))
* **prefect:** every log line the bridge sends carries the run's `flow_run_id`, and a step's line its `task_run_id` as well ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **prefect:** `deploy_flow` refuses a YAML-declared flow with a `TypeError` naming `discover_and_deploy_etls` ([#333](https://github.com/MassiveDataScope/loom-py/pull/333))
* **errors:** `Forbidden` takes any iterable of `missing` ([#328](https://github.com/MassiveDataScope/loom-py/pull/328))

## [2.18.0](https://github.com/MassiveDataScope/loom-py/compare/v2.17.3...v2.18.0) (2026-10-16)

### Features

* **rest:** a `403` can say why and what is missing ([#327](https://github.com/MassiveDataScope/loom-py/pull/327))

## [2.17.3](https://github.com/MassiveDataScope/loom-py/compare/v2.17.2...v2.17.3) (2026-10-16)

### Features

* **etl:** `vacuum(full=True)` also deletes files the Delta log does not reference ([#326](https://github.com/MassiveDataScope/loom-py/pull/326))

### Bug Fixes

* **etl:** `upsert` and `update` on the Polars backend write with the route's `writer` and `commit` settings ([#326](https://github.com/MassiveDataScope/loom-py/pull/326))

## [2.17.2](https://github.com/MassiveDataScope/loom-py/compare/v2.17.1...v2.17.2) (2026-10-16)

### Bug Fixes

* **prefect:** a step's log lines also carry their flow run ([#325](https://github.com/MassiveDataScope/loom-py/pull/325))

## [2.17.1](https://github.com/MassiveDataScope/loom-py/compare/v2.17.0...v2.17.1) (2026-10-15)

### Bug Fixes

* **etl:** historify collapses lazy runs without a `PerformanceWarning` ([#322](https://github.com/MassiveDataScope/loom-py/pull/322))

## [2.17.0](https://github.com/MassiveDataScope/loom-py/compare/v2.16.0...v2.17.0) (2026-10-14)

### ⚠ BREAKING CHANGES

* **prefect:** the private `_deploy_single` now takes `(flow, meta, plan)`; use the public `deploy_flow` ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `InvalidStageError` now names the unknown steps or processes, kept on its `unknown` attribute ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))

### Features

* **prefect:** `deploy_flow()` registers the deployment of one flow and returns its id ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `MaintenanceSpec` and the other op specs are exported from `loom.etl.maintenance` ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))
* **etl:** `annotation_to_loom_type`, `loom_type_to_polars` and `polars_to_loom_type` are exported ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))

### Bug Fixes

* **etl:** On Spark, `replace(allow_empty=False)` raises `ValueError` on a streaming DataFrame before writing ([#311](https://github.com/MassiveDataScope/loom-py/pull/311))

## [2.16.0](https://github.com/MassiveDataScope/loom-py/compare/v2.15.1...v2.16.0) (2026-10-13)

### ⚠ BREAKING CHANGES

* **etl:** deprecate the `loom.etl.runner.filtering` helpers, with removal planned for 3.0 at the time ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))

### Features

* **prefect:** `FlowTrigger` and `check_inherited_params()` are exported for checking a trigger without building the flow ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `filter_plan()` returns the plan `ETLRunner.run(..., include=...)` executes ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `iter_processes`, `iter_steps_in_process` and `iter_all_steps` are exported from `loom.etl.compiler` ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `decode_json_columns()` decodes JSON text columns as the Polars reader does for `parse_json` ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))
* **etl:** `replace(allow_empty=False)` refuses to wipe a table with an empty frame, raising `EmptyReplaceError` ([#310](https://github.com/MassiveDataScope/loom-py/pull/310))

## [2.15.1](https://github.com/MassiveDataScope/loom-py/compare/v2.15.0...v2.15.1) (2026-10-09)

### Bug Fixes

* **ai:** a configured `ai.prices` rate prices runs again with pydantic-ai 2.54 ([#309](https://github.com/MassiveDataScope/loom-py/pull/309))

## [2.15.0](https://github.com/MassiveDataScope/loom-py/compare/v2.14.0...v2.15.0) (2026-10-09)

### ⚠ BREAKING CHANGES

* **ai:** `load_specs` refuses a glob that leaves its root, with `AGENT_SPECS_ESCAPE_ROOT` ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))

### Features

* **ai:** `ai.prices` declares model prices in USD per million tokens, keyed by the vendor model id ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `build_agent_runtime()` assembles an unentered `AgentRuntime` from an `ai:` section ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `AgentPlan.fingerprint` is a stable sha256 of what decides an agent's answers ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **ai:** `PolarsAgentRunner` runs an agent over a Polars frame for ETL steps ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))
* **etl:** a step may map rows through an agent of the runner's `ai:` section ([#308](https://github.com/MassiveDataScope/loom-py/pull/308))

## [2.14.0](https://github.com/MassiveDataScope/loom-py/compare/v2.13.0...v2.14.0) (2026-10-05)

### Features

* **rest:** a single `RuleViolation(field, message)` now answers its `field` ([#296](https://github.com/MassiveDataScope/loom-py/pull/296))

### Bug Fixes

* **rest:** an authenticator can report an outage instead of answering `500` ([#294](https://github.com/MassiveDataScope/loom-py/pull/294))
* **deps:** bump lock past open Dependabot advisories ([#295](https://github.com/MassiveDataScope/loom-py/pull/295))

## [2.13.0](https://github.com/MassiveDataScope/loom-py/compare/v2.12.0...v2.13.0) (2026-10-03)

### ⚠ BREAKING CHANGES

* **core:** add the `Bytes` column type, also inferred from `bytes`, and `Postgres.INET` ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))

### Features

* **core:** range-partitioned row-scoped tables ([#287](https://github.com/MassiveDataScope/loom-py/pull/287))
* **core:** a model declares named checks and partial unique indexes ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))
* **core:** `database.schema.naming_convention` names constraints alike for migrations, REST and Celery ([#286](https://github.com/MassiveDataScope/loom-py/pull/286))
* **rest:** `create_app` accepts `modules: Sequence[Callable[[LoomContainer], None]]`, mirroring the Celery `create_app` ([#288](https://github.com/MassiveDataScope/loom-py/pull/288))

### Bug Fixes

* **core:** the RLS guard refuses, in the same statement, a drop outside the hatch that breaks its invariants ([#287](https://github.com/MassiveDataScope/loom-py/pull/287))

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

* **core:** `section()` accepts a key naming a scalar leaf and converts that value ([#260](https://github.com/MassiveDataScope/loom-py/pull/260))
* **etl:** a step may receive values from the runner's config without reading the environment or taking them as params ([#260](https://github.com/MassiveDataScope/loom-py/pull/260))

## [2.7.0](https://github.com/MassiveDataScope/loom-py/compare/v2.6.0...v2.7.0) (2026-09-24)

### ⚠ BREAKING CHANGES

* **prefect:** a placeholder counts from the run's scheduled start instead of the wall clock ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))

### Features

* **prefect:** a deployment may run each time another one completes, inheriting some of its parameters ([#259](https://github.com/MassiveDataScope/loom-py/pull/259))
* **prefect:** the run records the parameters it resolved ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))

### Bug Fixes

* **prefect:** resuming from the manifest now works for placeholder parameters ([#258](https://github.com/MassiveDataScope/loom-py/pull/258))

## [2.6.0](https://github.com/MassiveDataScope/loom-py/compare/v2.5.0...v2.6.0) (2026-09-23)

### Features

* **ai:** `provider: typesafe` binds TypeSafe's Jev, a decision model that fills a typed output ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **core:** `import_optional` is the one way loom loads a module that needs an optional extra ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **ai:** each pydantic-ai provider and optional engine extra is an island, the one module importing its SDK ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **core:** boto3 is an island too; the SSM and Secrets Manager resolvers fail with `ConfigError` when it is absent ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))
* **ai:** `AgentAnswer`, `AgentResult` and the `final` event carry `provider_details` ([#255](https://github.com/MassiveDataScope/loom-py/pull/255))

### Bug Fixes

* **etl:** `storage.temp.storage_options` reaches the checkpoint write ([#257](https://github.com/MassiveDataScope/loom-py/pull/257))

## [2.5.0](https://github.com/MassiveDataScope/loom-py/compare/v2.4.0...v2.5.0) (2026-09-23)

### Features

* **core:** a memory cache alias can be bounded ([#256](https://github.com/MassiveDataScope/loom-py/pull/256))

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

* **ai:** an MCP session that dies after it opened no longer fails every later call until the worker restarts ([#249](https://github.com/MassiveDataScope/loom-py/pull/249))

## [2.2.0](https://github.com/MassiveDataScope/loom-py/compare/v2.1.4...v2.2.0) (2026-09-16)

### ⚠ BREAKING CHANGES

* **core:** a stale or malformed cached payload or MCP result now raises `BoundaryValidationError` ([#247](https://github.com/MassiveDataScope/loom-py/pull/247))
* **ai:** `CompiledOutput.decoder` and `StateShape.decoder` are replaced by `loom_type` ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **rest:** a JSON object body that fails `Command` validation now answers `422`, not a generic `500` ([#248](https://github.com/MassiveDataScope/loom-py/pull/248))

### Features

* **core:** `loom.core.model` alone decides whether a boundary type is a `msgspec.Struct` or a strict `BaseModel` ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **core:** `LoomType` gains `from_builtins()` for values that arrive as Python builtins ([#247](https://github.com/MassiveDataScope/loom-py/pull/247))
* **ai:** `output.type_ref` and `deps_type` accept a strict `pydantic.BaseModel` ([#246](https://github.com/MassiveDataScope/loom-py/pull/246))
* **rest:** a strict `pydantic.BaseModel` result now renders directly on a REST route and documents in OpenAPI ([#248](https://github.com/MassiveDataScope/loom-py/pull/248))

## [2.1.4](https://github.com/MassiveDataScope/loom-py/compare/v2.1.3...v2.1.4) (2026-09-14)

### Bug Fixes

* **etl:** `IntoHistory(..., mode="snapshot")` no longer reopens a row on every run when a tracked column is null ([#245](https://github.com/MassiveDataScope/loom-py/pull/245))

## [2.1.3](https://github.com/MassiveDataScope/loom-py/compare/v2.1.2...v2.1.3) (2026-09-14)

### ⚠ BREAKING CHANGES

* **etl:** the reader registry is gone

### Bug Fixes

* **core:** a model with a relation or projection field imports again on Python 3.12.4+ with postponed annotations ([#244](https://github.com/MassiveDataScope/loom-py/pull/244))
* **core:** a model keeps its fields on Python 3.14 ([#244](https://github.com/MassiveDataScope/loom-py/pull/244))
* **etl:** the writer registry names the `TargetWriter` protocol instead of `Any`

## [2.1.2](https://github.com/MassiveDataScope/loom-py/compare/v2.1.1...v2.1.2) (2026-09-11)

### Bug Fixes

* **prefect:** a correlation id renders its datetime's UTC instant instead of its wall clock ([#238](https://github.com/MassiveDataScope/loom-py/pull/238))

## [2.1.1](https://github.com/MassiveDataScope/loom-py/compare/v2.1.0...v2.1.1) (2026-09-11)

### Bug Fixes

* **prefect:** `backfill_flow` resumes from a `start_from` submitted as a string ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))
* **prefect:** a `${today}` placeholder reaches a parameter declared `datetime`, read as its midnight in UTC ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))
* **prefect:** a `datetime` parameter submitted as an offset-bearing ISO string is parsed before decoding ([#236](https://github.com/MassiveDataScope/loom-py/pull/236))

## [2.1.0](https://github.com/MassiveDataScope/loom-py/compare/v2.0.0...v2.1.0) (2026-09-11)

### Features

* **ai:** an `on_output` hook receives the run's tool traffic ([#235](https://github.com/MassiveDataScope/loom-py/pull/235))
* **ai:** `policies.retries` states both axes it governs wherever an author reads it — the field's docstring and the published JSON Schema description ([#235](https://github.com/MassiveDataScope/loom-py/pull/235))

## [2.0.0](https://github.com/MassiveDataScope/loom-py/compare/v1.19.0...v2.0.0) (2026-09-11)

### ⚠ BREAKING CHANGES

* **ai:** `instructions` and `description` no longer travel through `AgentSpec.instructions`/`AgentSpec.description` ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** an agent may declare a state shape a caller supplies per invocation, with `deps_type` or `deps_schema` ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** a stateful artifact cannot be published over A2A; listing one in `ai.a2a.expose` fails start-up ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))

### Features

* **ai:** `instructions` also accepts a non-empty sequence of named blocks, literal or templated ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))
* **ai:** an artefact may declare `output_check`, a reference to an `OutputCheck` predicate ([#234](https://github.com/MassiveDataScope/loom-py/pull/234))

## [1.19.0](https://github.com/MassiveDataScope/loom-py/compare/v1.18.1...v1.19.0) (2026-09-10)

### ⚠ BREAKING CHANGES

* **ai:** the MCP handshake deadline is now `ai.startup_timeout_ms` instead of the engine's own undocumented five seconds ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** a run that hits the engine's `request_limit` now fails with `USAGE_LIMIT_EXCEEDED` ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** `AgentDescription.policies` also carries `max_usd` and `on_unpriced_spend` ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))

### Features

* **ai:** `policies.max_requests` is a new field defaulting to `50`, not a new bound ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))
* **ai:** `policies.max_usd` is a new, elastic cap: a run whose cost cannot be fully computed does not fail by default ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))

### Bug Fixes

* **ai:** `CostCalculationFailedWarning` is now classified `COST_NOT_MEASURABLE` ([#224](https://github.com/MassiveDataScope/loom-py/pull/224))

## [1.18.1](https://github.com/MassiveDataScope/loom-py/compare/v1.18.0...v1.18.1) (2026-09-10)

### Bug Fixes

* **ai:** let a grant's calls run in parallel over its shared session ([#223](https://github.com/MassiveDataScope/loom-py/pull/223))

## [1.18.0](https://github.com/MassiveDataScope/loom-py/compare/v1.17.0...v1.18.0) (2026-09-10)

### Features

* **rest:** declare use-case endpoints in configuration ([#220](https://github.com/MassiveDataScope/loom-py/pull/220))
* **ai:** let a use case reach an MCP server it declares ([#221](https://github.com/MassiveDataScope/loom-py/pull/221))

## [1.17.0](https://github.com/MassiveDataScope/loom-py/compare/v1.16.1...v1.17.0) (2026-09-09)

### ⚠ BREAKING CHANGES

* **ai:** let a use case run a declared agent as one typed step ([#219](https://github.com/MassiveDataScope/loom-py/pull/219))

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

* **testing:** replay a Delta log snapshot in one task for test sessions ([#184](https://github.com/MassiveDataScope/loom-py/pull/184))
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

* **rest:** let an application whose only content is agents boot ([#155](https://github.com/MassiveDataScope/loom-py/pull/155)) ([587affc](https://github.com/MassiveDataScope/loom-py/commit/587affcfbf46301ccd3e02a5edeb34e63b460628))

## [1.9.0](https://github.com/MassiveDataScope/loom-py/compare/v1.8.1...v1.9.0) (2026-09-04)

### Features

* **ai:** run a deployment use case on every completed agent run (on_output) ([#154](https://github.com/MassiveDataScope/loom-py/pull/154)) ([22d9a89](https://github.com/MassiveDataScope/loom-py/commit/22d9a894c766d2414ee6607e990b6473dd5ebfe3))

### Bug Fixes

* **ai:** clear the SonarCloud findings of the on_output hook ([#154](https://github.com/MassiveDataScope/loom-py/pull/154)) ([22d9a89](https://github.com/MassiveDataScope/loom-py/commit/22d9a894c766d2414ee6607e990b6473dd5ebfe3))

## [1.8.1](https://github.com/MassiveDataScope/loom-py/compare/v1.8.0...v1.8.1) (2026-09-03)

## [1.8.0](https://github.com/MassiveDataScope/loom-py/compare/v1.7.1...v1.8.0) (2026-09-03)

### ⚠ BREAKING CHANGES

* **ai:** Rename the plugin entry-point group `loom.ai.mcp_auth` to `loom.ai.remote_auth` and the module `mcp_auth.py` to `remote_auth.py` ([#147](https://github.com/MassiveDataScope/loom-py/pull/147))

### Features

* **ai:** Authenticate to remote A2A agents using `A2AAgentConfig.headers_ref`, which previously had no effect ([#147](https://github.com/MassiveDataScope/loom-py/pull/147))

### Bug Fixes

* **ai:** give a plugin the setting types its signature declares ([#150](https://github.com/MassiveDataScope/loom-py/pull/150))

## [1.7.1](https://github.com/MassiveDataScope/loom-py/compare/v1.7.0...v1.7.1) (2026-09-02)

### Bug Fixes

* **streaming:** emit a terminal span for outbound topic writes ([#143](https://github.com/MassiveDataScope/loom-py/pull/143))

## [1.7.0](https://github.com/MassiveDataScope/loom-py/compare/v1.6.0...v1.7.0) (2026-09-02)

### Features

* **ai:** pluggable MCP server authentication ([#139](https://github.com/MassiveDataScope/loom-py/pull/139))
* **streaming:** trace a message from ingestion to death ([#142](https://github.com/MassiveDataScope/loom-py/pull/142))

## [1.6.0](https://github.com/MassiveDataScope/loom-py/compare/v1.4.0...v1.6.0) (2026-09-02)

### ⚠ BREAKING CHANGES

* **observability:** open real OTel spans and delete the hand-rolled parenting ([#138](https://github.com/MassiveDataScope/loom-py/pull/138))

### Features

* **ai:** engine-agnostic agent layer with multi-provider models and A2A ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))
* **observability:** declare opentelemetry-api and pin current tracing behaviour ([#136](https://github.com/MassiveDataScope/loom-py/pull/136))
* **core:** describe_app introspection with a data-driven contributor registry ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))
* **ai:** allow plaintext on loopback, audibly ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))

### Bug Fixes

* **ai:** refuse an A2A `base_url` that is unsafe to publish ([#133](https://github.com/MassiveDataScope/loom-py/pull/133))

## [1.5.0](https://github.com/MassiveDataScope/loom-py/compare/v1.4.0...4b5047d826eae710eba6d16964a991afe2aa40e6) (2026-08-26)

### ⚠ BREAKING CHANGES

* **streaming:** partitioned Kafka source with group-offset delivery ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** Remove `KafkaCommitTracker.bind()` and its default committer ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** stop reporting a runtime rejection as a compilation error ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))

### Features

* **streaming:** explicit delivery semantics config and assign-mode consumer client ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** delivery, scaling, and recovery guide ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** state what at-least-once requires and where batching stops ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))

### Bug Fixes

* **streaming:** retry transient Kafka coordinator errors on offset ops ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** release the Kafka consumer when the closing flush fails ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** make the commit-port narrowing true on every path ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** account for real fan-out so at-least-once holds ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** surface asynchronous offset commit failures ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))
* **streaming:** clear the Sonar findings on this branch's new code ([#131](https://github.com/MassiveDataScope/loom-py/pull/131)) ([f5ed4f7](https://github.com/MassiveDataScope/loom-py/commit/f5ed4f7229ebcd954ff9ae6d4acf952a8e33c8a1))

## [1.4.0](https://github.com/MassiveDataScope/loom-py/compare/v1.3.0...v1.4.0) (2026-08-26)

### Features

* **streaming:** structured compiler error codes and public compiler exports ([#129](https://github.com/MassiveDataScope/loom-py/pull/129)) ([71520ce](https://github.com/MassiveDataScope/loom-py/commit/71520ce4840f8a3b9b914081704520f90d46b31e))

## [1.3.0](https://github.com/MassiveDataScope/loom-py/compare/v1.2.2...v1.3.0) (2026-08-25)

### Features

* **etl:** update() — matched-only MERGE, the insert-less sibling of upsert ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **etl:** IntoHistory joins the declared target union of ETLStep ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **etl:** param exprs and path templates accept read-only params properties ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))
* **prefect:** "year" chunk in backfill_flow for overhead-dominated backfills ([#127](https://github.com/MassiveDataScope/loom-py/pull/127)) ([1fcaa1c](https://github.com/MassiveDataScope/loom-py/commit/1fcaa1ca1520db435d1ba4974284a96a35d2734f))

## [1.2.2](https://github.com/MassiveDataScope/loom-py/compare/v1.2.1...v1.2.2) (2026-08-21)

### Features

* **etl:** Add `replace_matching(*cols)` for value-based replacement ([#124](https://github.com/MassiveDataScope/loom-py/pull/124)) ([ced8b6a](https://github.com/MassiveDataScope/loom-py/commit/ced8b6ab8bba62b7d34e57ad334d26f29af1e0c2))
* **etl:** Add `replace_physical_partitions(*cols)` ([#124](https://github.com/MassiveDataScope/loom-py/pull/124)) ([ced8b6a](https://github.com/MassiveDataScope/loom-py/commit/ced8b6ab8bba62b7d34e57ad334d26f29af1e0c2))

## [1.2.1](https://github.com/MassiveDataScope/loom-py/compare/v1.2.0...v1.2.1) (2026-08-17)

### Bug Fixes

* **prefect:** let a flow declare its retry policy beside its schedule ([#122](https://github.com/MassiveDataScope/loom-py/pull/122)) ([797f134](https://github.com/MassiveDataScope/loom-py/commit/797f134ebf64378a0af54f89d8fbac10e033553c))

## [1.2.0](https://github.com/MassiveDataScope/loom-py/compare/v1.1.1...v1.2.0) (2026-08-12)

### Features

* **etl:** resolve {field} path templates in FromFile/IntoFile from params ([#119](https://github.com/MassiveDataScope/loom-py/pull/119)) ([5afa8ff](https://github.com/MassiveDataScope/loom-py/commit/5afa8ff5f1d3c87e0cef82095a86bc9d400a0782))

## [1.1.1](https://github.com/MassiveDataScope/loom-py/compare/v1.1.0...v1.1.1) (2026-08-07)

### Bug Fixes

* **auth:** the derived kid cannot be silently overridden ([#117](https://github.com/MassiveDataScope/loom-py/pull/117))

## [1.1.0](https://github.com/MassiveDataScope/loom-py/compare/v1.0.1...v1.1.0) (2026-08-06)

### Features

* **auth:** Accept `private_key_ref` (`secrets:/...` or `ssm:/...`) as a third mutually exclusive `JwtIssuerConfig` key source ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))
* **auth:** derive the verifier from the signing key ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))

### Bug Fixes

* **cache:** refuse a declared alias missing from the config at startup ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))
* **config:** name the real distribution in the install hints ([#115](https://github.com/MassiveDataScope/loom-py/pull/115)) ([a02872d](https://github.com/MassiveDataScope/loom-py/commit/a02872d756c7ca07fc031a106cea45f062e9f870))

## [1.0.1](https://github.com/MassiveDataScope/loom-py/compare/v1.0.0...v1.0.1) (2026-08-05)

### Features

* **rest:** log an authentication refusal, and fix two stale config examples ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))
* **sql:** accept explicit username/password on a SQL connection ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))

### Bug Fixes

* **cache:** make a named-alias config appliable and a YAML one survive section() ([#112](https://github.com/MassiveDataScope/loom-py/pull/112)) ([8b6fe1a](https://github.com/MassiveDataScope/loom-py/commit/8b6fe1ac1e455d8e96aaa240baa3e4b556862254))

## [1.0.0](https://github.com/MassiveDataScope/loom-py/compare/v0.18.2...v1.0.0) (2026-08-03)

### ⚠ BREAKING CHANGES

* **rest:** Mint identity-bound JWTs through `TokenIssuer` in `loom.core.identity` and its PyJWT adapter `JwtIssuer` ([#106](https://github.com/MassiveDataScope/loom-py/pull/106)) ([f8fe343](https://github.com/MassiveDataScope/loom-py/commit/f8fe3433a841711f2393c0def0c1796c1f3b05d8))

## [0.18.2](https://github.com/MassiveDataScope/loom-py/compare/v0.18.1...v0.18.2) (2026-08-03)

## [0.18.1](https://github.com/MassiveDataScope/loom-py/compare/v0.18.0...v0.18.1) (2026-08-03)

### Bug Fixes

* **lineage,tests:** fix an untyped context copy in `for_process` and a determinism test that compared identical expressions ([#103](https://github.com/MassiveDataScope/loom-py/pull/103)) ([c15f1b5](https://github.com/MassiveDataScope/loom-py/commit/c15f1b55439a272d09ecfbd17a78bfa353f29d1b))
* **rest,core,etl,release:** cut cognitive complexity and fix real type/shape smells ([#103](https://github.com/MassiveDataScope/loom-py/pull/103)) ([c15f1b5](https://github.com/MassiveDataScope/loom-py/commit/c15f1b55439a272d09ecfbd17a78bfa353f29d1b))

## [0.18.0](https://github.com/MassiveDataScope/loom-py/compare/v0.17.1...v0.18.0) (2026-08-03)

### Features

* **etl,prefect:** warn on empty writes and group processes as tasks ([#99](https://github.com/MassiveDataScope/loom-py/pull/99)) ([90d0bd9](https://github.com/MassiveDataScope/loom-py/commit/90d0bd95845e1b7c67b4e6d9476f9450faa401a6))

## [0.17.1](https://github.com/MassiveDataScope/loom-py/compare/v0.17.0...v0.17.1) (2026-08-03)

## [0.17.0](https://github.com/MassiveDataScope/loom-py/compare/v0.16.1...v0.17.0) (2026-08-02)

### ⚠ BREAKING CHANGES

* **sql:** Move `sql_endpoint.roles_claim` to `app.rest.auth.jwt.roles_claim` for JWT authentication ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **sql:** Derive SQL roles from the verified claims and intersect them with `allowed_roles` ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** make authentication pluggable and drop the jwt_claims scope key ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** harden the request boundary: auth exclusions, body cap, pagination, trace IDs and error responses ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Validate authentication exclusions against the router’s actual route matches and refuse to start if a business route captures one ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Log the trace ID for uncaught 500 errors and sanitize incoming trace IDs before logging or returning them ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))

### Features

* **identity:** add the Identity value object, its context guard and 401 mapping ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **engine:** declare the caller identity with the Caller() marker ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** declarative route authorization and per-connection role binding ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **jobs:** propagate the caller identity through the job envelope ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **identity:** document the caller contract and teach the harnesses about it ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **reference:** publish the identity wire codec and the request-edge modules ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))

### Bug Fixes

* **sql:** enforce the identity binding in the binder, not only in create_app ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **identity:** use default_factory for the empty attribute mapping ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))
* **rest:** Cap request bodies on every route, including app-mounted routes ([#95](https://github.com/MassiveDataScope/loom-py/pull/95)) ([308c2b6](https://github.com/MassiveDataScope/loom-py/commit/308c2b6307bc681b16e5da12b1462a5bf1c7e783))

## [0.16.1](https://github.com/MassiveDataScope/loom-py/compare/v0.16.0...v0.16.1) (2026-07-31)

### Features

* **sql+rest:** add clickhouse sql api, per-query roles and jwt auth ([#91](https://github.com/MassiveDataScope/loom-py/pull/91))

## [0.16.0](https://github.com/MassiveDataScope/loom-py/compare/v0.15.1...v0.16.0) (2026-07-29)

### Features

* add DynamoDB repository backend behind persistence.backend ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))

### Bug Fixes

* **dynamodb:** thread-safe client, insert/update conditions, resource-leak guard ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))
* **rest:** SQLAlchemy remains the default persistence backend ([#88](https://github.com/MassiveDataScope/loom-py/pull/88)) ([c04d61e](https://github.com/MassiveDataScope/loom-py/commit/c04d61ed88d9d46f954e9b851290e7cce22fbf46))

## [0.15.1](https://github.com/MassiveDataScope/loom-py/compare/v0.15.0...v0.15.1) (2026-07-27)

### Features

* **prefect:** Add `backfill_flow()` alongside `etl_flow()` and `maintenance_flow()` ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **prefect:** `backfill_flow` requires `window_start_field` and `window_end_field` and validates its process lists ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **historify:** Document inclusive zero-width `[T, T]` history intervals in `IntoHistory` and `HistorifySpec` ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))

### Bug Fixes

* **deps:** floor deltalake >=1.6.2 (MERGE correctness regression) ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))
* **historify:** clamp LOG boundaries to zero-width on same-instant events ([#86](https://github.com/MassiveDataScope/loom-py/pull/86)) ([72f562c](https://github.com/MassiveDataScope/loom-py/commit/72f562cb57b16c7857e89844853faa6baa0d9768))

## [0.15.0](https://github.com/MassiveDataScope/loom-py/compare/v0.14.3...v0.15.0) (2026-07-17)

### Features

* **dynamodb:** add FromDynamoDb source connector for the polars backend ([#84](https://github.com/MassiveDataScope/loom-py/pull/84)) ([c3581bd](https://github.com/MassiveDataScope/loom-py/commit/c3581bdc28255935c5658a15b9b64c035cf3cc96))

## [0.14.3](https://github.com/MassiveDataScope/loom-py/compare/v0.14.2...v0.14.3) (2026-07-16)

### Bug Fixes

* **mongo:** preserve sparse fields beyond schema sample ([#82](https://github.com/MassiveDataScope/loom-py/pull/82)) ([02bdbc4](https://github.com/MassiveDataScope/loom-py/commit/02bdbc4345805748dc2bb57f8f7c54c0517fb160))

## [0.14.2](https://github.com/MassiveDataScope/loom-py/compare/v0.14.1...v0.14.2) (2026-07-14)

### Features

* **mongo:** opt-in flattening of literal Extended JSON wrappers ([#80](https://github.com/MassiveDataScope/loom-py/pull/80)) ([74e626d](https://github.com/MassiveDataScope/loom-py/commit/74e626d9d58ed703d54449ad078d652dc2779ce2))

## [0.14.1](https://github.com/MassiveDataScope/loom-py/compare/v0.14.0...v0.14.1) (2026-07-13)

### Bug Fixes

* **mongo:** count and surface serialization failures, never abort a scan on a bad document ([#78](https://github.com/MassiveDataScope/loom-py/pull/78)) ([b616857](https://github.com/MassiveDataScope/loom-py/commit/b6168572dd2bcd2789992369bb715798bdd97dfa))

## [0.14.0](https://github.com/MassiveDataScope/loom-py/compare/v0.13.0...v0.14.0) (2026-07-03)

### Features

* **historify:** idempotent reruns and rewind-based backfill ([#76](https://github.com/MassiveDataScope/loom-py/pull/76)) ([18c274d](https://github.com/MassiveDataScope/loom-py/commit/18c274d20bb5da0f15b1f00b642aad950c22cf3e))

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

* **etl:** add ClientStep for side-effect engine commands ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))
* **etl:** ClickHouseSourceReader implements ClientCommandExecutor ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))
* **prefect:** wrap ETLProcess instances as Prefect subflows ([#64](https://github.com/MassiveDataScope/loom-py/pull/64)) ([a471a17](https://github.com/MassiveDataScope/loom-py/commit/a471a17337d2d63b66fad0f74c81b199b943e588))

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

* **config:** resolve interpolations in includes paths ([#56](https://github.com/MassiveDataScope/loom-py/pull/56)) ([817a6c4](https://github.com/MassiveDataScope/loom-py/commit/817a6c48c6d377ca21bf60cede1c16126a8fdcfb))
* **polars:** skip create on empty frame missing partition cols ([#56](https://github.com/MassiveDataScope/loom-py/pull/56)) ([817a6c4](https://github.com/MassiveDataScope/loom-py/commit/817a6c48c6d377ca21bf60cede1c16126a8fdcfb))

## [0.11.0](https://github.com/MassiveDataScope/loom-py/compare/v0.10.4...v0.11.0) (2026-06-11)

### Features

* **maintenance:** add loom.etl.maintenance — agnostic Delta vacuum/optimize ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **notify:** enrich NotifyEvent with duration + env; fix loggers ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **notify:** add run summary to Slack — ETL steps + maintenance table count ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **maintenance:** iter-1 SOLID — OperationDeclaration protocol (LSP/OCP) ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))

### Bug Fixes

* **maintenance:** maintenance runner and Delta backend events are emitted through `StructLogger` with keyword fields ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))
* **maintenance:** iter-3 SOLID — polymorphic OpSpec dispatch (OCP) ([#54](https://github.com/MassiveDataScope/loom-py/pull/54)) ([23bff3d](https://github.com/MassiveDataScope/loom-py/commit/23bff3df20607bc12268de0d941ce46df61e16bf))

## [0.10.4](https://github.com/MassiveDataScope/loom-py/compare/v0.10.3...v0.10.4) (2026-06-10)

### Features

* **storage:** add MissingTablePolicy.ERROR to block auto-creation ([#52](https://github.com/MassiveDataScope/loom-py/pull/52)) ([3bf88be](https://github.com/MassiveDataScope/loom-py/commit/3bf88bee9210893dbf9522c1cf5c0424c069e43e))

### Bug Fixes

* **runner:** cleanup RUN-scope checkpoints in ETLRunner.run() finally block ([#52](https://github.com/MassiveDataScope/loom-py/pull/52)) ([3bf88be](https://github.com/MassiveDataScope/loom-py/commit/3bf88bee9210893dbf9522c1cf5c0424c069e43e))

## [0.10.3](https://github.com/MassiveDataScope/loom-py/compare/v0.10.2...v0.10.3) (2026-06-10)

### Performance Improvements

* **clickhouse:** compress streaming IPC spool with lz4 ([#48](https://github.com/MassiveDataScope/loom-py/pull/48)) ([15c54d0](https://github.com/MassiveDataScope/loom-py/commit/15c54d09d74297bac63508a11b23ec5048b8128a))

## [0.10.2](https://github.com/MassiveDataScope/loom-py/compare/v0.10.1...v0.10.2) (2026-06-10)

### Features

* **polars:** Add the `streaming` target option to `AppendSpec`, `ReplaceSpec`, `ReplacePartitionsSpec` and `ReplaceWhereSpec` ([#46](https://github.com/MassiveDataScope/loom-py/pull/46)) ([0fa17f5](https://github.com/MassiveDataScope/loom-py/commit/0fa17f5735be843e68ba446993bb41f2d107c33b))

## [0.10.1](https://github.com/MassiveDataScope/loom-py/compare/v0.10.0...v0.10.1) (2026-06-08)

### Bug Fixes

* **testing:** implement read_streaming on _PolarsStubReader ([#44](https://github.com/MassiveDataScope/loom-py/pull/44))

## [0.10.0](https://github.com/MassiveDataScope/loom-py/compare/v0.9.2...v0.10.0) (2026-06-08)

### Features

* **prefect:** add loom.prefect observer module for ETL observability ([#41](https://github.com/MassiveDataScope/loom-py/pull/41)) ([099de38](https://github.com/MassiveDataScope/loom-py/commit/099de38b47cd7002a9c36fc56c9c85f673431022))
* **prefect:** add Fargate/Docker launcher + deploy_etl() for ETL flow generation ([#41](https://github.com/MassiveDataScope/loom-py/pull/41)) ([099de38](https://github.com/MassiveDataScope/loom-py/commit/099de38b47cd7002a9c36fc56c9c85f673431022))
* **etl:** Reduce the default `FromMongo` batch size from 10,000 to 2,000 ([#41](https://github.com/MassiveDataScope/loom-py/pull/41))

## [0.9.2](https://github.com/MassiveDataScope/loom-py/compare/v0.9.1...v0.9.2) (2026-06-03)

### Features

* **config:** add SecretsManagerResolver + shared resolver utilities ([#39](https://github.com/MassiveDataScope/loom-py/pull/39)) ([f1a482d](https://github.com/MassiveDataScope/loom-py/commit/f1a482d03f8b83f8e0c7725e7af6160466ac6126))

## [0.9.1](https://github.com/MassiveDataScope/loom-py/compare/v0.9.0...v0.9.1) (2026-06-03)

### Features

* **streaming:** add register_sink to StreamingRunner ([#36](https://github.com/MassiveDataScope/loom-py/pull/36)) ([5c420c9](https://github.com/MassiveDataScope/loom-py/commit/5c420c9dd4efe0f697affb8a921054bc6504358f))
* **config:** add SSM dot-notation key navigation and resolve logging ([#36](https://github.com/MassiveDataScope/loom-py/pull/36)) ([5c420c9](https://github.com/MassiveDataScope/loom-py/commit/5c420c9dd4efe0f697affb8a921054bc6504358f))
* **config:** add `SsmResolver` with env-var path expansion ([#35](https://github.com/MassiveDataScope/loom-py/pull/35))

## [0.9.0](https://github.com/MassiveDataScope/loom-py/compare/v0.8.0...v0.9.0) (2026-06-02)

### Features

* **streaming:** add Mongo CDC source ([#32](https://github.com/MassiveDataScope/loom-py/pull/32))

## [0.8.0](https://github.com/MassiveDataScope/loom-py/compare/v0.7.0...v0.8.0) (2026-05-22)

### ⚠ BREAKING CHANGES

* **streaming:** improve _SQLAlchemyTablePartition with typed columns and pool config ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** merge sink config from dsl and yaml ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** move table sink into package ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** enforce typed table sink config ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))

### Features

* **streaming:** add IntoSink/SinkPartition protocols and Decompose node ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** add IntoTable sink node and rename EntityDecomposer to PayloadExpander ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/compiler:** teach compiler to resolve IntoSink nodes ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/compiler:** add Decompose shape and structural validation ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming/bytewax:** wire IntoSink nodes to Bytewax output operators ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))
* **streaming:** resolve table sink config via context ([#30](https://github.com/MassiveDataScope/loom-py/pull/30)) ([702b99e](https://github.com/MassiveDataScope/loom-py/commit/702b99ec75a4130f273322f8eb488637a2f98a14))

## [0.7.0](https://github.com/MassiveDataScope/loom-py/compare/v0.6.0...v0.7.0) (2026-05-18)

### ⚠ BREAKING CHANGES

* **model:** migrate public config structs to LoomFrozenStruct ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** homogenize config and runner boundaries ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **etl:** make flush an optional runner capability ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))

### Features

* **config:** add StructBinder and migrate streaming binding resolution ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **config:** add ConfigContext for typed section extraction and binding resolution ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** add runner and compiler protocols ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))

### Bug Fixes

* **core:** clean async bridge timeout and celery typing ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **etl:** align missing storage error with config contract ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **core:** harden runner lifecycle abstraction ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **celery:** replace _SIGNALS_CONNECTED sentinel with dispatch_uid ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))
* **rest:** use observability config directly ([#25](https://github.com/MassiveDataScope/loom-py/pull/25)) ([0d8941a](https://github.com/MassiveDataScope/loom-py/commit/0d8941a724ec768b162a07e756bac3d53157ec85))

## [0.6.0](https://github.com/MassiveDataScope/loom-py/compare/v0.5.0...v0.6.0) (2026-05-08)

### ⚠ BREAKING CHANGES

* **streaming:** migrate to unified ObservabilityRuntime ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **streaming:** replace KafkaStreamingObserver with LifecycleEvent/TRANSPORT ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **prometheus:** add KafkaMetricName enum and drop loom_ prefix ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **prometheus:** drop loom prefix from lifecycle metrics ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **rest:** read prometheus from observability config ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **celery:** adopt async bridge and runtime config ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **etl:** make spark pytest plugin opt-in ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))

### Features

* **core:** add unified ObservabilityRuntime ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
* **observability:** Export `ObservabilityRuntime` and `LifecycleStatus` from `loom.core.observability` ([#22](https://github.com/MassiveDataScope/loom-py/pull/22)) ([5146569](https://github.com/MassiveDataScope/loom-py/commit/51465697115036ed05f620a1099272e4fd216501))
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

* **config:** add cloud URI support and pluggable resolver extension point ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** add FileLocator with explicit alias API for file routes ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** keep only user guide and drop refactor docs ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** expand ETL documentation and update directory table ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **etl:** core contracts — step/process/pipeline authoring model + compiler ([#14](https://github.com/MassiveDataScope/loom-py/pull/14))

### Bug Fixes

* **observability:** honor missing table policy for record store writers ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))
* **stepsql:** delegate SQL execution to backend readers ([#14](https://github.com/MassiveDataScope/loom-py/pull/14)) ([ef414c5](https://github.com/MassiveDataScope/loom-py/commit/ef414c5bfd303296af450840318dfbe9d301e5d1))

## [0.2.1](https://github.com/MassiveDataScope/loom-py/compare/v0.2.0...v0.2.1) (2026-03-19)

### ⚠ BREAKING CHANGES

* **rest:** serialize pagination envelopes in camel case ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))

### Features

* **logger:** support per-logger levels from config ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))
* **repository:** generalize main repo registration for loom structs ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))

### Bug Fixes

* **prometheus:** expose metrics at exact path ([#12](https://github.com/MassiveDataScope/loom-py/pull/12)) ([87f7d1f](https://github.com/MassiveDataScope/loom-py/commit/87f7d1f1eb1ccde71d0aca1c5584b83317e30707))
* **docs:** Restore the Read the Docs build by mocking `starlette`, `celery`, `kombu` and `redis` in `autodoc_mock_imports` ([#10](https://github.com/MassiveDataScope/loom-py/pull/10)) ([#11](https://github.com/MassiveDataScope/loom-py/pull/11))

## [0.2.0](https://github.com/MassiveDataScope/loom-py/compare/v0.1.0...v0.2.0) (2026-03-11)

### Features

* **cache:** aiocache gateway with auto-inferred invalidation specs ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** production-ready Celery integration layer ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** worker job discovery from modules or manifest ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **celery:** interfaces= and use_cases= on bootstrap_worker ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** typed repository abstractions and SQLAlchemy backend ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** use-case DSL with field refs, compute, rules and typed markers ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** ApplicationInvoker and named use-case registry ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** compiled model artifact and cache entity keys ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **core:** executor skips UoW for read-only use cases and GET routes ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **job:** async job domain model and orchestration primitives ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **observability:** trace_id propagation and Prometheus adapter ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **projection:** compiler-driven memory/SQL routing ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **rest:** AutoCRUD and FastAPI adapter ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* Sphinx documentation platform with full public guides ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))

### Performance Improvements

* **engine:** UPDATE RETURNING replaces SELECT + flush + refresh ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
* **repository:** single-query total count for offset pagination ([#9](https://github.com/MassiveDataScope/loom-py/pull/9)) ([2f669ab](https://github.com/MassiveDataScope/loom-py/commit/2f669ab205c7255eb6494e4cdb8ab8092817af62))
