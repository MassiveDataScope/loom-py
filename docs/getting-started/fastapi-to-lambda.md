# From FastAPI to Lambda in 5 minutes

The same application runs on FastAPI or on AWS Lambda behind API Gateway
(HTTP API, payload 2.0). Use cases, repositories, models and store
configuration stay as they are. You change one configuration key, or two lines
of code.

## 1. Install the extra

```bash
pip install "loom-kernel[lambda]"
```

Lambda HTTP runs the FastAPI REST stack. The extra includes FastAPI and
Mangum, which translates API Gateway events into ASGI requests.

## 2. Switch the runtime

Write one entry module and let the configuration pick the runtime:

```python
# src/entry.py
from loom.composition import create_app

app = create_app("config/app.yaml")
```

```yaml
app:
  name: orders
  entry: fastapi
```

To run it on Lambda, set `entry: lambda`, or keep the YAML and set
`LOOM__APP__ENTRY=lambda` (and `LOOM_ENV`) on the function: the override
is allowed in every environment. The code does not change. Uvicorn serves
`entry:app` and Lambda runs `entry.app` as its handler.

If you prefer to pass the runtime in code, the change is two lines, the import
and the call:

```python
from loom.composition import create_app
from loom.serverless.aws.lambda_ import LambdaRuntime

app = create_app("config/app.yaml", runtime=LambdaRuntime())
```

An explicit `runtime=` wins over `app.entry`. Keep the call at module level:
Lambda runs it once during Init, opens the application there and keeps it
open across warm invocations. If the application fails to open, Init fails.

Routes, authentication, the error envelope, status codes and headers are the
same on both runtimes. A contract suite runs the same requests against both
and requires identical replies. Some features have no Lambda equivalent:

| On FastAPI | On Lambda |
|---|---|
| Health, OpenAPI and docs routes | Not served. Only routes declared `public` are served without a token, so a business route at `/health` needs one |
| `observability.prometheus.enabled` | Refused at startup when set to `true` |
| SQL endpoints (`app.rest.sql`) | Refused at startup |
| Agents (an `ai` section, `app.agents`) | Hosted for the use cases: only the agents an `Agent()` marker names are built, and no agent HTTP or A2A endpoint is served. See [Agents and MCP on Lambda](#agents-and-mcp-on-lambda) |
| MCP servers over `transport: stdio` | Refused at startup |
| CORS (`app.rest.cors`) | Applied by the application, as on FastAPI. Do not configure it in API Gateway as well |

Placeholders such as `${secrets:<name>}` resolve once, during
Init, and the values stay in the container's memory.

Several services can share one configuration, each with its own `trigger`:
an HTTP API, a worker for loom jobs, or a service run by EventBridge, S3,
SNS or a schedule. See [Composition and lifecycle](composition.md) for
`services` and `LOOM__APP__ENTRY=<service>`. The `runtime` of each service may
also declare its `memory_mb`, `timeout_s`, `architecture`, `ephemeral_storage_mb`
and `log_retention_days`, and `services.defaults.lambda` those the services share;
[Deploy manifest](deploy-manifest.md) lists them for the deployment tool.

### Database connections on Lambda

At Init, Loom's `LoopHost` creates one event loop per execution environment
and opens the application on it. The HTTP handler reuses that loop across
warm invocations, runs Mangum with `lifespan="off"`, and waits for inline jobs
before returning its response.
See [`LoopHost`](https://github.com/MassiveDataScope/loom-py/blob/776bd2bf527b2cae3aa4310f042dc412c758329c/src/loom/composition/host.py#L151-L203)
and [`LambdaHTTPHandler`](https://github.com/MassiveDataScope/loom-py/blob/776bd2bf527b2cae3aa4310f042dc412c758329c/src/loom/serverless/aws/lambda_/triggers/http.py#L111-L189).

For each SQLAlchemy store with a queue pool, `LAMBDA_PROFILE` defaults to
`size: 1`, `max_overflow: 0`, `timeout_s: 10`, `recycle_s: 300`, and
`pre_ping: true`. The timeout is how long an operation can wait for a free
connection. Settings in `stores.<name>.pool` override these defaults per key.
See [`LAMBDA_PROFILE`](https://github.com/MassiveDataScope/loom-py/blob/776bd2bf527b2cae3aa4310f042dc412c758329c/src/loom/core/stores/profile.py#L146-L151)
and [`SessionManager.build`](https://github.com/MassiveDataScope/loom-py/blob/776bd2bf527b2cae3aa4310f042dc412c758329c/src/loom/stores/sqlalchemy/session_manager.py#L320-L369).

Each store operation uses one session. It joins the invocation's session
when the store is already enlisted. Otherwise it opens a session and closes
it on exit. The connection pool can be reused across invocations.
See [`SessionManager.operation_session`](https://github.com/MassiveDataScope/loom-py/blob/776bd2bf527b2cae3aa4310f042dc412c758329c/src/loom/stores/sqlalchemy/session_manager.py#L196-L280).

With the default pool and a direct database connection, `N` concurrent
execution environments can open up to `N` connections per store. Use
Amazon RDS Proxy to pool connections on the database side, or set reserved
concurrency based on the connection budget for your function.
See [Lambda scaling](https://docs.aws.amazon.com/lambda/latest/dg/lambda-concurrency.html),
[RDS Proxy](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/rds-proxy-best-practices.usage-scenarios.html),
and [reserved concurrency](https://docs.aws.amazon.com/lambda/latest/dg/configuration-concurrency.html).

Lambda freezes the environment between invocations and thaws it if it is
reused. The handler has no guaranteed shutdown window, and Lambda can close
idle connections. See the [Lambda execution environment lifecycle](https://docs.aws.amazon.com/lambda/latest/dg/lambda-runtime-environment.html)
and [Lambda best practices](https://docs.aws.amazon.com/lambda/latest/dg/best-practices.html).
On checkout, `pre_ping` detects and replaces stale connections, and
`recycle_s` replaces connections older than the configured age. See
[SQLAlchemy disconnect handling](https://docs.sqlalchemy.org/en/20/core/pooling.html#dealing-with-disconnects).

### Agents and MCP on Lambda

An `ai` section works on every trigger: `http`, `jobs`, `eventbridge`,
`s3`, `sns` and `schedule`. The agent
runtime and the session of every MCP server the function reaches open once,
during Init, and stay open across warm invocations. A Lambda function serves no
agent endpoint, so:

- it builds only the agents named by the `Agent()` markers of its use cases,
  and opens only their servers and those of its `Mcp()` markers;
- `ai.endpoints.<name>.enabled` and `ai.a2a.expose` are ignored, with one
  warning each at Init;
- an MCP server over `transport: stdio` is refused at startup: a frozen
  function keeps no subprocess.

Two limits apply:

- **Init has about 10 seconds**, and `ai.startup_timeout_ms` defaults to
  `10000`. Set it lower on Lambda, so a slow MCP server fails Init by name
  before Lambda stops Init, and the rest of Init still has time.
- **API Gateway allows about 29 seconds per request.** A long agent run belongs
  on a `jobs` trigger.

An MCP call interrupted mid-flight fails with `MCP_CALL_INTERRUPTED` and is
never repeated. An `http` request answers `500` `internal_error` with a
`trace_id`, and the code appears in the log only. A `jobs` record is reported
in `batchItemFailures`, so SQS delivers it again. How sessions survive
a freeze, and what each case costs, is in [MCP on AWS
Lambda](../ai/mcp.md#mcp-on-aws-lambda).

## 3. Test it without AWS

`LambdaTestClient` from `loom.testing` turns requests into API Gateway events
and calls the real handler in process; see
[Testing Lambda functions](../rest/testing.md#testing-lambda-functions).
It is an `httpx.Client`, like FastAPI's `TestClient`, so the same requests
and assertions work against both.

## 4. Check and describe the deployment

Run both commands in CI, against the configuration of the target environment:

```bash
loom check --deploy config/ --env production
loom deploy manifest config/ --env production
```

`loom check --deploy` runs every deploy check without starting the
application and exits `1` when an error remains. `loom deploy manifest`
prints a JSON description of each service: its runtime, its trigger and what
it reaches. The handler is `entry.app` unless `services.defaults.lambda.handler`
names another.

Package the function with its bytecode compiled: run `python -m compileall`
on the artifact with the same Python minor version as the Lambda runtime.
Lambda cannot store the bytecode it compiles, so a package without it is
compiled again on every cold start.

Packaging and
infrastructure stay in CI/CD: your deployment tool reads the manifest, as
[Deploy manifest](deploy-manifest.md) describes. loom ships no infrastructure
code.
