# Deploy manifest

loom does not ship infrastructure code: no SAM, CDK or Terraform.
`loom deploy manifest` prints a JSON document that describes each service in
`services`: the handler it runs, what triggers it and what it reaches.
A deployment tool, such as a CDK construct, reads the document and creates
the infrastructure.

```bash
loom deploy manifest config/ --env production
loom deploy manifest config/ --env production --service worker
```

The command loads the configuration the same way `loom check --deploy` does:
a config directory (`base.yaml` plus the overlay of `--env`) or explicit
files, `LOOM__` overrides included. It runs the same deploy checks, and
`--skip` works the same way and takes configuration paths (`app.rest`). The manifest reuses the scan of `app.packages` the checks already ran. Their findings go to stderr. When a check fails,
the command prints no manifest and exits `1`. stdout holds only the manifest.

## What the configuration declares

```yaml
services:
  defaults:
    lambda:
      handler: entry.handler
      memory_mb: 512
      timeout_s: 30
      architecture: arm64
      log_retention_days: 30
  public_api:
    runtime: {kind: lambda}
    trigger: {source: http, interfaces: [OrdersInterface], exposure: internet}
    stores: [default]
    secrets: [jwt]
  worker:
    runtime: {kind: lambda, timeout_s: 120}
    trigger: {source: jobs, queue: {name: jobs, batch_size: 5}}
    stores: [default]
  invoices_in:
    runtime: {kind: lambda}
    trigger:
      source: eventbridge
      job: ImportInvoice
      identity: {subject: svc:invoices, roles: [invoice_importer]}
    stores: [default]
  alerts:
    runtime: {kind: lambda}
    trigger: {source: sns, queue: {name: alerts}, job: ImportInvoice, identity: {subject: svc:alerts}}
    stores: [default]
stores:
  default: {backend: sqlalchemy, url: "${secrets:db_url}"}
  request: {backend: dynamodb, region: eu-west-1, table: shop-request}
secrets:
  db_url: {ssm: /shop/db-url}
  jwt: {secretsmanager: /shop/jwt}
app:
  rest:
    auth:
      jwt: {secret: "${secrets:jwt}"}
sqs:
  queue_defaults:
    message_retention_s: 345600
    max_receive_count: 3
    dead_letter_retention_s: 1209600
  queues:
    jobs:
      url: https://sqs.eu-west-1.amazonaws.com/123456789012/shop-jobs
    alerts:
      url: https://sqs.eu-west-1.amazonaws.com/123456789012/shop-alerts
      abandoned: dead_letter
```

- `services.<name>` is one service: its `runtime` and its `trigger`, both
  required, its `stores` and its `secrets`. `defaults` and `fastapi`, the `app.entry` that
  serves the application with FastAPI, are reserved names, never a service.
- `services.<name>.runtime.kind` is what the service runs on. `lambda`, an AWS
  Lambda function, is the only kind. A deployment tool reads the other keys of
  `runtime` by its `kind`, and should refuse one it does not know.
- `services.<name>.trigger.queue.name` names the queue a `jobs`
  service, or an event trigger with a `queue:` block, consumes. It must be a
  key of `sqs.queues`, and no two services may consume the same queue.
- `services.<name>.trigger.exposure`, on an `http` trigger, is `private` (the
  default) or `internet`: from where the service is meant to be reached. It only
  tells the deployment; every route and its authentication stay as declared. It
  is not the `public` of a route, which means served without credentials.
- `services.<name>.trigger.login: true`, on an `http` trigger, makes this service
  the one that serves the [browser login](../rest/login.md); its routes are listed
  as `public`. An `http` trigger lists `interfaces`, sets `login`, or both.
- `services.<name>.stores` lists the keys of `stores` the service opens, and the
  deployment gives it access to them; none when omitted. The sections of the
  others are never resolved, and a use case or job that uses one fails with
  `StoreNotOpened`. An undeclared key,
  a repeated one and `settings` are refused.
- `services.<name>.secrets` lists, by their keys of `secrets`, the secrets the
  service opens besides those the stores it opens read, and the deployment
  gives it read access to all of them; none when omitted. Another secret is
  never fetched: reading it into a `Secret` or `Dsn` field leaves it closed, and
  revealing it fails with `SecretNotGranted` (see
  [Secrets by service](../rest/secrets.md)). Starting a service that lists an
  undeclared secret fails.
- `services.<name>.runtime` may declare, beside its `kind`, what the
  deployment gives the Lambda function: `memory_mb` (128 to 10240), `timeout_s` (1
  to 1800), `architecture` (`arm64` or `x86_64`), `ephemeral_storage_mb` (512
  to 10240) and `log_retention_days` (a retention CloudWatch Logs accepts: 1,
  3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827,
  2192, 2557, 2922, 3288 or 3653). `services.defaults.lambda`
  completes what the `runtime` of a service leaves out, whatever its trigger.
- `services.defaults.lambda.handler` is the Lambda handler that every service
  runs (the module that calls `create_app`, in `module.attribute` form),
  `entry.app` when omitted. It is one per application, so no service takes a
  handler of its own: each picks itself through `LOOM__APP__ENTRY`.
- `sqs.queues.<name>` may declare what the deployment creates for the queue:
  `visibility_timeout_s` (0 to 43200), `message_retention_s` (60 to 1209600)
  and, on an `abandoned: dead_letter` queue, `max_receive_count` (1 to 1000,
  the attempt limit of its jobs) and `dead_letter_retention_s` (60 to
  1209600, the retention of its dead-letter queue). `sqs.queue_defaults`
  completes what a queue leaves out; a `discard` queue takes no dead-letter
  attribute from it. What neither declares is `null` in the manifest: the
  deployment tool decides.
- A queue a service consumes that declares no `visibility_timeout_s` takes
  six times the service's `timeout_s` plus its `batching_window_s`, as AWS
  advises; a service without a `timeout_s` derives nothing.

The manifest refuses a configuration that does not declare the required keys, a
handler or queue URL given by a placeholder, a job whose
`jobs.<Job>.input_queue` is a placeholder, a service whose key is not a
Python identifier, and an event trigger whose job startup would refuse. It
also refuses a dead-letter attribute on a `discard` queue. For standard
queues, `dead_letter_retention_s` must be at least `message_retention_s`. A
dead-lettered message keeps its age, so a shorter retention can let it expire
as soon as it arrives. AWS recommends a longer dead-letter retention for
standard queues. A dead-lettered FIFO message starts a new retention period.
[Amazon SQS dead-letter queue retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html#sqs-understanding-dlq-retention-periods) (December 15, 2026).

A service's `trigger.queue.name` must name a key in `sqs.queues`. For a FIFO
queue, `batch_size` can be at most 10 and `batching_window_s` can be zero or
omitted. The manifest uses Lambda's default event source mapping mode.
[Lambda parameters for SQS event source mappings](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-parameters.html) (December 15, 2026).

A consumed queue's `visibility_timeout_s` must be at least its service's
`timeout_s` for Lambda to accept the event source mapping. A visibility from
the timeout up is kept as written. Under six times the timeout, a message may
be delivered again while it still runs.

## Schema (`manifest_version: 6`)

```json
{
  "manifest_version": 6,
  "environment": "production",
  "code_path": "src",
  "queues": {
    "alerts": {
      "url": "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-alerts",
      "abandoned": "dead_letter",
      "visibility_timeout_s": 180,
      "message_retention_s": 345600,
      "max_receive_count": 3,
      "dead_letter_retention_s": 1209600
    },
    "jobs": {
      "url": "https://sqs.eu-west-1.amazonaws.com/123456789012/shop-jobs",
      "abandoned": "dead_letter",
      "visibility_timeout_s": 720,
      "message_retention_s": 345600,
      "max_receive_count": 3,
      "dead_letter_retention_s": 1209600
    }
  },
  "stores": {
    "default": {
      "backend": "sqlalchemy",
      "table": null,
      "bucket": null,
      "table_shape": null,
      "rds_iam": true,
      "schema": {
        "name": "shop",
        "roles": {"owner": "shop__owner", "migrator": "shop__migrator"},
        "groups": {"readers": "shop__read_access", "writers": "shop__write_access"},
        "database_users": {
          "shop__worker": {"login": true, "access": "write", "service": "worker"},
          "operator_reader": {"login": true, "access": "read_all", "service": null}
        },
        "migrations": ["engine", "shop"]
      }
    },
    "request": {
      "backend": "dynamodb",
      "table": "shop-request",
      "bucket": null,
      "table_shape": {
        "hash_key": "pk",
        "range_key": "sk",
        "attributes": [{"name": "pk", "type": "S"}, {"name": "sk", "type": "S"}],
        "ttl": {"attribute_name": "delete_after", "enabled": true}
      },
      "rds_iam": null,
      "schema": null
    }
  },
  "services": {
    "alerts": {
      "runtime": {
        "kind": "lambda",
        "handler": "entry.handler",
        "memory_mb": 512,
        "timeout_s": 30,
        "architecture": "arm64",
        "ephemeral_storage_mb": null,
        "log_retention_days": 30
      },
      "source": "sns",
      "via": "sqs",
      "event": {
        "queue": "alerts",
        "batch_size": null,
        "batching_window_s": null,
        "max_concurrency": null,
        "report_batch_item_failures": true,
        "dead_letter_required": true,
        "job": "ImportInvoice",
        "identity": {"subject": "svc:alerts", "roles": [], "attributes": {}},
        "raw_message_delivery": false
      },
      "stores": ["default"],
      "jobs": ["ImportInvoice"],
      "output_queues": [],
      "secrets": [],
      "ssm_parameters": ["/shop/db-url"],
      "s3_objects": []
    },
    "invoices_in": {
      "runtime": {
        "kind": "lambda",
        "handler": "entry.handler",
        "memory_mb": 512,
        "timeout_s": 30,
        "architecture": "arm64",
        "ephemeral_storage_mb": null,
        "log_retention_days": 30
      },
      "source": "eventbridge",
      "via": null,
      "event": {
        "job": "ImportInvoice",
        "identity": {"subject": "svc:invoices", "roles": ["invoice_importer"], "attributes": {}},
        "on_failure": {"maximum_retry_attempts": 2, "maximum_event_age_s": 21600}
      },
      "stores": ["default"],
      "jobs": ["ImportInvoice"],
      "output_queues": [],
      "secrets": [],
      "ssm_parameters": ["/shop/db-url"],
      "s3_objects": []
    },
    "public_api": {
      "runtime": {
        "kind": "lambda",
        "handler": "entry.handler",
        "memory_mb": 512,
        "timeout_s": 30,
        "architecture": "arm64",
        "ephemeral_storage_mb": null,
        "log_retention_days": 30
      },
      "source": "http",
      "via": null,
      "event": {
        "exposure": "internet",
        "routes": [
          {"method": "POST", "path": "/orders/", "public": false},
          {"method": "GET", "path": "/orders/{order_id}", "public": true}
        ],
        "auth": {"jwt": {"secret": "***"}}
      },
      "stores": ["default"],
      "jobs": [],
      "output_queues": [],
      "secrets": ["/shop/jwt"],
      "ssm_parameters": ["/shop/db-url"],
      "s3_objects": []
    },
    "worker": {
      "runtime": {
        "kind": "lambda",
        "handler": "entry.handler",
        "memory_mb": 512,
        "timeout_s": 120,
        "architecture": "arm64",
        "ephemeral_storage_mb": null,
        "log_retention_days": 30
      },
      "source": "jobs",
      "via": null,
      "event": {
        "queue": "jobs",
        "batch_size": 5,
        "batching_window_s": null,
        "max_concurrency": null,
        "report_batch_item_failures": true,
        "dead_letter_required": true
      },
      "stores": ["default"],
      "jobs": ["ChargeOrder"],
      "output_queues": ["alerts"],
      "secrets": [],
      "ssm_parameters": ["/shop/db-url"],
      "s3_objects": []
    }
  }
}
```

| Field | Source |
|---|---|
| `environment` | The environment the manifest was built for (`--env` or `LOOM_ENV`). |
| `code_path` | `app.code_path` (`src` by default), relative to the configuration. |
| `queues` | `sqs.queues`, each as `{url, abandoned}` (`dead_letter` by default) plus `visibility_timeout_s`, `message_retention_s`, `max_receive_count` and `dead_letter_retention_s`, `sqs.queue_defaults` applied, `null` when undeclared: the queues the application may send jobs to. A `dead_letter` queue needs a dead-letter queue, whose `RedrivePolicy` a consuming service reads at Init; `max_receive_count` and `dead_letter_retention_s` are what the deployment gives that policy and that queue. |
| `stores` (top level) | Each store of the configuration: its `backend`, the `table` of a `dynamodb` one and the `bucket` of an `s3` one, else `null`. Either may be a reference to another key, such as `${shop.cart.table}`, but not a placeholder loom would have to resolve. No URL or credential is listed. `table_shape` is the key and TTL the models of a `dynamodb` store declare with [`__table__`](../rest/stores.md#dynamodb-table-shape), without `range_key` or `ttl` when the table has none; it is `null` when they declare none and for every other store. |
| `rds_iam`, `schema` (of a store) | Both `null` unless the backend is `sqlalchemy`. `rds_iam` is whether the store has the `rds_iam` key. `schema` is `null` without `schema.roles`; else `name`, `roles`, `groups` and `database_users`, under the names of the YAML, and `migrations`, the group names in order (empty without the key). A user's `service` is the service that [logs in as it](../rest/stores.md#a-database-user-for-each-service), `null` when none. These names are written values or references to other keys, never placeholders (a migration group's is always the value), and the first four keys are required. A schema, role, group or user name Postgres would not keep as written is refused, and so is a store with `rds_iam` and `database_users` but no `roles`. No URL, password, scope, version table, guard or privilege is listed. |
| `runtime.kind` | The `kind` of the service's `runtime`. |
| `runtime.handler` | `services.defaults.lambda.handler`, or `entry.app`: the same for every service. |
| `runtime.memory_mb`, `timeout_s`, `architecture`, `ephemeral_storage_mb`, `log_retention_days` | The service's `runtime` keys, `services.defaults.lambda` applied; `null` when neither declares one. |
| `source`, `via` | The trigger's `source`, and `sqs` for an event trigger with a `queue:` block, else `null`. |
| `event.exposure` (http) | The trigger's `exposure`: `private` or `internet`. A statement of intent for the deployment, not a check loom makes. |
| `event.routes` (http) | Each route of the service's interfaces, prefix included, as startup composes them: Python interfaces from `app.packages`, YAML ones from `app.rest.interfaces`, `app.rest.disable_routes` applied. `public` is whether the route is declared `public`, served without credentials; an authorizer in front of the service can skip it. A `disable_routes` entry that matches no route is refused, as at startup. Each service's routes are listed without checking the store's repository capabilities; composing the service checks them. |
| `event.auth` (http) | The trigger's `auth`, or else `app.rest.auth`. Only non-null values under secret-named keys such as `secret` are masked as `***`. All other entries are published as written. An explicit `{}` stays empty. |
| `event` (jobs, queued) | `queue` (the block's `name`) and the event source mapping settings of the trigger's `queue:` block. `report_batch_item_failures` is always `true`: the mapping must enable `ReportBatchItemFailures`. `dead_letter_required` is `true` for a `dead_letter` queue and `false` for a `discard` queue. `app.packages` must list the package that holds the job. An event trigger adds its `job` and `identity`; an sns one `raw_message_delivery: false`, which its subscription must keep. |
| `event` (direct) | The `job`, the system `identity` it runs as (required) and `on_failure`: the asynchronous invocation's `maximum_retry_attempts` and `maximum_event_age_s`, defaults applied. Its presence means the deployment must configure an on-failure destination, where a failed event goes. |
| `stores` | The service's `stores`, sorted: the only ones it opens. loom does not compare it with the `__store__` of the models the service uses: a store left out fails the use case or job that uses it, not the manifest, and one listed need not be used. |
| `jobs` | The jobs the service runs: for a `jobs` service, every discovered job whose input queue is the one it consumes; for an event trigger, its `job`; none for an HTTP service. A job moved to another queue only at dispatch, with `queue=`, is not listed under the service that reads that queue, nor are its output queues. The manifest does not see the entry point either: a service whose code passes `LambdaRuntime(jobs=[...])` may run fewer jobs than listed, so its grants may be wider than it needs. `loom check --deploy` warns of a discovered job that no service runs. |
| `output_queues` | The `__output_queues__` of those `jobs`, joined. Each must be a key of `sqs.queues`. The service's own queue is left out unless a job names it: consuming it already needs permission to send to it. An HTTP service lists none, because a use case has nowhere to declare them: grant what its use cases send to by hand. loom does not compare the declaration with what the code sends. |
| `secrets`, `ssm_parameters`, `s3_objects` | The Secrets Manager secrets, SSM parameters and S3 objects (`s3://bucket/key`, from a `file` secret) the service reads: where `secrets` keeps each secret it opens, those of its `secrets` and the `${secrets:<name>}` of the stores it opens. A secret kept as a `value`, or as a `file` outside S3, has nothing to grant. A dotted JSON tail is dropped, so `/shop/jwt.path` lists the secret `/shop/jwt`. `%VAR%` tokens stay as written. |

The deployment sets `LOOM_ENV` to `environment` and `LOOM__APP__ENTRY` to
the service's key.

The manifest reads the configuration as written and calls no resolver; a
`secrets` entry holds no placeholder, so where it is kept is listed as written.
The reference lists carry only names from `secrets` entries.

Null auth means absent. A null trigger override inherits `app.rest.auth`,
and the manifest emits `null` if both are absent. A non-null scalar auth
section is refused. Null secret entries stay null. A blank secret entry in any `trigger.auth`
stops every service of the deployment at start-up.

A secret read by anything but its name, such as loom 11's `${ssm:...}`, fails
the load of its file before the manifest is built (see
[Secrets by service](../rest/secrets.md)). The command refuses a secret kept in
a name holding a `*` or `?` wildcard.
The keys and lists come out sorted, so the same configuration always produces
the same bytes and CI can diff the output.

Each loom release that changes the manifest states the version it emits. Loom
11.1.0 emits version 2, loom 12.0.0 emits version 4, loom 12.3.0 emits version 5
and loom 12.4.0 emits version 6. `DeployManifest` requires the `manifest_version` field and refuses
older versions. Regenerate stored manifests when upgrading to a release that
emits a new version.

## How a deployment tool uses it

A deployment tool builds one Lambda for each entry, for instance with a CDK
construct that takes one manifest entry:

- the code package (from `code_path`) and the handler;
- the memory, timeout, architecture and ephemeral storage, and the
  retention of its log group, where the manifest gives them; a `null` leaves
  the value to the tool;
- each queue with its visibility timeout and message retention, and for a
  `dead_letter` queue its dead-letter queue, with `max_receive_count` in the
  `RedrivePolicy` and `dead_letter_retention_s` as that queue's retention;
- the environment variables `LOOM_ENV` and `LOOM__APP__ENTRY`;
- an API Gateway route for each http route, reachable from the internet only
  when `event.exposure` is `internet`; an SQS event source mapping with
  the declared settings and `ReportBatchItemFailures` for a `jobs` or
  queued service; for a direct trigger, the asynchronous invocation's
  retries, maximum event age and on-failure destination;
- the rule, bucket notification, topic subscription or schedule that sends a
  trigger's events, which loom does not declare;
- who may invoke the function and write to its queue: whoever can runs the
  declared job as the declared identity, so restrict `lambda:InvokeFunction`
  and the queue policy, and pin an identity-bearing service in code with
  `LambdaRuntime(service=...)`;
- access to each of the service's `stores`, whose `backend`, `table` and `bucket`
  the top-level `stores` give;
- the schema, roles, groups and database users of each store with a `schema`, and for a
  store with `rds_iam`, each service's permission to connect as its user;
- each `dynamodb` table from its `table_shape`, whose names are the arguments of
  Pulumi's `aws.dynamodb.Table`. A `null` shape means loom does not know the key:
  do not create the table from it. The billing mode and capacity are the tool's
  choice;
- an IAM role that reads only the listed secrets and parameters and sends
  only to the service's `output_queues`, besides what consuming its own queue needs.

The CI/CD integration and the policy checks (cfn-guard, Checkov) belong to
the deployment tool and stay out of loom.

## Check that each service composes: `loom deploy verify`

The manifest resolves no placeholder, so it can be produced before the
secrets a first deployment creates exist. It cannot tell whether a service
composes: a contract the store does not serve, a missing binding, a setting a
Lambda refuses or an invalid store or authentication section only shows when
the service composes. `loom deploy verify` runs the same deploy checks, loads
the project as a service loads it, composes each service and serves nothing:

```bash
loom deploy verify config/ --env production
loom deploy verify config/ --env production --service public
```

It prints `services.<name> composes` for each service, or exits 1 on
the first one that does not, with `services.<name> cannot be composed:
<error>` on stderr, the phrase `loom deploy manifest` and `loom check --deploy`
print for a declaration start-up would refuse. It resolves the placeholders the services read, so it
needs the credentials the deployment has, and it may open what composing
opens. It does not open the application: what only opening shows, such as
reaching the database, is not checked; the manifest checks the queues a
service consumes. Run it in the pipeline after the secrets exist and before
the code is published.

## Limits

- `queues` lists what the configuration declares, not what each service uses.
- Only `secrets` entries are listed. The references of a custom resolver that
  the application passes to `create_app` in code are not; add them to the role
  in the deployment.
- A secret or key that code reads, such as a `JwtIssuerConfig` built in code, does not
  appear in the configuration, so the manifest cannot list it. Declare the key under
  `secrets` and list it in the service to have it listed, or add it to the role in
  the deployment.
- A `file` secret in a local path or in a cloud other than AWS gives the
  service nothing to grant: the deployment mounts the file or grants the other
  cloud's access itself.
