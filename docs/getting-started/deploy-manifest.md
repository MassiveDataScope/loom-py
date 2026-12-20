# Deploy manifest

loom does not ship infrastructure code: no SAM, CDK or Terraform.
`loom deploy manifest` prints a JSON document that describes each function in
`lambda.functions`: the handler it runs, what triggers it and what it reaches.
A deployment tool, such as a CDK construct, reads the document and creates
the infrastructure.

```bash
loom deploy manifest config/ --env production
loom deploy manifest config/ --env production --function worker
```

The command loads the configuration the same way `loom check --deploy` does:
a config directory (`base.yaml` plus the overlay of `--env`) or explicit
files, `LOOM__` overrides included. It runs the same deploy checks, and
`--skip` works the same way and takes configuration paths (`app.rest`). The manifest reuses the scan of `app.packages` the checks already ran. Their findings go to stderr. When a check fails,
the command prints no manifest and exits `1`. stdout holds only the manifest.

## What the configuration declares

```yaml
lambda:
  handler: entry.handler
  defaults:
    memory_mb: 512
    timeout_s: 30
    architecture: arm64
    log_retention_days: 30
  functions:
    public_api:
      trigger: {source: http, interfaces: [OrdersInterface]}
    worker:
      timeout_s: 120
      trigger: {source: jobs, queue: {name: jobs, batch_size: 5}}
    invoices_in:
      trigger:
        source: eventbridge
        job: ImportInvoice
        identity: {subject: svc:invoices, roles: [invoice_importer]}
    alerts:
      trigger: {source: sns, queue: {name: alerts}, job: ImportInvoice, identity: {subject: svc:alerts}}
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

- `lambda.handler` is the Lambda handler that every function runs (the module
  that calls `create_app`, in `module.attribute` form). Every function runs
  the same handler and picks its own function through `LOOM__APP__ENTRY`.
- `lambda.functions.<name>.trigger.queue.name` names the queue a `jobs`
  function, or an event trigger with a `queue:` block, consumes. It must be a
  key of `sqs.queues`, and no two functions may consume the same queue.
- `lambda.functions.<name>` may declare, beside its `trigger`, what the
  deployment gives the function: `memory_mb` (128 to 10240), `timeout_s` (1
  to 1800), `architecture` (`arm64` or `x86_64`), `ephemeral_storage_mb` (512
  to 10240) and `log_retention_days` (a retention CloudWatch Logs accepts: 1,
  3, 5, 7, 14, 30, 60, 90, 120, 150, 180, 365, 400, 545, 731, 1096, 1827,
  2192, 2557, 2922, 3288 or 3653). `lambda.defaults` completes what a
  function leaves out, whatever its trigger.
- `sqs.queues.<name>` may declare what the deployment creates for the queue:
  `visibility_timeout_s` (0 to 43200), `message_retention_s` (60 to 1209600)
  and, on an `abandoned: dead_letter` queue, `max_receive_count` (1 to 1000,
  the attempt limit of its jobs) and `dead_letter_retention_s` (60 to
  1209600, the retention of its dead-letter queue). `sqs.queue_defaults`
  completes what a queue leaves out; a `discard` queue takes no dead-letter
  attribute from it. What neither declares is `null` in the manifest: the
  deployment tool decides.
- A queue a function consumes that declares no `visibility_timeout_s` takes
  six times the function's `timeout_s` plus its `batching_window_s`, as AWS
  advises; a function without a `timeout_s` derives nothing.

The manifest refuses a configuration that does not declare these keys, a
handler or queue URL given by a placeholder, a job whose
`jobs.<Job>.input_queue` is a placeholder, a function whose key is not a
Python identifier, and an event trigger whose job startup would refuse. It
also refuses a dead-letter attribute on a `discard` queue. For standard
queues, `dead_letter_retention_s` must be at least `message_retention_s`. A
dead-lettered message keeps its age, so a shorter retention can let it expire
as soon as it arrives. AWS recommends a longer dead-letter retention for
standard queues. A dead-lettered FIFO message starts a new retention period.
[Amazon SQS dead-letter queue retention](https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html#sqs-understanding-dlq-retention-periods) (December 15, 2026).

A function's `trigger.queue.name` must name a key in `sqs.queues`. For a FIFO
queue, `batch_size` can be at most 10 and `batching_window_s` can be zero or
omitted. The manifest uses Lambda's default event source mapping mode.
[Lambda parameters for SQS event source mappings](https://docs.aws.amazon.com/lambda/latest/dg/services-sqs-parameters.html) (December 15, 2026).

A consumed queue's `visibility_timeout_s` must be at least its function's
`timeout_s` for Lambda to accept the event source mapping. A visibility from
the timeout up is kept as written. Under six times the timeout, a message may
be delivered again while it still runs.

## Schema (`manifest_version: 3`)

```json
{
  "manifest_version": 3,
  "environment": "production",
  "handler": "entry.handler",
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
  "functions": {
    "alerts": {
      "source": "sns",
      "via": "sqs",
      "memory_mb": 512,
      "timeout_s": 30,
      "architecture": "arm64",
      "ephemeral_storage_mb": null,
      "log_retention_days": 30,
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
      "jobs": ["ImportInvoice"],
      "output_queues": [],
      "secrets": ["/shop/jwt"],
      "ssm_parameters": ["/shop/db-url"]
    },
    "invoices_in": {
      "source": "eventbridge",
      "via": null,
      "memory_mb": 512,
      "timeout_s": 30,
      "architecture": "arm64",
      "ephemeral_storage_mb": null,
      "log_retention_days": 30,
      "event": {
        "job": "ImportInvoice",
        "identity": {"subject": "svc:invoices", "roles": ["invoice_importer"], "attributes": {}},
        "on_failure": {"maximum_retry_attempts": 2, "maximum_event_age_s": 21600}
      },
      "jobs": ["ImportInvoice"],
      "output_queues": [],
      "secrets": ["/shop/jwt"],
      "ssm_parameters": ["/shop/db-url"]
    },
    "public_api": {
      "source": "http",
      "via": null,
      "memory_mb": 512,
      "timeout_s": 30,
      "architecture": "arm64",
      "ephemeral_storage_mb": null,
      "log_retention_days": 30,
      "event": {
        "routes": [
          {"method": "POST", "path": "/orders/", "public": false},
          {"method": "GET", "path": "/orders/{order_id}", "public": true}
        ],
        "auth": {"jwt": {"secret_path": "***"}}
      },
      "jobs": [],
      "output_queues": [],
      "secrets": ["/shop/jwt"],
      "ssm_parameters": ["/shop/db-url"]
    },
    "worker": {
      "source": "jobs",
      "via": null,
      "memory_mb": 512,
      "timeout_s": 120,
      "architecture": "arm64",
      "ephemeral_storage_mb": null,
      "log_retention_days": 30,
      "event": {
        "queue": "jobs",
        "batch_size": 5,
        "batching_window_s": null,
        "max_concurrency": null,
        "report_batch_item_failures": true,
        "dead_letter_required": true
      },
      "jobs": ["ChargeOrder"],
      "output_queues": ["alerts"],
      "secrets": ["/shop/jwt"],
      "ssm_parameters": ["/shop/db-url"]
    }
  }
}
```

| Field | Source |
|---|---|
| `environment` | The environment the manifest was built for (`--env` or `LOOM_ENV`). |
| `handler` | `lambda.handler`. |
| `code_path` | `app.code_path` (`src` by default), relative to the configuration. |
| `queues` | `sqs.queues`, each as `{url, abandoned}` (`dead_letter` by default) plus `visibility_timeout_s`, `message_retention_s`, `max_receive_count` and `dead_letter_retention_s`, `sqs.queue_defaults` applied, `null` when undeclared: the queues the application may send jobs to. A `dead_letter` queue needs a dead-letter queue, whose `RedrivePolicy` a consuming function reads at Init; `max_receive_count` and `dead_letter_retention_s` are what the deployment gives that policy and that queue. |
| `source`, `via` | The trigger's `source`, and `sqs` for an event trigger with a `queue:` block, else `null`. |
| `memory_mb`, `timeout_s`, `architecture`, `ephemeral_storage_mb`, `log_retention_days` | The function's own keys, `lambda.defaults` applied; `null` when neither declares one. |
| `event.routes` (http) | Each route of the function's interfaces, prefix included, as startup composes them: Python interfaces from `app.packages`, YAML ones from `app.rest.interfaces`, `app.rest.disable_routes` applied. `public` is whether the route is declared `public`, served without credentials; an authorizer in front of the function can skip it. A `disable_routes` entry that matches no route is refused, as at startup. Each function's routes are listed without checking the store's repository capabilities; composing the function checks them. |
| `event.auth` (http) | The trigger's `auth`, or else `app.rest.auth`. Only non-null values under secret-named keys such as `secret` and `secret_path` are masked as `***`. All other entries are published as written. An explicit `{}` stays empty. |
| `event` (jobs, queued) | `queue` (the block's `name`) and the event source mapping settings of the trigger's `queue:` block. `report_batch_item_failures` is always `true`: the mapping must enable `ReportBatchItemFailures`. `dead_letter_required` is `true` for a `dead_letter` queue and `false` for a `discard` queue. `app.packages` must list the package that holds the job. An event trigger adds its `job` and `identity`; an sns one `raw_message_delivery: false`, which its subscription must keep. |
| `event` (direct) | The `job`, the system `identity` it runs as (required) and `on_failure`: the asynchronous invocation's `maximum_retry_attempts` and `maximum_event_age_s`, defaults applied. Its presence means the deployment must configure an on-failure destination, where a failed event goes. |
| `jobs` | The jobs the function runs: for a `jobs` function, every discovered job whose input queue is the one it consumes; for an event trigger, its `job`; none for an HTTP function. A job moved to another queue only at dispatch, with `queue=`, is not listed under the function that reads that queue, nor are its output queues. The manifest does not see the entry point either: a function whose code passes `LambdaRuntime(jobs=[...])` may run fewer jobs than listed, so its grants may be wider than it needs. `loom check --deploy` warns of a discovered job that no function runs. |
| `output_queues` | The `__output_queues__` of those `jobs`, joined. Each must be a key of `sqs.queues`. The function's own queue is left out unless a job names it: consuming it already needs permission to send to it. An HTTP function lists none, because a use case has nowhere to declare them: grant what its use cases send to by hand. loom does not compare the declaration with what the code sends. |
| `secrets`, `ssm_parameters` | The secret and parameter names the function resolves: those of every `${secrets:...}` and `${ssm:...}` placeholder of the configuration, except the other functions' sections. A dotted JSON tail is dropped, so `/shop/jwt.path` lists the secret `/shop/jwt`. `%VAR%` tokens stay as written. A function running jobs lists those of `app.rest.auth` too: it resolves the whole `app` section. |

The deployment sets `LOOM_ENV` to `environment` and `LOOM__APP__ENTRY` to
the function's key.

The manifest reads the configuration as written and calls no resolver.
A literal `secret_path` path or URI is masked in `event.auth`. The reference
lists carry only names from `${secrets:...}` and `${ssm:...}` placeholders.

Null auth means absent. A null trigger override inherits `app.rest.auth`,
and the manifest emits `null` if both are absent. A non-null scalar auth
section is refused. Null secret entries stay null. Remove a blank `secret`
written beside `secret_path`. A blank secret entry in any `trigger.auth`
stops every function of the deployment at start-up.

Surrounding spaces and one pair of quotes are dropped from a key, as the
resolver receives it. A placeholder nested inside a `secrets` or `ssm` key
cannot be named, so the command refuses it, and so it refuses a name holding
a `*` or `?` wildcard.
The keys and lists come out sorted, so the same configuration always produces
the same bytes and CI can diff the output.

Each loom major release states the manifest version it emits. Loom 11.1.0
emits version 2, and loom 12.0.0 emits version 3. `DeployManifest` requires
the `manifest_version` field and refuses older versions. Regenerate stored
manifests when upgrading to a release that emits a new version.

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
- an API Gateway route for each http route; an SQS event source mapping with
  the declared settings and `ReportBatchItemFailures` for a `jobs` or
  queued function; for a direct trigger, the asynchronous invocation's
  retries, maximum event age and on-failure destination;
- the rule, bucket notification, topic subscription or schedule that sends a
  trigger's events, which loom does not declare;
- who may invoke the function and write to its queue: whoever can runs the
  declared job as the declared identity, so restrict `lambda:InvokeFunction`
  and the queue policy, and pin an identity-bearing function in code with
  `LambdaRuntime(function=...)`;
- an IAM role that reads only the listed secrets and parameters and sends
  only to the function's `output_queues`, besides what consuming its own queue needs.

The CI/CD integration and the policy checks (cfn-guard, Checkov) belong to
the deployment tool and stay out of loom.

## Check that each function composes: `loom deploy verify`

The manifest resolves no placeholder, so it can be produced before the
secrets a first deployment creates exist. It cannot tell whether a function
composes: a contract the store does not serve, a missing binding, a setting a
Lambda refuses or an invalid store or authentication section only shows when
the function composes. `loom deploy verify` runs the same deploy checks, loads
the project as a function loads it, composes each function and serves nothing:

```bash
loom deploy verify config/ --env production
loom deploy verify config/ --env production --function public
```

It prints `lambda.functions.<name> composes` for each function, or exits 1 on
the first one that does not, with `lambda.functions.<name> cannot be composed:
<error>` on stderr, the phrase `loom deploy manifest` and `loom check --deploy`
print for a declaration start-up would refuse. It resolves the placeholders the functions read, so it
needs the credentials the deployment has, and it may open what composing
opens. It does not open the application: what only opening shows, such as
reaching the database, is not checked; the manifest checks the queues a
function consumes. Run it in the pipeline after the secrets exist and before
the code is published.

## Limits

- `queues` lists what the configuration declares, not what each function uses.
- Only `secrets` and `ssm` placeholders are listed. The references of a
  custom resolver that the application passes to `create_app` in code are
  not; add them to the role in the deployment.
- A secret or key that code reads, such as a `JwtIssuerConfig` built in code, does not
  appear in the configuration, so the manifest cannot list it. Bind the key with a
  `${secrets:...}` placeholder to have it listed, or add it to the role in the
  deployment.
- A `${file:...}` placeholder is not listed: reading an `s3://` object needs
  `s3:GetObject` on it, added to the role in the deployment.
