# Unreleased

## ✨ Features

### prefect

- **prefect:** several deployments may group under one flow, e.g.
  `market-ads/daily` and `market-ads/replay-model-by-day`. `etl_flow`,
  `build_etl_flow`, `backfill_flow` and `maintenance_flow` take `deployment=`;
  a YAML declaration sets `flow:` and `deployment:`. `etl:` with either is a
  `ConfigError`, and so are `deployment:` without `flow:` and `flow:` alone
  differing from the file name or the `etls:` key. The deployer registers the
  deployment under its own name, tagged with the flow and
  `deployment:<flow>/<deployment>`. Its entrypoint attribute is
  `<flow>__<deployment>` with `-` replaced, and its correlation ids, manifests
  and backfill chunk ids start with `<flow>__<deployment>`, so two deployments
  of one flow never resume each other's steps. Grouped names are words of
  letters and digits joined by single hyphens, so no two grouped keys collide;
  anything else raises `ValueError` when the flow is built (a `ConfigError` in
  YAML). An `etls:` entry next to `flow:` and `deployment:` is keyed by the
  deployment or `<flow>/<deployment>`. `trigger.after` is checked when read,
  by Prefect's rules only, so it may still name a deployment loom did not
  build. A classic name containing `__` still shares its key with the matching
  grouped pair; keep `_` out of classic names. `FlowIdentity`, exported from
  `loom.prefect`, holds both names and the names derived from them;
  `ETLFlowMeta` gains `deployment` and `identity`, and `NotifyEvent` gains
  `deployment` and `label`, which the hooks fill and which heads Slack posts
  and SNS subjects. `NotifyFilter`, exported from
  `loom.prefect.notify`, holds a notifier's state flags; Slack and SNS take one
  as `notify_filter`. A flow without `deployment`, or with one
  named after the flow, keeps every name, tag, notification text and
  correlation id it had.
- **prefect:** a `notifications` entry takes `on_crashed` (`SlackNotifier`
  and `SnsNotifier` too); unset, it follows `on_failure`, and `false` leaves
  crashes to a Prefect server automation. `on_failure`, `on_completion` and
  `on_crashed` accept a boolean written as text (`"false"`), as an
  `${oc.env:...}` value arrives; any other value is a `ValueError`.

### cache

- **cache:** `CacheGateway.take(key, type=...)` returns a stored value and
  deletes its key, so that of several concurrent calls one gets the value and
  the rest get `None`: the read for single-use entries such as a refresh token
  or an authorization code. On Redis it is one `GETDEL` (Redis 6.2 or later),
  atomic across processes; on any other backend it is a read followed by a
  delete, and only the caller whose delete removed the key keeps the value.
  `type=` converts as in `get_value`.

## ⚠ Behaviour changes

### prefect

- **prefect:** a crashed run now notifies. Before: Prefect 3 runs
  `on_crashed`, not `on_failure`, for a crash, so an entry with
  `on_failure: true` never reported one. Now: each flow registers its
  notifiers on `on_crashed` too, and every entry with `on_failure: true` and
  no `on_crashed` reports crashes. A crash does not pause the deployment's
  schedules. The hooks run in the flow process: a crash that kills it (OOM,
  an ECS `SIGKILL`) or happens before the flow loads still notifies nothing
  and needs a Prefect server automation. **Migration:** set
  `on_crashed: false` on an entry whose crashes another channel reports.
- **prefect:** a flow or deployment name that is empty or contains `/`
  raises `ValueError` when the flow is built; Prefect already refused a flow
  name with `/`. A notifications flag that is neither a boolean nor its text
  (for example `""`) is a `ValueError` instead of reading as `false`. In a
  YAML declaration, an `etl:` that is not a non-empty string (a number, `""`)
  is a `ConfigError` instead of being converted or replaced by the file name.

