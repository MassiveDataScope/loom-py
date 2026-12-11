# Security

## Reporting a vulnerability

Report it privately through
[GitHub's private vulnerability reporting](https://github.com/MassiveDataScope/loom-py/security/advisories/new),
not in a public issue or pull request. Fixes ship in the latest `10.x` release.

## Dependency audit

Every pull request runs `pip-audit` over the locked runtime closure: the core
and every extra, as exported from `uv.lock` without the `dev` and `mcp-tests`
groups. Any known vulnerability fails the PR. The excluded groups are covered
by Dependabot alerts only.

## Accepted advisories

| Advisory | Package | Exposure and rationale | Exit condition |
|---|---|---|---|
| GHSA-3589-pxp7-3gj8 | `pydantic-ai-harness` < 0.59 | The flaw is in `CodeMode`. loom binds only `Skills` (`src/loom/ai/engines/pydantic_ai/extras/skills.py`) and never constructs `CodeMode`. | Raise the `ai-harness` floor to the fixed release and drop `--ignore-vuln GHSA-3589-pxp7-3gj8` from the `dependency-audit` job (T129). |
| PYSEC-2026-4403, PYSEC-2026-4405, PYSEC-2026-4406 | `orjson` 3.11.9 | Accepted risk, not unaffected: all three affect the locked 3.11.9 and the latest release, 3.13.0, and none has a fixed release. loom never calls `orjson`. It enters through the `prefect` extra. Prefect decodes with it the messages from the Prefect server the deployment configures. When the `clickhouse` extra is installed too, `clickhouse-connect` encodes JSON column values with it, which are values loom is writing. Neither path decodes input from an untrusted client. Residual risk: a value a client sent can still reach `orjson.dumps()` in a ClickHouse write, and PYSEC-2026-4406 is a heap overflow in `dumps()` when it closes nested arrays. | Drop each `--ignore-vuln` line from the `dependency-audit` job once the locked `orjson` clears that advisory, or all three if `orjson` leaves the audited closure; rerun the audit without them to confirm. Review by 2027-01-11 whether or not a fix has shipped. |
