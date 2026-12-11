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
| PYSEC-2026-4403 | `orjson` 3.11.9 | Accepted risk. Key substitution through hash collisions in `orjson.loads()`. loom never calls `orjson`; it enters only through the `prefect` extra, and no release fixes it (the locked 3.11.9 and the latest, 3.13.0, are affected). Prefect decodes with it only the messages of the Prefect server the deployment configures. | Drop its `--ignore-vuln` line once the locked `orjson` clears it, or once `orjson` leaves the audited closure. Review by 2027-01-11 whether or not a fix has shipped. |
| PYSEC-2026-4405 | `orjson` 3.11.9 | Accepted risk. Use-after-free in `orjson.loads()` on a released `memoryview`. loom never calls `orjson`; it enters only through the `prefect` extra, and no release fixes it (the locked 3.11.9 and the latest, 3.13.0, are affected). Neither Prefect nor `clickhouse-connect` passes it a `memoryview`. | Drop its `--ignore-vuln` line once the locked `orjson` clears it, or once `orjson` leaves the audited closure. Review by 2027-01-11 whether or not a fix has shipped. |
| PYSEC-2026-4406 | `orjson` 3.11.9 | Accepted risk. Heap overflow in `orjson.dumps()` closing nested arrays. loom never calls `orjson`; it enters only through the `prefect` extra, and no release fixes it (the locked 3.11.9 and the latest, 3.13.0, are affected). With the `clickhouse` extra installed too, `clickhouse-connect` encodes `JSON`, `Dynamic` and `Variant` column values with it. A client value with nested arrays written to such a column reaches the flaw; no loom path writes one itself. | Drop its `--ignore-vuln` line once the locked `orjson` clears it, or once `orjson` leaves the audited closure. Review by 2027-01-11 whether or not a fix has shipped. |
