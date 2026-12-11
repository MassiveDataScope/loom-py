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

| Advisory | Package | Why loom is not affected | Exit condition |
|---|---|---|---|
| GHSA-3589-pxp7-3gj8 | `pydantic-ai-harness` < 0.59 | The flaw is in `CodeMode`. loom binds only `Skills` (`src/loom/ai/engines/pydantic_ai/extras/skills.py`) and never constructs `CodeMode`. | Raise the `ai-harness` floor to the fixed release and drop `--ignore-vuln GHSA-3589-pxp7-3gj8` from the `dependency-audit` job (T129). |
| PYSEC-2026-4403, PYSEC-2026-4405, PYSEC-2026-4406 | `orjson` 3.11.9 (every release up to 3.13.0) | loom never calls `orjson`; it enters the closure only through `prefect` (the `prefect` extra), which encodes and decodes its own API traffic with it. No fixed release exists, so there is nothing to upgrade to. | Upgrade `orjson` in `uv.lock` once a fixed release is out and drop the three `--ignore-vuln` lines from the `dependency-audit` job. Review by 2027-01-11 whether or not a fix has shipped. |
