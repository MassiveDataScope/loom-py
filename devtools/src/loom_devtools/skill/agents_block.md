This project uses loom-kernel. The `loom-devtools` MCP server answers for the installed version.
Before writing loom code, read the matching recipe with `docs_get`: a whole example with its test, which loom's own tests run. When the answer lists `subsections`, read the ones you need too.
- use case with rules, or one that changes an entity: `recipes/use-case.md#use-case-recipe`
- ETL step or pipeline: `recipes/etl-step.md#etl-step-recipe`
- job that reads a queue: `recipes/job.md#job-recipe`
- client or adapter with its settings: `recipes/installer.md#installer-recipe`
- rows of each tenant or user (RLS): `recipes/row-level-security.md#row-level-security-recipe`
Look up with `api_search`, `api_get` and `docs_search` only what the recipe and this project do not show. Never invent configuration keys or read `LOOM_ENV` by hand.
Before finishing a change, run `loom check --deploy` (the `check` tool) and fix every error it reports.
When upgrading loom-kernel, read `upgrade_notes` and follow each migration guide it links with `docs_get`.
