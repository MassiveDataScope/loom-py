This project uses loom-kernel. Use the `loom-devtools` MCP server for the API of the installed version: start with `info`, and look up every loom symbol with `api_search` and `api_get` before using it.
Read the documentation of the installed version with `docs_search`; never invent configuration keys or read `LOOM_ENV` by hand.
Before finishing a change, run `loom check --deploy` (the `check` tool) and fix every error it reports.
When upgrading loom-kernel, read `upgrade_notes` and follow each migration guide it links with `docs_get`.
