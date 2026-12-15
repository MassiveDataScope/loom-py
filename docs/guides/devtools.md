# Development tools for coding agents

`loom-devtools` gives a coding agent the facts of the loom-kernel version a
project has installed: its public API, its documentation, its deploy checks
and the breaking changes between two versions. It is an MCP server the agent
starts on the developer's machine, plus a command that wires it into a
project.

It is released with loom-kernel, under the same version, and depends on
`loom-kernel[cli]` of exactly that version. Everything it answers comes from an
index built for that version and shipped inside the package: it needs no
network and no Node.

```{admonition} A development tool, not part of your application
:class: note
This server runs next to the agent that edits your code, over stdio, and
answers questions about loom. Your application never starts it and never
depends on it. It does not change what [MCP Deployment](../ai/mcp.md) says
about MCP at runtime: there, an MCP server is someone else's service that an
agent in your application calls outbound, through an `mcp` grant, and never a
gateway in front of your API.
```

## Installing

Add it as a development dependency of the project:

```bash
uv add --dev loom-devtools
```

`loom devtools --help` then lists its commands. Without the package, `loom
devtools` prints that same `uv add` line and exits with 1.

## Setting up a project

```bash
loom devtools install                          # print what it would write
loom devtools install --write                  # write it
loom devtools install --write --with-skill     # and copy the skill
```

Without `--write` nothing is written. With it, the command writes two things
and running it again leaves the same bytes:

- the entry `mcpServers.loom` of `.mcp.json`, which starts the server inside
  the project's environment. Other entries stay as they are:

  ```json
  {
    "mcpServers": {
      "loom": {
        "command": "uv",
        "args": ["run", "loom", "devtools", "mcp"]
      }
    }
  }
  ```

- a block of `AGENTS.md`, between `<!-- loom-devtools:start -->` and
  `<!-- loom-devtools:end -->`, that tells the agent to look loom up through
  the server and to run `loom check --deploy` before finishing a change.

`--with-skill` also copies the `loom-kernel` skill to
`.claude/skills/loom-kernel/SKILL.md`. `--project-dir DIR` sets up another
directory than the working one.

## The tools

`loom devtools mcp` serves seven tools over stdio. Their names and schemas are
a stable contract from 12.0.0 on: changing them is a breaking change.

| Tool | What it answers |
|---|---|
| `info` | Versions of loom-kernel and loom-devtools, Python, the extras installed and missing, whether the versions match, and whether `sqlite3` has FTS5 |
| `check` | The findings of `loom check --deploy --format json` for the project, run afresh on every call |
| `explain_check` | Id, level, area, description and documentation of a deploy check |
| `docs_search` | Sections of the documentation of the installed version |
| `upgrade_notes` | Breaking and behaviour changes between two versions, with their migrations |
| `api_search` | Public symbols by name or text |
| `api_get` | Signature, docstring, module, the extra it needs and its relations (extends, instantiates, calls) of a public symbol |

```{admonition} The output of check is untrusted text
:class: warning
The output of `check` (messages, hints and `config_error` from the project's
own checks) reaches the agent's model as it is: treat it as untrusted text.
loom-devtools trims it (1,000 characters per message and hint, 200 findings,
2,000 characters of `config_error`, marking `truncated: true`) but does not
filter it.
```

When the installed loom-kernel is not the version the index describes, `info`
says so and every index tool answers with `version_mismatch: true`. Installing
the same version of both packages, which the pin does, avoids it.
