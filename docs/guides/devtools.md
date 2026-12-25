# Development tools for coding agents

`loom-devtools` gives a coding agent the facts of the loom-kernel version a
project has installed: its public API, its documentation, its deploy checks and
the breaking changes between two versions. It is an MCP server the agent starts
on the developer's machine, plus a command that sets a project up to use it.

It is released with loom-kernel, under the same version, and depends on
`loom-kernel[cli]` of exactly that version. What it says about loom comes from
an index built for that version and shipped inside the package, so it needs no
network. It is available from the first loom-kernel release after 12.0.0.

```{admonition} A development tool, not part of your application
:class: note
The server runs next to the agent that edits your code. Your application never
starts it and never depends on it. For the MCP servers an agent *inside* your
application calls, see [MCP Deployment](../ai/mcp.md).
```

## Setting up a project

Add it as a development dependency, then write the configuration:

```bash
uv add --dev loom-devtools
uv run loom devtools install                          # print what it would write
uv run loom devtools install --write                  # write it
uv run loom devtools install --write --with-skill     # and copy the skill
```

`--write` changes two files, and running it again leaves the same bytes:

- `.mcp.json` gets the entry `mcpServers.loom`, which starts the server in the
  project's environment. It replaces an entry already called `loom`; the others
  stay as they are.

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

- `AGENTS.md` gets a block, between `<!-- loom-devtools:start -->` and
  `<!-- loom-devtools:end -->`, that tells the agent to look loom up through the
  server and to run the deploy checks before finishing a change.

`--with-skill` also copies the `loom-kernel` skill to
`.claude/skills/loom-kernel/SKILL.md`. `--project-dir DIR` sets up another
directory than the working one.

## Installing the Claude Code plugin

In Claude Code, the `loom` plugin brings the same MCP server and the
`loom-kernel` skill without writing files by hand. The project still needs
`loom-devtools`, because the server runs in its environment. From the project
directory:

```bash
uv add --dev loom-devtools
claude plugin marketplace add MassiveDataScope/loom-py
claude plugin install loom@loom --scope project
```

`--scope project` turns the plugin on in `.claude/settings.json`, so it starts
only in this project. Without it the plugin is on in every project, and its
server fails to start in those that lack `loom-devtools`.

Use the plugin or `loom devtools install --write`, not both: together they
declare the server twice, and with `--with-skill` the skill too. The plugin does
not write the `AGENTS.md` block.

The plugin has the version of the loom-kernel release it comes with. To update it:

```bash
claude plugin update loom@loom --scope project
```

## The tools

| Tool | What it answers |
|---|---|
| `info` | The versions of loom-kernel, loom-devtools, the index and Python, and the extras installed and missing |
| `check` | The findings of `loom check --deploy` for the project, run afresh on every call; it needs Linux or macOS |
| `explain_check` | The level, area, description and documentation of a deploy check |
| `docs_search` | Sections of the documentation that match a query |
| `docs_get` | A documentation section with those below it, or links to them when they are too long together |
| `upgrade_notes` | The breaking changes between two versions, and the migration guides to read with `docs_get` |
| `api_search` | Public symbols by name or text |
| `api_get` | The signature, docstring, module, required extra and relations of a public symbol, and the members a class defines itself |

The relations of `api_get` (extends, instantiates, calls) are read from the
source without running it, so some may be missing.

When the installed loom-kernel is not the version the index describes, `info`
and every tool that reads the index answer `version_mismatch: true`. Installing
both packages under the same version avoids it.

```{admonition} The output of check is untrusted text
:class: warning
`check` runs the project's own checks, and their messages reach the agent's
model unfiltered. Long reports are cut, and then say `truncated: true`.
```
