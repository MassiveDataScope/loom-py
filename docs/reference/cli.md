# Command line

The `loom` command is installed with the `cli` extra. Run `loom --help` for the
list of commands and `loom <command> --help` for the options of each.

## `loom serve`

Starts the HTTP application of a configuration directory, with uvicorn's
records in loom's log format. It needs the `rest` extra
(`pip install "loom-kernel[rest]"`).

```bash
loom serve config --env local --port 8000
```

| Option | Default | Meaning |
|---|---|---|
| `CONFIG_DIR` (argument) | `LOOM_CONFIG_DIR`, else `./config` | Directory with `base.yaml` and the overlay of the environment. |
| `--env` | `LOOM_ENV`, else production | Environment that picks the overlay, or its abbreviation. |
| `--host` | `127.0.0.1` | Interface to bind. |
| `--port` | `8000` | Port to bind. |
| `--workers` | `1` | Worker processes. |
| `--reload` | off | Restart on source changes, for development. |

The command exports the directory and the environment as `LOOM_CONFIG_DIR` and
`LOOM_ENV`, which every worker reads, and starts
`loom.http.fastapi.app:create_app` with no argument. A configuration error is
printed as one line and the command exits with status `1`, as `loom check` does.
Strict ASGI lifespan is enabled, so a lifespan startup error stops the worker
before it accepts requests.

With `--workers` above one, or with `--reload`, the supervising process logs
nothing below `WARNING`, so the line with the bound address is not shown; the
served application logs in loom's format.

With either option, a configuration that fails to load does not stop the
command: uvicorn's supervisor respawns the failing workers forever, and the
reloader hangs. Without them, `loom serve` fails once with the one-line error.
The two common causes are refused before uvicorn starts: an `--env` that is not
an environment, and a configuration directory that does not exist.

### Workers and containers

Run one worker per container and scale with replicas. Each worker is a
separate process with its own Prometheus counters, and loom has no Prometheus
multiprocess support. With `--workers` above one and
`observability.prometheus.enabled: true`, a scrape of the metrics path is
answered by whichever worker takes it, so the numbers are partial and jump
between scrapes. `loom serve` prints this warning once, on stderr, before
uvicorn starts, and starts the workers anyway; it prints nothing with one
worker or with metrics disabled.

Any other server option (timeouts, TLS, proxy headers) is uvicorn's: run
`uvicorn --lifespan on --factory loom.http.fastapi.app:create_app` with the same
`LOOM_CONFIG_DIR` and `LOOM_ENV` variables.

## `loom check`

Runs the deploy checks of a configuration without starting the application, for
CI; [Running the checks in CI](../getting-started/environments.md#running-the-checks-in-ci)
explains what runs and when.

```bash
loom check --deploy --env production config/
loom check --deploy --format json config/base.yaml config/production.yaml
```

| Option | Default | Meaning |
|---|---|---|
| `CONFIG` (arguments) | `LOOM_CONFIG_DIR`, else `./config` | Files or directories, merged left to right. |
| `--deploy` | off | Run the deploy checks; required, the only checks there are. |
| `--env` | `LOOM_ENV` | Environment that picks the overlay. |
| `--skip` | none | A configuration path whose checks to leave out, e.g. `app.rest`; repeatable. |
| `--format` | `text` | `text` prints the report for people; `json` writes one document for tools. |

The command exits with status `0` when no error remains, `1` when a check of
level error fails or the configuration is refused, and `2` on a usage error:
`--deploy` missing, an unknown `--env` or `--format`, or a `--skip` path that
matches no check set and no declared key. An unknown environment in `LOOM_ENV`
is a configuration error, with status `1`. Both formats exit with the same
status.

### `--format json`

With `--format json`, a run that completes or that a configuration error stops
writes exactly one JSON object to stdout and exits with `0` or `1`. A usage
error (status `2`) writes none. An unexpected failure, one that is not a
configuration error, exits with `1`, prints its traceback on stderr and leaves
stdout empty. What the modules of the application `print` while they load goes
to stderr; what they write straight to file descriptor 1, or a subprocess they
start, is not redirected.

The object is:

| Field | Type | Meaning |
|---|---|---|
| `format_version` | int | `1`; it changes when the shape changes. |
| `environment` | string or null | Environment of the loaded configuration; null when it did not load. |
| `checked` | list of strings | Configuration paths whose checks ran. |
| `skipped` | list of `{path, reason}` | Paths whose checks did not run; `reason` is `not declared` or `left out by the process`. |
| `silenced` | list of strings | Ids listed under `checks.silenced`. |
| `results` | list of `{id, level, message, hint}` | Every finding, in registration order of its check; `level` is `error` or `warning`. |
| `jobs_without_service` | list of strings | Discovered jobs that no declared service runs, so nothing in this configuration consumes them; the text format prints a `WARNING` line for each. Empty when no service runs jobs. They count neither in `warnings` nor for the exit status. |
| `errors` | int | How many results are errors. |
| `warnings` | int | How many results are warnings. |
| `config_error` | string or null | The configuration error that stopped the run, with the text the text format prints on stderr. |

A configuration that does not load gives empty lists and its `config_error`.
The services and their jobs are read after the deploy checks; when one is
refused, the document keeps every result and adds the `config_error`.

```json
{
  "format_version": 1,
  "environment": "production",
  "checked": ["app.rest"],
  "skipped": [{"path": "stores", "reason": "not declared"}],
  "silenced": [],
  "results": [
    {
      "id": "loom.rest.W001",
      "level": "warning",
      "message": "the API publishes its schema through app.rest.docs_url.",
      "hint": "set each of them to null in the deployed configuration."
    }
  ],
  "jobs_without_service": ["AuditOrder"],
  "errors": 0,
  "warnings": 1,
  "config_error": null
}
```

## Running without the script

`python -m loom.cli` runs the `loom` command, with the same arguments, where
the `loom` script is not on the path:

```bash
python -m loom.cli check --deploy config/
```

## Commands from other packages

A distribution adds a subcommand to `loom` by registering a `typer.Typer` in
the `loom.cli.commands` entry-point group; the entry-point name becomes the
subcommand:

```toml
[project.entry-points."loom.cli.commands"]
greet = "greet_plugin.cli:app"
```

With that package installed, `loom greet --help` runs the plugin and
`loom --help` lists it. The contract of the group:

- The entry module is imported on every run of `loom`, whatever the command, so
  it imports nothing heavy at module level; a command imports what it needs
  inside its function. What the module prints to
  `sys.stdout` while it loads goes to stderr.
- A name loom already uses for one of its own commands is refused.
- A plugin that cannot be used is skipped with a warning on stderr that names the
  command and says why, and loom's own commands keep working. The reasons are: two
  entry points register the name, importing it fails (a missing dependency names
  the module and, when the metadata says, the extra that installs it), the object
  is not a `typer.Typer`, or its commands cannot be built, such as a parameter
  annotated with a name imported only under `TYPE_CHECKING`.
- The help text of a plugin is not checked: text with malformed Rich markup makes
  `loom --help` fail, while the commands themselves keep working.
