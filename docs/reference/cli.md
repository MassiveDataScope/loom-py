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
