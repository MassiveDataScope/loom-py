# loom-devtools

Development tools for coding agents that write code with
[loom-kernel](https://github.com/MassiveDataScope/loom-py): a `loom devtools`
command and, inside the package, an index of the public API, checks,
documentation and breaking changes of one loom-kernel version.

```bash
uv add --dev loom-devtools
loom devtools --help
```

loom-devtools is released with loom-kernel, under the same version, and depends
on `loom-kernel[cli]` of exactly that version.

## Setting up a project for coding agents

```bash
loom devtools install                          # print what it would write
loom devtools install --write                  # write it
loom devtools install --write --with-skill     # and copy the skill
```

`--project-dir DIR` sets up another directory than the working one. Without
`--write` nothing is read or written. With it:

- `.mcp.json` gets the entry `mcpServers.loom`,
  `{"command": "uv", "args": ["run", "loom", "devtools", "mcp"]}`, which starts
  the server inside the project's environment. Other entries and keys stay;
  the file is written back with an indent of 2 and a final newline.
- `AGENTS.md` gets the block between `<!-- loom-devtools:start -->` and
  `<!-- loom-devtools:end -->`, appended after a blank line when it is not
  there yet. The rest of the file keeps its bytes.
- `--with-skill` copies the `loom-kernel` skill to
  `.claude/skills/loom-kernel/SKILL.md`, and touches no other file there.

Running it again leaves the same bytes. The block takes the line ending most
lines of `AGENTS.md` use (`\r\n` or `\n`). A file that is a symbolic link, or sits in
a linked directory, stays so: the file it leads to is written, and both the
preview and the output say which (`<link> -> <target>`). That file must be
inside the project: every path is resolved in full, parent directories
included, and a link that leads out of the project, to nothing or to itself is
an error, without or with `--write`, and nothing is written. Missing
directories are created only inside the project.

Every file is read and checked before the first one is written, so nothing is
written when `.mcp.json` is not a JSON object (or holds `NaN`, `Infinity` or a
number out of range), when `AGENTS.md` holds the markers other than once each,
in order, or when a file is not UTF-8 or cannot be read, or leads out of the project. Each file is then
replaced in one step, through a temporary file next to it that never stays
behind. An input/output error half way leaves the files written before it
updated, and the error names them.

## The output of `check`

The output of `check` (messages, hints and `config_error` from the project's
own checks) reaches the agent's model as it is: treat it as untrusted text.
loom-devtools trims it (1,000 characters per message and hint, 200 findings,
2,000 characters of `config_error`, marking `truncated: true`) but does not
filter it.

## Development

devtools/ is its own uv project, with its own lock and environment. It does not
share the root `.venv`: installing loom-devtools there would register the
`devtools` command for every root test that reads the installed entry points.

```bash
cd devtools
uv sync                 # loom-kernel is installed from .. in editable mode
uv run poe lint
uv run poe types
uv run poe test         # fails under 85 % coverage of loom_devtools
```

The tests marked `build` build the distributions with `uv build` from a
throwaway git repository; they need `git` and `uv` on the `PATH`.

### Development lock: `devtools/uv.lock`

`devtools/uv.lock` takes loom-kernel from the parent directory
(`loom-kernel = { path = "..", editable = true }` in `[tool.uv.sources]`).

The open question was whether that lock stays valid from one commit to the
next, since the version of both packages is `X.Y.Z.devN` and the pin is
`loom-kernel[cli]==X.Y.Z.devN`. It does. The lock records neither version: a
path source is locked by its path, without a specifier, and both versions are
dynamic. The spike, run in a throwaway worktree with devtools committed
(`v11.0.1-473`), then an empty commit (`v11.0.1-474`):

| Step | Command | Result |
|---|---|---|
| after the commit with devtools | `uv lock --check --no-cache` | exit 0 |
| after an empty commit | `uv lock --check --no-cache` | exit 0 |
| after an empty commit | `uv lock --no-cache`, then `diff` | lock identical |

`--no-cache` matters: uv caches the metadata of a local project by its
`pyproject.toml`, so a check run with the cache could pass without rebuilding
anything. So the first option of the plan stands, and the second one
(`uv pip install -e devtools` plus a hashed `requirements-dev.txt`) is not
needed.

The metadata of loom-devtools is dynamic: its version comes from `git
describe` and its dependencies from `hatch_build.py`. So `[tool.uv]
cache-keys` lists `pyproject.toml`, `hatch_build.py` and the git commit and
tags, and uv rebuilds it when any of them changes. After an empty commit,
`uv sync` reinstalls loom-devtools with the new `.devN` by itself.

The root project sets no such keys, so the version the editable loom-kernel
reports can lag a few commits behind `git describe`. Run `uv sync
--reinstall-package loom-kernel` when it matters.

## Packaging

`uv build devtools` produces an sdist and a wheel. Three pieces in
`pyproject.toml` and `hatch_build.py` make them the same release as
loom-kernel:

- **Version.** `[tool.hatch.version]` reads git from the repository root
  (`raw-options.root = ".."`) with the `local_scheme` and
  `git_describe_command` of the root `pyproject.toml`: no `+g…` part, and the
  floating `v1` tag is never read. The two must change together, and a test
  fails when they do not.
- **Pin.** `LoomPinHook`, a metadata hook, sets the dependencies to
  `loom-kernel[cli]==<version>`, `mcp>=2.3,<3`, `pydantic>=2` and `packaging`.
  A metadata hook writes core metadata, so the pin is in the wheel and in the
  sdist's `PKG-INFO`.
- **Index.** `IndexArtifactHook`, a build hook for both targets, refuses to
  build without `src/loom_devtools/data/loom-index.db`, with a file that is not
  an index (not SQLite, no `meta` table, no `meta.loom_version`), or with one
  whose `meta.loom_version` is not the version being built. An editable
  install is exempt.
- **Only the index in `data/`.** `[tool.hatch.build]` excludes
  `src/loom_devtools/data/*` and lists the index as an `artifact`, which
  hatchling includes even when excluded. Any other database a local build
  leaves there stays out of both distributions.

The sdist holds only `src`, `hatch_build.py`, `pyproject.toml` and
`README.md` (`only-include`), plus the `PKG-INFO`, the repository's
`.gitignore`, which hatchling always adds, and the repository's `LICENSE`
(`force-include` of `../LICENSE`). A wheel built from the sdist finds the
license at its root and ships it as `dist-info/licenses/LICENSE` with
`License-File: LICENSE`. A wheel built straight from the repository with
`uv build --wheel devtools` has no license file; the release builds both
distributions with `uv build devtools`, which goes through the sdist.

### Building a wheel from the sdist, outside the repository

The extracted sdist has no `.git` above it, and `root = ".."` points nowhere.
It still builds the same wheel because of how hatchling reads metadata: when
the project directory holds a `PKG-INFO`, every field listed in
`project.dynamic` that `PKG-INFO` carries is taken from it and removed from
`dynamic`. Here that is `version` and `dependencies`. With nothing left
dynamic, hatchling neither asks hatch-vcs for a version nor runs
`LoomPinHook`; the version and the pin travel inside the sdist. The index
travels as a file, and `IndexArtifactHook` checks it against the `PKG-INFO`
version.

`uv build devtools` already takes this path, since it builds the wheel from
the sdist it has just built. `tests/test_packaging.py` also extracts the sdist
into a directory outside any repository and compares the wheel built there
with the first one: version, `Requires-Dist` and index bytes.

Hatchling reads the patterns of the root `.gitignore` relative to devtools/,
so the anchored `devtools/src/loom_devtools/data/*.db` keeps databases out of
git but not out of a build: the `exclude` above is what does. The packaging
tests build with the root `.gitignore` and `LICENSE` copied as they are, and
leave two other databases in `data/`.

## CodeGraph

The relations between public symbols in the index (extends, instantiates,
calls) come from [CodeGraph](https://www.npmjs.com/package/@colbymchenry/codegraph)
0.9.3. `devtools/codegraph/package.json` pins it exactly, and
`package-lock.json` records the `integrity` hash of the main package and of
its six platform packages.

```bash
cd devtools/codegraph
npm ci --ignore-scripts
cd ..
scripts/build-index.sh codegraph /tmp/codegraph.db     # CodeGraph SQLite of ../src
```

`npm ci --ignore-scripts` is enough on every platform: no package in the lock
has an install script (`hasInstallScript` appears nowhere). The main package
is a launcher in JavaScript; the CLI, with its own Node runtime, ships in an
optional dependency per platform, and npm picks the one that matches `os` and
`cpu`. Checked with npm 11 on darwin-arm64 (local) and with npm 10 in
`node:22-bookworm` on linux-x64 (the CI platform), where it installs
`@colbymchenry/codegraph-linux-x64` and `codegraph --version` prints `0.9.3`.
The fixture package gives the same public relations on both.

`scripts/build-index.sh codegraph <out> [<repo>]` copies the files git sees under
`<repo>/src` (tracked or untracked, never ignored ones such as `__pycache__`)
into a `mktemp -d` directory, leaving out symbolic links, which could bring a
file from outside the checkout into the index, runs `codegraph init` and `codegraph index`
there with `HOME` pointing inside it, and writes the SQLite to `<out>` as one
file (`VACUUM INTO`, `journal_mode=DELETE`). It never opens a `.codegraph/`
of the checkout. It needs `git`, `node` and `python3`, and fails with a clear
message when `<repo>` is not inside a git checkout. `CODEGRAPH_BIN` replaces
the pinned CLI; the tests use a stand-in.

CodeGraph 0.9.3 reads no configuration file: it indexes what `git ls-files`
lists or, outside a repository, every source file not matched by a
`.gitignore`. Copying `src/` alone is what leaves out `tests/`, `benchmarks/`
and `docs/`.

`PublicGraph` (`loom_devtools.index_build.public_graph`) reads `nodes(id,
kind, qualified_name, file_path)` and `edges(source, target, kind)` and
fails with `CodeGraphSchemaError` when one is missing. The SQLite comes from
another CI job, so before reading it opens it read-only with
`trusted_schema=OFF`, runs `PRAGMA quick_check`, and fails with
`CodeGraphIntegrityError` when the file is damaged or holds a view or a trigger
other than the three CodeGraph writes for its search table (`nodes_ai`,
`nodes_ad`, `nodes_au`, which fire on writes only). It keeps the edges
whose two ends are among the definitions it is given: the `defined_in` of
every symbol `PublicApi` reads, which is the one owner of what is public. A
private definition that a public module re-exports keeps its relations. Its test runs on
`tests/fixtures/codegraph/codegraph.db`, real CodeGraph output over the
miniature package next to it. After changing that package, or the pinned
CodeGraph, regenerate it from `devtools/`:

```bash
scripts/build-index.sh codegraph tests/fixtures/codegraph/codegraph.db tests/fixtures/codegraph/minipkg
```

## Building the index

`src/loom_devtools/data/loom-index.db` is generated, ignored by git, and
required by `uv build devtools`. From the repository root:

```bash
uv build --wheel --out-dir dist/kernel          # the loom-kernel wheel of this commit
devtools/scripts/build-index.sh index           # CodeGraph, then the index
uv build devtools
```

`build-index.sh index` takes the version from the name of the only
`loom_kernel-<version>-py3-none-any.whl` in `dist/kernel` (`--kernel-dist
<dir>` to change it), so the index carries the version `uv build devtools`
gives the package and `IndexArtifactHook` accepts it. It fails when there is
no such wheel or more than one. `--repo <checkout>` indexes another checkout,
`--codegraph <db>` reuses a CodeGraph SQLite instead of generating one (no
Node needed then), and `--out <db>` writes somewhere else. It runs:

```bash
uv run --project devtools --locked --no-dev python -m loom_devtools.index_build \
    --repo . --codegraph <codegraph.db> --version <version> --out <index.db>
```

which reads `src/loom`, `docs/`, `CHANGELOG.md` and the `vX.Y.Z` tags of the
checkout (it needs the full history) and writes one SQLite file: built in a
`.partial` file next to `--out`, vacuumed, in journal mode `DELETE`, then
moved over `--out`. The tables are those of `loom_devtools.index.schema`
(`SCHEMA_VERSION = 1`):

| Table | One row per |
|---|---|
| `meta` | `loom_version`, `schema_version`, `codegraph_version`, `built_at` |
| `symbols` | definition: public, or private and re-exported by a public module; its signature, docstring and extra, once |
| `symbol_names` | public path, pointing to its definition; only here are names public |
| `symbols_fts` | definition: its public names, signature and docstring (FTS5, contentless) |
| `relations` | extends, instantiates or calls edge between two `symbols` rows |
| `checks` | deploy check, with the documentation section that explains it |
| `doc_sections`, `doc_sections_fts` | documentation section (FTS5 over it, Porter stemming) |
| `changes` | breaking or behaviour change, with its version and its migrations as a JSON array |

A check's `docs_slug` is a slug of `DocsCorpus`, the one owner of anchors:
the first section citing the id, preferring `getting-started/`, `guides/` and
`reference/`, in that order, then any other page, and the decision records of
`architecture/adr/` last.

Measured on this repository (`11.0.2.dev476`, 14-12-2026): 7.9 MB, 2.43 MB
compressed inside the wheel, under the 3 MB limit.

## Releasing

loom-devtools has no release of its own: release-please tags the repository,
and `.github/workflows/release.yml` publishes both projects from that tag under
the same version. Every push to `master` that creates no release publishes a dev
build of both to TestPyPI.

### Before the pull request that adds devtools/ is merged (required)

A *pending publisher* does not reserve a name on PyPI: until a first upload,
anyone can take `loom-devtools`. So the owners of the PyPI projects, by hand
and in this order:

- [ ] **Reserve the name on TestPyPI**: upload a placeholder `loom-devtools
      0.0.0` from their own account.
- [ ] **Reserve the name on PyPI**: the same placeholder `0.0.0`.
- [ ] **Trusted publisher on the TestPyPI project**, now that it exists:
      repository `MassiveDataScope/loom-py`, workflow `release.yml`,
      environment `testpypi`. The first push to `master` after the merge
      already uploads a dev build.
- [ ] **Trusted publisher on the PyPI project**: same repository and workflow,
      environment `pypi`.

Without them the loom-devtools uploads fail on every push. loom-kernel is
published all the same: which loom-kernel a run releases, and whether its jobs
run, never depends on loom-devtools.

### Order of the merges

1. Version 12 enters `master`.
2. The pull request that adds devtools/.
3. The release-please pull request of 12.0.0, whose tag `v12.0.0` is the first
   one that holds devtools/ and so the first release of loom-devtools.

### What each job does

`.github/workflows/ci-pr.yml`, on every pull request, merge queue entry and
push to `master`; both jobs are in `gate`:

- `devtools-index` installs the pinned CodeGraph with `npm ci --ignore-scripts`
  on an exact Node, writes the CodeGraph SQLite of `src/` and stores it as an
  artifact. It is the only job that runs Node.
- `devtools` builds the loom-kernel wheel into `dist/kernel`, the index from
  that wheel's version and the artifact, runs `poe lint`, `poe types` and
  `poe test` here (with the packaging tests and their sdist round trip), builds
  loom-devtools into `dist/devtools` and checks that the index weighs 3 MB or
  less compressed in the wheel. Then two smokes, each in a clean virtual
  environment and in two steps: the dependencies from PyPI by hash, from a file
  `uv pip compile --generate-hashes` writes from the local wheels; then the two
  local wheels with `--no-index --no-deps --only-binary :all:`, pinned with
  `==`. The first installs loom-kernel with `cli` and every AI extra next to
  loom-devtools; the second installs loom-devtools and only the
  `loom-kernel[cli]` its pin asks for. The compile names that requirement too:
  uv allows a pre-release, which a dev build's `.devN` is, only when a
  requirement names it. `pip check` and `scripts/smoke_mcp.py` (`loom devtools
  mcp` lists the seven tools, with an index of the installed version) close
  each one.

`.github/workflows/release.yml`, on every push to `master` or `release/**`,
with one upload per job, as `pypa/gh-action-pypi-publish` asks:

- `release` picks the loom-kernel release to publish, `tag`, from loom-kernel
  alone: the tag release-please created or, failing that, the last release in
  the history while PyPI lacks its loom-kernel wheel or sdist. When that tag
  holds devtools/ and PyPI lacks its loom-devtools, it is also `devtools_tag`,
  even after loom-kernel is complete there and `tag` is empty. A PyPI that does
  not answer about loom-devtools leaves `devtools_tag` empty with a warning and
  never fails the run; one that does not answer about loom-kernel fails it, as
  before. `has_devtools` says whether the run builds loom-devtools: for
  `devtools_tag` or, in a push that releases nothing, from a commit that holds
  devtools/.
- `build` builds loom-kernel alone into `dist/kernel`, as before devtools. A
  release refuses a distribution without the tag's version.
- `devtools-index`, only with `has_devtools`, is the job of CI above, on
  `devtools_tag` or else the pushed commit.
- `build-devtools`, only with `has_devtools`, builds the index and
  loom-devtools of that same ref into `dist/devtools`. It refuses a release
  without the version of `devtools_tag`, and a dev build without the version
  `build` gave loom-kernel.
- `released-guard` compares the loom-kernel wheel with the previous release.
- `publish` uploads loom-kernel to PyPI. `publish-devtools` uploads the
  loom-devtools of `devtools_tag` once its loom-kernel is on PyPI: uploaded by
  `publish` in the same run, or already there. When it fails, loom-kernel stays
  published, and a re-run of the job or the next push, which finds
  loom-devtools missing on PyPI, finishes it; meanwhile every push still ships
  its loom-kernel dev build.
- `dev-publish` and `dev-publish-devtools` do the same on TestPyPI with a dev
  build. A run that finishes a loom-devtools release ships no loom-devtools
  dev build.

Every build job hashes what it uploads as an artifact and hands the
`sha256sum` lines to the upload jobs as a job output, outside the artifact.
Each upload job checks the files it downloaded against them, and that there is
no other file, before uploading.

A tag cut before devtools/ existed releases exactly as before: `release` asks
PyPI only about loom-kernel, and no devtools job runs.

### Running the jobs on your machine

`scripts/run_workflow_job.py` runs the `run:` steps of one job, in order, as a
runner would: with `bash -e -o pipefail`, in their `working-directory`, with
their `env`, `RUNNER_TEMP`, and what earlier steps wrote to `GITHUB_ENV`. It
skips `uses:` steps and does not evaluate `if:`; `--skip <step name>` leaves a
step out and `--env NAME=VALUE` sets what an expression would have read.

Prepare what the `uses:` steps would have done, with the tools CI pins: uv
0.10.2 first on the `PATH` (`uvx --from uv==0.10.2 python -c "import uv;
print(uv.find_uv_bin())"` prints its path), a `python` of the job's version,
and, for a job that downloads the CodeGraph SQLite, the output of
`devtools-index` under `RUNNER_TEMP`. A runner has no git identity and an
empty home; `HOME=<empty dir> GIT_CONFIG_GLOBAL=/dev/null` reproduces that.
From the repository root, with a clean tree (a build job fails on modified
tracked files, so commit first, or run it in a clone):

```bash
temp=/tmp/devtools-job
uv run --project devtools python devtools/scripts/run_workflow_job.py \
    .github/workflows/ci-pr.yml devtools-index --runner-temp "$temp"
uv run --project devtools python devtools/scripts/run_workflow_job.py \
    .github/workflows/ci-pr.yml devtools --runner-temp "$temp"
uv run --project devtools python devtools/scripts/run_workflow_job.py \
    .github/workflows/release.yml build-devtools --runner-temp "$temp" \
    --env KERNEL_VERSION=<the version of dist/kernel's wheel>
```

`devtools` and `build-devtools` find the CodeGraph SQLite where
`devtools-index` wrote it, `$temp/codegraph/codegraph.db`, which is also where
their download step puts the artifact.
