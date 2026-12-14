#!/usr/bin/env bash
# Build the inputs of the loom-devtools index.
#
#   devtools/scripts/build-index.sh <codegraph-db-out> [<repo>]
#
# CodeGraph step: indexes a clean copy of <repo>/src (the files git tracks or
# would track, as they are in the working tree) with the CodeGraph CLI pinned in
# devtools/codegraph, and writes its SQLite to <codegraph-db-out> as a single
# file (journal_mode=DELETE). <repo> defaults to the checkout holding this
# script. Run `npm ci --ignore-scripts` in devtools/codegraph first.
#
# It never reads or writes a developer's .codegraph/: CodeGraph runs in a
# temporary directory, with HOME pointing inside it, so `codegraph init` finds
# no agent configuration to wire up.
set -euo pipefail

if [[ $# -lt 1 || $# -gt 2 ]]; then
    echo "usage: $0 <codegraph-db-out> [<repo>]" >&2
    exit 2
fi

devtools_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
codegraph_bin="$devtools_dir/codegraph/node_modules/.bin/codegraph"
codegraph_out="$1"
repo="$(cd "${2:-$devtools_dir/..}" && pwd)"

if [[ ! -x "$codegraph_bin" ]]; then
    echo "error: $codegraph_bin is missing; run 'npm ci --ignore-scripts' in $devtools_dir/codegraph" >&2
    exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
project="$work/project"
mkdir -p "$project" "$work/home"

# The copy keeps the src/ prefix: CodeGraph records file_path relative to the
# project root, and PublicGraph expects src/loom/....
git -C "$repo" ls-files -z --cached --others --exclude-standard -- src |
    while IFS= read -r -d '' path; do
        [[ -f "$repo/$path" ]] || continue
        mkdir -p "$project/$(dirname "$path")"
        cp "$repo/$path" "$project/$path"
    done

(
    cd "$project"
    export HOME="$work/home" CODEGRAPH_NO_WATCH=1
    "$codegraph_bin" init . </dev/null >/dev/null
    "$codegraph_bin" index --quiet . </dev/null
)

# One self-contained file: VACUUM INTO folds the WAL in, and DELETE mode means
# opening it read-only leaves no -wal or -shm next to it.
mkdir -p "$(dirname "$codegraph_out")"
rm -f "$codegraph_out"
python3 - "$project/.codegraph/codegraph.db" "$codegraph_out" <<'PY'
import sqlite3
import sys

source, target = sys.argv[1:]
with sqlite3.connect(source) as connection:
    connection.execute("VACUUM INTO ?", (target,))
connection.close()
with sqlite3.connect(target) as connection:
    connection.execute("PRAGMA journal_mode=DELETE")
connection.close()
PY
