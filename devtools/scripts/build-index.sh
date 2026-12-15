#!/usr/bin/env bash
# Build the loom-devtools index, or only its CodeGraph input.
#
#   devtools/scripts/build-index.sh index [--repo <repo>] [--kernel-dist <dir>]
#                                         [--codegraph <db>] [--out <index-db>]
#   devtools/scripts/build-index.sh codegraph <codegraph-db-out> [<repo>]
#
# index: writes the index of <repo> (default: the checkout holding this script)
# to <index-db> (default: devtools/src/loom_devtools/data/loom-index.db). The
# version is the one of the loom-kernel wheel built from the same commit, the
# only loom_kernel-<version>-py3-none-any.whl in <dir> (default: <repo>/dist/kernel).
# The CodeGraph SQLite is <db> when given, else generated as in `codegraph`.
# It runs `python -m loom_devtools.index_build` in the devtools uv project,
# without touching its lock and without its development dependencies.
#
# codegraph: indexes a clean copy of <repo>/src (the files git tracks or would
# track, as they are in the working tree) with the CodeGraph CLI pinned in
# devtools/codegraph, and writes its SQLite to <codegraph-db-out> as a single
# file (journal_mode=DELETE). Run `npm ci --ignore-scripts` in
# devtools/codegraph first.
#
# Neither reads or writes a developer's .codegraph/: CodeGraph runs in a
# temporary directory, with HOME pointing inside it, so `codegraph init` finds
# no agent configuration to wire up. CODEGRAPH_BIN replaces the pinned CLI
# (the tests use a stand-in).
set -euo pipefail

devtools_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
codegraph_bin="${CODEGRAPH_BIN:-$devtools_dir/codegraph/node_modules/.bin/codegraph}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

usage() {
    cat >&2 <<EOF
usage: $0 index [--repo <repo>] [--kernel-dist <dir>] [--codegraph <db>] [--out <index-db>]
       $0 codegraph <codegraph-db-out> [<repo>]
EOF
    exit 2
}

fail() {
    echo "error: $*" >&2
    exit 1
}

# The directory <path>, absolute, once it is known to be inside a git work tree.
checkout_at() {
    [[ -d "$1" ]] || fail "$1 is not a directory"
    git -C "$1" rev-parse --is-inside-work-tree >/dev/null 2>&1 ||
        fail "$1 is not inside a git checkout; the index reads its files, tags and history with git"
    (cd "$1" && pwd)
}

# The version in the name of the only loom-kernel wheel in <dir>.
kernel_version_in() {
    local wheels
    shopt -s nullglob
    wheels=("$1"/loom_kernel-*-py3-none-any.whl)
    shopt -u nullglob
    if [[ ${#wheels[@]} -ne 1 ]]; then
        fail "expected one loom_kernel-<version>-py3-none-any.whl in $1, found ${#wheels[@]}; build it with 'uv build --wheel --out-dir $1' from the repository root"
    fi
    local name
    name="$(basename "${wheels[0]}")"
    name="${name#loom_kernel-}"
    echo "${name%-py3-none-any.whl}"
}

# Write the CodeGraph SQLite of <repo>/src to <out>.
build_codegraph() {
    local repo="$1" out="$2" project="$work/project"
    [[ -x "$codegraph_bin" ]] ||
        fail "$codegraph_bin is missing; run 'npm ci --ignore-scripts' in $devtools_dir/codegraph"
    mkdir -p "$project" "$work/home"

    # The copy keeps the src/ prefix: CodeGraph records file_path relative to the
    # project root, and PublicGraph expects src/loom/.... A symbolic link is
    # skipped: it could bring a file from outside the checkout into the index.
    git -C "$repo" ls-files -z --cached --others --exclude-standard -- src |
        while IFS= read -r -d '' path; do
            [[ -f "$repo/$path" && ! -L "$repo/$path" ]] || continue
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
    mkdir -p "$(dirname "$out")"
    rm -f "$out"
    python3 - "$project/.codegraph/codegraph.db" "$out" <<'PY'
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
}

command_codegraph() {
    [[ $# -ge 1 && $# -le 2 ]] || usage
    local repo
    repo="$(checkout_at "${2:-$devtools_dir/..}")"
    build_codegraph "$repo" "$1"
}

command_index() {
    local repo="$devtools_dir/.." kernel_dist="" codegraph=""
    local out="$devtools_dir/src/loom_devtools/data/loom-index.db"
    while [[ $# -gt 0 ]]; do
        [[ $# -ge 2 ]] || usage
        case "$1" in
            --repo) repo="$2" ;;
            --kernel-dist) kernel_dist="$2" ;;
            --codegraph) codegraph="$2" ;;
            --out) out="$2" ;;
            *) usage ;;
        esac
        shift 2
    done
    repo="$(checkout_at "$repo")"
    [[ -d "$repo/src/loom" ]] || fail "$repo has no src/loom; --repo is the root of a loom-py checkout"
    local version
    version="$(kernel_version_in "${kernel_dist:-$repo/dist/kernel}")"

    if [[ -z "$codegraph" ]]; then
        codegraph="$work/codegraph.db"
        build_codegraph "$repo" "$codegraph"
    fi
    [[ -f "$codegraph" ]] || fail "no CodeGraph SQLite at $codegraph"

    mkdir -p "$(dirname "$out")"
    uv run --project "$devtools_dir" --locked --no-dev --quiet \
        python -m loom_devtools.index_build \
        --repo "$repo" --codegraph "$codegraph" --version "$version" --out "$out"
}

[[ $# -ge 1 ]] || usage
subcommand="$1"
shift
case "$subcommand" in
    index) command_index "$@" ;;
    codegraph) command_codegraph "$@" ;;
    *) usage ;;
esac
