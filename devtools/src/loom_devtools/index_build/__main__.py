"""Build the loom-devtools index of a loom-py checkout.

    python -m loom_devtools.index_build --repo <checkout> --codegraph <db> \\
        --version <loom-kernel version> --out <index db>
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

from loom_devtools.index_build.writer import IndexContents, IndexWriter


def main(argv: Sequence[str] | None = None) -> int:
    """Read the checkout, write the index and report what it holds on stderr."""
    arguments = _parser().parse_args(argv)
    contents = IndexContents.read(
        arguments.repo, arguments.codegraph, arguments.version, built_at=datetime.now(UTC)
    )
    IndexWriter(arguments.out).write(contents)
    print(
        f"{arguments.out}: loom-kernel {contents.loom_version}, "
        f"{len(contents.api.symbols)} public names, {len(contents.relations)} relations, "
        f"{len(contents.checks.checks)} checks, {len(contents.docs.sections)} doc sections, "
        f"{len(contents.changes)} changes",
        file=sys.stderr,
    )
    return 0


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m loom_devtools.index_build",
        description="Build the loom-devtools index of a loom-py checkout.",
    )
    parser.add_argument("--repo", type=Path, required=True, help="loom-py git checkout")
    parser.add_argument(
        "--codegraph", type=Path, required=True, help="CodeGraph SQLite of the checkout's src"
    )
    parser.add_argument(
        "--version", required=True, help="loom-kernel version, as in its wheel's name"
    )
    parser.add_argument("--out", type=Path, required=True, help="index file to write")
    return parser


if __name__ == "__main__":
    sys.exit(main())
