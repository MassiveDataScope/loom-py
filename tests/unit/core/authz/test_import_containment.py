from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from tests.helpers.source_tree import parsed

_PACKAGE = Path(__file__).resolve().parents[4] / "src" / "loom" / "core" / "authz"


def _modules() -> list[Path]:
    return sorted(_PACKAGE.glob("*.py"))


_OWN = "loom.core.authz"
_EXECUTION_ERRORS = {
    "elevation.py": frozenset({"loom.core.config.errors", "loom.core.errors.base"}),
    "product.py": frozenset({"loom.core.config.errors"}),
}


def _imported(tree: ast.AST) -> set[str]:
    names: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            if node.level == 0:
                names.add(node.module or "")
            elif node.level == 1:
                names.add(f"{_OWN}.{node.module}" if node.module else _OWN)
            else:
                names.add("." * node.level + (node.module or ""))
    return names


def _is_allowed(name: str) -> bool:
    return (
        name == "__future__"
        or name == _OWN
        or name == "loom.core.log_names"
        or name.startswith(f"{_OWN}.")
        or name.split(".")[0] in sys.stdlib_module_names
    )


class TestAuthorisationImportContainment:
    def test_imports_only_the_allowed_modules(self) -> None:
        foreign = {
            (path.name, name)
            for path in _modules()
            for name in _imported(parsed(path))
            if not _is_allowed(name) and name not in _EXECUTION_ERRORS.get(path.name, ())
        }

        assert foreign == set()

    def test_names_no_domain_concept(self) -> None:
        offenders = [path.name for path in _modules() if "tenant" in path.read_text().lower()]

        assert offenders == []

    @pytest.mark.parametrize(
        ("source", "allowed"),
        [
            ("import dataclasses", True),
            ("from loom.core.authz._scope import Scope", True),
            ("from ._scope import Scope", True),
            ("from ..model import LoomType", False),
            ("from loom.core.authzx import thing", False),
            ("import pydantic", False),
            ("from loom.core.log_names import LogEvent", True),
            ("from loom.core.logger import x", False),
        ],
    )
    def test_the_import_rule_itself(self, source: str, allowed: bool) -> None:
        assert all(_is_allowed(name) for name in _imported(ast.parse(source))) is allowed
