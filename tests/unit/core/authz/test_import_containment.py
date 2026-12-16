from __future__ import annotations

import ast
import sys
from pathlib import Path

import pytest

from tests.helpers.source_tree import parsed

_PACKAGE = Path(__file__).resolve().parents[4] / "src" / "loom" / "core" / "authz"
_OWN = "loom.core.authz"
_CONFIG_ERROR = ("loom.core.config.errors", "ConfigError")
_EXECUTION_ERRORS = {
    "elevation.py": {_CONFIG_ERROR, ("loom.core.errors.base", "InvalidUse")},
    "product.py": {_CONFIG_ERROR},
}


def _imported(tree: ast.AST) -> set[tuple[str, str]]:
    names: set[tuple[str, str]] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names.update((alias.name, "") for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if node.level == 1:
                module = f"{_OWN}.{module}" if module else _OWN
            elif node.level > 1:
                module = "." * node.level + module
            names.update((module, alias.name) for alias in node.names)
    return names


def _is_allowed(module: str) -> bool:
    return (
        module == _OWN
        or module == "loom.core.log_names"
        or module.startswith(f"{_OWN}.")
        or module.split(".")[0] in sys.stdlib_module_names
    )


def _foreign_imports(filename: str, tree: ast.AST) -> set[tuple[str, str]]:
    exceptions = _EXECUTION_ERRORS.get(filename, set())
    return {
        (module, name)
        for module, name in _imported(tree)
        if not _is_allowed(module) and (module, name) not in exceptions
    }


class TestAuthorisationImportContainment:
    def test_imports_only_the_allowed_modules(self) -> None:
        foreign = {
            (path.name, module, name)
            for path in _PACKAGE.glob("*.py")
            for module, name in _foreign_imports(path.name, parsed(path))
        }

        assert foreign == set()

    def test_names_no_domain_concept(self) -> None:
        offenders = [
            path.name for path in _PACKAGE.glob("*.py") if "tenant" in path.read_text().lower()
        ]

        assert offenders == []

    @pytest.mark.parametrize(
        ("filename", "source", "allowed"),
        [
            pytest.param("_scope.py", "import dataclasses", True, id="stdlib"),
            pytest.param(
                "_scope.py", "from loom.core.authz._scope import Scope", True, id="package"
            ),
            pytest.param("_scope.py", "from ._scope import Scope", True, id="relative"),
            pytest.param("_scope.py", "from ..model import LoomType", False, id="relative-outside"),
            pytest.param("_scope.py", "from loom.core.authzx import thing", False, id="lookalike"),
            pytest.param("_scope.py", "import pydantic", False, id="third-party"),
            pytest.param(
                "_scope.py", "from loom.core.log_names import LogEvent", True, id="log-names"
            ),
            pytest.param("_scope.py", "from loom.core.logger import x", False, id="logger"),
            pytest.param(
                "elevation.py",
                "from loom.core.errors.base import InvalidUse as FrameError",
                True,
                id="invalid-use-alias",
            ),
            pytest.param(
                "elevation.py",
                "from loom.core.errors.base import InvalidUse, OtherError",
                False,
                id="mixed-names",
            ),
            pytest.param(
                "product.py",
                "from loom.core.config.errors import OtherError as ConfigError",
                False,
                id="unapproved-name",
            ),
            pytest.param(
                "product.py", "import loom.core.config.errors", False, id="whole-error-module"
            ),
            pytest.param(
                "_scope.py",
                "from loom.core.config.errors import ConfigError",
                False,
                id="wrong-file",
            ),
        ],
    )
    def test_the_import_rule_itself(self, filename: str, source: str, allowed: bool) -> None:
        assert (not _foreign_imports(filename, ast.parse(source))) is allowed
