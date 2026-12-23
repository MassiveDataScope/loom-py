"""Only ``loom.core.environment_variables`` names loom's process variables.

Only ``loom.core.environment`` reads them, and every other module receives
the resolved environment and configuration from it. Three rules keep it that
way:

- no other module names ``LOOM_ENV``, ``ENVIRONMENT``, a similar selector, a
  ``LOOM_*`` variable or the ``LOOM__`` prefix as a string literal;
- closed world: outside the environment module, every access to
  ``os.environ``, ``environ``, ``os.getenv`` or ``getenv`` reads one variable
  named by a string literal that does not start with ``LOOM_``. A dynamic
  key, iteration, ``.copy()``, ``dict(os.environ)``, a write or a membership
  test fails, unless the file is in a small allowlist with its
  reason. So does an alias (``import os as o``, ``from os import environ
  as e``) or ``getattr(os, ...)``, which would hide an access from the rule;
- no source or document names a ``LOOM_*`` variable that loom does not own,
  except an upgrade guide that tells how to replace a retired one.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from tests.helpers.source_tree import parsed

_ROOT = Path(__file__).resolve().parents[2]
_SRC = _ROOT / "src" / "loom"
_NAMES_MODULE = _SRC / "core" / "environment_variables.py"
_READER_MODULE = _SRC / "core" / "environment.py"
_SELECTOR_NAMES = re.compile(r"^([A-Z0-9_]*_?ENV(IRONMENT)?|LOOM_[A-Z0-9_]*)$")
_LOOM_PREFIX = "LOOM_"
# Names shaped like a loom variable that are something else, with why.
_NOT_A_VARIABLE = {
    "LOOM_AI_ENGINE_API": "the attribute an AI engine provider declares its version on",
    "LOOM_ETL_META_ATTR": "the constant naming the attribute flows carry their metadata on",
}
# Files whose read of the process environment is dynamic by design, with why.
_DYNAMIC_READERS = {
    "core/config/resolution.py": "expands the %VAR% placeholders a configuration names",
    "pytest_isolation.py": "drops inherited variables by prefix before a test run",
}
# LOOM_* names loom owns outside loom.core.environment, with why.
_OWNED_ELSEWHERE = {
    "LOOM_PG_IT_URI": "the database loom's own integration tests run against",
    "LOOM_AWS_IT_URL": "the AWS emulator loom's own integration tests run against",
}
# LOOM_* names loom no longer reads, which only the upgrade guides name, with what replaced them.
_RETIRED = {
    "LOOM_CONFIG": "LOOM_CONFIG_DIR, from 12.0",
}
_UPGRADE_GUIDES = _ROOT / "docs" / "migration"
_ENVIRON = frozenset({"os.environ", "environ"})
_GETENV = frozenset({"os.getenv", "getenv"})


def _selector_literals(path: Path) -> list[str]:
    tree = parsed(path)
    return [
        f"{path.relative_to(_SRC)}:{node.lineno}: {node.value!r}"
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and _SELECTOR_NAMES.match(node.value)
        and node.value not in _NOT_A_VARIABLE
    ]


def _literal_key(node: ast.AST | None) -> bool:
    """Whether *node* is a string literal naming a variable loom does not own."""
    return (
        isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and not node.value.startswith(_LOOM_PREFIX)
    )


def _reads_one_literal(node: ast.AST, parent: ast.AST | None, grand: ast.AST | None) -> bool:
    """Whether the ``os.environ`` reference *node* reads one literal, non-loom variable."""
    if isinstance(parent, ast.Subscript) and parent.value is node:
        return isinstance(parent.ctx, ast.Load) and _literal_key(parent.slice)
    if isinstance(parent, ast.Attribute) and parent.attr == "get" and isinstance(grand, ast.Call):
        return bool(grand.args) and _literal_key(grand.args[0])
    return False


def _hides_an_access(node: ast.AST) -> bool:
    """Whether *node* aliases ``os``, ``os.environ`` or ``os.getenv``, or ``getattr``s ``os``."""
    if isinstance(node, ast.Import):
        return any(alias.name == "os" and alias.asname for alias in node.names)
    if isinstance(node, ast.ImportFrom) and node.module == "os":
        return any(alias.asname for alias in node.names if alias.name in ("environ", "getenv"))
    return (
        isinstance(node, ast.Call)
        and ast.unparse(node.func) == "getattr"
        and bool(node.args)
        and ast.unparse(node.args[0]) == "os"
    )


def _environ_violations(tree: ast.AST) -> list[str]:
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    hits = []
    for node in ast.walk(tree):
        parent = parents.get(node)
        if _hides_an_access(node):
            hits.append(f"{getattr(node, 'lineno', 0)}: {ast.unparse(node)}")
            continue
        if isinstance(node, ast.Call) and ast.unparse(node.func) in _GETENV:
            if not (node.args and _literal_key(node.args[0])):
                hits.append(f"{node.lineno}: {ast.unparse(node)}")
            continue
        if not isinstance(node, ast.Attribute | ast.Name) or ast.unparse(node) not in _ENVIRON:
            continue
        grand = parents.get(parent) if parent is not None else None
        if not _reads_one_literal(node, parent, grand):
            hits.append(f"{node.lineno}: {ast.unparse(grand or parent or node)}")
    return hits


_VIOLATIONS = {
    "dynamic key": "import os\nvalue = os.environ.get(name)\n",
    "loom literal": "import os\nvalue = os.getenv('LOOM_CONFIG')\n",
    "iteration": "import os\nfound = [k for k in os.environ if k.startswith(prefix)]\n",
    "copy": "import os\nsnapshot = os.environ.copy()\n",
    "dict": "import os\nsnapshot = dict(os.environ)\n",
    "membership": "import os\npresent = 'DEBUG' in os.environ\n",
    "write": "import os\nos.environ['HOME'] = '/tmp'\n",
    "module alias": "import os as o\nvalue = o.environ.get(name)\n",
    "environ alias": "from os import environ as e\nvalue = e.get(name)\n",
    "getattr": "import os\nvalue = getattr(os, 'environ').get(name)\n",
}
_ALLOWED = (
    "import os\n"
    "home = os.environ.get('HOME')\n"
    "port = os.getenv('PORT', '8000')\n"
    "region = os.environ['AWS_REGION']\n"
)


def _owned_names() -> frozenset[str]:
    tree = parsed(_NAMES_MODULE)
    return frozenset(
        node.value
        for node in ast.walk(tree)
        if isinstance(node, ast.Constant)
        and isinstance(node.value, str)
        and re.fullmatch(r"LOOM_[A-Z][A-Z0-9_]*", node.value)
    )


_LOOM_NAME = re.compile(r"\bLOOM_[A-Z][A-Z0-9_]*\b")


class TestEnvironmentContainment:
    def test_the_selector_pattern_catches_the_usual_names(self) -> None:
        names = ("LOOM_ENV", "ENVIRONMENT", "ENV", "APP_ENV", "DEPLOY_ENVIRONMENT", "LOOM__")

        assert [name for name in names if not _SELECTOR_NAMES.match(name)] == []

    def test_the_names_module_is_the_one_naming_the_variables(self) -> None:
        assert _selector_literals(_NAMES_MODULE) != []

    def test_the_names_module_imports_nothing_outside_typing(self) -> None:
        imported = {
            alias.name if isinstance(node, ast.Import) else node.module
            for node in ast.walk(parsed(_NAMES_MODULE))
            if isinstance(node, ast.Import | ast.ImportFrom)
            for alias in node.names
        }

        assert imported == {"typing"}

    def test_no_other_module_names_a_loom_process_variable(self) -> None:
        offenders = [
            hit
            for path in sorted(_SRC.rglob("*.py"))
            if path != _NAMES_MODULE
            for hit in _selector_literals(path)
        ]

        assert offenders == []

    @pytest.mark.parametrize("source", _VIOLATIONS.values(), ids=list(_VIOLATIONS))
    def test_the_rule_refuses_each_kind_of_access(self, source: str) -> None:
        assert _environ_violations(ast.parse(source)) != []

    def test_the_rule_allows_reading_one_literal_variable(self) -> None:
        assert _environ_violations(ast.parse(_ALLOWED)) == []

    def test_every_access_outside_the_environment_module_reads_one_literal_variable(self) -> None:
        offenders = [
            f"{path.relative_to(_SRC)}:{hit}"
            for path in sorted(_SRC.rglob("*.py"))
            if path != _READER_MODULE and path.relative_to(_SRC).as_posix() not in _DYNAMIC_READERS
            for hit in _environ_violations(parsed(path))
        ]

        assert offenders == []

    def test_no_source_or_document_names_a_loom_variable_loom_does_not_own(self) -> None:
        known = _owned_names() | set(_NOT_A_VARIABLE) | set(_OWNED_ELSEWHERE)
        documents = [*_SRC.rglob("*.py"), *(_ROOT / "docs").rglob("*.md"), _ROOT / "README.md"]
        offenders = sorted(
            f"{path.relative_to(_ROOT)}: {name}"
            for path in documents
            for name in set(_LOOM_NAME.findall(path.read_text(encoding="utf-8")))
            if name not in known and not (name in _RETIRED and path.is_relative_to(_UPGRADE_GUIDES))
        )

        assert offenders == []
