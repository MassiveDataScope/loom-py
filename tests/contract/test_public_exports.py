"""Export contracts for the public API reference."""

import ast
from collections.abc import Iterator
from importlib import import_module
from pathlib import Path

import pytest

from loom.core import environment

_LOOM_SOURCE = Path(__file__).resolve().parents[2] / "src" / "loom"
_REST_HTTP_MODULES = sorted(
    path.relative_to(_LOOM_SOURCE)
    for package in ("rest", "http")
    for path in (_LOOM_SOURCE / package).rglob("*.py")
)


class TestPublicExports:
    @pytest.mark.parametrize(
        ("package", "name"),
        [
            ("config", "default_resolvers"),
            ("config", "expand_config_glob"),
            ("config", "is_cloud_uri"),
            ("config", "merge_resolvers"),
            ("config", "parse_failure_detail"),
            ("config", "with_default_resolvers"),
            ("logger", "current_log_fields"),
            ("stores.repository", "get_repository_registration"),
            ("stores.repository", "require_cursor_sort"),
        ],
        ids=str,
    )
    def test_internal_names_are_absent(self, package: str, name: str) -> None:
        assert not hasattr(import_module(f"loom.core.{package}"), name)

    def test_environment_exports_only_the_selector(self) -> None:
        assert environment.__all__ == ["Environment"]


class TestRestHttpPublicExports:
    @pytest.mark.parametrize("path", _REST_HTTP_MODULES, ids=Path.as_posix)
    def test_export_declarations_are_literal(self, path: Path) -> None:
        module = self._parse(path)
        declarations = self._export_declarations(module)
        if all(not part.startswith("_") for part in path.parts):
            assert declarations, f"{path}: missing __all__"
        assert all(
            isinstance(value, (ast.List, ast.Tuple))
            and all(
                isinstance(item, ast.Constant) and isinstance(item.value, str)
                for item in value.elts
            )
            for value in declarations
        ), f"{path}: __all__ must be a list or tuple of string literals"

    @pytest.mark.parametrize("path", _REST_HTTP_MODULES, ids=Path.as_posix)
    def test_exports_are_defined_in_their_module(self, path: Path) -> None:
        module = self._parse(path)
        nonlocal_exports = self._export_names(module) - self._local_names(module)

        assert not nonlocal_exports, (
            f"{path}: __all__ names without local definitions: {sorted(nonlocal_exports)}"
        )

    def test_each_export_belongs_to_one_file(self) -> None:
        export_files: dict[str, list[str]] = {}
        for path in _REST_HTTP_MODULES:
            for name in self._export_names(self._parse(path)):
                export_files.setdefault(name, []).append(path.as_posix())
        duplicates = {
            name: export_files[name] for name in sorted(export_files) if len(export_files[name]) > 1
        }

        assert not duplicates, f"Names in __all__ of multiple files: {duplicates}"

    @pytest.mark.parametrize("package", ["rest", "http", "http/auth", "http/fastapi"], ids=str)
    def test_package_initializer_has_only_a_docstring(self, package: str) -> None:
        path = Path(package) / "__init__.py"
        module = self._parse(path)
        statements = [(type(statement).__name__, statement.lineno) for statement in module.body]

        assert ast.get_docstring(module) is not None and len(module.body) == 1, (
            f"{path}: expected only a module docstring, found statements (type, line) {statements}"
        )

    def _parse(self, path: Path) -> ast.Module:
        return ast.parse((_LOOM_SOURCE / path).read_bytes(), filename=path.as_posix())

    def _export_declarations(self, module: ast.Module) -> list[ast.expr | None]:
        declarations: list[ast.expr | None] = []
        for statement in module.body:
            match statement:
                case ast.Assign(targets=targets, value=value):
                    if any(
                        isinstance(target, ast.Name) and target.id == "__all__"
                        for target in targets
                    ):
                        declarations.append(value)
                    elif "__all__" in self._assignment_names(statement):
                        declarations.append(None)
                case ast.AnnAssign(target=ast.Name(id="__all__"), value=value):
                    declarations.append(value)
                case ast.AugAssign(target=ast.Name(id="__all__")):
                    declarations.append(None)
        return declarations

    def _export_names(self, module: ast.Module) -> set[str]:
        return {
            item.value
            for value in self._export_declarations(module)
            if isinstance(value, (ast.List, ast.Tuple))
            for item in value.elts
            if isinstance(item, ast.Constant) and isinstance(item.value, str)
        }

    def _local_names(self, module: ast.Module) -> set[str]:
        names: set[str] = set()
        for statement in module.body:
            match statement:
                case (
                    ast.ClassDef(name=name)
                    | ast.FunctionDef(name=name)
                    | ast.AsyncFunctionDef(name=name)
                ):
                    names.add(name)
                case ast.Assign() | ast.AnnAssign() if statement.value is not None:
                    names.update(self._assignment_names(statement))
                case ast.Import() | ast.ImportFrom():
                    names.difference_update(
                        alias.asname or alias.name.split(".", 1)[0] for alias in statement.names
                    )
        return names

    def _assignment_names(self, statement: ast.Assign | ast.AnnAssign) -> Iterator[str]:
        targets = (
            list(statement.targets) if isinstance(statement, ast.Assign) else [statement.target]
        )
        while targets:
            match targets.pop():
                case ast.Name(id=name):
                    yield name
                case ast.Tuple(elts=elements) | ast.List(elts=elements):
                    targets.extend(elements)
                case ast.Starred(value=target):
                    targets.append(target)
