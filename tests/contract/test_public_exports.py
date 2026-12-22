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


class _ModuleExports:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.module = ast.parse((_LOOM_SOURCE / path).read_bytes(), filename=path.as_posix())
        self._top_level = set(self.module.body)
        self._bindings: dict[str, list[ast.AST]] = {}

        assignments: dict[ast.Name, ast.Assign | ast.AnnAssign] = {}
        for statement in self.module.body:
            match statement:
                case ast.Assign(targets=targets):
                    for target in targets:
                        assignments.update((name, statement) for name in self._target_names(target))
                case ast.AnnAssign(target=target) if statement.value is not None:
                    assignments.update((name, statement) for name in self._target_names(target))

        comprehension_targets: set[ast.Name] = set()
        for node in self._module_nodes(self.module):
            match node:
                case ast.comprehension(target=target):
                    comprehension_targets.update(self._target_names(target))
                case ast.alias(name="*"):
                    pytest.fail(f"{path}:{node.lineno}: wildcard import at module scope")
                case ast.alias(name=name, asname=alias):
                    self._bind(alias or name.split(".", 1)[0], node)
                case ast.Name(id="__all__"):
                    self._bind(node.id, assignments.get(node, node))
                case ast.Name(ctx=ast.Store() | ast.Del()) if node not in comprehension_targets:
                    self._bind(node.id, assignments.get(node, node))
                case (
                    ast.ClassDef(name=name)
                    | ast.FunctionDef(name=name)
                    | ast.AsyncFunctionDef(name=name)
                    | ast.ExceptHandler(name=str() as name)
                    | ast.MatchAs(name=str() as name)
                    | ast.MatchStar(name=str() as name)
                    | ast.MatchMapping(rest=str() as name)
                ):
                    self._bind(name, node)
                case ast.Global(names=names) if "__all__" in names:
                    self._bind("__all__", node)

    def export_names(self) -> set[str]:
        bindings = self._bindings.get("__all__", [])
        if not bindings:
            assert any(part.startswith("_") for part in self.path.parts), (
                f"{self.path}: missing __all__"
            )
            return set()

        message = f"{self.path}: __all__ must appear only as one top-level literal assignment"
        assert len(bindings) == 1, message
        mentions = [
            node
            for node in ast.walk(self.module)
            if isinstance(node, ast.Name) and node.id == "__all__"
        ]
        assert len(mentions) == 1, message
        declaration = bindings[0]
        assert declaration in self._top_level, message
        assert isinstance(declaration, ast.AnnAssign) or (
            isinstance(declaration, ast.Assign)
            and len(declaration.targets) == 1
            and isinstance(declaration.targets[0], ast.Name)
        ), message
        assert isinstance(declaration.value, (ast.List, ast.Tuple)), message

        names: set[str] = set()
        for item in declaration.value.elts:
            assert isinstance(item, ast.Constant), message
            assert isinstance(item.value, str), message
            names.add(item.value)
        return names

    def owns(self, name: str) -> bool:
        bindings = self._bindings.get(name, [])
        if len(bindings) != 1 or bindings[0] not in self._top_level:
            return False

        match bindings[0]:
            case ast.ClassDef() | ast.FunctionDef() | ast.AsyncFunctionDef():
                return True
            case ast.Assign(targets=[ast.Name()], value=value) | ast.AnnAssign(value=value):
                while isinstance(value, ast.Attribute):
                    value = value.value
                return not isinstance(value, ast.Name) or not any(
                    isinstance(binding, ast.alias) for binding in self._bindings.get(value.id, [])
                )
            case _:
                return False

    def _bind(self, name: str, node: ast.AST) -> None:
        self._bindings.setdefault(name, []).append(node)

    def _module_nodes(self, node: ast.AST) -> Iterator[ast.AST]:
        yield node
        for field, value in ast.iter_fields(node):
            if field == "body" and isinstance(
                node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)
            ):
                continue
            if isinstance(value, ast.AST):
                yield from self._module_nodes(value)
            elif isinstance(value, list):
                for child in value:
                    if isinstance(child, ast.AST):
                        yield from self._module_nodes(child)

    def _target_names(self, target: ast.expr) -> Iterator[ast.Name]:
        match target:
            case ast.Name():
                yield target
            case ast.Tuple(elts=elements) | ast.List(elts=elements):
                for element in elements:
                    yield from self._target_names(element)
            case ast.Starred(value=value):
                yield from self._target_names(value)


class TestRestHttpPublicExports:
    @pytest.mark.parametrize("path", _REST_HTTP_MODULES, ids=Path.as_posix)
    def test_export_declarations_are_literal(self, path: Path) -> None:
        _ModuleExports(path).export_names()

    @pytest.mark.parametrize("path", _REST_HTTP_MODULES, ids=Path.as_posix)
    def test_exports_are_defined_in_their_module(self, path: Path) -> None:
        module = _ModuleExports(path)
        nonlocal_exports = sorted(name for name in module.export_names() if not module.owns(name))

        assert not nonlocal_exports, (
            f"{path}: __all__ names without one top-level local definition: {nonlocal_exports}"
        )

    def test_each_export_belongs_to_one_file(self) -> None:
        export_files: dict[str, list[str]] = {}
        for path in _REST_HTTP_MODULES:
            for name in _ModuleExports(path).export_names():
                export_files.setdefault(name, []).append(path.as_posix())
        duplicates = {
            name: export_files[name] for name in sorted(export_files) if len(export_files[name]) > 1
        }

        assert not duplicates, f"Names in __all__ of multiple files: {duplicates}"

    @pytest.mark.parametrize("package", ["rest", "http", "http/auth", "http/fastapi"], ids=str)
    def test_package_initializer_has_only_a_docstring(self, package: str) -> None:
        path = Path(package) / "__init__.py"
        module = _ModuleExports(path).module
        statements = [(type(statement).__name__, statement.lineno) for statement in module.body]

        assert ast.get_docstring(module) is not None, (
            f"{path}: expected only a module docstring, found statements (type, line) {statements}"
        )
        assert len(module.body) == 1, (
            f"{path}: expected only a module docstring, found statements (type, line) {statements}"
        )
