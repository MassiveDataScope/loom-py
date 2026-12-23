"""The modules of ``src/loom`` in a checkout, parsed with ``ast`` and never imported.

The index is built in an environment without loom's extras, so every fact the
pieces of ``index_build`` read comes from the source text through this module.
"""

from __future__ import annotations

import ast
import inspect
import re
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final

CONSTRUCTOR: Final = "__init__"
"""The one name starting with ``_`` that is public: a package file and a constructor."""

_ALL: Final = "__all__"
_IMPORT_OPTIONAL: Final = "import_optional"
_TESTS_PACKAGE: Final = "tests"
_TEST_MODULE: Final = re.compile(r"test_\w*|\w*_test|conftest")


def is_public_name(name: str) -> bool:
    """Whether *name* is public: it does not start with ``_``, unless it is ``__init__``."""
    return not name.startswith("_") or name == CONSTRUCTOR


def assigned_names(statement: ast.Assign | ast.AnnAssign) -> list[str]:
    """The plain names an assignment binds; unpacking and attributes are left out."""
    targets = statement.targets if isinstance(statement, ast.Assign) else [statement.target]
    return [target.id for target in targets if isinstance(target, ast.Name)]


def attribute_docstrings(body: Sequence[ast.stmt]) -> dict[str, str]:
    """The string literal right after each assignment of *body*, by assigned name."""
    docstrings: dict[str, str] = {}
    for statement, following in zip(body, body[1:], strict=False):
        if not isinstance(statement, ast.Assign | ast.AnnAssign):
            continue
        match following:
            case ast.Expr(value=ast.Constant(value=str() as text)):
                for name in assigned_names(statement):
                    docstrings[name] = inspect.cleandoc(text)
    return docstrings


@dataclass(frozen=True, slots=True, eq=False)
class SourceModule:
    """One parsed module of ``src/loom``, with the names it binds at its top.

    Compared and hashed by identity: each file is parsed once per source.

    Module level includes the bodies of its top-level ``if`` statements, so the
    exports imported under ``if TYPE_CHECKING:`` are read too.

    Args:
        name: Dotted module name; a package's ``__init__`` carries the package's.
        tree: The parsed source.
        statements: Its module-level statements, ``if`` bodies flattened in order.
        defined: Names its classes, functions and assignments bind at module level.
        values: Expression assigned to each name at module level.
        imports: Module and name each ``from … import`` binding points to.
        typing_only: Imported names bound only under ``if TYPE_CHECKING:``.
        identifiers: Every name its code imports, defines as a class or refers to.
    """

    name: str
    tree: ast.Module
    statements: tuple[ast.stmt, ...]
    defined: frozenset[str]
    values: Mapping[str, ast.expr]
    imports: Mapping[str, tuple[str, str]]
    typing_only: frozenset[str]
    identifiers: frozenset[str]

    @classmethod
    def read(cls, source_root: Path, path: Path) -> SourceModule:
        """Parse *path*, a file under *source_root* (the checkout's ``src``)."""
        parts = path.relative_to(source_root).with_suffix("").parts
        is_package = parts[-1] == CONSTRUCTOR
        name = ".".join(parts[:-1] if is_package else parts)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        flattened = list(_flattened(tree.body, typing_only=False))
        statements = tuple(statement for statement, _ in flattened)
        values = _module_values(statements)
        package = name if is_package else name.rpartition(".")[0]
        runtime_imports = _module_imports(
            (statement for statement, typing_only in flattened if not typing_only), package
        )
        imports = _module_imports(statements, package)
        return cls(
            name=name,
            tree=tree,
            statements=statements,
            defined=frozenset(_defined_names(statements)) | values.keys(),
            values=values,
            imports=imports,
            typing_only=frozenset(imports.keys() - runtime_imports.keys()),
            identifiers=frozenset(_identifiers(tree)),
        )

    @property
    def is_public(self) -> bool:
        """Whether no segment of its path is private, a tests package or a test module."""
        parts = self.name.split(".")
        hidden = any(not is_public_name(part) or part == _TESTS_PACKAGE for part in parts)
        return not hidden and _TEST_MODULE.fullmatch(parts[-1]) is None

    @property
    def docstring(self) -> str | None:
        """The module's docstring."""
        return ast.get_docstring(self.tree)

    def calls(self) -> Iterator[tuple[str, ast.Call]]:
        """Every call in the module, with the name of what it calls."""
        for node in ast.walk(self.tree):
            if not isinstance(node, ast.Call):
                continue
            match node.func:
                case ast.Name(id=callee) | ast.Attribute(attr=callee):
                    yield callee, node

    def attribute_docstring(self, name: str) -> str | None:
        """The string literal right after the module-level assignment of *name*."""
        return attribute_docstrings(self.statements).get(name)

    def listed_exports(self) -> list[str] | None:
        """The names of a literal ``__all__`` (list or tuple of strings), else ``None``."""
        match self.values.get(_ALL):
            case ast.List(elts=items) | ast.Tuple(elts=items):
                names = [item.value for item in items if isinstance(item, ast.Constant)]
                literal = len(names) == len(items) and all(isinstance(n, str) for n in names)
                return [str(name) for name in names] if literal else None
        return None


class LoomSource:
    """The modules of ``src/loom`` in a checkout, and what their names hold."""

    def __init__(self, modules: Sequence[SourceModule]) -> None:
        self.modules = tuple(sorted(modules, key=lambda module: module.name))
        self._by_name = {module.name: module for module in self.modules}

    @classmethod
    def read(cls, checkout: Path) -> LoomSource:
        """Parse every module under ``src/loom`` of *checkout*."""
        source_root = checkout / "src"
        paths = sorted((source_root / "loom").rglob("*.py"))
        return cls([SourceModule.read(source_root, path) for path in paths])

    def module(self, name: str) -> SourceModule | None:
        """The module called *name*, or ``None`` when the checkout has none."""
        return self._by_name.get(name)

    def module_defining(self, defined_in: str) -> str:
        """The name of the module whose code holds the definition *defined_in*.

        Raises:
            ValueError: No module of the checkout is a prefix of *defined_in*.
        """
        parts = defined_in.split(".")
        for end in range(len(parts) - 1, 0, -1):
            module = ".".join(parts[:end])
            if module in self._by_name:
                return module
        raise ValueError(f"no module of src/loom defines {defined_in}")

    def origin_of(self, module: SourceModule, name: str) -> tuple[SourceModule, str] | None:
        """The module and name that define *name* as seen from *module*, across imports.

        Returns:
            The defining module and the name there, or ``None`` when the name is
            not bound at module level or comes from outside ``src/loom``.
        """
        seen: set[tuple[str, str]] = set()
        current: SourceModule | None = module
        while current is not None and (current.name, name) not in seen:
            seen.add((current.name, name))
            if name in current.defined:
                return current, name
            if name not in current.imports:
                return None
            module_name, name = current.imports[name]
            current = self._by_name.get(module_name)
        return None

    def exports_of(self, module: SourceModule) -> Iterator[tuple[str, SourceModule, str]]:
        """What *module* re-exports: each public name, with the module and name defining it.

        With a literal ``__all__``, every public name it lists that resolves to
        a definition in ``src/loom``. Without one, every public name imported at
        run time (not only under ``TYPE_CHECKING``) whose definition is private:
        a public definition is already reachable under its own path.
        """
        listed = module.listed_exports()
        names = listed if listed is not None else list(module.imports.keys() - module.typing_only)
        for name in sorted(names):
            origin = self.origin_of(module, name) if is_public_name(name) else None
            if origin is None:
                continue
            defining, defined_name = origin
            already_public = defining.is_public and is_public_name(defined_name)
            if listed is None and already_public:
                continue
            yield name, defining, defined_name

    def string_of(self, module: SourceModule, node: ast.expr) -> str | None:
        """The string *node* evaluates to in *module*, or ``None`` when it is not static.

        Literals, names bound to one (here or through imports) and f-strings
        made of those are static.
        """
        match node:
            case ast.Constant(value=str() as text):
                return text
            case ast.Name(id=name):
                origin = self.origin_of(module, name)
                if origin is None:
                    return None
                owner, owner_name = origin
                value = owner.values.get(owner_name)
                return None if value is None else self.string_of(owner, value)
            case ast.JoinedStr(values=parts):
                pieces = [self._piece_of(module, part) for part in parts]
                return None if None in pieces else "".join(p for p in pieces if p is not None)
        return None

    def optional_imports(self) -> Iterator[tuple[str, str]]:
        """The island and extra of every ``import_optional(island, extra=…)`` call.

        Calls whose island or extra is not a static string are left out.
        """
        for module in self.modules:
            for callee, call in module.calls():
                if callee != _IMPORT_OPTIONAL or not call.args:
                    continue
                island = self.string_of(module, call.args[0])
                extra_node = next((kw.value for kw in call.keywords if kw.arg == "extra"), None)
                extra = None if extra_node is None else self.string_of(module, extra_node)
                if island is not None and extra is not None:
                    yield island, extra

    def _piece_of(self, module: SourceModule, part: ast.expr) -> str | None:
        if isinstance(part, ast.FormattedValue):
            plain = part.conversion == -1 and part.format_spec is None
            return self.string_of(module, part.value) if plain else None
        return self.string_of(module, part)


def _flattened(body: Sequence[ast.stmt], *, typing_only: bool) -> Iterator[tuple[ast.stmt, bool]]:
    for statement in body:
        if not isinstance(statement, ast.If):
            yield statement, typing_only
            continue
        guarded = typing_only or _is_type_checking(statement.test)
        yield from _flattened(statement.body, typing_only=guarded)
        yield from _flattened(statement.orelse, typing_only=typing_only)


def _is_type_checking(test: ast.expr) -> bool:
    match test:
        case ast.Name(id="TYPE_CHECKING") | ast.Attribute(attr="TYPE_CHECKING"):
            return True
    return False


def _defined_names(statements: Iterable[ast.stmt]) -> Iterator[str]:
    for statement in statements:
        if isinstance(statement, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            yield statement.name


def _identifiers(tree: ast.Module) -> Iterator[str]:
    for node in ast.walk(tree):
        match node:
            case (
                ast.Name(id=name)
                | ast.Attribute(attr=name)
                | ast.alias(name=name)
                | ast.ClassDef(name=name)
            ):
                yield name


def _module_values(statements: Iterable[ast.stmt]) -> dict[str, ast.expr]:
    values: dict[str, ast.expr] = {}
    for statement in statements:
        if isinstance(statement, ast.Assign | ast.AnnAssign) and statement.value is not None:
            for name in assigned_names(statement):
                values[name] = statement.value
    return values


def _module_imports(statements: Iterable[ast.stmt], package: str) -> dict[str, tuple[str, str]]:
    imports: dict[str, tuple[str, str]] = {}
    for statement in statements:
        if not isinstance(statement, ast.ImportFrom):
            continue
        module = _absolute_module(statement, package)
        for alias in statement.names:
            imports[alias.asname or alias.name] = (module, alias.name)
    return imports


def _absolute_module(statement: ast.ImportFrom, package: str) -> str:
    if statement.level == 0:
        return statement.module or ""
    parts = package.split(".")
    base = parts[: len(parts) - statement.level + 1]
    return ".".join([*base, statement.module] if statement.module else base)
