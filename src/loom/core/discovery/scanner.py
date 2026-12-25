"""Recursive package discovery for application components."""

from __future__ import annotations

import importlib
import inspect
import os
import pkgutil
import sys
from collections.abc import Iterable, Sequence
from types import ModuleType
from typing import TYPE_CHECKING, Any

from loom.core.config import ConfigError
from loom.core.config.entry_points import EntryPointGroup
from loom.core.discovery.base import AppComponents
from loom.core.locator import DEFAULT_CODE_PATH

if TYPE_CHECKING:
    from loom.core.plugins.entrypoints import InstalledEntryPoints


class PackageScanner:
    """Discover application classes in configured packages and their subpackages.

    Args:
        packages: The ``app.packages`` entries.
        entry_points: The ``app.entry_points`` groups; the module of every
            installed entry point in them is scanned like a package entry. A
            group with no installed entry point is a valid, empty state; a
            required one is reported by ``loom check`` and the deploy checks
            (``loom.discovery.W001``), an optional one is not.
        installed: The entry points the groups are read from.
    """

    def __init__(
        self,
        packages: Sequence[str] = (),
        *,
        entry_points: Sequence[EntryPointGroup] = (),
        installed: InstalledEntryPoints,
    ) -> None:
        self._packages = packages
        self._entry_points = entry_points
        self._installed = installed

    def package_names(self) -> list[str]:
        """Return the modules to scan: ``app.packages``, then the entry-point modules, sorted."""
        return [*self._packages, *self._entry_point_modules()]

    def _entry_point_modules(self) -> list[str]:
        modules: set[str] = set()
        for group in self._entry_points:
            provided = self._installed.in_group(group.name)
            modules.update(entry_point.module for entry_point in provided)
        return sorted(modules)

    def empty_groups(self) -> list[str]:
        """Return the required groups with no installed entry point, in declared order."""
        return [
            group.name
            for group in self._entry_points
            if not group.is_optional and not self._installed.in_group(group.name)
        ]

    def discover(self, *, agents: Sequence[str] = ()) -> AppComponents:
        """Return the classes of the configured modules and packages, subpackages included.

        Args:
            agents: The ``app.agents`` artifact paths or globs, carried into the result.

        Returns:
            The discovered classes, each group ordered by module then qualified name.

        Raises:
            ConfigError: When an entry cannot be imported, a directory inside a
                package holds modules but no ``__init__.py``.
        """
        return AppComponents.from_classes(
            self._concrete_classes(self._modules()), agent_specs=agents
        )

    @staticmethod
    def _concrete_classes(modules: Iterable[ModuleType]) -> list[type[Any]]:
        """Return the concrete classes *modules* define, by module and qualified name."""
        found = (
            cls
            for module in modules
            for _, cls in inspect.getmembers(module, inspect.isclass)
            if cls.__module__ == module.__name__ and not inspect.isabstract(cls)
        )
        return sorted(found, key=lambda cls: (cls.__module__, cls.__qualname__))

    def _modules(self) -> list[ModuleType]:
        modules: dict[str, ModuleType] = {}
        for package_name in self.package_names():
            package = self._import(package_name)
            modules[package.__name__] = package
            self._refuse_directories_without_init(package)
            for name in self._submodule_names(package):
                modules[name] = self._import(name)
        return list(modules.values())

    def _submodule_names(self, package: ModuleType) -> list[str]:
        """Return the submodules of *package* at any depth, from disk or else from its loader."""
        on_disk = [
            found.name
            for found in pkgutil.walk_packages(
                getattr(package, "__path__", ()),
                f"{package.__name__}.",
                onerror=self._raise_import_error,
            )
        ]
        if on_disk or not hasattr(package, "__path__"):
            return on_disk
        return self._submodule_names_from_loader(package)

    def _submodule_names_from_loader(self, package: ModuleType) -> list[str]:
        """Return the submodules the loader of *package* lists, subpackages walked.

        A compiled package (Nuitka ``--mode=module``) has a ``__path__`` with no
        real directory; only its loader's ``iter_modules`` knows its contents.
        """
        iter_modules = getattr(package.__loader__, "iter_modules", None)
        if iter_modules is None:
            return []
        names: list[str] = []
        for name, is_package in iter_modules(f"{package.__name__}."):
            names.append(name)
            if is_package:
                names.extend(self._submodule_names_from_loader(self._import(name)))
        return names

    def _refuse_directories_without_init(self, package: ModuleType) -> None:
        for root in getattr(package, "__path__", ()):
            for current, subdirectories, files in os.walk(root):
                subdirectories[:] = sorted(
                    name for name in subdirectories if not name.startswith((".", "__"))
                )
                if self._holds_loose_modules(files):
                    raise ConfigError(
                        f"Directory {current!r} inside app.packages entry "
                        f"{package.__name__!r} holds Python modules but no __init__.py, so the "
                        "scan would skip it: add an __init__.py"
                    )

    @staticmethod
    def _holds_loose_modules(files: Sequence[str]) -> bool:
        return "__init__.py" not in files and any(name.endswith(".py") for name in files)

    def _import(self, module_name: str) -> ModuleType:
        try:
            return importlib.import_module(module_name)
        except Exception as exc:
            raise self._import_error(module_name, exc) from exc

    def _raise_import_error(self, module_name: str) -> None:
        cause = sys.exc_info()[1]
        raise self._import_error(module_name, cause) from cause

    @staticmethod
    def _import_error(module_name: str, cause: BaseException | None) -> ConfigError:
        """The refusal of *module_name*, pointing at ``app.code_path`` when nothing holds it."""
        message = f"Cannot import discovered module {module_name!r}: {cause}"
        missing = cause.name if isinstance(cause, ModuleNotFoundError) else None
        if missing and f"{module_name}.".startswith(f"{missing}."):
            message += (
                f"; check the name and, if {missing!r} is code of this project, set app.code_path "
                "to the directory that holds its top package, relative to that of the first "
                f"configuration file ({DEFAULT_CODE_PATH!r} by default)"
            )
        return ConfigError(message)
