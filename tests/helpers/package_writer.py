"""Fixtures that write packages, scan them and install entry points, and their types.

The root conftest registers ``write_package``, ``scanned_package`` and ``installed_entry_points``.
"""

from __future__ import annotations

import importlib
import itertools
import sys
import types
from collections.abc import Callable, Iterator, Mapping, Sequence
from importlib.abc import Loader, MetaPathFinder
from importlib.machinery import ModuleSpec
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any, Protocol

import pytest

from loom.core.config.entry_points import EntryPointGroup
from loom.core.discovery.scanner import PackageScanner

PackageWriter = Callable[[str, dict[str, str]], Path]
"""Writes the package named by the first argument with the files of the second; returns its root."""


CompiledPackageInstaller = Callable[[Mapping[str, str]], None]
"""Makes the modules of the mapping, module name to source, importable as a compiler ships them."""


class CompiledPackageLoader(MetaPathFinder, Loader):
    """Import in-memory modules the way a compiled package does, as Nuitka's loader does.

    - Every package's ``__path__`` names a directory that does not exist, so
      ``pkgutil.walk_packages`` finds nothing under it.
    - ``iter_modules`` lists the direct submodules of the module this loader
      imported, which is how such a loader exposes its contents.
    """

    def __init__(self, sources: Mapping[str, str], module_name: str = "") -> None:
        self._sources = sources
        self._module_name = module_name

    def find_spec(
        self,
        fullname: str,
        path: Sequence[str] | None = None,
        target: types.ModuleType | None = None,
    ) -> ModuleSpec | None:
        if fullname not in self._sources:
            return None
        is_package = self._is_package(fullname)
        spec = ModuleSpec(
            fullname, CompiledPackageLoader(self._sources, fullname), is_package=is_package
        )
        if is_package:
            spec.submodule_search_locations = [f"/not_existing/{fullname.replace('.', '/')}"]
        return spec

    def exec_module(self, module: types.ModuleType) -> None:
        exec(self._sources[module.__name__], module.__dict__)  # noqa: S102

    def iter_modules(self, prefix: str = "") -> Iterator[tuple[str, bool]]:
        for name in self._sources:
            parent, _, child = name.rpartition(".")
            if parent == self._module_name:
                yield f"{prefix}{child}", self._is_package(name)

    def _is_package(self, name: str) -> bool:
        return any(other.startswith(f"{name}.") for other in self._sources)


class GroupsConfigWriter(Protocol):
    """Writes an application declaring *entry_points* and silencing *silenced*; returns its path."""

    def __call__(self, entry_points: Sequence[object], *, silenced: Sequence[str] = ...) -> str: ...


class ScannerFactory(Protocol):
    """Builds the scanner of *packages* and *groups* where exactly *entries* are installed."""

    def __call__(
        self,
        *packages: str,
        groups: Sequence[EntryPointGroup] = ...,
        entries: Sequence[EntryPoint] = ...,
    ) -> PackageScanner: ...


class EntryPointInstaller(Protocol):
    """Installs a distribution registering *targets* (name to ``module:attribute``) in *group*."""

    def __call__(self, group: str, **targets: str) -> None: ...


class ScanPackage(Protocol):
    """Registers a package the scan of ``app.packages`` reads as exactly the given classes."""

    def __call__(self, *classes: type[Any]) -> str: ...


class ScannedPackages:
    """Register distinct packages until the owning monkeypatch scope ends."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self._patch = monkeypatch

    def __call__(self, *classes: type[Any]) -> str:
        (module_name,) = {cls.__module__ for cls in classes}
        module = types.ModuleType(module_name)
        package = f"_scanned_{id(module)}"
        module.__dict__.update({cls.__name__: cls for cls in classes})
        self._patch.setitem(sys.modules, package, module)
        return package


@pytest.fixture
def scanned_package(monkeypatch: pytest.MonkeyPatch) -> ScanPackage:
    """Scan exactly the given classes, which must share one defining module."""
    return ScannedPackages(monkeypatch)


@pytest.fixture(scope="module")
def module_scanned_package() -> Iterator[ScanPackage]:
    """Keep package registrations valid across the tests sharing an application."""
    with pytest.MonkeyPatch.context() as patch:
        yield ScannedPackages(patch)


@pytest.fixture
def write_package(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[PackageWriter]:
    """Write a package of *files* under ``tmp_path``, importable until the test ends."""
    monkeypatch.syspath_prepend(str(tmp_path))
    written: list[str] = []

    def write(name: str, files: dict[str, str]) -> Path:
        written.append(name)
        root = tmp_path / name
        for relative, source in {"__init__.py": "", **files}.items():
            target = root / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(source)
        return root

    yield write
    for name in tuple(sys.modules):
        if name.split(".")[0] in written:
            sys.modules.pop(name)


@pytest.fixture
def compiled_package(monkeypatch: pytest.MonkeyPatch) -> Iterator[CompiledPackageInstaller]:
    """Make modules importable through a compiled-package loader until the test ends."""
    installed: list[str] = []

    def install(sources: Mapping[str, str]) -> None:
        installed.extend(sources)
        monkeypatch.setattr(sys, "meta_path", [CompiledPackageLoader(sources), *sys.meta_path])

    yield install
    for name in installed:
        sys.modules.pop(name, None)


@pytest.fixture
def installed_entry_points(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> EntryPointInstaller:
    """Install distributions whose entry points the stdlib reads, until the test ends.

    Each call writes one ``.dist-info`` on a directory of ``sys.path``: the only
    boundary touched is the one ``importlib.metadata`` scans.
    """
    site = tmp_path / "site-packages"
    site.mkdir()
    monkeypatch.syspath_prepend(str(site))
    numbers = itertools.count()

    def install(group: str, **targets: str) -> None:
        dist_info = site / f"installed_{next(numbers)}-0.1.0.dist-info"
        dist_info.mkdir()
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {dist_info.stem}\nVersion: 0.1.0\n"
        )
        lines = "".join(f"{name} = {target}\n" for name, target in targets.items())
        (dist_info / "entry_points.txt").write_text(f"[{group}]\n{lines}")
        importlib.invalidate_caches()

    return install
