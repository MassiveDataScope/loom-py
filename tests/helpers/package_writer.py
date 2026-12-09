"""The ``write_package`` and ``scanned_package`` fixtures and their types.

The root conftest registers both fixtures.
"""

from __future__ import annotations

import hashlib
import sys
import types
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, Protocol

import pytest

PackageWriter = Callable[[str, dict[str, str]], Path]
"""Writes the package named by the first argument with the files of the second; returns its root."""

DistributionWriter = Callable[[str, dict[str, list[str]]], Path]
"""Installs the distribution named by the first argument, with its modules by entry-point group."""


class ScanPackage(Protocol):
    """Registers a package the scan of ``app.packages`` reads as exactly the given classes."""

    def __call__(self, *classes: type[Any]) -> str: ...


@pytest.fixture
def scanned_package(monkeypatch: pytest.MonkeyPatch) -> ScanPackage:
    """Register packages the scan of ``app.packages`` reads as exactly the given classes.

    The classes share one defining module, and the scan reads one package
    per module: name every class of that module one project scans in one
    call. Each package is named after its classes and stays registered until
    the test ends, so a test names its jobs in ``app.packages`` the way an
    application does.
    """

    def scan(*classes: type[Any]) -> str:
        (module_name,) = {cls.__module__ for cls in classes}
        names = sorted(cls.__qualname__ for cls in classes)
        digest = hashlib.sha1(f"{module_name}:{names}".encode()).hexdigest()[:12]
        package = f"_scanned_{digest}"
        module = types.ModuleType(module_name)
        module.__dict__.update({cls.__name__: cls for cls in classes})
        monkeypatch.setitem(sys.modules, package, module)
        return package

    return scan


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
