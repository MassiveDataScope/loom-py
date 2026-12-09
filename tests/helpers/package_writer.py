"""The type of the ``write_package`` fixture, and packages the scan reads as given classes."""

from __future__ import annotations

import hashlib
import sys
import types
from collections.abc import Callable
from pathlib import Path
from typing import Any

PackageWriter = Callable[[str, dict[str, str]], Path]
"""Writes the package named by the first argument with the files of the second; returns its root."""

DistributionWriter = Callable[[str, dict[str, list[str]]], Path]
"""Installs the distribution named by the first argument, with its modules by entry-point group."""


def scanned_package(*classes: type[Any]) -> str:
    """Register a package the scan of ``app.packages`` reads as exactly *classes*; return its name.

    The classes share one defining module, and the scan reads one package
    per module: name every class of that module one project scans in one
    call. The package stays registered for the session under a name derived
    from the classes, holding the latest classes of that name, so a test
    names its jobs in ``app.packages`` the way an application does.
    """
    (module_name,) = {cls.__module__ for cls in classes}
    names = sorted(cls.__qualname__ for cls in classes)
    digest = hashlib.sha1(f"{module_name}:{names}".encode()).hexdigest()[:12]
    package = f"_scanned_{digest}"
    module = types.ModuleType(module_name)
    module.__dict__.update({cls.__name__: cls for cls in classes})
    sys.modules[package] = module
    return package
