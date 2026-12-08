"""Name application code and resolve it back, offline.

``qualified_name`` names a class or function as ``module.QualName``;
``import_symbol`` resolves a ``module:symbol`` reference. Neutral on purpose:
both are conventions every declarative surface of the framework shares, so they
belong where any pillar can reach them without depending on another one.
"""

from __future__ import annotations

import types
from collections.abc import Callable
from importlib import import_module

from loom.core.errors import InvalidValue


def qualified_name(obj: type | types.GenericAlias | Callable[..., object]) -> str:
    """Return the ``module.QualName`` that names a class, function or generic alias.

    Args:
        obj: A class or function. A generic alias such as ``list[int]`` is
            named by its origin, ``builtins.list``.

    Returns:
        The dotted name, identical for the same definition on every run.
    """
    return f"{obj.__module__}.{obj.__qualname__}"


def import_symbol(ref: str) -> object:
    """Import the symbol a ``module:symbol`` reference points at.

    Args:
        ref: Reference in ``module:symbol`` form.

    Returns:
        The imported symbol.

    Raises:
        ImportError: If the module does not import.
        AttributeError: If the module lacks the symbol.
        InvalidValue: If the reference is not in ``module:symbol`` form
            with an absolute module name.
    """
    module_name, _, symbol_name = ref.partition(":")
    if not module_name or not symbol_name or module_name.startswith("."):
        raise InvalidValue("a reference is not in module:symbol form with an absolute module")
    module = import_module(module_name)
    return getattr(module, symbol_name)
