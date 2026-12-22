"""Name application code and resolve it back, offline.

``qualified_name`` names a class or callable as ``module.QualName``;
``import_symbol`` resolves a ``module:symbol`` reference. Neutral on purpose:
both are conventions every declarative surface of the framework shares, so they
belong where any pillar can reach them without depending on another one.
"""

from __future__ import annotations

from collections.abc import Callable
from functools import partial
from importlib import import_module
from types import GenericAlias

from loom.core.errors import InvalidValue

__all__ = ["import_symbol", "qualified_name"]


def qualified_name(
    obj: type | GenericAlias | Callable[..., object], *, separator: str = "."
) -> str:
    """Return the module and qualified name of the definition that names *obj*.

    Objects with a qualified name name themselves; a generic alias such as
    ``list[int]`` exposes its origin's name. A partial without one is named by
    its wrapped callable, and any other callable without one by its class.

    Args:
        obj: A class, generic alias or callable.
        separator: Text between the module and the qualified name.

    Returns:
        The name, identical for the same definition on every run.
    """
    name = getattr(obj, "__qualname__", None)
    if isinstance(name, str):
        return f"{obj.__module__}{separator}{name}"
    if isinstance(obj, partial):
        return qualified_name(obj.func, separator=separator)
    return qualified_name(type(obj), separator=separator)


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
        raise InvalidValue("a reference is not in module:symbol form")
    module = import_module(module_name)
    return getattr(module, symbol_name)
