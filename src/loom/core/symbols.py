"""Name application code and resolve it back, offline.

``qualified_name`` names application callables as ``module.QualName``;
``import_symbol`` resolves a ``module:symbol`` reference. Neutral on purpose:
both are conventions every declarative surface of the framework shares, so they
belong where any pillar can reach them without depending on another one.
"""

from __future__ import annotations

from collections.abc import Callable
from functools import partial
from importlib import import_module
from types import BuiltinFunctionType, FunctionType, GenericAlias, MethodType
from typing import overload

from loom.core.errors import InvalidValue


@overload
def definition_of(obj: type | GenericAlias) -> type | GenericAlias: ...


@overload
def definition_of(
    obj: Callable[..., object],
) -> type | FunctionType | BuiltinFunctionType | MethodType | GenericAlias: ...


def definition_of(obj: type | GenericAlias | Callable[..., object]) -> object:
    """Return the object whose module and qualified name identify the callable.

    Objects with a qualified name identify themselves. A generic alias such as
    ``list[int]`` exposes its origin's name. An unnamed partial uses its wrapped
    callable's definition, and any other unnamed callable uses its class.

    Args:
        obj: A class, generic alias or callable.

    Returns:
        The class, function or generic alias that names *obj*.
    """
    if hasattr(obj, "__qualname__"):
        return obj
    if isinstance(obj, partial):
        return definition_of(obj.func)
    return type(obj)


def qualified_name(obj: type | GenericAlias | Callable[..., object]) -> str:
    """Return the ``module.QualName`` of the definition that names *obj*.

    Args:
        obj: A class, generic alias or callable, named as :func:`definition_of`
            resolves it.

    Returns:
        The dotted name, identical for the same definition on every run.
    """
    definition = definition_of(obj)
    return f"{definition.__module__}.{definition.__qualname__}"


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
