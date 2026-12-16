"""The use-case execution kinds and the markers refused in constructors."""

from __future__ import annotations

from typing import cast

from loom.core.authz import AuthzProduct, ElevableScope
from loom.core.execution import ExecutionKinds, ExecutionResolver, Kind, execution_identity
from loom.core.identity import Identity
from loom.core.use_case.markers import (
    _AgentMarker,
    _CallerMarker,
    _DeliveryMarker,
    _ElevableMarker,
    _ExistsMarker,
    _InputMarker,
    _LoadByIdMarker,
    _LoadMarker,
    _McpMarker,
    _QueryMarker,
)

CALLER = Kind("caller", singleton_safe=False, spelling=_CallerMarker.spelling)
ELEVABLE = Kind("elevable", spelling=_ElevableMarker.spelling)
AGENT = Kind("agent", spelling=_AgentMarker.spelling)
MCP = Kind("mcp", spelling=_McpMarker.spelling)

_INPUT_MARKERS = (
    _InputMarker,
    _QueryMarker,
    _DeliveryMarker,
    _LoadByIdMarker,
    _LoadMarker,
    _ExistsMarker,
)


class CallerResolver(ExecutionResolver):
    """Resolves ``Caller()`` to the identity of the execution in progress."""

    __slots__ = ()

    def resolve(self, declaration: object, annotation: object) -> Identity:
        """Return :func:`~loom.core.execution.execution_identity`, failing closed."""
        return execution_identity()


class ElevableResolver(ExecutionResolver):
    """Resolve an elevation declaration to its scope for later use."""

    __slots__ = ("_product",)

    def __init__(self, product: AuthzProduct | None) -> None:
        self._product = product

    def resolve(self, declaration: object, annotation: object) -> ElevableScope:
        """Return the declared scope, which looks up its frame when called."""
        return ElevableScope(cast(_ElevableMarker, declaration).scope, self._product)


def declare_kinds(kinds: ExecutionKinds, product: AuthzProduct | None = None) -> None:
    """Declare the use-case markers on *kinds* and refuse inputs in constructors.

    ``Caller()`` is :data:`CALLER`, resolved by :class:`CallerResolver`;
    ``Elevable()`` is :data:`ELEVABLE`, resolved by :class:`ElevableResolver`.
    ``Agent()`` is :data:`AGENT` and ``Mcp()`` is :data:`MCP`, whose resolvers
    the AI runtime binds. A constructor declaring an input marker is refused.

    Args:
        kinds: The registry to declare on.
        product: The authorization product captured by the elevation resolver.

    Raises:
        InvalidUse: When *kinds* already has a caller or elevation resolver.
    """
    kinds.declare_type(_CallerMarker, CALLER)
    kinds.declare_type(_ElevableMarker, ELEVABLE)
    kinds.declare_type(_AgentMarker, AGENT)
    kinds.declare_type(_McpMarker, MCP)
    for marker in _INPUT_MARKERS:
        kinds.refuse(marker, f"{marker.spelling} declares an input of execute(), not a dependency")
    kinds.register(CALLER, CallerResolver())
    kinds.register(ELEVABLE, ElevableResolver(product))
