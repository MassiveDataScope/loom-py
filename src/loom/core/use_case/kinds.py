"""The use-case execution kinds and the markers refused in constructors."""

from __future__ import annotations

from typing import cast

from loom.core.authz import AuthzPolicy, ElevableScope
from loom.core.execution import ExecutionContext, ExecutionKinds, ExecutionResolver, Kind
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
        """Return :meth:`~loom.core.execution.ExecutionContext.identity`, failing closed."""
        return ExecutionContext.identity()


class ElevableResolver(ExecutionResolver):
    """Resolve an elevation declaration to its scope for later use."""

    __slots__ = ("_policy",)

    def __init__(self, policy: AuthzPolicy | None) -> None:
        self._policy = policy

    def resolve(self, declaration: object, annotation: object) -> ElevableScope:
        """Return the declared scope, which looks up its frame when called."""
        return ElevableScope(cast(_ElevableMarker, declaration).scope, self._policy)


def declare_kinds(kinds: ExecutionKinds, policy: AuthzPolicy | None = None) -> None:
    """Declare the use-case markers on *kinds* and refuse inputs in constructors.

    ``Caller()`` is :data:`CALLER`, resolved by :class:`CallerResolver`;
    ``Elevable()`` is :data:`ELEVABLE`, resolved by :class:`ElevableResolver`.
    ``Agent()`` is :data:`AGENT` and ``Mcp()`` is :data:`MCP`, whose resolvers
    the AI runtime binds. A constructor declaring an input marker is refused.

    Args:
        kinds: The registry to declare on.
        policy: The authorization policy captured by the elevation resolver.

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
    kinds.register(ELEVABLE, ElevableResolver(policy))
