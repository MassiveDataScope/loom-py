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


class UseCaseKinds:
    """Configure an execution registry for use-case markers and resolvers.

    Args:
        registry: The execution registry this configuration writes to.
    """

    __slots__ = ("_registry",)

    def __init__(self, registry: ExecutionKinds) -> None:
        self._registry = registry

    def declare(self, policy: AuthzPolicy | None = None) -> None:
        """Declare execution markers and refuse input markers in constructors.

        This binds the caller and elevation resolvers. The AI runtime binds
        the agent and MCP resolvers.

        Args:
            policy: The authorization policy captured by the elevation resolver.

        Raises:
            InvalidUse: When the registry already has a caller or elevation resolver.
        """
        registry = self._registry
        registry.declare_type(_CallerMarker, CALLER)
        registry.declare_type(_ElevableMarker, ELEVABLE)
        registry.declare_type(_AgentMarker, AGENT)
        registry.declare_type(_McpMarker, MCP)
        for marker in _INPUT_MARKERS:
            registry.refuse(
                marker, f"{marker.spelling} declares an input of execute(), not a dependency"
            )
        registry.register(CALLER, CallerResolver())
        registry.register(ELEVABLE, ElevableResolver(policy))
