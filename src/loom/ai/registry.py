"""What loom asks of a resolved engine plugin, and of a provider's SDK and settings.

:meth:`loom.ai.config.AiConfig.resolve_engine_plugin` resolves the configured
engine (group ``loom.ai.engines``, duplicates rejected); this module holds what
it does with the loaded object, the structural reads of the resolved plugin,
and the two helpers engines use to fail fast on missing provider SDKs and settings.

This module never imports a concrete engine: the handshake is a ``getattr`` on
the loaded object, never an ``isinstance`` check, so the contract stays
structural.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from loom.ai.execution import A2AClientFactory, McpClientFactory

from types import ModuleType

from loom.ai.abc import AgentEnginePlugin, NativeToolSupport
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.event import AiEvent, AiKey
from loom.ai.inference import InferenceTarget
from loom.core.plugins.entrypoints import ApiVersionMismatchError, ApiVersionRequirement
from loom.core.plugins.optional import MissingExtraError, import_optional

_logger = logging.getLogger(__name__)

ENGINE_ENTRY_POINT_GROUP = "loom.ai.engines"
"""Entry-point group every engine distribution registers under."""

ENGINE_API_ATTRIBUTE = "LOOM_AI_ENGINE_API"
"""Attribute a provider declares its handshake version on."""

SUPPORTED_ENGINE_APIS: frozenset[int] = frozenset({2})
"""Handshake versions this release of loom accepts."""

_ENGINE_API_REQUIREMENT = ApiVersionRequirement(
    attribute=ENGINE_API_ATTRIBUTE,
    supported=SUPPORTED_ENGINE_APIS,
)


def require_provider_sdk(provider: str, module: str, extra: str) -> ModuleType:
    """Import an island that needs a provider SDK, failing with the extra to install.

    The engine's reading of :func:`loom.core.plugins.optional.import_optional`:
    the same load, with the failure translated to this layer's coded issue.

    Args:
        provider: Provider identifier the error should name.
        module: Importable path of the island — the loom module that imports
            the SDK at its top.
        extra: Loom extra whose installation brings the SDK.

    Returns:
        The imported island.

    Raises:
        AgentCompilationError: With ``PROVIDER_NOT_INSTALLED`` naming the
            extra when the island cannot be imported.
    """
    try:
        return import_optional(module, extra=extra)
    except MissingExtraError as exc:
        raise AgentCompilationError(
            [AgentErrorCode.PROVIDER_NOT_INSTALLED.issue(component=provider, extra=extra)]
        ) from exc


def require_provider_setting(provider: str, setting: str, value: object | None) -> None:
    """Require a provider setting to be present and non-empty.

    ``None`` and the empty string count as missing; any other value —
    including ``0`` and ``False`` — is accepted, since those can be
    legitimate settings.

    Args:
        provider: Provider identifier the error should name.
        setting: Setting name the error should name.
        value: Resolved setting value.

    Raises:
        AgentCompilationError: With ``PROVIDER_SETTING_MISSING`` naming the
            setting when the value is absent.
    """
    if value is None or value == "":
        raise AgentCompilationError(
            [AgentErrorCode.PROVIDER_SETTING_MISSING.issue(component=provider, setting=setting)]
        )


def engine_plugin_from(name: str, loaded: object) -> AgentEnginePlugin:
    """Return the engine plugin an entry point of the engine group loaded.

    A class is instantiated with no arguments and anything else is used as is;
    the :data:`ENGINE_API_ATTRIBUTE` handshake is then read with ``getattr`` on
    the resulting object, so an engine declaring its version in ``__init__`` is
    accepted.

    Args:
        name: Engine name, for the error that names the offender.
        loaded: What the entry point's ``load()`` returned.

    Returns:
        The plugin instance, handshake verified.

    Raises:
        AgentCompilationError: With ``ENGINE_API_MISMATCH`` when the handshake
            version is missing or unsupported.
    """
    plugin = loaded() if isinstance(loaded, type) else loaded
    _verify_engine_api(name, plugin)
    return cast("AgentEnginePlugin", plugin)


def _verify_engine_api(name: str, provider: object) -> None:
    """Check the handshake attribute on the constructed provider, fail-closed."""
    try:
        _ENGINE_API_REQUIREMENT.check(provider)
    except ApiVersionMismatchError as exc:
        found = exc.declared if type(exc.declared) is int else 0
        raise AgentCompilationError(
            [
                AgentErrorCode.ENGINE_API_MISMATCH.issue(
                    component=name, found=found, supported=sorted(SUPPORTED_ENGINE_APIS)
                )
            ]
        ) from exc


def engine_supported_kinds(provider: object, engine: str) -> frozenset[str]:
    """Return the capability kinds an engine can actually be trusted to serve.

    An engine advertising ``native`` without the oracle the compiler needs to
    check a grant against its model would let the grant through unchecked, so
    the kind is dropped and the artifact is refused for the right reason.

    Args:
        provider: Engine provider resolved from the entry point group.
        engine: Engine name, for the warning that names the offender.

    Returns:
        The kinds the compiler may accept.
    """
    kinds = cast("AgentEnginePlugin", provider).supported_capability_kinds()
    if "native" in kinds and engine_native_tool_support(provider) is None:
        _logger.warning(AiEvent.ENGINE_NATIVE_SUPPORT_MISSING, extra={AiKey.ENGINE: engine})
        return kinds - {"native"}
    return kinds


def engine_native_tool_support(provider: object) -> NativeToolSupport | None:
    """Return the oracle a provider supplies for provider-run tools.

    Read off the resolved provider with ``getattr``, the same handshake shape as
    the client factories: the compiler learns what a model binding admits
    without importing an engine.

    Args:
        provider: Engine provider resolved from the entry point group.

    Returns:
        The oracle, or ``None`` when the engine serves no ``native`` grant.

    Example::

        provider = config.resolve_engine_plugin(installed=installed)
        support = engine_native_tool_support(provider)
    """
    return cast("NativeToolSupport | None", getattr(provider, "native_tool_support", None))


def engine_prices_model(provider: object, target: InferenceTarget) -> bool:
    """Report whether an engine prices the model bound to *target* on its own.

    Read off the resolved provider with ``getattr``, like
    :func:`engine_native_tool_support`. An engine that supplies no
    ``prices_model`` oracle is taken to price nothing, so a declared spend cap
    is only trusted when a price is actually known.

    Args:
        provider: Engine provider resolved from the entry point group.
        target: Resolved model binding of the agent's role.

    Returns:
        ``True`` only when the engine says it can price the bound model.
    """
    oracle = cast(
        "Callable[[InferenceTarget], bool] | None", getattr(provider, "prices_model", None)
    )
    return oracle is not None and oracle(target)


def engine_client_factories(
    provider: object,
) -> tuple[McpClientFactory | None, A2AClientFactory | None]:
    """Return the ``(mcp, a2a)`` live-client factories a provider supplies.

    Read off the resolved provider, never imported from an engine package: the
    composition root importing ``loom.ai.engines.<engine>`` directly is what
    would make ``create_app`` fail on a deployment running a third-party engine
    without that one installed, undoing the entry-point seam the pillar exists
    for.

    Optional by design and read with ``getattr``, the same handshake shape as
    ``LOOM_AI_ENGINE_API``: an engine that serves neither ``mcp`` nor ``a2a``
    grants declares neither factory, and the compiler already refuses those
    grants through ``supported_capability_kinds``.

    Args:
        provider: Engine provider resolved from the entry point group.

    Returns:
        The MCP client factory and the A2A client factory, each ``None`` when
        the engine does not supply it.

    Example::

        provider = config.resolve_engine_plugin(installed=installed)
        mcp, a2a = engine_client_factories(provider)
    """
    mcp = cast("McpClientFactory | None", getattr(provider, "mcp_client_factory", None))
    a2a = cast("A2AClientFactory | None", getattr(provider, "a2a_client_factory", None))
    return mcp, a2a


def configure_engine_mcp_connect_timeout(provider: object, seconds: float) -> None:
    """Hand the deployment's published MCP handshake budget to the resolved engine.

    Read structurally with ``getattr``, the same optional shape as
    ``engine_client_factories``: an engine that declares no
    ``configure_mcp_connect_timeout`` method is silently left at its own
    default. :func:`engine_plugin_from` constructs every provider with no
    arguments, so ``ai.startup_timeout_ms`` can only reach the engine after
    resolution, through this call.

    Args:
        provider: Engine provider resolved from the entry point group.
        seconds: ``ai.startup_timeout_ms`` converted to seconds.
    """
    configure = getattr(provider, "configure_mcp_connect_timeout", None)
    if configure is not None:
        configure(seconds)
