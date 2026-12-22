"""Engine and provider resolution contract for ``loom.ai.registry`` (T030).

Pins the deployment-resolution failures of the error-codes contract:
``ENGINE_NOT_FOUND``, ``ENGINE_DUPLICATE``, ``ENGINE_API_MISMATCH``,
``PROVIDER_NOT_INSTALLED`` and ``PROVIDER_SETTING_MISSING``. All of them must
surface as ``AgentCompilationError`` carrying the corresponding code.

The engine entry points are handed to ``AiConfig.resolve_engine_plugin`` as the
whole installed set.
"""

from __future__ import annotations

from importlib.metadata import EntryPoint

import pytest

from loom.ai.config import AiConfig
from loom.ai.errors import AgentCompilationError, AgentErrorCode
from loom.ai.registry import (
    configure_engine_mcp_connect_timeout,
    require_provider_sdk,
    require_provider_setting,
)
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.testing import make
from tests.helpers.installed import LoadedEntryPoint

_GROUP = "loom.ai.engines"
_ENGINE_NAME = "pydantic-ai"


class _ProviderWithoutHandshake:
    """Loaded object lacking the ``LOOM_AI_ENGINE_API`` attribute."""


class _ProviderWithUnsupportedHandshake:
    """Loaded object announcing a handshake version this release cannot speak."""

    LOOM_AI_ENGINE_API = 99


class _ProviderDeclaringOnTheInstance:
    """Engine class declaring the handshake only once it is constructed."""

    def __init__(self) -> None:
        self.LOOM_AI_ENGINE_API = 2

    def supported_capability_kinds(self) -> frozenset[str]:
        return frozenset({"mcp"})

    def __call__(self) -> object:
        raise AssertionError("a plugin already built is not called")


def _resolve(*entries: EntryPoint) -> object:
    """Resolve ``ai.engine`` when *entries* are everything that is installed."""
    config = make(AiConfig, engine=_ENGINE_NAME)
    return config.resolve_engine_plugin(installed=InstalledEntryPoints(entries))


def _codes(error: AgentCompilationError) -> list[AgentErrorCode]:
    """Extract the ordered issue codes carried by a compilation error."""
    return [issue.code for issue in error.issues]


class TestEngineNotFound:
    def test_fails_with_engine_not_found_when_there_are_no_entry_points(self) -> None:
        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve()

        assert AgentErrorCode.ENGINE_NOT_FOUND in _codes(excinfo.value)

    def test_the_message_names_the_installed_engines_when_the_requested_one_is_missing(
        self,
    ) -> None:
        """The failure must tell the operator which engines are installed."""
        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve(LoadedEntryPoint("other-engine", _GROUP, object()))

        assert str(excinfo.value) == (
            "Agent compilation failed with 1 error(s): engine 'pydantic-ai' is not installed; "
            "available engines: other-engine"
        )


class TestHandshakeOnTheInstance:
    def test_resolves_the_engine_when_the_handshake_is_declared_only_on_the_instance(
        self,
    ) -> None:
        """The handshake is read from the constructed provider, not from its class."""
        provider = _resolve(LoadedEntryPoint(_ENGINE_NAME, _GROUP, _ProviderDeclaringOnTheInstance))

        assert isinstance(provider, _ProviderDeclaringOnTheInstance)

    def test_returns_a_provider_the_entry_point_already_built_as_is(self) -> None:
        """An entry point targeting an instance is used without being called."""
        built = _ProviderDeclaringOnTheInstance()

        provider = _resolve(LoadedEntryPoint(_ENGINE_NAME, _GROUP, built))

        assert provider is built


class TestEngineDuplicate:
    @pytest.fixture
    def duplicate_error(
        self, engine_claimed_twice: tuple[EntryPoint, ...]
    ) -> AgentCompilationError:
        """Resolve against two distributions claiming the same engine name."""
        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve(*engine_claimed_twice)
        return excinfo.value

    def test_fails_with_engine_duplicate_when_two_distributions_register_it(
        self,
        duplicate_error: AgentCompilationError,
    ) -> None:
        assert AgentErrorCode.ENGINE_DUPLICATE in _codes(duplicate_error)

    def test_the_message_names_both_distributions_on_a_duplicate(
        self,
        duplicate_error: AgentCompilationError,
    ) -> None:
        assert str(duplicate_error) == (
            "Agent compilation failed with 1 error(s): engine 'pydantic-ai' is provided by more "
            "than one distribution: loom-engine-alpha, loom-engine-beta"
        )


class TestEngineApiMismatch:
    def test_fails_with_engine_api_mismatch_when_the_handshake_is_missing(self) -> None:
        """A loaded object without ``LOOM_AI_ENGINE_API`` cannot be an engine."""
        entry = LoadedEntryPoint(_ENGINE_NAME, _GROUP, _ProviderWithoutHandshake())

        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve(entry)

        assert AgentErrorCode.ENGINE_API_MISMATCH in _codes(excinfo.value)

    def test_fails_with_engine_api_mismatch_when_the_version_is_unsupported(self) -> None:
        """Only handshake version 2 is supported by this release."""
        entry = LoadedEntryPoint(_ENGINE_NAME, _GROUP, _ProviderWithUnsupportedHandshake())

        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve(entry)

        assert AgentErrorCode.ENGINE_API_MISMATCH in _codes(excinfo.value)

    def test_the_message_names_the_version_found_and_the_supported_ones(self) -> None:
        entry = LoadedEntryPoint(_ENGINE_NAME, _GROUP, _ProviderWithUnsupportedHandshake())

        with pytest.raises(AgentCompilationError) as excinfo:
            _resolve(entry)

        assert str(excinfo.value) == (
            "Agent compilation failed with 1 error(s): engine 'pydantic-ai' speaks handshake "
            "version 99; supported versions: 2"
        )


class TestProviderHelpers:
    def test_fails_with_provider_not_installed_when_the_sdk_is_missing(self) -> None:
        with pytest.raises(AgentCompilationError) as excinfo:
            require_provider_sdk("bedrock", "loom_nonexistent_sdk_xyz", "ai-bedrock")

        assert AgentErrorCode.PROVIDER_NOT_INSTALLED in _codes(excinfo.value)

    def test_the_message_names_the_extra_when_the_sdk_is_missing(self) -> None:
        """The failure must tell the operator which extra to install."""
        with pytest.raises(AgentCompilationError) as excinfo:
            require_provider_sdk("bedrock", "loom_nonexistent_sdk_xyz", "ai-bedrock")

        assert str(excinfo.value) == (
            "Agent compilation failed with 1 error(s): provider 'bedrock' is not installed; "
            "install the 'ai-bedrock' extra"
        )

    def test_fails_with_provider_setting_missing_when_a_setting_is_absent(self) -> None:
        with pytest.raises(AgentCompilationError) as excinfo:
            require_provider_setting("bedrock", "region", None)

        assert AgentErrorCode.PROVIDER_SETTING_MISSING in _codes(excinfo.value)

    def test_the_message_names_the_missing_setting(self) -> None:
        """The failure must name the missing setting, not just the provider."""
        with pytest.raises(AgentCompilationError) as excinfo:
            require_provider_setting("bedrock", "region", None)

        assert "region" in str(excinfo.value)


class TestConfigureEngineMcpConnectTimeout:
    """FR-051: the deployment's handshake budget reaches the engine (structurally)."""

    def test_calls_the_providers_method_when_it_exists(self) -> None:
        """Read with ``getattr``, exactly as documented: called when present."""
        calls: list[float] = []

        class _Provider:
            def configure_mcp_connect_timeout(self, seconds: float) -> None:
                calls.append(seconds)

        configure_engine_mcp_connect_timeout(_Provider(), 7.0)

        assert calls == [7.0]

    def test_does_nothing_when_the_provider_declares_no_such_method(self) -> None:
        """A third-party engine without this seam is left at its own default."""

        class _ProviderWithoutTheSeam:
            pass

        configure_engine_mcp_connect_timeout(_ProviderWithoutTheSeam(), 7.0)

    def test_reaches_the_real_pydantic_ai_provider_and_its_shared_toolsets(
        self, installed: InstalledEntryPoints
    ) -> None:
        """The real, installed engine: its own ``SharedMcpToolsets`` reads the value back."""
        pytest.importorskip(
            "pydantic_ai.mcp",
            reason="the MCP client is not installed: uv sync --group mcp-tests",
            exc_type=ImportError,
        )
        from loom.ai.compiler import CompiledMcpCapability
        from loom.ai.engines.pydantic_ai.plugin import PydanticAIEnginePlugin

        provider = make(AiConfig, engine=_ENGINE_NAME).resolve_engine_plugin(installed=installed)
        assert isinstance(provider, PydanticAIEnginePlugin)

        configure_engine_mcp_connect_timeout(provider, 7.0)

        capability = CompiledMcpCapability(server="orders", url="https://orders.example.com/mcp")
        toolset = provider._mcp._toolset(capability)  # noqa: SLF001 - the seam under test
        assert toolset.client._init_timeout == 7.0
