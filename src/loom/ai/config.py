"""Typed configuration for the ``ai:`` deployment section.

Parsed via ``ctx.section(ConfigSection.AI, AiConfig)`` through the existing
:mod:`loom.core.config` loader, so ``${oc.env:...}`` interpolations and the
secret resolver apply before the decode, unchanged.  Validation is fail-fast
per struct and every issue carries a stable
:class:`~loom.ai.errors.AgentErrorCode`; :class:`AiConfig` aggregates the
issues found across every model role and endpoint and raises once.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from ipaddress import ip_address
from types import MappingProxyType
from typing import Final
from urllib.parse import SplitResult, urlsplit

from msgspec import field

from loom.ai.abc import AgentEnginePlugin
from loom.ai.errors import AgentCompilationError, AgentCompilationIssue, AgentErrorCode
from loom.ai.event import AiEvent, AiKey, PlaintextHost
from loom.ai.inference import OUTPUT_MODES, InferenceTarget
from loom.ai.pricing import ModelPrice
from loom.ai.registry import ENGINE_ENTRY_POINT_GROUP, engine_plugin_from
from loom.ai.remote_auth import is_strategy_registered, registered_strategy_names
from loom.core.config.keys import ConfigSection
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Dsn, RedactedMap, Secret
from loom.core.plugins.entrypoints import (
    DuplicateEntryPointError,
    EntryPointNotFoundError,
    InstalledEntryPoints,
)

_REFERENCE_PATTERN = re.compile(r"^[A-Za-z0-9_/.:@=+-]+$")

_SECRET_MATERIAL_PREFIXES = ("AKIA", "sk-", "ghp_")

_URL_USERINFO_RE = re.compile(r"://[^/]*@")

_MCP_TRANSPORTS: tuple[str, ...] = ("http", "stdio")

_ENV_NAME_PATTERN = re.compile(r"^[A-Za-z_]\w*$", re.ASCII)

_STDIO_CREDENTIALS_REASON = (
    "'headers_ref' and 'auth' do not apply to transport 'stdio': the server runs "
    "as a subprocess of this worker, in the same container, with the identity, "
    "filesystem, network and instance credentials of the process itself; there "
    "is no connection to authenticate"
)

_AUTH_KIND_KEY = "kind"

_REMOTE_CLIENTS_MODES: tuple[str, ...] = ("required", "optional")
_TRANSPORT_FIELD: Final = "transport"

_TIMEOUT_MS_MIN = 1
_TIMEOUT_MS_MAX = 600000

_REQUIRED_SETTINGS_BY_PROVIDER: Mapping[str, tuple[str, ...]] = MappingProxyType(
    {
        "bedrock": ("region",),
        "gateway": ("endpoint",),
    }
)


def _has_reference_shape(value: str) -> bool:
    """Report whether ``value`` has the structure of a single opaque token.

    Fail-closed: the value must match the conservative reference allowlist
    (which excludes spaces, newlines, quotes and ``{``, and therefore JSON
    blobs, ``BEGIN PRIVATE KEY`` blocks and unresolved interpolations) and must
    not be a URL carrying userinfo.
    """
    if _REFERENCE_PATTERN.fullmatch(value) is None:
        return False
    return _URL_USERINFO_RE.search(value) is None


def _is_credentials_reference(value: str) -> bool:
    """Report whether ``value`` looks like a secret reference, not a secret.

    Fail-closed heuristic: the value must have the shape of a
    reference and must not match known literal-secret prefixes.
    """
    return _has_reference_shape(value) and not value.startswith(_SECRET_MATERIAL_PREFIXES)


_logger = logging.getLogger(__name__)


_PRIVATE_SUFFIXES = (".internal", ".local", ".localdomain", ".lan", ".home.arpa")
"""DNS suffixes that never resolve on the public internet (RFC 6762, RFC 8375, ICANN's
reserved ``.internal``): a name under them can only be a private network's."""


class _RemoteUrl:
    """A remote address and loom's rule for it: ``https``, or plaintext only where no one
    can listen.

    Plaintext ``http`` is admitted to a loopback host always (the traffic cannot leave the
    machine, and TLS to a developer's own server buys nothing) and to a private host when
    the configuration opts in with ``allow_private_plaintext``. Every other ``http`` URL is
    refused. Both exceptions are deliberate, so neither is silent: ``warn_plaintext``
    announces them at start-up. Whatever the scheme, the URL must declare a host and carry
    no userinfo and no query string.

    The URL is judged once, when built: ``fault`` is the verdict, ``warn_plaintext`` names
    why a plaintext URL was let through.
    """

    def __init__(self, url: Dsn | str, *, private_plaintext: bool = False) -> None:
        """Judge *url*; *private_plaintext* is the server's ``allow_private_plaintext``."""
        self._url = url.reveal() if isinstance(url, Dsn) else url
        self._plaintext_host: PlaintextHost | None = None
        self.fault: str | None = self._judge(self._url, private_plaintext)
        """Why the URL is unsafe, or ``None`` when it is acceptable."""

    def issues(self, component: str, invalid: AgentErrorCode) -> list[AgentCompilationIssue]:
        """Collect the fault of this URL as *invalid*, redacted so it cannot leak a secret.

        The *invalid* code takes ``component, url, reason``. Pure: an accepted
        plaintext URL is announced by :meth:`warn_plaintext`.
        """
        if self.fault is None:
            return []
        return [invalid.issue(component=component, url=_redact_url(self._url), reason=self.fault)]

    def warn_plaintext(self, component: str) -> None:
        """Announce an accepted plaintext URL and why it was let through; nothing otherwise.

        Args:
            component: Configuration path the URL came from.
        """
        if self.fault is None and self._plaintext_host is not None:
            _logger.warning(
                AiEvent.REMOTE_PLAINTEXT_ACCEPTED,
                extra={AiKey.CONFIG_PATH: component, AiKey.PLAINTEXT_HOST: self._plaintext_host},
            )

    def _judge(self, url: str, private_plaintext: bool) -> str | None:
        try:
            parts: SplitResult = urlsplit(url)
        except ValueError:
            return "the URL is malformed"
        if parts.scheme == "http":
            if _is_loopback(parts.hostname):
                self._plaintext_host = PlaintextHost.LOOPBACK
            elif not private_plaintext:
                return "the scheme must be https"
            elif _is_private(parts.hostname):
                self._plaintext_host = PlaintextHost.PRIVATE
            else:
                return "allow_private_plaintext admits only a private host"
        elif parts.scheme != "https":
            return "the scheme must be https"
        if not parts.hostname:
            return "the URL declares no host"
        if parts.username is not None or parts.password is not None:
            return "the URL carries credentials in its userinfo"
        if parts.query:
            return "the URL carries a query string, which may embed credentials"
        return None


def _is_loopback(hostname: str | None) -> bool:
    """``localhost`` or an address in a loopback range."""
    if hostname is None:
        return False
    if hostname == "localhost":
        return True
    try:
        return ip_address(hostname).is_loopback
    except ValueError:
        return False


def _is_private(hostname: str | None) -> bool:
    """A private address (loopback and link-local included) or a name public DNS never
    answers. ``urlsplit`` already lowercases the host and drops IPv6 brackets."""
    if hostname is None:
        return False
    host = hostname.rstrip(".")
    if host.endswith(_PRIVATE_SUFFIXES):
        return True
    try:
        return ip_address(host).is_private
    except ValueError:
        return False


def _transport_issue(component: str, reason: str) -> AgentCompilationIssue:
    """The ``MCP_TRANSPORT_INVALID`` issue of *component*, naming *reason*."""
    return AgentErrorCode.MCP_TRANSPORT_INVALID.issue(
        component=component, field=_TRANSPORT_FIELD, reason=reason
    )


def _redact_url(url: str) -> str:
    """Strip userinfo and query so an invalid-URL message cannot leak a secret."""
    return _URL_USERINFO_RE.sub("://***@", url).split("?", 1)[0]


@dataclass(frozen=True, slots=True)
class _EndpointCredentials:
    """How loom authenticates to one remote endpoint: ``headers_ref`` or an ``auth`` block.

    MCP servers and A2A agents declare the same pair and resolve it through
    the same registry, so they are judged by the same rules.
    """

    headers_ref: Secret[str] | str | None
    auth: Mapping[str, object] | None

    def issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the issues of the pair.

        Two credentials on one connection are ambiguous, so ``headers_ref`` and
        ``auth`` are refused together; every setting is held to the same
        fail-closed reference test, so no literal secret reaches loom by the
        back door; and an unregistered strategy is refused here rather than at
        the first message in production.
        """
        issues = self._headers_ref_issues(component)
        if self.auth is None:
            return issues
        if self.headers_ref is not None:
            return [*issues, AgentErrorCode.MCP_AUTH_CONFLICT.issue(component=component)]
        issues.extend(
            AgentErrorCode.MCP_CREDENTIALS_INLINE.issue(component=component, field=f"auth.{key}")
            for key, value in self.auth.items()
            if key != _AUTH_KIND_KEY
            and not (isinstance(value, str) and _is_credentials_reference(value))
        )
        raw_kind = self.auth.get(_AUTH_KIND_KEY, "")
        kind = raw_kind if isinstance(raw_kind, str) else ""
        if not is_strategy_registered(kind):
            issues.append(
                AgentErrorCode.MCP_AUTH_STRATEGY_UNKNOWN.issue(
                    component=component, kind=kind, available=registered_strategy_names()
                )
            )
        return issues

    def _headers_ref_issues(self, component: str) -> list[AgentCompilationIssue]:
        if self.headers_ref is None:
            return []
        text = (
            self.headers_ref.reveal() if isinstance(self.headers_ref, Secret) else self.headers_ref
        )
        if _is_credentials_reference(text):
            return []
        return [
            AgentErrorCode.MCP_CREDENTIALS_INLINE.issue(component=component, field="headers_ref")
        ]


class McpServerConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """One named MCP server (``ai.mcp_servers.<name>``).

    Artifacts name a server; this is where the server lives.  Keeping the
    transport, the address or command, the credential reference and the
    deadline here is what lets the same artifact move between environments
    unchanged.

    Attributes:
        transport: ``http`` for a remote endpoint, ``stdio`` for a subprocess
            of this worker.  Each transport accepts its own fields and refuses
            the other's.
        url: ``https://`` server URL, free of userinfo and query string.
            Required under ``http``; refused under ``stdio``.
        allow_private_plaintext: Admit an ``http://`` URL whose host only a
            private network reaches: a private or link-local address, or a name
            under ``.internal``, ``.local``, ``.localdomain``, ``.lan`` or
            ``.home.arpa``. For a server behind an internal load balancer
            without TLS; any public host is still refused, and start-up warns.
        headers_ref: Reference to headers resolved by the secrets resolver.
            Never a literal secret.  The resolved payload must be a single
            ``Name=value`` header pair, a shape checked at start-up rather than
            here; a bearer token belongs in ``auth: {kind: bearer}``.
            Mutually exclusive with ``auth``.
        auth: Named authentication strategy and its settings, flattened:
            ``kind`` selects an entry point registered in ``loom.ai.remote_auth``
            and every other key is passed to it as a keyword argument.
            Mutually exclusive with ``headers_ref``.
        timeout_ms: Deadline of a single call to this server.
        command: Executable that speaks MCP over its stdin/stdout.  Required
            under ``stdio``; refused under ``http``.
        args: Arguments passed to ``command``.
        env: Environment variables handed to the subprocess, on top of the
            SDK's safe default subset; the worker's own environment is not
            inherited.  Values arrive already resolved by the secrets
            resolver, so they must have the shape of a single token.
    """

    transport: str = "http"
    url: Dsn | None = None
    headers_ref: Secret[str] | None = None
    auth: RedactedMap | None = None
    timeout_ms: int = 20000
    command: str | None = None
    args: tuple[str, ...] = ()
    env: RedactedMap | None = None
    allow_private_plaintext: bool = False

    def issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the issues of this server, declared at *component*."""
        issues = self._transport_issues(component)
        if not _TIMEOUT_MS_MIN <= self.timeout_ms <= _TIMEOUT_MS_MAX:
            issues.append(
                AgentErrorCode.POLICY_OUT_OF_RANGE.issue(
                    component=component,
                    policy="timeout_ms",
                    value=self.timeout_ms,
                    minimum=_TIMEOUT_MS_MIN,
                    maximum=_TIMEOUT_MS_MAX,
                )
            )
        return issues

    def _transport_issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the fields of this server that its ``transport`` does not accept."""
        if self.transport not in _MCP_TRANSPORTS:
            accepted = ", ".join(_MCP_TRANSPORTS)
            reason = f"transport '{self.transport}' is not supported; accepted: {accepted}"
            return [_transport_issue(component, reason)]
        if self.transport == "stdio":
            return self._stdio_issues(component)
        return self._http_issues(component)

    def _http_issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the coherence, URL and credential issues of a ``transport: http`` server."""
        issues: list[AgentCompilationIssue] = []
        if self.url is None:
            issues.append(_transport_issue(component, "transport 'http' requires 'url'"))
        declared = (
            ("command", self.command is not None),
            ("args", bool(self.args)),
            ("env", self.env is not None),
        )
        stdio_only = ", ".join(f"'{name}'" for name, present in declared if present)
        if stdio_only:
            issues.append(
                _transport_issue(component, f"{stdio_only} do not apply to transport 'http'")
            )
        if self.url is not None:
            remote = _RemoteUrl(self.url, private_plaintext=self.allow_private_plaintext)
            issues.extend(remote.issues(component, AgentErrorCode.MCP_URL_INVALID))
            remote.warn_plaintext(component)
        issues.extend(_EndpointCredentials(self.headers_ref, self.auth).issues(component))
        return issues

    def _stdio_issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the coherence and environment issues of a ``transport: stdio`` server."""
        issues: list[AgentCompilationIssue] = []
        if not self.command:
            issues.append(
                _transport_issue(component, "transport 'stdio' requires a non-empty 'command'")
            )
        if self.url is not None:
            issues.append(_transport_issue(component, "'url' only applies to transport 'http'"))
        if self.allow_private_plaintext:
            issues.append(
                _transport_issue(
                    component, "'allow_private_plaintext' only applies to transport 'http'"
                )
            )
        if self.headers_ref is not None or self.auth is not None:
            issues.append(_transport_issue(component, _STDIO_CREDENTIALS_REASON))
        issues.extend(self._env_issues(component))
        return issues

    def _env_issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the issues of the subprocess ``env`` block: valid names, single-token values."""
        if self.env is None:
            return []
        issues: list[AgentCompilationIssue] = []
        for name, value in self.env.items():
            if _ENV_NAME_PATTERN.fullmatch(name) is None:
                issues.append(
                    AgentErrorCode.MCP_TRANSPORT_INVALID.issue(
                        component=component,
                        field=f"env.{name}",
                        reason=f"'{name}' is not a valid environment variable name",
                    )
                )
            if not isinstance(value, str) or not _has_reference_shape(value):
                issues.append(
                    AgentErrorCode.MCP_CREDENTIALS_INLINE.issue(
                        component=component, field=f"env.{name}"
                    )
                )
        return issues


class A2AAgentConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """One named remote A2A agent (``ai.a2a_agents.<name>``).

    The credential is declared exactly as an MCP server declares it, and for
    the same reason: the artifact names the agent, the deployment says how to
    authenticate to it.

    Attributes:
        url: ``https://`` agent URL, free of userinfo and query string.
        headers_ref: Reference to headers resolved by the secrets resolver.
            Never a literal secret.  The resolved payload must be a single
            ``Name=value`` header pair, a shape checked at start-up rather than
            here; a bearer token belongs in ``auth: {kind: bearer}``.
            Mutually exclusive with ``auth``.
        auth: Named authentication strategy and its settings, flattened:
            ``kind`` selects an entry point registered in ``loom.ai.remote_auth``
            and every other key is passed to it as a keyword argument.
            Mutually exclusive with ``headers_ref``.
    """

    url: Dsn
    headers_ref: Secret[str] | None = None
    auth: RedactedMap | None = None

    def issues(self, component: str) -> list[AgentCompilationIssue]:
        """Collect the URL and credential issues of this agent, declared at *component*.

        An accepted plaintext URL is announced as it is judged.
        """
        remote = _RemoteUrl(self.url)
        remote.warn_plaintext(component)
        return [
            *remote.issues(component, AgentErrorCode.A2A_URL_INVALID),
            *_EndpointCredentials(self.headers_ref, self.auth).issues(component),
        ]


class AgentEndpointConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """Per-agent HTTP exposure opt-in.

    An agent absent from ``ai.endpoints`` is never mounted; presence requires
    naming the authentication explicitly — there is no default.

    Attributes:
        enabled: Whether to mount the agent's HTTP endpoints.
        auth: Named authentication the mount requires.  Mandatory.
        allow_anonymous: Whether an empty-subject identity is accepted for
            this agent.
    """

    enabled: bool
    auth: str
    allow_anonymous: bool = False

    @property
    def is_active(self) -> bool:
        """Whether the opt-in is in force: ``enabled`` and a named ``auth``."""
        return self.enabled and bool(self.auth.strip())


class A2AConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """A2A exposure settings.

    Attributes:
        base_url: Public URL the agent card advertises.
        expose: Agent names to publish.  Must be non-empty: empty means none,
            never all.

    Raises:
        AgentCompilationError: With :data:`~loom.ai.errors.AgentErrorCode.A2A_EXPOSE_EMPTY`
            when ``expose`` names no agent.
    """

    base_url: Dsn
    expose: tuple[str, ...]

    def __post_init__(self) -> None:
        if not self.expose:
            raise AgentCompilationError([AgentErrorCode.A2A_EXPOSE_EMPTY.issue()])
        address = self.base_url.reveal()
        remote = _RemoteUrl(address)
        if remote.fault is not None:
            raise AgentCompilationError(
                [
                    AgentErrorCode.A2A_BASE_URL_INVALID.issue(
                        url=_redact_url(address), reason=remote.fault
                    )
                ]
            )
        remote.warn_plaintext("ai.a2a.base_url")


class AiConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    """Deployment configuration of the AI pillar (``ai:`` section).

    Attributes:
        engine: Entry-point name in group ``loom.ai.engines``.
        specs: Glob patterns of agent artifacts, relative to the app root.
            Mutually exclusive with ``app.agents``: exactly
            one of the two declares the artifacts of an application, and
            declaring both is a compilation error.
        models: Model-role bindings; must contain every role an agent declares.
        prices: Prices keyed by vendor model id (``InferenceTarget.model``).
            A plan bound to a listed model is priced with these rates rather
            than the engine's own, which is what keeps ``policies.max_usd``
            enforceable for a model the engine cannot price. A key no
            binding of ``models`` names is logged as a warning.
        skills_root: Filesystem root bare skill library names resolve against.
        mcp_servers: Named remote MCP servers artifacts refer to by name.
        a2a_agents: Named remote A2A agents artifacts refer to by name.
        a2a: A2A exposure; absent means no card and no A2A endpoints.
        endpoints: Per-agent HTTP opt-in.
        startup_timeout_ms: Total budget of start-up: opening every live
            client concurrently and validating the declared tool filters
            share one deadline, whatever the number of servers.
        remote_clients: Start-up tolerance for the MCP servers and A2A agents
            the deployment connects to, ``required`` (the default) or
            ``optional``.  Under ``optional`` a client that fails to *connect*
            is logged and dropped instead of aborting start-up, so an
            application can boot with no network.  It tolerates nothing else:
            a missing client factory is a wiring bug and stays fatal, a server
            that did open and whose tool listing times out still fails
            start-up, and no client becomes lazy — one that never opened is
            not reconnected later.
        max_concurrent_runs: Per-worker run limit; below 1 the
            config fails with ``MAX_CONCURRENT_RUNS_INVALID``.
        max_prompt_bytes: Enforced while reading the request body, against
            the ``prompt`` field alone.
        max_state_bytes: Enforced while reading the request body, against the
            raw ``state`` bytes alone and before they are decoded — measuring
            the wire size is what keeps the check cheap. Joins
            ``max_prompt_bytes`` in the body's own cap; a caller's
            ``state`` over this limit is refused with a ``413`` naming
            ``state``, independently of the prompt's own cap.
        health_cache_ttl_ms: Refresh period of the health probe.
        max_agent_depth: Longest chain of nested agent runs one task may
            open, counting the top-level run itself. A use case reaches a
            named agent through an ``Agent()`` marker parameter, and that
            handle's ``run`` counts as one more entry in the same chain the
            run that reached the use case already opened. Defaults to ``1``,
            under which the top-level run alone already consumes the whole
            budget: an output hook, or any other use case an agent's run
            invokes, that itself declares an ``Agent()`` marker finds no
            depth left, and the whole class of agent-calls-agent cycles is
            unreachable without deliberately raising this value.

    Raises:
        AgentCompilationError: Aggregating one issue per invalid model binding
            (incomplete provider settings, literal secret in
            ``credentials_ref``), per unsafe remote server or agent (bad URL,
            inline credentials, out-of-range timeout), per endpoint without
            a named ``auth``, for an unknown ``remote_clients`` mode, and for
            a ``max_agent_depth`` below 1 — which would refuse every run,
            including the top-level one.
    """

    engine: str
    models: dict[str, InferenceTarget]
    specs: tuple[str, ...] = ()
    prices: dict[str, ModelPrice] = field(default_factory=dict)
    skills_root: str | None = None
    mcp_servers: dict[str, McpServerConfig] = field(default_factory=dict)
    a2a_agents: dict[str, A2AAgentConfig] = field(default_factory=dict)
    a2a: A2AConfig | None = None
    endpoints: dict[str, AgentEndpointConfig] = field(default_factory=dict)
    startup_timeout_ms: int = 10000
    remote_clients: str = "required"
    max_concurrent_runs: int = 8
    max_prompt_bytes: int = 65536
    max_state_bytes: int = 65536
    health_cache_ttl_ms: int = 5000
    max_agent_depth: int = 1

    def endpoint_keys(self) -> Iterator[str]:
        """Yield the configuration keys that would serve an agent over HTTP or A2A."""
        for name, endpoint in self.endpoints.items():
            if endpoint.enabled:
                yield f"{ConfigSection.AI}.endpoints.{name}.enabled"
        if self.a2a is not None:
            yield f"{ConfigSection.AI}.a2a.expose"

    def resolve_engine_plugin(self, *, installed: InstalledEntryPoints) -> AgentEnginePlugin:
        """Resolve the engine plugin ``ai.engine`` names from *installed*.

        Loads the entry point in group ``loom.ai.engines`` with duplicates
        rejected, instantiates it when it targets a class, and verifies the
        ``LOOM_AI_ENGINE_API`` handshake via ``getattr`` on the resulting
        object, so an engine declaring its version in ``__init__`` is accepted.

        Args:
            installed: The entry points of the root that composes the application.

        Returns:
            The plugin instance, handshake verified.

        Raises:
            AgentCompilationError: With ``ENGINE_NOT_FOUND`` (listing the
                installed engines), ``ENGINE_DUPLICATE`` (listing every claiming
                distribution) or ``ENGINE_API_MISMATCH`` (missing or unsupported
                handshake version).
        """
        try:
            loaded = installed.load(ENGINE_ENTRY_POINT_GROUP, self.engine, on_duplicate="error")
        except DuplicateEntryPointError as exc:
            duplicate = AgentErrorCode.ENGINE_DUPLICATE.issue(
                component=self.engine, distributions=exc.distributions
            )
            raise AgentCompilationError([duplicate]) from exc
        except EntryPointNotFoundError as exc:
            not_found = AgentErrorCode.ENGINE_NOT_FOUND.issue(
                component=self.engine, available=exc.available
            )
            raise AgentCompilationError([not_found]) from exc
        return engine_plugin_from(self.engine, loaded)

    def __post_init__(self) -> None:
        issues = self._model_issues()
        for name, server in self.mcp_servers.items():
            issues.extend(server.issues(f"ai.mcp_servers.{name}"))
        for name, agent in self.a2a_agents.items():
            issues.extend(agent.issues(f"ai.a2a_agents.{name}"))
        for name, endpoint in self.endpoints.items():
            if not endpoint.auth.strip():
                issues.append(AgentErrorCode.ENDPOINT_AUTH_MISSING.issue(component=name))
        if self.remote_clients not in _REMOTE_CLIENTS_MODES:
            accepted = [f"'{mode}'" for mode in _REMOTE_CLIENTS_MODES]
            issues.append(
                AgentErrorCode.REMOTE_CLIENTS_UNKNOWN.issue(
                    value=self.remote_clients, valid=accepted
                )
            )
        if self.max_agent_depth < 1:
            issues.append(AgentErrorCode.MAX_AGENT_DEPTH_INVALID.issue(value=self.max_agent_depth))
        if self.max_concurrent_runs < 1:
            issues.append(
                AgentErrorCode.MAX_CONCURRENT_RUNS_INVALID.issue(value=self.max_concurrent_runs)
            )
        if issues:
            raise AgentCompilationError(issues)
        self._warn_unused_prices()

    def _model_issues(self) -> list[AgentCompilationIssue]:
        """Collect the issues of every ``ai.models.<role>`` binding."""
        issues: list[AgentCompilationIssue] = []
        for role, target in self.models.items():
            for setting in _REQUIRED_SETTINGS_BY_PROVIDER.get(target.provider, ()):
                if not getattr(target, setting):
                    issues.append(
                        AgentErrorCode.INFERENCE_TARGET_INCOMPLETE.issue(role=role, setting=setting)
                    )
            if target.output_mode is not None and target.output_mode not in OUTPUT_MODES:
                issues.append(
                    AgentErrorCode.OUTPUT_MODE_UNKNOWN.issue(
                        role=role, value=target.output_mode, valid=OUTPUT_MODES
                    )
                )
            ref = target.credentials_ref
            if ref is not None and not _is_credentials_reference(ref):
                issues.append(
                    AgentErrorCode.MCP_CREDENTIALS_INLINE.issue(
                        component=f"model role '{role}'", field="credentials_ref"
                    )
                )
        return issues

    def _warn_unused_prices(self) -> None:
        bound = {target.model for target in self.models.values()}
        for model in sorted(self.prices.keys() - bound):
            _logger.warning(AiEvent.PRICE_MODEL_UNUSED, extra={AiKey.MODEL: model})

    def artifact_specs(self, agents: tuple[str, ...], *, mcp_declared: bool) -> tuple[str, ...]:
        """Return artifact patterns from ``ai.specs`` or ``app.agents``.

        Args:
            agents: Glob patterns from ``app.agents``.
            mcp_declared: Whether a root reaches an ``Mcp()`` declaration; then
                no artifact at all is accepted.

        Returns:
            The glob patterns of whichever source declares artifacts.

        Raises:
            AgentCompilationError: When both sources declare artifacts, or
                neither does and no ``Mcp()`` declaration is reached.
        """
        if self.specs and agents:
            raise AgentCompilationError([AgentErrorCode.AGENT_SPECS_CONFLICT.issue()])
        if not self.specs and not agents and not mcp_declared:
            raise AgentCompilationError([AgentErrorCode.AGENT_SPECS_MISSING.issue()])
        return self.specs or agents

    def active_endpoint(self, name: str) -> AgentEndpointConfig | None:
        """Return the HTTP opt-in of agent *name* only when it is in force.

        Args:
            name: Agent name.

        Returns:
            The agent's stanza if :attr:`AgentEndpointConfig.is_active`, or ``None``.
        """
        endpoint = self.endpoints.get(name)
        return endpoint if endpoint is not None and endpoint.is_active else None

    def is_anonymous_allowed(self, name: str) -> bool:
        """Whether agent *name* serves callers without credentials, over HTTP and A2A.

        Only an HTTP stanza in force that sets ``allow_anonymous`` opens it;
        an unknown agent never is, so a probe cannot enumerate agents.
        """
        endpoint = self.active_endpoint(name)
        return endpoint is not None and endpoint.allow_anonymous
