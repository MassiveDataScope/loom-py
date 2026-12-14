"""Phase A on a real Lambda adapter: an ``http`` function and a ``jobs`` SQS batch (T06).

A use case reaches an MCP server through an ``Mcp()`` marker, or through an
``Agent()`` marker whose agent a scripted model drives; both go through the
connection's one process session. The server is a real streamable-HTTP FastMCP
server on a local port behind a TCP proxy the test controls
(:mod:`tests.integration.ai.freeze.server`). A Lambda freeze is simulated by
moving the wall clock the connection pool reads -- and nothing else -- forward;
the proxy plays the server that closed the frozen function's idle connection.

The ``http`` function is driven with API Gateway events through
:class:`~loom.testing.LambdaTestClient`; the ``jobs`` function with SQS batches.
The handshake era is chosen by the server (see the server module): the client
is loom's, unmodified.
"""

from __future__ import annotations

import contextlib
import json
import time
from collections import Counter
from collections.abc import AsyncIterator, Callable, Generator, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

import pytest

from tests.helpers.agent_entry_points import installed_with_engine
from tests.helpers.aws_island import FakeAwsIsland

# fastmcp lives in the optional 'mcp-tests' group; skip before anything that imports it
# (the pool module, the server module), so a lane without the group collects no error.
pytest.importorskip("fastmcp", reason="fastmcp is not installed: uv sync --group mcp-tests")

import httpx2  # noqa: E402
import jwt  # noqa: E402
import msgspec  # noqa: E402
import yaml  # noqa: E402
from mcp.client import streamable_http  # noqa: E402
from pydantic_ai.messages import (  # noqa: E402
    ModelMessage,
    ModelResponse,
    RetryPromptPart,
    ToolCallPart,
    ToolReturnPart,
    UserPromptPart,
)
from pydantic_ai.models.function import (  # noqa: E402
    AgentInfo,
    DeltaToolCall,
    DeltaToolCalls,
    FunctionModel,
)

from loom.ai import remote_auth  # noqa: E402
from loom.ai.engines.pydantic_ai import PydanticAIEnginePlugin, _mcp  # noqa: E402
from loom.ai.engines.pydantic_ai import _transport as _transport  # noqa: E402
from loom.ai.engines.pydantic_ai._transport import EvictableTransport  # noqa: E402
from loom.ai.errors import AgentRunErrorCode  # noqa: E402
from loom.composition import create_app  # noqa: E402
from loom.core.identity import Identity  # noqa: E402
from loom.core.identity.wire import Delegation  # noqa: E402
from loom.core.job.envelope import JobEnvelope  # noqa: E402
from loom.core.job.job import Job  # noqa: E402
from loom.serverless.aws.lambda_ import LambdaHandler, LambdaRuntime  # noqa: E402
from loom.testing import LambdaEvent, LambdaTestClient, make  # noqa: E402
from tests.helpers.lambda_jobs import jobs_queue, jobs_trigger
from tests.helpers.package_writer import EntryPointInstaller  # noqa: E402
from tests.integration.ai.freeze.server import Era, LiveMcpServer, serving  # noqa: E402
from tests.integration.ai.freeze.t06_app.clerk_jobs import AskClerkJob  # noqa: E402
from tests.integration.ai.freeze.t06_app.shared import (  # noqa: E402
    AGENT,
    GAP_TAKEN,
    RAISED,
    SERVER,
    TOOLS,
)
from tests.integration.ai.freeze.t06_app.tool_jobs import CallToolJob, CallTwiceJob  # noqa: E402

# Not marked 'integration': that marker means a real external service, and this needs
# only loopback sockets, so it runs in the fast lane, which installs 'mcp-tests'.
pytestmark = [
    pytest.mark.timeout(60),
    pytest.mark.filterwarnings("ignore:Celery config section is missing"),
    pytest.mark.filterwarnings("ignore:app.job_service is not set"),
]

Trigger = Literal["http", "jobs"]
Path_ = Literal["marker", "agent"]

_APP = "tests.integration.ai.freeze.t06_app"
_PACKAGES: dict[tuple[Trigger, bool], list[str]] = {
    ("http", False): [f"{_APP}.tools"],
    ("http", True): [f"{_APP}.tools", f"{_APP}.clerk"],
    ("jobs", False): [f"{_APP}.tool_jobs"],
    ("jobs", True): [f"{_APP}.tool_jobs", f"{_APP}.clerk_jobs"],
}
_TOKEN_KIND = "t06-fetched-token"
_HANDSHAKE = ("server/discover", "initialize", "notifications/initialized", "tools/list")
_SECRET = "t06-lambda-suite-secret-of-at-least-32-bytes"
_AUDIENCE = "loom-t06"
_BEARER = {
    "authorization": "Bearer "
    + jwt.encode(
        {"sub": "tester", "aud": _AUDIENCE, "exp": int(time.time()) + 3600},
        _SECRET,
        algorithm="HS256",
    )
}
_CALLER = Delegation(Identity(subject="tester"), None).encoded()
_SETTLE_S = 5.0
_DEFERRED_RECONNECT_MS = 600_000
_POST_CONNECTS: dict[str, Callable[[int], int]] = {
    "modern": lambda posts: 0,
    "legacy": lambda posts: posts,
}
"""TCP connects *posts* tool calls open after Init, per era (measured, fastmcp 4.1.6 / mcp 2.3.0).

In the handshake era a ``POST`` is answered with an event stream, and the mcp
client closes that connection once it read the response (it closes first, the
server second, at the proxy), so every call opens a connection of its own: there
is no warm connection to keep, and none to go stale. The modern era answers
with plain JSON and keeps the one connection Init opened.
"""

_TRIGGERS = pytest.mark.parametrize("trigger", ["http", "jobs"])
_ERAS = pytest.mark.parametrize("era", ["modern", "legacy"])
_PATHS = pytest.mark.parametrize("path", ["marker", "agent"])


# ---------------------------------------------------------------------------
# The application: each marker, from a use case (http) and from a job (SQS)
# ---------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# The model, the credential, the clock
# ---------------------------------------------------------------------------


@dataclass
class _Model:
    """Calls the tool the prompt names once, then answers with what came back.

    Attributes:
        requests: Model requests made, over every run.
        retries: ``ModelRetry`` prompts the model was handed.
    """

    requests: int = 0
    retries: int = 0

    def model(self, target: object) -> FunctionModel:
        del target
        return FunctionModel(self._respond, stream_function=self._stream)

    def _next(self, messages: list[ModelMessage], info: AgentInfo) -> tuple[str, str]:
        self.requests += 1
        last = messages[-1].parts
        self.retries += sum(isinstance(part, RetryPromptPart) for part in last)
        returned = [part for part in last if isinstance(part, ToolReturnPart)]
        if returned:
            answer = msgspec.json.encode({"answer": returned[0].model_response_str()})
            return info.output_tools[0].name, answer.decode()
        prompt = next(part for part in messages[0].parts if isinstance(part, UserPromptPart))
        return str(prompt.content), json.dumps({"text": "agent"})

    def _respond(self, messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        name, arguments = self._next(messages, info)
        return ModelResponse(parts=[ToolCallPart(tool_name=name, args=arguments)])

    async def _stream(
        self, messages: list[ModelMessage], info: AgentInfo
    ) -> AsyncIterator[DeltaToolCalls]:
        name, arguments = self._next(messages, info)
        yield {0: DeltaToolCall(name=name, json_args=arguments, tool_call_id=f"c{self.requests}")}


class FetchedToken(httpx2.Auth):
    """A credential fetched on its first request, then presented on every request.

    Stands in for a token exchange; :attr:`fetches` counts the exchanges.
    """

    fetches = 0

    def __init__(self) -> None:
        self._token: str | None = None

    def auth_flow(self, request: httpx2.Request) -> Generator[httpx2.Request, httpx2.Response]:
        if self._token is None:
            type(self).fetches += 1
            self._token = f"token-{type(self).fetches}"
        request.headers["Authorization"] = f"Bearer {self._token}"
        yield request


class _WallClock:
    """Stands in for the pool's ``time`` module: a wall clock a test moves, no ``monotonic``."""

    def __init__(self) -> None:
        self.now = 1_000_000.0

    def time(self) -> float:
        return self.now


# ---------------------------------------------------------------------------
# The world: a server, a Lambda function over it, and what to count
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Mark:
    log: int
    connects: int
    builds: int
    drops: int
    model: int
    runs: Counter[str]


@dataclass
class _World:
    """A live server, one Lambda function over it, and every counter the tests read.

    Counts are read relative to :meth:`mark`, taken once Init is done.
    """

    server: LiveMcpServer
    handler: LambdaHandler
    model: _Model
    clock: _WallClock
    builds: list[object]
    drops: list[EvictableTransport]
    trigger: Trigger
    _mark: _Mark | None = None
    _ids: Iterator[int] = field(default_factory=lambda: iter(range(1, 1_000)))

    def call(self, tool: str = "echo") -> bool:
        """One invocation calling *tool* through the ``Mcp()`` marker; whether it succeeded."""
        return self._invoke("call", CallToolJob, {"tool": tool, "text": "marker"})

    def ask(self, tool: str = "echo") -> bool:
        """One invocation running the agent, whose model calls *tool*; whether it succeeded."""
        return self._invoke("ask", AskClerkJob, {"tool": tool})

    def by(self, path: Path_, tool: str = "echo") -> bool:
        """One invocation calling *tool* through *path*; whether it succeeded."""
        return self.call(tool) if path == "marker" else self.ask(tool)

    def twice(self) -> bool:
        """One invocation making two concurrent ``echo`` calls; whether it succeeded."""
        return self._invoke("twice", CallTwiceJob, {})

    def echo_during_slow(self) -> bool:
        """One ``http`` invocation calling ``echo`` while its ``slow`` call is in flight."""
        return self._invoke("inflight", CallTwiceJob, {})

    def freeze(self, seconds: float) -> None:
        """Advance the wall clock the pool reads, as a thawed Lambda sees it."""
        self.clock.now += seconds

    def mark(self) -> None:
        """Count from here on, once the legacy era's event stream is open."""
        if self.server.era == "legacy":
            self.settle(streams=1)
        self._mark = _Mark(
            len(self.server.log),
            self.server.connects,
            len(self.builds),
            len(self.drops),
            self.model.requests,
            Counter(self.server.runs),
        )

    def settle(self, *, streams: int) -> None:
        """Wait until the server logged *streams* GET event streams in all (legacy era).

        The client sends a GET while the function's loop runs, in Init or an
        invocation; this only waits for the server's thread to log it.
        """
        self._wait(lambda: self.streams() >= streams, f"{streams} GET streams")

    def settle_stream(self, session: str | None) -> None:
        """Wait until the server logged a GET event stream of *session*."""
        self._wait(lambda: self.streams_of(session) > 0, f"a GET stream of session {session}")

    def _wait(self, logged: Callable[[], bool], what: str) -> None:
        deadline = time.monotonic() + _SETTLE_S
        while not logged():
            assert time.monotonic() < deadline, f"the server never logged {what}"
            time.sleep(0.01)

    def streams(self) -> int:
        """GET event streams the client opened in all."""
        return sum(request.verb == "GET" for request in self.server.log)

    def streams_of(self, session: str | None) -> int:
        """GET event streams of *session* the client opened since the mark."""
        return sum(
            request.verb == "GET" and request.session == session
            for request in self.server.log[self.since.log :]
        )

    def sessions(self, method: str) -> list[str | None]:
        """The session each request of *method* since the mark carried, in order."""
        since = self.server.log[self.since.log :]
        return [request.session for request in since if request.method == method]

    def silent_connects(self) -> int:
        """TCP connects since the mark that carried no request."""
        return self.server.silent_connects(self.since.connects)

    @property
    def since(self) -> _Mark:
        assert self._mark is not None
        return self._mark

    def methods(self) -> list[str]:
        """The JSON-RPC methods sent since the mark, in order."""
        return [request.method for request in self.server.log[self.since.log :] if request.method]

    def count(self, *methods: str) -> int:
        return sum(method in methods for method in self.methods())

    def connections(self) -> set[int]:
        """The TCP connections the ``POST`` requests since the mark came on."""
        return {
            request.connection
            for request in self.server.log[self.since.log :]
            if request.verb == "POST"
        }

    def connects(self) -> int:
        return self.server.connects - self.since.connects

    def rebuilds(self) -> int:
        return len(self.builds) - self.since.builds

    def evictions(self) -> int:
        return len(self.drops) - self.since.drops

    def runs(self) -> Counter[str]:
        """How often each tool ran since the mark."""
        return self.server.runs - self.since.runs

    def model_requests(self) -> int:
        return self.model.requests - self.since.model

    def _invoke(self, route: str, job: type[Job[None]], params: dict[str, Any]) -> bool:
        if self.trigger == "http":
            body = {key: value for key, value in params.items() if key in ("tool", "text")}
            client = LambdaTestClient(self.handler)
            return client.post(f"/mcp/{route}", json=body, headers=_BEARER).status_code == 200
        envelope = make(
            JobEnvelope, job=job.__qualname__, params=params, identity=_CALLER, task_id=None
        )
        event = LambdaEvent.sqs_record(
            msgspec.json.encode(envelope).decode(), message_id=str(next(self._ids))
        )
        return self.handler(event, None) == {"batchItemFailures": []}


def _write_project(tmp_path: Path, url: str, trigger: Trigger, *, agents: bool) -> str:
    """Write the function's configuration and its agent; return the configuration's path."""
    if agents:
        _write_agent(tmp_path / "agents")
    server = {"url": url, "timeout_ms": 5000, "auth": {"kind": _TOKEN_KIND}}
    config: dict[str, Any] = {
        "app": {
            "name": "t06",
            "code_path": str(tmp_path),
            "packages": _PACKAGES[(trigger, agents)],
            "agents": ["agents/*.yaml"] if agents else [],
        },
        "stores": {
            "default": {"backend": "sqlalchemy", "url": "sqlite+aiosqlite:///"},
            "settings": {"cursors": {"signing": "ephemeral"}},
        },
        "ai": {
            "engine": "pydantic-ai",
            "models": {"default": {"provider": "fake", "model": "fake-model"}},
            "mcp_servers": {SERVER: server},
        },
    }
    if trigger == "http":
        secret = tmp_path / "jwt.key"
        secret.write_text(_SECRET, encoding="utf-8")
        jwt_auth = {"secret_path": str(secret), "algorithms": ["HS256"], "audience": _AUDIENCE}
        config["app"]["rest"] = {"auth": {"jwt": jwt_auth}}
    else:
        config.update(jobs_queue())
        config["lambda"] = {"functions": {"worker": {"trigger": jobs_trigger()}}}
    path = tmp_path / "app.yaml"
    path.write_text(yaml.safe_dump(config), encoding="utf-8")
    return str(path)


def _write_agent(directory: Path) -> None:
    directory.mkdir()
    spec = {
        "spec_version": 1,
        "name": AGENT,
        "description": "Calls the order server's tools.",
        "instructions": "Call the tool you are asked for.",
        "output": {
            "kind": "json_schema",
            "schema": {
                "type": "object",
                "additionalProperties": False,
                "required": ["answer"],
                "properties": {"answer": {"type": "string"}},
            },
        },
        "capabilities": [{"kind": "mcp", "server": SERVER, "include": list(TOOLS)}],
    }
    (directory / f"{AGENT}.yaml").write_text(yaml.safe_dump(spec), encoding="utf-8")


@pytest.fixture(autouse=True)
def _isolated(installed_entry_points: EntryPointInstaller) -> Iterator[None]:
    """One credential and one list of raised codes per test."""
    remote_auth._STRATEGIES._by_endpoint.clear()
    FetchedToken.fetches = 0
    RAISED.clear()
    GAP_TAKEN.clear()
    installed_entry_points(
        remote_auth.REMOTE_AUTH_ENTRY_POINT_GROUP,
        **{_TOKEN_KIND: "tests.integration.ai.freeze.test_lambda:FetchedToken"},
    )
    yield
    remote_auth._STRATEGIES._by_endpoint.clear()


def _counted(monkeypatch: pytest.MonkeyPatch) -> tuple[list[object], list[EvictableTransport]]:
    """Every toolset built and every pool dropped, from here on."""
    builds: list[object] = []
    drops: list[EvictableTransport] = []
    build, drop = _mcp.build_mcp_toolset, EvictableTransport.drop

    def counting_build(*args: Any, **kwargs: Any) -> Any:
        builds.append(build(*args, **kwargs))
        return builds[-1]

    async def counting_drop(self: EvictableTransport) -> None:
        drops.append(self)
        await drop(self)

    monkeypatch.setattr(_mcp, "build_mcp_toolset", counting_build)
    monkeypatch.setattr(EvictableTransport, "drop", counting_drop)
    return builds, drops


World = Callable[..., _World]


@pytest.fixture
def world(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, island: FakeAwsIsland
) -> Iterator[World]:
    """Builds a server of one era and a Lambda function of one trigger over it, at Init.

    The pool's wall clock is patched before anything is built, so every pool
    reads it; the counters are marked once Init is done.
    """
    with contextlib.ExitStack() as stack:

        def build(era: Era, trigger: Trigger, *, agents: bool = True) -> _World:
            server = stack.enter_context(serving(era))
            clock = _WallClock()
            monkeypatch.setattr(_transport, "time", clock)
            model = _Model()
            provider = PydanticAIEnginePlugin(model_resolver=model.model)
            builds, drops = _counted(monkeypatch)
            config = _write_project(tmp_path, server.url, trigger, agents=agents)
            function = "worker" if trigger == "jobs" else None
            adapter = LambdaRuntime(function=function)
            handler = create_app(
                config,
                runtime=adapter,
                environment="test",
                installed=installed_with_engine("pydantic-ai", provider),
            )
            stack.callback(handler.close)
            built = _World(server, handler, model, clock, builds, drops, trigger)
            built.mark()
            return built

        yield build


@pytest.fixture
def stream_reconnect_deferred(monkeypatch: pytest.MonkeyPatch) -> None:
    """Defers the mcp client's reopening of a cut event stream past the end of the test.

    In the handshake era an eviction cuts the session's GET event stream, and the
    client reopens it after ``DEFAULT_RECONNECTION_DELAY_MS`` (1 s) of loop time:
    a background connect that lands inside the invocation whenever the invocation
    runs longer than that. Deferred, the invocation's count is its own, however
    long it runs; the reopening itself, after the real delay, is
    ``test_the_legacy_event_stream_cut_by_the_eviction_reopens_off_the_call_path``.
    """
    monkeypatch.setattr(streamable_http, "DEFAULT_RECONNECTION_DELAY_MS", _DEFERRED_RECONNECT_MS)


def _warmed(world: World, era: Era, trigger: Trigger) -> _World:
    """A function that served one marker call and one agent run, marked after them."""
    built = world(era, trigger)
    assert built.call()
    assert built.ask()
    built.mark()
    return built


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestTheProcessSession:
    @_TRIGGERS
    @_ERAS
    def test_the_era_is_the_one_the_server_chose(
        self, world: World, era: Era, trigger: Trigger
    ) -> None:
        built = world(era, trigger)

        init = [request.method for request in built.server.log if request.method]
        handshake = ["server/discover", "tools/list"]
        if era == "legacy":
            handshake = ["server/discover", "initialize", "notifications/initialized", "tools/list"]
        assert init == handshake

    @_TRIGGERS
    @_ERAS
    def test_a_use_case_with_only_an_mcp_marker_runs_over_it(
        self, world: World, era: Era, trigger: Trigger
    ) -> None:
        built = world(era, trigger, agents=False)

        assert [built.call() for _ in range(3)] == [True] * 3

        assert built.methods() == ["tools/call"] * 3
        assert built.runs()["echo"] == 3
        assert len(built.builds) == 1  # the toolset Init built, never another
        assert built.rebuilds() == 0
        assert built.model.requests == 0
        assert built.connects() == _POST_CONNECTS[era](3)


class TestWarmInvocations:
    @_TRIGGERS
    @_ERAS
    def test_send_only_their_tool_calls(self, world: World, era: Era, trigger: Trigger) -> None:
        """Modern era: over the one connection Init opened. Legacy era: see ``_POST_CONNECTS``."""
        built = world(era, trigger)

        results = []
        for n in range(20):
            built.freeze(1.0)  # a warm gap, under the 5 s expiry
            results.append(built.call() if n % 2 else built.ask())

        assert results == [True] * 20
        assert built.methods() == ["tools/call"] * 20
        assert built.runs()["echo"] == 20
        assert built.connects() == _POST_CONNECTS[era](20)
        assert len(built.connections()) == max(1, _POST_CONNECTS[era](20))
        assert built.evictions() == 0
        assert built.rebuilds() == 0
        assert FetchedToken.fetches == 1
        assert {request.authorization for request in built.server.log} == {"Bearer token-1"}


class TestAThawWithTheSessionStillValid:
    @pytest.mark.usefixtures("stream_reconnect_deferred")
    @_PATHS
    @_TRIGGERS
    @_ERAS
    def test_the_first_call_evicts_once_and_keeps_the_session(
        self, world: World, era: Era, trigger: Trigger, path: Path_
    ) -> None:
        built = _warmed(world, era, trigger)
        built.server.stale()
        built.freeze(6.0)

        assert built.by(path)

        assert built.evictions() == 1
        assert built.methods() == ["tools/call"]
        assert built.count(*_HANDSHAKE) == 0
        assert built.rebuilds() == 0
        assert built.runs()["echo"] == 1
        assert built.connects() == 1
        assert FetchedToken.fetches == 1
        assert RAISED == []

    @_TRIGGERS
    def test_two_concurrent_calls_evict_once(self, world: World, trigger: Trigger) -> None:
        """The gap is stamped at check time, so the second call sees none."""
        built = _warmed(world, "modern", trigger)
        built.server.stale()
        built.freeze(6.0)

        assert built.twice()

        assert built.evictions() == 1
        assert built.rebuilds() == 0
        assert built.methods() == ["tools/call", "tools/call"]
        assert built.runs()["echo"] == 2
        assert RAISED == []

    def test_a_call_in_flight_across_the_gap_is_not_cut(self, world: World) -> None:
        """A call made after the gap while another is in flight drops nothing; both answer."""
        built = _warmed(world, "modern", "http")

        with ThreadPoolExecutor(1) as invocation:
            served = invocation.submit(built.echo_during_slow)
            try:
                assert built.server.started.wait(_SETTLE_S)
                built.freeze(6.0)
                GAP_TAKEN.set()
                deadline = time.monotonic() + _SETTLE_S
                while built.runs()["echo"] < 1:
                    assert time.monotonic() < deadline, "the call after the gap never ran"
                    time.sleep(0.01)
            finally:
                # Whatever failed above, let the worker finish so the executor can exit.
                GAP_TAKEN.set()
                built.server.release.set()
            assert served.result(_SETTLE_S)

        assert built.evictions() == 0
        assert built.runs() == Counter({"slow": 1, "echo": 1})
        assert (built.rebuilds(), RAISED) == (0, [])

    def test_the_legacy_event_stream_cut_by_the_eviction_reopens_off_the_call_path(
        self, world: World
    ) -> None:
        """The stream's reconnect waits 1 s of loop time, which runs only within an invocation."""
        built = _warmed(world, "legacy", "http")
        built.server.stale()
        built.freeze(6.0)
        assert built.call()
        assert built.streams() == 1

        time.sleep(1.1)  # the mcp client's reconnection delay, DEFAULT_RECONNECTION_DELAY_MS
        built.freeze(1.0)
        assert built.call()

        built.settle(streams=2)
        assert built.methods() == ["tools/call", "tools/call"]
        assert (built.evictions(), built.rebuilds()) == (1, 0)

    @_ERAS
    def test_without_the_gap_a_stale_connection_is_reused_only_in_the_modern_era(
        self, world: World, era: Era
    ) -> None:
        """The control: the proxy's stale connection bites when nothing evicts it.

        Modern era: the call is written to the dead connection, so it may have
        run (``UNSAFE``) although the server never saw it (R18's residual). The
        handshake era opens a connection per ``POST`` anyway (``_POST_CONNECTS``),
        so there is no stale connection for a call to reuse.
        """
        built = _warmed(world, era, "http")
        built.server.stale()
        built.freeze(1.0)

        served = built.call()

        assert built.evictions() == 0
        if era == "legacy":
            assert served
            assert (built.runs()["echo"], built.rebuilds()) == (1, 0)
            return
        assert not served
        assert RAISED == [AgentRunErrorCode.MCP_CALL_INTERRUPTED]
        assert built.runs()["echo"] == 0
        assert built.call()
        assert built.rebuilds() == 1


class TestAFreezeWhereTheServerForgotTheSession:
    @_PATHS
    @_TRIGGERS
    def test_the_first_call_succeeds_through_one_rebuild(
        self, world: World, trigger: Trigger, path: Path_
    ) -> None:
        built = _warmed(world, "legacy", trigger)
        built.server.stale()
        built.server.forget()
        built.freeze(6.0)

        assert built.by(path)

        assert built.evictions() == 1
        assert built.rebuilds() == 1
        assert built.methods() == [
            "tools/call",  # answered 404 Session not found: nothing ran
            "server/discover",
            "initialize",
            "notifications/initialized",
            "tools/list",
            "tools/call",
        ]
        assert built.runs()["echo"] == 1
        assert FetchedToken.fetches == 1
        assert RAISED == []


class TestACallCutMidResponse:
    @_PATHS
    @_TRIGGERS
    @_ERAS
    def test_raises_once_never_runs_again_and_the_next_call_works(
        self, world: World, era: Era, trigger: Trigger, path: Path_
    ) -> None:
        built = _warmed(world, era, trigger)
        built.server.cut_next_call()

        assert not built.by(path, "book")

        assert RAISED == [AgentRunErrorCode.MCP_CALL_INTERRUPTED]
        assert built.runs()["book"] == 1
        assert built.methods() == ["tools/call"]
        if path == "agent":
            assert (built.model_requests(), built.model.retries) == (1, 0)
        assert built.rebuilds() == 0

        assert built.by(path)

        assert built.runs() == {"book": 1, "echo": 1}
        assert built.rebuilds() == 1
        assert RAISED == [AgentRunErrorCode.MCP_CALL_INTERRUPTED]


class TestTwoConcurrentCallsAfterAnExpiry:
    @_TRIGGERS
    def test_rebuild_once(self, world: World, trigger: Trigger) -> None:
        built = _warmed(world, "legacy", trigger)
        built.server.forget()

        assert built.twice()

        assert built.rebuilds() == 1
        assert built.count("initialize") == 1
        assert built.count("tools/call") == 4  # two answered 404, two served
        assert built.runs()["echo"] == 2
        assert RAISED == []
