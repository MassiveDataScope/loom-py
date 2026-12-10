"""``GET /health``: backend readiness, authentication exclusion and route collisions.

The route is the one place an orchestrator asks whether the application can
serve; every test here pins one way it could lie or disappear: a backend that
cannot reach its store, a mechanism that would demand credentials for it, a
catch-all route that would capture it, or an interface that would replace it.
"""

from __future__ import annotations

import asyncio

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.config.errors import ConfigError
from loom.http.fastapi import health as health_module
from loom.http.fastapi.app import create_app
from loom.http.fastapi.auth.exclusions import AuthExclusions
from loom.rest.selection import InterfaceCompilationError
from tests.helpers.authenticators import RefusingAuthenticator
from tests.helpers.composition import NO_DOCS, ProjectFactory
from tests.unit.http.doubles import JwtSection
from tests.unit.http.fastapi.doubles import HEALTH_PATH, GetHealth, ProbedBackend

_PING = "/ping/"


class TestHealthResponse:
    def test_a_reachable_sqlalchemy_backend_is_ok(
        self, fixture_project: ProjectFactory, get_health: GetHealth
    ) -> None:
        status, body = get_health(create_app(fixture_project()))

        assert status == 200
        assert body == {"status": "ok", "backends": {"sqlalchemy": True}}

    def test_a_backend_that_is_not_ready_degrades_the_application(
        self,
        fixture_project: ProjectFactory,
        probed_backend: type[ProbedBackend],
        get_health: GetHealth,
    ) -> None:
        probed_backend.ready = False

        status, body = get_health(create_app(fixture_project(store={"backend": "probed"})))

        assert status == 503
        assert body == {"status": "degraded", "backends": {"probed": False}}

    def test_the_none_backend_reports_no_backends(
        self, fixture_project: ProjectFactory, get_health: GetHealth
    ) -> None:
        config_path = fixture_project(store={"backend": "none"})

        status, body = get_health(create_app(config_path))

        assert status == 200
        assert body == {"status": "ok", "backends": {}}


class TestHealthAuthentication:
    def test_health_is_served_without_credentials_under_jwt(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        app = create_app(fixture_project(rest={**NO_DOCS, "auth": {"jwt": jwt_section()}}))

        with TestClient(app) as client:
            assert client.get(HEALTH_PATH).status_code == 200
            assert client.get(_PING).status_code == 401

    def test_health_is_served_without_credentials_under_a_custom_authenticator(
        self, fixture_project: ProjectFactory
    ) -> None:
        rest = {**NO_DOCS, "auth": {"custom": True}}
        app = create_app(fixture_project(rest=rest), authenticator=RefusingAuthenticator())

        with TestClient(app) as client:
            assert client.get(HEALTH_PATH).status_code == 200
            assert client.get(_PING).status_code == 401

    def test_an_explicit_exclusion_list_is_honoured_verbatim(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection, get_health: GetHealth
    ) -> None:
        """An operator's own list must name ``/health`` to keep it anonymous."""
        app = create_app(
            fixture_project(rest={**NO_DOCS, "auth": {"jwt": jwt_section(exclude_paths=["/docs"])}})
        )

        status, _body = get_health(app)

        assert status == 401


class TestHealthMounting:
    def test_health_answers_before_a_catch_all_interface(
        self, fixture_project: ProjectFactory, get_health: GetHealth
    ) -> None:
        """``GET /{tenant}`` is registered after the route, so it never captures it."""
        config_path = fixture_project(prefix="/", route_path="/{tenant}")

        _status, body = get_health(create_app(config_path))

        assert body == {"status": "ok", "backends": {"sqlalchemy": True}}

    def test_a_catch_all_route_capturing_health_aborts_an_authenticated_startup(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        config_path = fixture_project(
            rest={**NO_DOCS, "auth": {"jwt": jwt_section()}}, prefix="/", route_path="/{tenant}"
        )

        with pytest.raises(ConfigError, match=r"'/health'.*business route"):
            create_app(config_path)

    def test_an_interface_declaring_health_is_a_compilation_error(
        self, fixture_project: ProjectFactory
    ) -> None:
        config_path = fixture_project(prefix=HEALTH_PATH, route_path="")

        with pytest.raises(InterfaceCompilationError, match=HEALTH_PATH):
            create_app(config_path)

    def test_a_trailing_slash_is_not_excluded_from_auth(
        self, fixture_project: ProjectFactory, jwt_section: JwtSection
    ) -> None:
        """Only the literal ``/health`` is anonymous; its slash variant needs credentials."""
        app = create_app(fixture_project(rest={**NO_DOCS, "auth": {"jwt": jwt_section()}}))

        with TestClient(app) as client:
            assert client.get(f"{HEALTH_PATH}/", follow_redirects=False).status_code == 401


class _GatedProbe:
    """Readiness probe that blocks on an event and counts its invocations."""

    def __init__(self, *, ready: bool = True) -> None:
        self.calls = 0
        self.entered = asyncio.Event()
        self.release = asyncio.Event()
        self._ready = ready

    async def __call__(self) -> bool:
        self.calls += 1
        self.entered.set()
        await self.release.wait()
        return self._ready


class _CountingProbe:
    """Readiness probe answering at once and counting its invocations."""

    def __init__(self) -> None:
        self.calls = 0

    async def __call__(self) -> bool:
        self.calls += 1
        return True


class _SleepingProbe:
    """Readiness probe that answers only after a second, past any probe timeout."""

    async def __call__(self) -> bool:
        await asyncio.sleep(1)
        return True


class TestCachedProbe:
    async def test_concurrent_calls_share_one_probe(self) -> None:
        probe = _GatedProbe()
        cached = health_module._CachedProbe(probe)

        tasks = [asyncio.create_task(cached()) for _ in range(3)]
        await probe.entered.wait()
        probe.release.set()
        results = await asyncio.gather(*tasks)

        assert results == [True, True, True]
        assert probe.calls == 1

    async def test_a_call_within_the_ttl_does_not_probe_again(
        self, health_clock: list[float]
    ) -> None:
        now = health_clock
        probe = _CountingProbe()
        cached = health_module._CachedProbe(probe)

        await cached()
        now[0] += health_module.PROBE_TTL_SECONDS / 2
        await cached()

        assert probe.calls == 1

    async def test_a_call_after_the_ttl_probes_again(self, health_clock: list[float]) -> None:
        now = health_clock
        probe = _CountingProbe()
        cached = health_module._CachedProbe(probe)

        await cached()
        now[0] += health_module.PROBE_TTL_SECONDS
        await cached()

        assert probe.calls == 2


class TestHealthProbeBudget:
    def test_a_probe_exceeding_the_timeout_degrades_the_application(
        self,
        monkeypatch: pytest.MonkeyPatch,
        get_health: GetHealth,
        default_exclusions: AuthExclusions,
    ) -> None:
        monkeypatch.setattr(health_module, "PROBE_TIMEOUT_SECONDS", 0.01)
        app = FastAPI()
        health_module.mount_health(app, {"slow": _SleepingProbe()}, default_exclusions)

        status, body = get_health(app)

        assert status == 503
        assert body == {"status": "degraded", "backends": {"slow": False}}

    def test_a_slow_store_does_not_hide_a_ready_one(
        self,
        monkeypatch: pytest.MonkeyPatch,
        get_health: GetHealth,
        default_exclusions: AuthExclusions,
    ) -> None:
        monkeypatch.setattr(health_module, "PROBE_TIMEOUT_SECONDS", 0.01)

        async def ready() -> bool:
            return True

        app = FastAPI()
        health_module.mount_health(
            app, {"slow": _SleepingProbe(), "ready": ready}, default_exclusions
        )

        status, body = get_health(app)

        assert status == 503
        assert body == {"status": "degraded", "backends": {"slow": False, "ready": True}}
