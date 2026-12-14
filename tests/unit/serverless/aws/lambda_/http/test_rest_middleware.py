"""Verify named request middleware through production HTTP transports and the CLI."""

from __future__ import annotations

import re
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from typing import Any

import pytest
from typer.testing import Result

from loom.composition import Project
from loom.core.config import ConfigError
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.http.middleware import RequestMiddleware
from loom.serverless.aws.lambda_ import LambdaRuntime
from tests.helpers.authenticators import SUBJECT_HEADER, FailingAuthenticator, HeaderAuthenticator
from tests.unit.serverless.aws.lambda_.http._clients import TRACE_ID, Client
from tests.unit.serverless.aws.lambda_.http._contract_app import ORIGIN, PUBLIC_PATH
from tests.unit.serverless.aws.lambda_.http.doubles import (
    MiddlewareBProvider,
    MiddlewareConfig,
    OutageMiddleware,
    PassiveMiddleware,
    RecordingMiddleware,
    ReplacingMiddleware,
    Serve,
)

_PATH = "/items/7"
_CALLER = {SUBJECT_HEADER: "alice"}
_ORDER = ("A in", "B in", "handler", "B out", "A out")
_AROUND = ("A in", "B in", "B out", "A out")
_PLACEHOLDER = "${app.rest.middleware.0}"
_INVALID_RESULT = "request middleware 'result' (.*InvalidMiddlewareProvider.wrap)"
_RUNTIMES = (
    pytest.param(FastAPIRuntime, id="fastapi"),
    pytest.param(LambdaRuntime, id="lambda"),
)


class DuplicateMiddlewareProvider(MiddlewareBProvider):
    pass


class TestRestMiddleware:
    def test_runs_in_declared_order_with_identity(
        self, middleware_served: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        reply = middleware_served("GET", _PATH, headers=_CALLER)

        assert (reply.status, [step for step, _ in middleware_recording.events]) == (
            200,
            list(_ORDER),
        )

    def test_reads_the_caller_the_lock_reuses(
        self,
        middleware_served: Client,
        middleware_recording: type[RecordingMiddleware],
        middleware_authenticator: HeaderAuthenticator,
    ) -> None:
        reply = middleware_served("POST", "/ops/whoami", headers=_CALLER)

        assert (
            reply.json(),
            middleware_recording.events,
            len(middleware_authenticator.seen),
        ) == ({"subject": "alice"}, [(step, "alice") for step in _AROUND], 1)

    def test_a_refused_request_crosses_configured_middleware_as_anonymous(
        self,
        middleware_served: Client,
        middleware_recording: type[RecordingMiddleware],
        middleware_authenticator: HeaderAuthenticator,
    ) -> None:
        reply = middleware_served("GET", _PATH)

        assert (
            reply.status,
            reply.headers["x-request-id"],
            middleware_recording.events,
            len(middleware_authenticator.seen),
            middleware_recording.statuses,
        ) == (401, TRACE_ID, [(step, "") for step in _AROUND], 1, [("B", 401), ("A", 401)])

    @pytest.mark.parametrize(
        ("method", "headers", "body", "status"),
        [
            pytest.param("POST", {}, b"x" * 257, 413, id="body-cap"),
            pytest.param(
                "OPTIONS",
                {"origin": ORIGIN, "access-control-request-method": "POST"},
                b"",
                200,
                id="preflight",
            ),
        ],
    )
    def test_the_cap_and_cors_stay_outside_named_middleware(
        self,
        middleware_served: Client,
        middleware_recording: type[RecordingMiddleware],
        method: str,
        headers: dict[str, str],
        body: bytes,
        status: int,
    ) -> None:
        reply = middleware_served(method, "/items/", headers=headers, body=body)

        assert (reply.status, middleware_recording.events) == (status, [])

    @pytest.mark.parametrize("runtime", _RUNTIMES)
    def test_only_selected_providers_are_built(
        self,
        runtime: type[FastAPIRuntime | LambdaRuntime],
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        serve: Serve,
    ) -> None:
        serve(middleware_config(("a",)), runtime=runtime())

        assert middleware_recording.constructed == ["A"]

    @pytest.mark.parametrize(
        ("name", "providers", "reason"),
        [
            pytest.param("missing", (), "no scanned installer declares it", id="unknown"),
            pytest.param(
                "b",
                (DuplicateMiddlewareProvider,),
                "multiple scanned installers declare it",
                id="duplicate",
            ),
        ],
    )
    def test_unresolved_names_have_the_same_diagnostic_at_check_and_recipe(
        self,
        name: str,
        providers: tuple[type[RequestMiddleware], ...],
        reason: str,
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        middleware_check: Callable[[str], Result],
    ) -> None:
        path = middleware_config(("a", _PLACEHOLDER, name), providers=providers)
        checked = middleware_check(path)
        project = Project.load(
            path, config_dir=None, environment="test", code_path=None, resolvers=()
        )

        with pytest.raises(
            ConfigError, match=rf"app\.rest\.middleware\[2\] '{name}': {reason}"
        ) as error:
            FastAPIRuntime().recipe(project)

        assert (
            checked.exit_code,
            "loom.rest.E005" in checked.output,
            str(error.value) in checked.output,
            middleware_recording.installed,
            middleware_recording.constructed,
        ) == (1, True, True, [], []), checked.output

    def test_legacy_class_reference_is_refused(
        self, middleware_config: MiddlewareConfig, serve: Serve
    ) -> None:
        reference = f"{RecordingMiddleware.__module__}:MiddlewareA"

        with pytest.raises(ConfigError, match=re.escape(f"app.rest.middleware[0] {reference!r}")):
            serve(middleware_config((reference,)), runtime=FastAPIRuntime())

    def test_check_refuses_an_invalid_installer_section(
        self, middleware_config: MiddlewareConfig, middleware_check: Callable[[str], Result]
    ) -> None:
        checked = middleware_check(middleware_config(("b",), option=7))

        assert (checked.exit_code, "'orders.middleware' section" in checked.output) == (1, True), (
            checked.output
        )

    @pytest.mark.parametrize("runtime", _RUNTIMES)
    @pytest.mark.parametrize(
        ("built_middleware", "expectation"),
        [
            ("wrap-raises", pytest.raises(RuntimeError, match="bad setting")),
            ("null", pytest.raises(ConfigError, match=_INVALID_RESULT)),
            ("non-callable", pytest.raises(ConfigError, match=_INVALID_RESULT)),
            ("wrong-signature", pytest.raises(ConfigError, match=_INVALID_RESULT)),
            ("itemgetter", pytest.raises(ConfigError, match=_INVALID_RESULT)),
            ("no-signature", pytest.raises(ConfigError, match=_INVALID_RESULT)),
            ("synchronous-asgi-signature", nullcontext()),
        ],
        ids=[
            "wrap-raises",
            "null",
            "non-callable",
            "wrong-signature",
            "itemgetter",
            "no-signature",
            "synchronous-asgi-signature",
        ],
        indirect=["built_middleware"],
    )
    def test_mount_builds_and_checks_the_result_without_any_request(
        self,
        runtime: type[FastAPIRuntime | LambdaRuntime],
        built_middleware: object,
        expectation: AbstractContextManager[Any],
        middleware_config: MiddlewareConfig,
        middleware_with_result: Callable[[object], type[RequestMiddleware]],
        middleware_recording: type[RecordingMiddleware],
        serve: Serve,
    ) -> None:
        provider = middleware_with_result(built_middleware)
        path = middleware_config(("result",), providers=(provider,))

        with expectation:
            serve(path, runtime=runtime())

        assert middleware_recording.events == []

    def test_settings_reach_the_provider_without_entering_reprs_or_logs(
        self,
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        secret = "S3CR3T"
        project = Project.load(
            middleware_config(("b",), option=secret),
            config_dir=None,
            environment="test",
            code_path=None,
            resolvers=(),
        )
        _, declared = RestDeclaration.compose(project)
        runtime = FastAPIRuntime()

        with caplog.at_level("DEBUG", logger="loom.composition"):
            app = runtime.mount(project.compose(runtime))

        observed = (
            repr(declared.rest),
            repr(declared),
            repr(app.user_middleware),
            repr([vars(record) for record in caplog.records]),
            caplog.text,
        )
        assert (
            middleware_recording.settings_seen,
            "loom.composition.application_composed" in caplog.messages,
            secret in "".join(observed),
        ) == ([secret], True, False)

    def test_check_leaves_a_placeholder_for_startup(
        self, middleware_config: MiddlewareConfig, middleware_check: Callable[[str], Result]
    ) -> None:
        checked = middleware_check(middleware_config(("${params:middleware}", "a")))

        assert (checked.exit_code, "loom.rest.E005" in checked.output) == (0, False), checked.output

    def test_a_public_route_does_not_verify(
        self,
        middleware_config: MiddlewareConfig,
        middleware_wrapping: Callable[[type[RecordingMiddleware]], type[RequestMiddleware]],
        open_http: Callable[[str, str], Client],
        middleware_recording: type[RecordingMiddleware],
        middleware_authenticator: HeaderAuthenticator,
    ) -> None:
        path = middleware_config(("probe",), providers=(middleware_wrapping(PassiveMiddleware),))
        served = open_http("fastapi", path)

        reply = served("POST", PUBLIC_PATH, headers=_CALLER)

        assert (reply.status, middleware_recording.events, middleware_authenticator.seen) == (
            200,
            [("passive in", ""), ("passive out", "")],
            [],
        )

    def test_replacing_headers_changes_what_the_mechanism_reads(
        self,
        middleware_config: MiddlewareConfig,
        middleware_wrapping: Callable[[type[RecordingMiddleware]], type[RequestMiddleware]],
        open_http: Callable[[str, str], Client],
        middleware_recording: type[RecordingMiddleware],
    ) -> None:
        path = middleware_config(("probe",), providers=(middleware_wrapping(ReplacingMiddleware),))
        served = open_http("fastapi", path)

        reply = served("GET", _PATH, headers=_CALLER)

        assert (reply.status, middleware_recording.events) == (
            401,
            [("replace in", ""), ("replace out", "")],
        )

    def test_passing_on_an_outage_preserves_the_route_response(
        self,
        middleware_config: MiddlewareConfig,
        middleware_wrapping: Callable[[type[RecordingMiddleware]], type[RequestMiddleware]],
        open_http: Callable[[str, str], Client],
        middleware_recording: type[RecordingMiddleware],
    ) -> None:
        path = middleware_config(
            ("probe",),
            providers=(middleware_wrapping(OutageMiddleware),),
            authenticator=FailingAuthenticator(AuthenticationUnavailable("service unavailable")),
        )
        served = open_http("fastapi", path)

        reply = served("GET", _PATH)

        assert (reply.status, middleware_recording.events) == (
            503,
            [("outage in", "unavailable"), ("outage out", "unavailable")],
        )

    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    def test_empty_middleware_keeps_builtin_auth_and_trace(
        self,
        entry: str,
        middleware_config: MiddlewareConfig,
        open_http: Callable[[str, str], Client],
    ) -> None:
        served = open_http(entry, middleware_config(()))

        reply = served("GET", _PATH)

        assert (reply.status, reply.headers["x-request-id"]) == (401, TRACE_ID)

    def test_direct_factory_runs_first_middleware_outermost(
        self, direct_middleware_client: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        reply = direct_middleware_client("GET", "/openapi.json")

        assert (reply.status, [step for step, _ in middleware_recording.events]) == (
            200,
            list(_AROUND),
        )
