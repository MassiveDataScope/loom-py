"""Verify named request middleware through production HTTP transports and the CLI."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from starlette.exceptions import HTTPException
from typer.testing import CliRunner

from loom.cli.app import app as cli_app
from loom.composition import Project
from loom.core.config import ConfigError
from loom.http.auth.errors import AuthenticationUnavailable
from loom.http.fastapi.app import create_app
from loom.http.fastapi.runtime import FastAPIRuntime, RestDeclaration
from loom.http.middleware import RequestMiddleware
from tests.helpers.authenticators import SUBJECT_HEADER, FailingAuthenticator, HeaderAuthenticator
from tests.unit.serverless.aws.lambda_.http._clients import TRACE_ID, Client
from tests.unit.serverless.aws.lambda_.http._contract_app import ORIGIN, PUBLIC_PATH
from tests.unit.serverless.aws.lambda_.http.doubles import (
    DuplicateMiddlewareProvider,
    LifespanStartup,
    MiddlewareCheck,
    MiddlewareConfig,
    NamelessMiddlewareProvider,
    NonCallableResultProvider,
    NonStringNameProvider,
    NotFoundHandler,
    NullResultProvider,
    OpenHTTP,
    OpenNamedProject,
    OutageMiddlewareProvider,
    PassiveMiddlewareProvider,
    RaisingMiddlewareProvider,
    RecordingMiddleware,
    ReplacingMiddlewareProvider,
    SynchronousMiddlewareProvider,
    UninspectableResultProvider,
    WrongArityResultProvider,
)

_PATH = "/items/7"
_CALLER = {SUBJECT_HEADER: "alice"}
_ORDER = ("A in", "B in", "handler", "B response", "A response", "B out", "A out")
_AROUND = ("A in", "B in", "B response", "A response", "B out", "A out")
_PLACEHOLDER = "${app.rest.middleware.0}"
_INVALID_RESULT = r"request middleware 'result' \(\w+ResultProvider\.wrap\)"
_PROVIDER_MODULE = RecordingMiddleware.__module__
_UNDECLARED = "no scanned installer declares it"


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

        caller_events = [
            (step, subject)
            for step, subject in middleware_recording.events
            if isinstance(subject, str)
        ]
        expected = [("A in", "alice"), ("B in", "alice"), ("B out", "alice"), ("A out", "alice")]
        assert (reply.json(), caller_events, len(middleware_authenticator.seen)) == (
            {"subject": "alice"},
            expected,
            1,
        )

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
        ) == (
            401,
            TRACE_ID,
            [
                ("A in", ""),
                ("B in", ""),
                ("B response", 401),
                ("A response", 401),
                ("B out", ""),
                ("A out", ""),
            ],
            1,
        )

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

    def test_only_selected_providers_are_built(
        self,
        middleware_transport: str,
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        open_http: OpenHTTP,
    ) -> None:
        open_http(middleware_transport, middleware_config(("a",)))

        assert middleware_recording.constructed == ["A"]

    @pytest.mark.parametrize(
        ("name", "providers", "diagnostic"),
        [
            pytest.param(
                "missing", (), f"app.rest.middleware[2] 'missing': {_UNDECLARED}", id="unknown"
            ),
            pytest.param(
                "b",
                (DuplicateMiddlewareProvider,),
                "app.rest.middleware[2] 'b': multiple scanned installers declare it: "
                f"{_PROVIDER_MODULE}.DuplicateMiddlewareProvider, "
                f"{_PROVIDER_MODULE}.MiddlewareBProvider",
                id="duplicate",
            ),
            pytest.param(
                f"{_PROVIDER_MODULE}:MiddlewareA",
                (),
                f"app.rest.middleware[2] '{_PROVIDER_MODULE}:MiddlewareA': {_UNDECLARED}",
                id="legacy-reference",
            ),
            pytest.param(
                "a",
                (NamelessMiddlewareProvider,),
                f"{_PROVIDER_MODULE}.NamelessMiddlewareProvider must declare its name as a string",
                id="nameless-provider",
            ),
            pytest.param(
                "a",
                (NonStringNameProvider,),
                f"{_PROVIDER_MODULE}.NonStringNameProvider must declare its name as a string",
                id="non-string-provider-name",
            ),
        ],
    )
    def test_unresolved_names_have_the_same_diagnostic_at_check_and_recipe(
        self,
        name: str,
        providers: tuple[type[RequestMiddleware], ...],
        diagnostic: str,
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        middleware_check: MiddlewareCheck,
    ) -> None:
        path = middleware_config(("a", _PLACEHOLDER, name), providers=providers)
        checked = middleware_check(path)
        project = Project.load(
            path, config_dir=None, environment="test", code_path=None, resolvers=()
        )

        with pytest.raises(ConfigError, match=re.escape(diagnostic)) as error:
            FastAPIRuntime().recipe(project)

        assert (
            checked.exit_code,
            "loom.rest.E005" in checked.output,
            str(error.value) in checked.output,
            middleware_recording.installed,
            middleware_recording.constructed,
        ) == (1, True, True, [], []), checked.output

    def test_empty_selection_preserves_sql_validation_precedence(
        self, project: OpenNamedProject
    ) -> None:
        config = project("fastapi", {})
        config.config["sql"] = {"connections": 42}
        path = config.save(packages=("missing_review_example",))
        declared = Project.load(
            path, config_dir=None, environment="test", code_path=None, resolvers=()
        )

        with pytest.raises(ConfigError, match=r"Config section 'sql'.*at `\$\.connections`"):
            FastAPIRuntime().recipe(declared)

    def test_exception_handler_registered_after_create_app_is_used(
        self, middleware_config: MiddlewareConfig
    ) -> None:
        app = create_app(middleware_config(("a",)), environment="test")
        app.add_exception_handler(HTTPException, NotFoundHandler())

        with TestClient(app) as client:
            response = client.get("/missing")

        assert (response.status_code, response.json()) == (409, {"detail": "custom not found"})

    def test_check_refuses_an_invalid_installer_section(
        self, middleware_config: MiddlewareConfig, middleware_check: MiddlewareCheck
    ) -> None:
        checked = middleware_check(middleware_config(("b",), option=7))

        assert (checked.exit_code, "'orders.middleware' section" in checked.output) == (1, True), (
            checked.output
        )

    @pytest.mark.parametrize(
        ("provider", "expectation"),
        [
            pytest.param(
                RaisingMiddlewareProvider,
                pytest.raises(RuntimeError, match="bad setting"),
                id="wrap-raises",
            ),
            pytest.param(
                NullResultProvider,
                pytest.raises(ConfigError, match=_INVALID_RESULT),
                id="null",
            ),
            pytest.param(
                NonCallableResultProvider,
                pytest.raises(ConfigError, match=_INVALID_RESULT),
                id="non-callable",
            ),
            pytest.param(
                WrongArityResultProvider,
                pytest.raises(ConfigError, match=_INVALID_RESULT),
                id="wrong-signature",
            ),
            pytest.param(
                UninspectableResultProvider,
                pytest.raises(ConfigError, match=_INVALID_RESULT),
                id="no-signature",
            ),
        ],
    )
    def test_startup_builds_and_checks_the_result_without_any_request(
        self,
        middleware_transport: str,
        provider: type[RequestMiddleware],
        expectation: pytest.RaisesExc[Exception],
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        open_http: OpenHTTP,
    ) -> None:
        path = middleware_config(("result",), providers=(provider,))

        with expectation:
            open_http(middleware_transport, path)

        assert middleware_recording.events == []

    def test_loom_serve_refuses_middleware_failure_before_serving(
        self,
        middleware_config: MiddlewareConfig,
        middleware_recording: type[RecordingMiddleware],
        lifespan_startup: LifespanStartup,
    ) -> None:
        path = Path(middleware_config(("result",), providers=(RaisingMiddlewareProvider,)))
        path.rename(path.with_name("base.yaml"))

        result = CliRunner().invoke(cli_app, ["serve", str(path.parent), "--env", "test"])

        assert (
            result.exception,
            lifespan_startup.should_exit,
            middleware_recording.constructed,
            middleware_recording.events,
        ) == (None, True, ["result"], []), result.output

    def test_startup_accepts_a_synchronous_asgi_signature(
        self, middleware_transport: str, middleware_config: MiddlewareConfig, open_http: OpenHTTP
    ) -> None:
        path = middleware_config(("probe",), providers=(SynchronousMiddlewareProvider,))

        assert open_http(middleware_transport, path)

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
            with TestClient(app):
                pass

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
        self, middleware_config: MiddlewareConfig, middleware_check: MiddlewareCheck
    ) -> None:
        checked = middleware_check(middleware_config(("${params:middleware}", "a")))

        assert (checked.exit_code, "loom.rest.E005" in checked.output) == (0, False), checked.output

    def test_a_public_route_does_not_verify(
        self,
        middleware_config: MiddlewareConfig,
        open_http: OpenHTTP,
        middleware_recording: type[RecordingMiddleware],
        middleware_authenticator: HeaderAuthenticator,
    ) -> None:
        path = middleware_config(("probe",), providers=(PassiveMiddlewareProvider,))
        served = open_http("fastapi", path)

        reply = served("POST", PUBLIC_PATH, headers=_CALLER)

        assert (reply.status, middleware_recording.events, middleware_authenticator.seen) == (
            200,
            [("passive in", ""), ("passive response", 200), ("passive out", "")],
            [],
        )

    def test_replacing_headers_changes_what_the_mechanism_reads(
        self,
        middleware_config: MiddlewareConfig,
        open_http: OpenHTTP,
        middleware_recording: type[RecordingMiddleware],
    ) -> None:
        path = middleware_config(("probe",), providers=(ReplacingMiddlewareProvider,))
        served = open_http("fastapi", path)

        reply = served("GET", _PATH, headers=_CALLER)

        assert (reply.status, middleware_recording.events) == (
            401,
            [("replace in", ""), ("replace response", 401), ("replace out", "")],
        )

    def test_passing_on_an_outage_preserves_the_route_response(
        self,
        middleware_config: MiddlewareConfig,
        open_http: OpenHTTP,
        middleware_recording: type[RecordingMiddleware],
    ) -> None:
        path = middleware_config(
            ("probe",),
            providers=(OutageMiddlewareProvider,),
            authenticator=FailingAuthenticator(AuthenticationUnavailable("service unavailable")),
        )
        served = open_http("fastapi", path)

        reply = served("GET", _PATH)

        assert (reply.status, middleware_recording.events) == (
            503,
            [("outage in", "unavailable"), ("outage response", 503), ("outage out", "unavailable")],
        )

    def test_direct_factory_runs_first_middleware_outermost(
        self, direct_middleware_client: Client, middleware_recording: type[RecordingMiddleware]
    ) -> None:
        reply = direct_middleware_client("GET", "/openapi.json")

        assert (reply.status, [step for step, _ in middleware_recording.events]) == (
            200,
            list(_AROUND),
        )
