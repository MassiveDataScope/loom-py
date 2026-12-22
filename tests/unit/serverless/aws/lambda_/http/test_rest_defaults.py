"""The application REST defaults honored by both real HTTP adapters."""

from __future__ import annotations

from collections.abc import Callable

import pytest

from loom.core.config import ConfigError
from loom.rest._selection import InterfaceCompilationError
from loom.rest.model import RestApiDefaults
from loom.testing import make
from tests.unit.serverless.aws.lambda_.http._clients import Client
from tests.unit.serverless.aws.lambda_.http.doubles import REST_DEFAULTS, DefaultsCase

_WITHOUT_CODEC = make(DefaultsCase, defaults=REST_DEFAULTS, has_cursor_codec=False)
_EXPLICIT_OFFSET = make(
    DefaultsCase, defaults=REST_DEFAULTS, has_cursor_codec=False, interfaces=("offset",)
)
_FIXED_CURSOR_MESSAGE = (
    "Query parameter 'pagination' cannot override this route's default mode ('cursor')."
)


class TestRestDefaults:
    def test_defaults_values(self) -> None:
        defaults = RestApiDefaults()

        assert (
            defaults.pagination_mode,
            defaults.allow_pagination_override,
            defaults.profile_default,
            defaults.allowed_profiles,
            defaults.max_limit,
        ) == ("offset", True, "default", (), 1000)

    def test_defaults_require_keywords(self) -> None:
        with pytest.raises(TypeError):
            RestApiDefaults("offset")

    @pytest.mark.parametrize(
        "path",
        ["/openapi.json", "/docs", "/redoc"],
        ids=["schema", "docs", "redoc"],
    )
    def test_lambda_serves_no_documentation(self, lambda_defaults: Client, path: str) -> None:
        """A config that enables documentation on FastAPI serves none of it on Lambda."""
        assert lambda_defaults("GET", path).status == 404

    @pytest.mark.parametrize(
        ("path", "limit", "mode", "profile"),
        [
            pytest.param("/items/", 7, "cursor", "global", id="omitted-limit"),
            pytest.param("/items/?limit=80", 7, "cursor", "global", id="excessive-limit"),
            pytest.param("/items/?limit=3", 3, "cursor", "global", id="below-cap"),
            pytest.param("/local/", 7, "offset", "interface", id="interface-defaults"),
            pytest.param("/local/special", 7, "cursor", "route", id="route-defaults"),
            pytest.param(
                "/local/?pagination=cursor", 7, "cursor", "interface", id="interface-allows"
            ),
        ],
    )
    def test_request_defaults(
        self,
        defaults_served: Client,
        path: str,
        limit: int,
        mode: str,
        profile: str,
    ) -> None:
        reply = defaults_served("GET", path)

        assert (reply.status, reply.json()) == (
            200,
            {"limit": limit, "mode": mode, "profile": profile},
        )

    @pytest.mark.parametrize(
        ("path", "message"),
        [
            pytest.param(
                "/items/?pagination=offset",
                _FIXED_CURSOR_MESSAGE,
                id="global-fixes-mode",
            ),
            pytest.param(
                "/local/special?pagination=offset",
                _FIXED_CURSOR_MESSAGE,
                id="route-fixes-mode",
            ),
            pytest.param(
                "/items/?profile=route",
                "Invalid profile 'route'. Allowed: global",
                id="global-restricts-profile",
            ),
            pytest.param(
                "/local/?profile=global",
                "Invalid profile 'global'. Allowed: interface",
                id="interface-restricts-profile",
            ),
            pytest.param(
                "/local/special?profile=interface",
                "Invalid profile 'interface'. Allowed: route",
                id="route-restricts-profile",
            ),
        ],
    )
    def test_request_refusal(
        self,
        defaults_served: Client,
        path: str,
        message: str,
    ) -> None:
        reply = defaults_served("GET", path)

        assert (reply.status, reply.json()["detail"]["message"]) == (400, message)

    def test_fastapi_advertises_the_effective_limit(
        self,
        fastapi_defaults: Client,
    ) -> None:
        reply = fastapi_defaults("GET", "/openapi.json")

        parameters = reply.json()["paths"]["/items/"]["get"]["parameters"]
        assert [p["schema"] for p in parameters if p["name"] == "limit"] == [
            {"type": "integer", "minimum": 1, "maximum": 7, "default": 7}
        ]

    @pytest.mark.parametrize(
        ("path", "modes"),
        [
            pytest.param("/items/", ["cursor"], id="fixed-cursor"),
            pytest.param("/local/", ["offset", "cursor"], id="override-allowed"),
        ],
    )
    def test_fastapi_advertises_accepted_pagination_modes(
        self, fastapi_defaults: Client, path: str, modes: list[str]
    ) -> None:
        reply = fastapi_defaults("GET", "/openapi.json")

        parameters = reply.json()["paths"][path]["get"]["parameters"]
        assert [p["schema"]["enum"] for p in parameters if p["name"] == "pagination"] == [modes]

    @pytest.mark.parametrize(
        ("defaults_config", "message"),
        [
            pytest.param(
                make(DefaultsCase, defaults={"unknown": True}),
                "unknown field `unknown`",
                id="unknown-key",
            ),
            pytest.param(
                make(DefaultsCase, defaults={"max_limit": 0}),
                "max_limit",
                id="zero",
            ),
            pytest.param(
                make(DefaultsCase, defaults={"max_limit": -1}),
                "max_limit",
                id="negative",
            ),
        ],
        indirect=["defaults_config"],
    )
    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    def test_invalid_configuration_prevents_startup(
        self,
        open_http: Callable[[str, str], Client],
        entry: str,
        defaults_config: str,
        message: str,
    ) -> None:
        with pytest.raises(ConfigError, match=rf"app\.rest.*{message}"):
            open_http(entry, defaults_config)

    @pytest.mark.parametrize("defaults_config", [_WITHOUT_CODEC], indirect=True, ids=["no-codec"])
    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    def test_inherited_cursor_requires_a_codec(
        self,
        open_http: Callable[[str, str], Client],
        entry: str,
        defaults_config: str,
    ) -> None:
        with pytest.raises(InterfaceCompilationError, match="declares pagination: cursor"):
            open_http(entry, defaults_config)

    @pytest.mark.parametrize(
        "defaults_config", [_EXPLICIT_OFFSET], indirect=True, ids=["explicit-offset"]
    )
    @pytest.mark.parametrize("entry", ["fastapi", "lambda"], ids=["fastapi", "lambda"])
    def test_explicit_offset_serves_without_a_codec(
        self,
        open_http: Callable[[str, str], Client],
        entry: str,
        defaults_config: str,
    ) -> None:
        reply = open_http(entry, defaults_config)("GET", "/offset/")

        assert (reply.status, reply.json()) == (
            200,
            {"limit": 7, "mode": "offset", "profile": "global"},
        )
