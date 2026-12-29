"""``app.rest.login`` in a composed application: mounted by every runtime, only when set."""

from __future__ import annotations

import pytest

from loom.core.config.errors import ConfigError
from tests.helpers.composition import ProjectFactory
from tests.unit.http.fastapi.doubles import ServeConfig

_LOGIN = {
    "issuer": "https://idp.example.com",
    "client": {"id": "shop-web", "secret": "1f0qk4n3v7client8secret2m5p9"},
    "url": "https://shop.example.com",
}


@pytest.mark.parametrize(
    ("rest", "status"), [({"login": _LOGIN}, 400), ({}, 404)], ids=["set", "unset"]
)
def test_the_login_routes_exist_only_when_the_section_is_set(
    rest: dict[str, object], status: int, serve_config: ServeConfig, fixture_project: ProjectFactory
) -> None:
    client = serve_config(fixture_project(rest=rest))

    assert client.get("/auth/login?back=//evil.example.com").status_code == status


@pytest.mark.parametrize(
    ("cors", "status"),
    [({"allow_credentials": True}, 401), ({}, 403)],
    ids=["with-credentials", "without"],
)
def test_the_session_accepts_the_origins_cors_lets_send_cookies(
    cors: dict[str, object],
    status: int,
    serve_config: ServeConfig,
    fixture_project: ProjectFactory,
) -> None:
    admin = "https://admin.example.com"
    rest = {"login": _LOGIN, "cors": {"allow_origins": [admin], **cors}}

    client = serve_config(fixture_project(rest=rest))

    assert client.post("/auth/token", headers={"origin": admin}).status_code == status


def test_a_pattern_of_origins_that_send_cookies_stops_the_startup(
    serve_config: ServeConfig, fixture_project: ProjectFactory
) -> None:
    cors = {"allow_origin_regex": ".*", "allow_credentials": True}
    project = fixture_project(rest={"login": _LOGIN, "cors": cors})

    with pytest.raises(ConfigError, match="exact origins"):
        serve_config(project)
