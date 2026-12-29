"""``app.rest.login`` in a composed application: mounted by every runtime, only when set."""

from __future__ import annotations

import pytest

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
