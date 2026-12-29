"""The ``app.rest.login`` section: what it derives and what it refuses."""

from __future__ import annotations

from typing import Any

import msgspec
import pytest

from loom.core.config.errors import ConfigError
from loom.core.model.redaction import Dsn, Secret
from loom.http.login.config import LoginClient, LoginConfig, LoginExpiry


def test_the_callback_is_the_address_to_register_at_the_provider(config: LoginConfig) -> None:
    moved = msgspec.structs.replace(config, url=Dsn("http://localhost:5173/"), path="/sso")

    assert moved.callback == "http://localhost:5173/sso/callback"


@pytest.mark.parametrize(
    ("settings", "match"),
    [
        ({"issuer": "http://idp.example.com"}, "issuer"),
        ({"issuer": "https://["}, "issuer"),
        ({"issuer": "https://idp.example.com/pool?a=1"}, "issuer"),
        ({"issuer": "https://idp.example.com/pool#a"}, "issuer"),
        ({"url": Dsn("http://shop.example.com")}, "url"),
        ({"url": Dsn("https://shop.example.com/app")}, "url"),
        ({"url": Dsn("https://shop.example.com?a=1")}, "url"),
        ({"url": Dsn("https://user:key@shop.example.com")}, "url"),
        ({"url": Dsn("https://Shop.example.com")}, "lower case"),
        ({"url": Dsn("https://shop.example.com:443")}, "default port"),
        ({"path": "auth"}, "path"),
        ({"path": "/auth/"}, "path"),
        ({"path": "/{tenant}"}, "path"),
        ({"client": LoginClient(id=" ", secret=Secret("s"))}, "client.id"),
        ({"scopes": ("profile",)}, "openid"),
        ({"expiry": LoginExpiry(idle=100, total=50)}, "idle"),
    ],
)
def test_an_unsafe_setting_is_refused(
    settings: dict[str, Any], match: str, config: LoginConfig
) -> None:
    with pytest.raises(ConfigError, match=match):
        msgspec.structs.replace(config, **settings)
