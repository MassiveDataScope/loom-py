"""A web application with a login, its provider and a browser."""

from __future__ import annotations

import functools
from collections.abc import Iterator

import httpx2
import pytest
from authlib.integrations.httpx_client import AsyncOAuth2Client
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.core.model.redaction import Dsn, Secret
from loom.http.fastapi._error_handlers import register_error_handlers
from loom.http.fastapi._login import LoginInterface
from loom.http.login._authlib import _OpenIdClient
from loom.http.login.config import LoginClient, LoginConfig
from tests.unit.http.login.journey import Journey
from tests.unit.http.login.provider import CLIENT, ISSUER, FakeProvider


@pytest.fixture
def provider(monkeypatch: pytest.MonkeyPatch) -> FakeProvider:
    provider = FakeProvider()
    client = functools.partial(AsyncOAuth2Client, transport=httpx2.MockTransport(provider.handle))
    monkeypatch.setattr(_OpenIdClient, "client_cls", staticmethod(client))
    return provider


@pytest.fixture
def config() -> LoginConfig:
    client_id, secret = CLIENT
    return LoginConfig(
        issuer=ISSUER,
        client=LoginClient(id=client_id, secret=Secret(secret)),
        url=Dsn("https://shop.example.com"),
    )


@pytest.fixture
def browser(config: LoginConfig, provider: FakeProvider) -> Iterator[TestClient]:
    """A browser on the web application, which stops at each redirect."""
    del provider
    app = FastAPI()
    register_error_handlers(app)
    LoginInterface.from_config(config).mount_on(app)
    with TestClient(app, base_url=config.origin, follow_redirects=False) as browser:
        yield browser


@pytest.fixture
def journey(browser: TestClient, provider: FakeProvider) -> Journey:
    return Journey(browser, provider)
