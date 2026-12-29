"""Signing in from a browser: out to the provider, back, and every way it is refused."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.http.event import HttpEvent
from loom.http.fastapi._login import LoginRoutes
from loom.http.login import _authlib
from loom.http.login._login import Attempt
from loom.http.login._session import Session
from loom.http.login.config import LoginConfig
from loom.rest._selection import InterfaceCompilationError
from tests.unit.http.login.provider import ISSUER, FakeProvider

_SESSION = {"__Host-session", "__Host-activity"}
_REFUSED = "https://shop.example.com/?login=refused"
_UNAVAILABLE = "https://shop.example.com/?login=unavailable"


class Journey:
    """One person signing in with *browser* at *provider*."""

    def __init__(self, browser: TestClient, provider: FakeProvider) -> None:
        self.browser = browser
        self.provider = provider

    def leave(self, **query: str) -> httpx.Response:
        return self.browser.get("/auth/login", params=query)

    def come_back(self, answer: dict[str, str]) -> httpx.Response:
        return self.browser.get("/auth/callback", params=answer)

    def sign_in(self, **query: str) -> httpx.Response:
        return self.come_back(self.provider.sign_in(self.leave(**query).headers["location"]))

    @property
    def cookies(self) -> set[str]:
        return set(self.browser.cookies.keys())


@pytest.fixture
def journey(browser: TestClient, provider: FakeProvider) -> Journey:
    return Journey(browser, provider)


class TestSignIn:
    def test_the_person_returns_to_the_page_they_left_with_a_session(
        self, journey: Journey
    ) -> None:
        answer = journey.sign_in(back="/orders?page=2")

        assert answer.headers["location"] == "https://shop.example.com/orders?page=2"
        assert journey.cookies == _SESSION

    def test_the_cookies_are_out_of_reach_of_scripts_and_other_sites(
        self, journey: Journey
    ) -> None:
        cookies = {
            cookie.split("=", 1)[0]: cookie.split("; ")[1:]
            for answer in (journey.leave(), journey.sign_in())
            for cookie in answer.headers.get_list("set-cookie")
            if "Max-Age=0" not in cookie
        }

        assert cookies == {
            "__Host-login": ["HttpOnly", "Max-Age=600", "Path=/", "SameSite=lax", "Secure"],
            "__Host-session": ["HttpOnly", "Max-Age=43200", "Path=/", "SameSite=strict", "Secure"],
            "__Host-activity": ["HttpOnly", "Max-Age=3600", "Path=/", "SameSite=strict", "Secure"],
        }

    def test_the_refresh_token_is_not_readable_in_the_browser(self, journey: Journey) -> None:
        answer = journey.sign_in()

        assert "refresh-ada" not in str(answer.headers) + str(dict(journey.browser.cookies))

    def test_no_answer_is_stored_by_a_cache(self, journey: Journey) -> None:
        answers = (journey.leave(), journey.sign_in())

        assert {answer.headers["cache-control"] for answer in answers} == {"no-store"}

    @pytest.mark.parametrize(
        ("query", "prompt"), [({}, None), ({"prompt": "login"}, ["login"])], ids=["usual", "again"]
    )
    def test_the_provider_asks_for_credentials_again_only_on_request(
        self, query: dict[str, str], prompt: list[str] | None, journey: Journey
    ) -> None:
        address = journey.leave(**query).headers["location"]

        assert parse_qs(urlsplit(address).query).get("prompt") == prompt


class TestRefusal:
    @pytest.mark.parametrize(
        "alter",
        [
            lambda answer: {**answer, "state": "another"},
            lambda answer: {"code": answer["code"]},
            lambda answer: {"state": answer["state"], "error": "access_denied"},
            lambda answer: {**answer, "code": "stolen"},
            lambda answer: {**answer, "code": ""},
        ],
        ids=["state", "no-state", "denied", "code", "no-code"],
    )
    def test_an_answer_that_is_not_the_expected_one_opens_no_session(
        self, alter: Callable[[dict[str, str]], dict[str, str]], journey: Journey
    ) -> None:
        expected = journey.provider.sign_in(journey.leave().headers["location"])

        answer = journey.come_back(alter(expected))

        assert (answer.headers["location"], journey.cookies) == (_REFUSED, set())

    def test_an_answer_works_once(self, journey: Journey) -> None:
        answer = journey.provider.sign_in(journey.leave().headers["location"])
        journey.come_back(answer)

        assert journey.come_back(answer).headers["location"] == _REFUSED

    def test_an_answer_does_not_open_a_session_in_another_browser(self, journey: Journey) -> None:
        answer = journey.provider.sign_in(journey.leave().headers["location"])
        journey.browser.cookies.clear()

        assert journey.come_back(answer).headers["location"] == _REFUSED

    def test_an_attempt_expires(self, journey: Journey, monkeypatch: pytest.MonkeyPatch) -> None:
        answer = journey.provider.sign_in(journey.leave().headers["location"])
        later = time.time() + 601
        monkeypatch.setattr(time, "time", lambda: later)

        assert journey.come_back(answer).headers["location"] == _REFUSED

    def test_an_altered_cookie_is_ignored(self, journey: Journey) -> None:
        answer = journey.provider.sign_in(journey.leave().headers["location"])
        journey.browser.cookies.clear()

        refused = journey.browser.get(
            "/auth/callback", params=answer, headers={"cookie": "__Host-login=forged"}
        )

        assert refused.headers["location"] == _REFUSED

    @pytest.mark.parametrize(
        "claims",
        [
            {"nonce": "another"},
            {"nonce": None},
            {"aud": "another-client"},
            {"iss": "https://other.example.com"},
            {"exp": 1},
        ],
        ids=["nonce", "no-nonce", "audience", "issuer", "expired"],
    )
    def test_an_identity_token_for_someone_else_is_refused(
        self, claims: dict[str, Any], journey: Journey
    ) -> None:
        journey.provider.claims = claims

        assert (journey.sign_in().headers["location"], journey.cookies) == (_REFUSED, set())

    def test_an_identity_token_of_another_key_is_refused(self, journey: Journey) -> None:
        journey.provider.is_forged = True

        assert journey.sign_in().headers["location"] == _REFUSED

    def test_an_answer_without_identity_token_is_refused(self, journey: Journey) -> None:
        journey.provider.answer = (200, {"access_token": "a", "refresh_token": "r"})

        assert journey.sign_in().headers["location"] == _REFUSED


class TestReturnPage:
    @pytest.mark.parametrize(
        "back",
        [
            "https://evil.example.com",
            "//evil.example.com",
            "/\\evil.example.com",
            "https://shop.example.com@evil.example.com",
            "https://user@shop.example.com/",
            "http://shop.example.com/",
            "https://shop.example.com:8443/",
            "javascript:alert(1)",
            "/\t/evil.example.com",
            "https://[",
        ],
    )
    def test_a_page_outside_the_site_is_refused(self, back: str, journey: Journey) -> None:
        answer = journey.leave(back=back)

        assert (answer.status_code, journey.cookies) == (400, set())


class TestOutage:
    def test_leaving_while_the_provider_is_down_returns_to_the_site(
        self, journey: Journey, caplog: pytest.LogCaptureFixture
    ) -> None:
        journey.provider.is_down = True

        assert journey.leave().headers["location"] == _UNAVAILABLE
        assert HttpEvent.LOGIN_UNAVAILABLE in caplog.messages

    def test_the_provider_is_reached_again_once_it_is_back(self, journey: Journey) -> None:
        journey.provider.is_down = True
        journey.leave()
        journey.provider.is_down = False

        journey.sign_in()

        assert journey.cookies == _SESSION

    @pytest.mark.parametrize(
        "answer",
        [
            (400, {"error": "a trigger failed"}),
            (401, {"error": "invalid_client"}),
            (503, {}),
        ],
        ids=["trigger", "client", "outage"],
    )
    def test_a_failure_of_the_provider_is_not_blamed_on_the_person(
        self, answer: tuple[int, dict[str, Any]], journey: Journey
    ) -> None:
        journey.provider.answer = answer

        assert journey.sign_in().headers["location"] == _UNAVAILABLE

    @pytest.mark.parametrize("error", ["server_error", "temporarily_unavailable"])
    def test_a_provider_that_sends_the_person_back_with_its_own_failure_is_reported(
        self, error: str, journey: Journey
    ) -> None:
        expected = journey.provider.sign_in(journey.leave().headers["location"])

        answer = journey.come_back({"state": expected["state"], "error": error})

        assert answer.headers["location"] == _UNAVAILABLE

    def test_what_the_provider_says_of_its_failure_stays_out_of_the_log(
        self, journey: Journey, caplog: pytest.LogCaptureFixture
    ) -> None:
        journey.provider.answer = (400, {"error": "echo", "error_description": "refresh-ada"})

        journey.sign_in()

        assert "OAuthError" in caplog.text
        assert "refresh-ada" not in caplog.text

    def test_a_slow_provider_is_not_waited_for_longer_than_the_limit(
        self, journey: Journey, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        answer = journey.provider.sign_in(journey.leave().headers["location"])
        monkeypatch.setattr(_authlib, "_TIMEOUT_SECONDS", 0.2)
        journey.provider.delay = 0.15

        assert journey.come_back(answer).headers["location"] == _UNAVAILABLE

    def test_a_session_too_large_for_a_cookie_is_reported(self, journey: Journey) -> None:
        journey.provider.refresh_token = "x" * 3000

        assert (journey.sign_in().headers["location"], journey.cookies) == (_UNAVAILABLE, set())

    def test_a_provider_that_gives_no_refresh_token_is_reported(self, journey: Journey) -> None:
        journey.provider.refresh_token = None

        assert journey.sign_in().headers["location"] == _UNAVAILABLE

    @pytest.mark.parametrize("issuer", ["https://other.example.com", f"{ISSUER}/"])
    def test_a_discovery_document_of_another_issuer_is_not_trusted(
        self, issuer: str, journey: Journey
    ) -> None:
        journey.provider.issuer = issuer

        assert journey.leave().headers["location"] == _UNAVAILABLE


class TestMounting:
    def test_an_interface_on_the_same_route_is_refused(self, config: LoginConfig) -> None:
        app = FastAPI()
        app.add_api_route("/auth/login", lambda: None, methods=["GET"])
        routes = LoginRoutes.from_config(config)

        with pytest.raises(InterfaceCompilationError, match="reserved for the login"):
            routes.mount_on(app)

    def test_a_catch_all_route_does_not_hide_the_login(
        self, config: LoginConfig, provider: FakeProvider
    ) -> None:
        del provider
        app = FastAPI()
        app.add_api_route("/{anything:path}", lambda: None, methods=["GET"])
        LoginRoutes.from_config(config).mount_on(app)

        with TestClient(app, base_url=config.origin, follow_redirects=False) as browser:
            assert browser.get("/auth/login").status_code == 303


@pytest.mark.parametrize(
    "value",
    [
        Attempt(page="/", state="secret-1", nonce="secret-2", verifier="secret-3"),
        Session(id="1", token="secret-4", started=0),
    ],
    ids=["attempt", "session"],
)
def test_no_display_shows_what_must_stay_secret(value: Attempt | Session) -> None:
    assert "secret" not in repr(value) + repr(value.__rich_repr__())
