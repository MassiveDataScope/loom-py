"""An open session: tokens for the page, how long it lasts, and signing out."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

from loom.http._cors import CorsConfig
from loom.http.event import HttpEvent
from loom.http.login._authlib import AuthlibProvider
from loom.http.login._login import Grant, Login
from loom.http.login._origins import Origins
from loom.http.login._session import Remaining, Session
from loom.http.login.config import LoginConfig, LoginExpiry
from tests.unit.http.login.journey import Journey
from tests.unit.http.login.provider import FakeProvider

type SecondsPass = Callable[[int], None]

_SHOP = "https://shop.example.com"
_OWN = {"origin": _SHOP}


@pytest.fixture
def seconds_pass(monkeypatch: pytest.MonkeyPatch) -> SecondsPass:
    """Move the clock this many seconds from now, for the application and the browser."""
    now = [time.time()]
    monkeypatch.setattr(time, "time", lambda: now[0])

    def move(seconds: int) -> None:
        now[0] += seconds

    return move


@pytest.fixture
def page(seconds_pass: SecondsPass, journey: Journey) -> TestClient:
    """The browser of a person who has just signed in, on a page of the application."""
    del seconds_pass
    journey.sign_in()
    journey.browser.headers.update(_OWN)
    return journey.browser


class TestToken:
    def test_the_page_gets_an_access_token_and_how_long_it_lasts(self, page: TestClient) -> None:
        answer = page.post("/auth/token")

        assert (answer.status_code, answer.json()) == (200, {"token": "access-1", "seconds": 600})
        assert answer.headers["cache-control"] == "no-store"

    def test_a_rotated_refresh_token_replaces_the_one_used(
        self, page: TestClient, provider: FakeProvider
    ) -> None:
        provider.rotates = True

        tokens = [page.post("/auth/token").json()["token"] for _ in range(3)]

        assert tokens == ["access-1", "access-2", "access-3"]

    def test_a_session_ended_at_the_provider_ends_here(
        self, page: TestClient, provider: FakeProvider, journey: Journey
    ) -> None:
        provider.revoked.append("refresh-ada")

        answer = page.post("/auth/token")

        assert (answer.status_code, journey.cookies) == (401, set())

    @pytest.mark.parametrize(
        "failure", [(400, {"error": "a trigger failed"}), (200, {}), (503, {})]
    )
    def test_an_outage_keeps_the_session(
        self,
        failure: tuple[int, dict[str, Any]],
        page: TestClient,
        provider: FakeProvider,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        provider.answer = failure

        assert page.post("/auth/token").status_code == 503
        assert HttpEvent.LOGIN_UNAVAILABLE in caplog.messages

        provider.answer = None
        assert page.post("/auth/token").status_code == 200


class TestExpiry:
    def test_asking_the_time_or_a_token_does_not_extend_the_session(
        self, page: TestClient, seconds_pass: SecondsPass
    ) -> None:
        seconds_pass(3000)
        page.post("/auth/token")

        assert page.get("/auth/time").json() == {"idle": 600, "total": 40200}

    def test_a_use_extends_the_idle_time_and_not_the_total(
        self, page: TestClient, seconds_pass: SecondsPass
    ) -> None:
        seconds_pass(3000)
        extended = page.post("/auth/extend").json()

        assert extended == page.get("/auth/time").json() == {"idle": 3600, "total": 40200}

    @pytest.mark.parametrize(
        ("method", "path"),
        [("POST", "/auth/token"), ("POST", "/auth/extend")],
    )
    def test_an_idle_session_ends_and_cannot_be_extended(
        self, method: str, path: str, page: TestClient, seconds_pass: SecondsPass, journey: Journey
    ) -> None:
        seconds_pass(3600)

        answer = page.request(method, path)

        assert (answer.status_code, answer.json()["detail"]["code"]) == (401, "unauthenticated")
        assert journey.cookies == set()

    def test_a_session_in_use_ends_at_its_total(
        self, page: TestClient, seconds_pass: SecondsPass
    ) -> None:
        statuses = []
        for _ in range(12):
            seconds_pass(3599)
            statuses.append(page.post("/auth/extend").status_code)
        seconds_pass(12)

        assert statuses == [200] * 12
        assert page.get("/auth/time").status_code == 401

    def test_the_idle_time_left_is_never_over_the_total(self) -> None:
        session = Session.begin("token", now=0)

        left = session.used_at(90).remaining(LoginExpiry(idle=50, total=100), now=90)

        assert left == Remaining(idle=10, total=10)

    def test_the_activity_of_another_session_does_not_keep_this_one_open(
        self, page: TestClient, seconds_pass: SecondsPass, journey: Journey
    ) -> None:
        session = page.cookies["__Host-session"]
        seconds_pass(3600)
        journey.sign_in()
        other = page.cookies["__Host-activity"]
        page.cookies.clear()

        answer = page.get(
            "/auth/time",
            headers={"cookie": f"__Host-session={session}; __Host-activity={other}"},
        )

        assert answer.status_code == 401


class TestLogout:
    def test_the_session_is_revoked_and_the_person_sent_to_the_provider(
        self, page: TestClient, provider: FakeProvider, journey: Journey
    ) -> None:
        address = urlsplit(page.post("/auth/logout").json()["address"])

        assert (provider.revoked, journey.cookies) == (["refresh-ada"], set())
        assert (address.path, parse_qs(address.query)) == (
            "/logout",
            {
                "client_id": ["shop-web"],
                "post_logout_redirect_uri": [_SHOP],
                "logout_uri": [_SHOP],
            },
        )

    def test_a_person_without_session_can_still_leave_the_provider(
        self, browser: TestClient, provider: FakeProvider
    ) -> None:
        answer = browser.post("/auth/logout", headers=_OWN)

        assert urlsplit(answer.json()["address"]).path == "/logout"
        assert provider.revoked == []

    def test_a_failed_revocation_closes_the_session_and_is_logged(
        self,
        page: TestClient,
        provider: FakeProvider,
        journey: Journey,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        provider.answer = (503, {})

        answer = page.post("/auth/logout")

        assert (answer.status_code, journey.cookies) == (200, set())
        assert HttpEvent.LOGOUT_INCOMPLETE in caplog.messages
        assert urlsplit(answer.json()["address"]).path == "/logout"

    def test_a_provider_without_logout_page_leaves_the_person_in_the_site(
        self, journey: Journey
    ) -> None:
        journey.provider.has_logout = False
        journey.sign_in()

        answer = journey.browser.post("/auth/logout", headers=_OWN)

        assert (answer.json(), journey.cookies) == ({"address": _SHOP}, set())

    def test_the_provider_is_asked_for_everything_at_once(
        self, config: LoginConfig, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        async def sign_out() -> str | None:
            both = asyncio.Barrier(2)

            async def revoke(token: str) -> None:
                await both.wait()

            async def logout_address() -> str:
                await both.wait()
                return "https://idp.example.com/logout"

            provider = AuthlibProvider(config)
            monkeypatch.setattr(provider, "revoke", revoke)
            monkeypatch.setattr(provider, "logout_address", logout_address)
            async with asyncio.timeout(5):
                return await Login(provider).logout(Session.begin("refresh-ada", now=0))

        assert asyncio.run(sign_out()) == "https://idp.example.com/logout"

    def test_a_provider_that_is_down_does_not_keep_the_person_in(
        self, browser: TestClient, provider: FakeProvider
    ) -> None:
        provider.is_down = True

        assert browser.post("/auth/logout", headers=_OWN).json() == {"address": _SHOP}


class TestCrossSiteRequests:
    @pytest.mark.parametrize("path", ["/auth/token", "/auth/extend", "/auth/logout"])
    @pytest.mark.parametrize(
        "headers",
        [
            {},
            {"origin": "null"},
            {"origin": "https://evil.example.com"},
            {"origin": "https://blog.example.com", "sec-fetch-site": "same-site"},
        ],
        ids=["unsaid", "null", "other-site", "sibling"],
    )
    def test_a_request_from_another_site_is_refused_and_changes_nothing(
        self, headers: dict[str, str], path: str, page: TestClient, provider: FakeProvider
    ) -> None:
        del page.headers["origin"]

        answer = page.post(path, headers=headers)

        assert (answer.status_code, answer.json()["detail"]["code"]) == (403, "csrf_rejected")
        assert (provider.refreshes, provider.revoked) == (0, [])
        assert page.get("/auth/time").status_code == 200

    @pytest.mark.parametrize(
        "headers",
        [_OWN, {"sec-fetch-site": "same-origin"}, {"origin": "https://admin.example.com"}],
        ids=["own", "same-origin", "listed"],
    )
    def test_the_site_and_the_listed_origins_are_accepted(self, headers: dict[str, str]) -> None:
        cors = CorsConfig(allow_origins=("https://admin.example.com",), allow_credentials=True)

        assert Origins(_SHOP, cors).allows(headers)

    def test_an_origin_listed_without_credentials_cannot_act_on_the_session(self) -> None:
        cors = CorsConfig(allow_origins=("https://blog.example.com",))

        assert not Origins(_SHOP, cors).allows({"origin": "https://blog.example.com"})

    def test_a_link_from_another_site_does_not_close_the_session(self, page: TestClient) -> None:
        page.cookies.clear()

        answer = page.get("/auth/time")

        assert (answer.status_code, "set-cookie" in answer.headers) == (401, False)


def test_no_display_shows_a_token() -> None:
    assert repr(Grant(access="secret-1", seconds=600, refresh="secret-2")) == "Grant(seconds=600)"
