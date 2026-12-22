"""Authentication is decided at the matched route, in each runtime.

A private route asks the lock before it reads its body or runs its use case;
a public one never asks the mechanism, so a token sent to it is ignored and
it keeps answering while the mechanism is down.
"""

from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from loom.http.auth._jwt import INVALID_TOKEN_CHALLENGE
from loom.http.auth.errors import AuthenticationUnavailable
from loom.testing import LambdaTestClient
from loom.testing.jwt_auth import TEST_AUDIENCE
from tests.helpers.authenticators import FailingAuthenticator, RecordingAuthenticator
from tests.unit.http.doubles import SignToken
from tests.unit.http.fastapi.rest.doubles import AnonymousWalk, CustomClient

PublicClient = TestClient | LambdaTestClient

_ANONYMOUS_ANSWERS = {
    ("DELETE", "/products/7"): 401,
    ("GET", "/items/"): 200,
    ("GET", "/items/7"): 404,
    ("GET", "/products/7"): 200,
    ("GET", "/shelves/7"): 401,
    ("GET", "/yaml-items/"): 200,
    ("GET", "/yaml-items/7"): 404,
    ("HEAD", "/items/"): 405,
    ("HEAD", "/items/7"): 405,
    ("HEAD", "/products/7"): 405,
    ("HEAD", "/shelves/7"): 405,
    ("HEAD", "/yaml-items/"): 405,
    ("HEAD", "/yaml-items/7"): 405,
    ("POST", "/items/"): 401,
    ("POST", "/yaml-items/"): 401,
}
"""What every REST route answers a caller without credentials: only declared reads open."""

_OUTAGE = "https://idp.internal/jwks unreachable"

_CHALLENGES = [
    pytest.param({}, "Bearer", id="no-token"),
    pytest.param({"authorization": "Bearer garbage"}, INVALID_TOKEN_CHALLENGE, id="bad"),
]


class TestPublicRoutes:
    def test_every_route_but_the_declared_public_ones_refuses_an_anonymous_caller(
        self, public_client: PublicClient, anonymous_walk: AnonymousWalk
    ) -> None:
        """``HEAD`` beside a public ``GET`` opens nothing, and ``/shelves/7`` meets the private
        template, mounted first, before the public one."""
        assert anonymous_walk(public_client) == _ANONYMOUS_ANSWERS

    def test_a_root_path_changes_no_answer(
        self, public_app: FastAPI, anonymous_walk: AnonymousWalk
    ) -> None:
        """The decision reads the matched route, never the raw path a proxy prefixes."""
        with TestClient(public_app, root_path="/api") as client:
            assert anonymous_walk(client) == _ANONYMOUS_ANSWERS

    def test_a_public_template_is_served_by_method(self, public_client: PublicClient) -> None:
        read, delete = public_client.get("/products/7"), public_client.delete("/products/7")

        assert (read.status_code, read.json(), delete.status_code) == (200, True, 401)

    def test_a_valid_token_opens_the_overlapping_private_route(
        self, public_client: PublicClient, sign: SignToken
    ) -> None:
        bearer = {"authorization": f"Bearer {sign(aud=TEST_AUDIENCE)}"}

        reply = public_client.get("/shelves/east", headers=bearer)

        assert (reply.status_code, reply.json()) == (200, "east")


class TestPrivateRouteLock:
    @pytest.mark.parametrize(
        ("method", "url", "body"),
        [
            pytest.param("POST", "/items/", b"not json", id="body-not-json"),
            pytest.param("DELETE", "/products/abc?unknown=1", b"", id="bad-path-and-query"),
        ],
    )
    @pytest.mark.parametrize(("headers", "challenge"), _CHALLENGES)
    def test_a_refused_caller_gets_the_challenge_before_the_request_is_resolved(
        self,
        method: str,
        url: str,
        body: bytes,
        headers: dict[str, str],
        challenge: str,
        public_client: PublicClient,
    ) -> None:
        """A body, path parameter or query parameter that would answer ``400`` or ``422`` once
        resolved never is: the lock answers first."""
        reply = public_client.request(method, url, content=body, headers=headers)

        assert (reply.status_code, reply.headers["www-authenticate"]) == (401, challenge)

    @pytest.mark.parametrize(
        ("method", "url", "body"),
        [
            pytest.param("POST", "/items/", b"not json", id="body-not-json"),
            pytest.param("DELETE", "/products/1?profile=x", b"", id="refused-query"),
        ],
    )
    @pytest.mark.parametrize(("headers", "challenge"), _CHALLENGES)
    def test_a_route_that_lost_its_wrapper_still_refuses_before_reading_its_input(
        self,
        method: str,
        url: str,
        body: bytes,
        headers: dict[str, str],
        challenge: str,
        included_router_client: TestClient,
    ) -> None:
        """The handler asks the lock before it reads the query or the body, wrapper or not."""
        reply = included_router_client.request(method, url, content=body, headers=headers)

        assert (reply.status_code, reply.headers["www-authenticate"]) == (401, challenge)

    def test_the_mechanism_verifies_each_request_exactly_once(
        self,
        custom_public_client: CustomClient,
        recording_jwt: RecordingAuthenticator,
        sign: SignToken,
    ) -> None:
        client = custom_public_client(recording_jwt)
        bearer = {"authorization": f"Bearer {sign(aud=TEST_AUDIENCE)}"}

        client.get("/shelves/east", headers=bearer)
        client.get("/shelves/west", headers=bearer)

        assert recording_jwt.seen == ["/shelves/east", "/shelves/west"]

    @pytest.mark.parametrize(
        ("path", "status"),
        [
            pytest.param("/shelves/east", 503, id="private"),
            pytest.param("/products/7", 200, id="public"),
        ],
    )
    def test_an_unavailable_mechanism_closes_only_private_routes(
        self, path: str, status: int, custom_public_client: CustomClient
    ) -> None:
        client = custom_public_client(FailingAuthenticator(AuthenticationUnavailable(_OUTAGE)))

        assert client.get(path, headers={"authorization": "Bearer t"}).status_code == status


class TestPublicRouteIgnoresCredentials:
    @pytest.mark.parametrize(
        "token",
        [
            pytest.param({"key": "garbage"}, id="bad-signature"),
            pytest.param({"aud": TEST_AUDIENCE, "expires_in": -60}, id="expired"),
            pytest.param({"aud": TEST_AUDIENCE}, id="valid"),
        ],
    )
    def test_a_public_route_runs_anonymous_without_asking_the_mechanism(
        self,
        token: dict[str, object],
        custom_public_client: CustomClient,
        recording_jwt: RecordingAuthenticator,
        sign: SignToken,
    ) -> None:
        """QC7: whatever the token, the use case sees ``ANONYMOUS`` and nothing verifies it."""
        reply = custom_public_client(recording_jwt).get(
            "/products/7", headers={"authorization": f"Bearer {sign(**token)}"}
        )

        assert (reply.status_code, reply.json(), recording_jwt.seen) == (200, True, [])
