"""``loom.testing.jwt_test_auth``: a compliant JWT setup whose secret signs its tokens."""

from __future__ import annotations

import pytest

from loom.http.auth._jwt import JwtAuthenticator
from loom.http.auth.abc import RequestCredentials
from loom.testing import jwt_test_auth, make


class TestJwtTestAuth:
    async def test_the_helper_mints_tokens_its_config_accepts(self) -> None:
        auth = jwt_test_auth()

        credentials = make(
            RequestCredentials, headers={"authorization": f"Bearer {auth.token('ada')}"}, path="/"
        )

        identity = await JwtAuthenticator(auth.config).authenticate(credentials)

        assert identity is not None
        assert identity.subject == "ada"
        assert auth.config.audience
        assert auth.config.issuer

    def test_it_refuses_to_override_its_own_key(self) -> None:
        with pytest.raises(ValueError, match="algorithms"):
            jwt_test_auth(algorithms=("HS512",))

    def test_the_testing_helper_hides_its_secret(self) -> None:
        auth = jwt_test_auth()

        assert auth.secret not in repr(auth)
