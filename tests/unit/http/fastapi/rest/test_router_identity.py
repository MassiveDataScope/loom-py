"""The router hands the verified caller to the executor, one per request.

``loom.http.fastapi._rest.router`` is the single place in the REST layer that reads the
ambient identity; from there the caller travels as an explicit argument.  These
tests pin that hand-off and, above all, that two concurrent requests never see
each other's caller.
"""

from __future__ import annotations

import asyncio

from tests.helpers.authenticators import SUBJECT_HEADER
from tests.unit.http.fastapi.rest.doubles import Whoami

_ALICE = {SUBJECT_HEADER: "alice"}
_BOB = {SUBJECT_HEADER: "bob"}
_ANONYMOUS = {"subject": "", "mechanism": ""}


class TestRouterIdentity:
    async def test_the_verified_caller_reaches_the_use_case(self, whoami: Whoami) -> None:
        """The declared identity parameter is filled from the request context."""
        assert await whoami(_ALICE) == {"subject": "alice", "mechanism": "header"}

    async def test_an_unauthenticated_request_yields_the_anonymous_caller(
        self, whoami: Whoami
    ) -> None:
        """The router always delivers an identity; without one it is explicitly anonymous."""
        assert await whoami({}) == _ANONYMOUS

    async def test_concurrent_requests_never_cross_callers(self, whoami: Whoami) -> None:
        """Two in-flight requests with different callers must not leak into each other."""
        alice, bob = await asyncio.gather(whoami(_ALICE), whoami(_BOB))

        assert (alice["subject"], bob["subject"]) == ("alice", "bob")

    async def test_a_second_request_on_the_same_client_does_not_inherit_the_first_caller(
        self, whoami: Whoami
    ) -> None:
        """A reused context must not inherit the previous caller."""
        await whoami(_ALICE)

        assert await whoami({}) == _ANONYMOUS
