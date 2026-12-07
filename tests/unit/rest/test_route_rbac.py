"""Declarative route authorization: ``requires_roles`` (RBAC level 1).

The route states which roles may reach it, and the router enforces that before
the use case exists.  A denied caller must not cause a single line of business
code to run — not even the constructor, which is where repositories and
sessions get resolved.
"""

from __future__ import annotations

from loom.core.identity import Identity
from loom.testing import make
from tests.unit.rest.doubles import BUILDS, GetReport

_ADMIN = "admin"
_READER = "reader"


def _caller(*roles: str) -> Identity:
    return make(Identity, subject="user-1", roles=roles, mechanism="test")


class TestRouteRoles:
    def test_a_caller_holding_the_required_role_is_served(self, get_report: GetReport) -> None:
        """The happy path: the declared role is held, the use case runs."""
        response = get_report(_caller(_ADMIN), route_roles=(_ADMIN,))
        assert (response.status_code, response.json()) == (200, {"status": "ok"})

    def test_a_caller_without_the_required_role_is_refused(self, get_report: GetReport) -> None:
        """A role the caller does not hold is a 403, not a 404 or a 500."""
        response = get_report(_caller(_READER), route_roles=(_ADMIN,))
        assert response.status_code == 403

    def test_a_refused_caller_never_reaches_the_use_case(self, get_report: GetReport) -> None:
        """Authorization runs before construction: no repository is even resolved."""
        get_report(_caller(_READER), route_roles=(_ADMIN,))
        assert BUILDS == []

    def test_a_served_caller_does_reach_the_use_case(self, get_report: GetReport) -> None:
        """The negative test above is only meaningful if the positive one builds it."""
        get_report(_caller(_ADMIN), route_roles=(_ADMIN,))
        assert BUILDS == ["ReportUseCase"]

    def test_an_unauthenticated_caller_is_refused(self, get_report: GetReport) -> None:
        """Fail-closed: no identity cannot mean 'no restriction'."""
        response = get_report(None, route_roles=(_ADMIN,))
        assert response.status_code == 403

    def test_an_unauthenticated_caller_never_reaches_the_use_case(
        self, get_report: GetReport
    ) -> None:
        """The absence of an identity stops the request just as a wrong role does."""
        get_report(None, route_roles=(_ADMIN,))
        assert BUILDS == []

    def test_holding_any_of_the_declared_roles_is_enough(self, get_report: GetReport) -> None:
        """``requires_roles`` is a set of alternatives, not a conjunction."""
        response = get_report(_caller(_READER), route_roles=(_ADMIN, _READER))
        assert response.status_code == 200

    def test_a_route_without_declared_roles_stays_open(self, get_report: GetReport) -> None:
        """RBAC is opt-in: routes that declare nothing keep their current behaviour."""
        response = get_report(None)
        assert response.status_code == 200

    def test_the_denial_uses_the_standard_error_body(self, get_report: GetReport) -> None:
        """Denials carry code and trace_id like every other framework error."""
        detail = get_report(_caller(_READER), route_roles=(_ADMIN,)).json()["detail"]
        assert (detail["code"], "trace_id" in detail) == ("forbidden", True)

    def test_the_denial_does_not_disclose_the_required_roles(self, get_report: GetReport) -> None:
        """The response must not become an oracle about the route's policy."""
        detail = get_report(_caller(_READER), route_roles=(_ADMIN,)).json()["detail"]
        assert _ADMIN not in detail["message"]


class TestInterfaceDefaultRoles:
    def test_the_interface_default_applies_to_its_routes(self, get_report: GetReport) -> None:
        """Declaring once on the interface protects every route it exposes."""
        response = get_report(_caller(_READER), interface_roles=(_ADMIN,))
        assert response.status_code == 403

    def test_the_interface_default_serves_a_holder(self, get_report: GetReport) -> None:
        """The inherited declaration is a real check, not a blanket denial."""
        response = get_report(_caller(_ADMIN), interface_roles=(_ADMIN,))
        assert response.status_code == 200

    def test_a_route_declaration_overrides_the_interface_default(
        self, get_report: GetReport
    ) -> None:
        """Route level wins, exactly like pagination and profile defaults."""
        response = get_report(_caller(_READER), route_roles=(_READER,), interface_roles=(_ADMIN,))
        assert response.status_code == 200
