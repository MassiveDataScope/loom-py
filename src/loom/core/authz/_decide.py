"""Access, listing and delegation decisions from a subject's live grants."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from operator import attrgetter

from loom.core.authz._grants import Grant, require_aware
from loom.core.authz._roles import Permission, RoleCatalog
from loom.core.authz._scope import Scope


@dataclass(frozen=True, slots=True)
class Decision:
    """Outcome of an access check, truthy when allowed.

    Attributes:
        is_allowed: Whether the permission is held on the scope.
        grant: The grant that allowed it; ``None`` when denied.
    """

    is_allowed: bool
    grant: Grant | None

    def __post_init__(self) -> None:
        """Reject a decision whose grant disagrees with :attr:`is_allowed`."""
        if self.is_allowed != (self.grant is not None):
            raise ValueError("A decision names a grant exactly when it allows.")

    def __bool__(self) -> bool:
        """Return :attr:`is_allowed`."""
        return self.is_allowed

    def require(self, permission: Permission, *, at: Scope, catalog: RoleCatalog) -> None:
        """Raise PermissionError unless this decision's grant holds *permission* over *at*.

        Raises:
            PermissionError: Naming why: the decision is denied, its grant's role
                lacks *permission*, or its grant does not cover *at*.
        """
        grant = self.grant
        if not self or grant is None:
            raise PermissionError("the decision is denied")
        if grant.role not in catalog.roles_with(permission):
            raise PermissionError(f"role {grant.role!r} lacks {permission}")
        if not grant.scope.covers(at):
            raise PermissionError(f"grant on {grant.scope} does not cover {at}")


@dataclass(frozen=True, slots=True)
class GrantCheck:
    """Outcome of a delegation check, truthy when allowed.

    Attributes:
        is_allowed: Whether the granter may hand out or remove the role there.
        missing_permissions: Permissions the granter lacks on that scope.
    """

    is_allowed: bool
    missing_permissions: frozenset[Permission]

    def __post_init__(self) -> None:
        """Reject a check whose :attr:`is_allowed` disagrees with :attr:`missing_permissions`."""
        if self.is_allowed == bool(self.missing_permissions):
            raise ValueError("A grant check allows exactly when nothing is missing.")

    def __bool__(self) -> bool:
        """Return :attr:`is_allowed`."""
        return self.is_allowed


@dataclass(frozen=True, slots=True, init=False)
class SubjectGrants:
    """Decide what one subject may do with its grants alive at an instant.

    Attributes:
        catalog: The product's roles.
        grants: The subject's grants that are alive at the given instant.
    """

    catalog: RoleCatalog
    grants: tuple[Grant, ...]

    def __init__(
        self, catalog: RoleCatalog, grants: Iterable[Grant], *, now: datetime | None = None
    ) -> None:
        """Keep the grants alive at *now*.

        Raises:
            TypeError: When *now* is not a datetime.
            ValueError: When *now* is naive or omitted with an expiring grant.
        """
        if now is not None:
            require_aware("now", now)
        given_grants = tuple(grants)
        if now is None and any(grant.expires_at is not None for grant in given_grants):
            raise ValueError("A grant that expires needs now= to decide whether it is alive.")
        object.__setattr__(self, "catalog", catalog)
        object.__setattr__(
            self, "grants", tuple(grant for grant in given_grants if grant.is_alive_at(now))
        )

    def decide(self, permission: Permission, scope: Scope) -> Decision:
        """Decide whether the subject holds *permission* on *scope*.

        A live grant allows access when its role holds the permission and its
        scope covers *scope*; a grant whose role the catalog does not declare
        allows nothing. Of the grants that allow access, the decision names the
        one with the lowest :attr:`Grant.precedence`, whatever their order.

        Raises:
            UnknownPermissionError: When *permission* is not declared in the catalog.
        """
        roles = self.catalog.roles_with(permission)
        allowing = (
            grant for grant in self.grants if grant.role in roles and grant.scope.covers(scope)
        )
        winner = min(allowing, key=attrgetter("precedence"), default=None)
        return Decision(winner is not None, winner)

    def scopes_with(self, permission: Permission) -> frozenset[Scope]:
        """Return the outermost scopes on which the subject holds *permission*.

        This minimal set covers everything reachable. Filter a candidate by
        calling :meth:`Scope.covers` once per returned scope against it.

        Raises:
            UnknownPermissionError: When *permission* is not declared in the catalog.
        """
        roles = self.catalog.roles_with(permission)
        scopes = {grant.scope for grant in self.grants if grant.role in roles}
        return frozenset(scope for scope in scopes if scope.is_outermost_in(scopes))

    def can_grant(self, role: str, scope: Scope, *, delegate: Permission) -> GrantCheck:
        """Decide whether the subject may assign *role* on *scope*.

        The subject needs *delegate* and every permission of *role* on *scope*.

        Raises:
            UnknownRoleError: When *role* is not declared in the catalog.
            UnknownPermissionError: When *delegate* is not declared in the catalog.
        """
        needed = {delegate, *self.catalog.role(role).permissions}
        return self._delegation_check(needed, scope)

    def can_revoke(self, grant: Grant, *, delegate: Permission) -> GrantCheck:
        """Decide whether the subject may remove *grant*.

        Revocation requires the same permissions as assignment regardless of
        the target grant's expiry. An undeclared role requires only *delegate*.

        Raises:
            UnknownPermissionError: When *delegate* is not declared in the catalog.
        """
        needed = {delegate, *(self.catalog.permissions_of(grant.role) or frozenset())}
        return self._delegation_check(needed, grant.scope)

    def _delegation_check(self, needed: Iterable[Permission], scope: Scope) -> GrantCheck:
        missing_permissions = frozenset(
            permission for permission in needed if not self.decide(permission, scope)
        )
        return GrantCheck(not missing_permissions, missing_permissions)
