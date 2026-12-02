"""Role resolution of the SQL pillar: which roles one query on a connection runs as.

Two paths share one allowlist. Work with no caller takes the roles it is
given, each checked against the connection allowlist, or the connection's
``default_role``. Work on behalf of a caller derives the roles from the
VERIFIED identity the authentication middleware published, never from the
request body, which may only narrow them. That path is fail-closed: an
anonymous caller or one holding no allowlisted role is denied, and
``default_role`` is never a fallback once a connection binds roles to
identity. On both paths a role asked for twice runs once.

This module knows nothing about tokens or claims: whichever mechanism
authenticated the caller, it sees the same
:class:`~loom.core.identity.identity.Identity`.
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Sequence
from dataclasses import dataclass
from enum import StrEnum
from typing import NoReturn, Self

from loom.core.identity import Identity
from loom.core.log_names import LogField
from loom.core.logger.subject import SubjectHasher
from loom.core.stores.event import StoresEvent, StoresKey
from loom.core.stores.sql.abc.errors import (
    RoleNotAllowedError,
    RoleRequiredError,
    RolesNotBoundError,
)
from loom.core.stores.sql.config import SqlConnectionConfig

_logger = logging.getLogger(__name__)


class _Denial(StrEnum):
    """Why a request was denied; recorded server-side only."""

    NO_IDENTITY = "no_identity"
    NO_ROLE = "no_role"
    NO_ALLOWLISTED_ROLE = "no_allowlisted_role"


@dataclass(frozen=True, slots=True)
class ConnectionRoles:
    """The database roles one SQL connection may run a query as.

    Attributes:
        connection: Name of the connection, for errors and the audit log.
        allowed: The connection allowlist, the ceiling of every resolution.
        default: The role of a query that asks for none on the path with no
            caller; ``None`` refuses such a query.
    """

    connection: str
    allowed: frozenset[str]
    default: str | None

    @classmethod
    def from_config(cls, connection: str, config: SqlConnectionConfig) -> Self:
        """The roles of the connection named *connection*, configured by *config*."""
        return cls(connection, frozenset(config.allowed_roles), config.default_role)

    def roles_for_system(self, requested: Sequence[str] | None) -> tuple[str, ...]:
        """Roles for work with no caller: the requested ones if allowed, else the default.

        A requested sequence is checked per role and never silently filtered.

        Returns:
            The requested roles without repeats, or ``(default,)`` when none
            is requested.

        Raises:
            RoleNotAllowedError: A requested role is outside the allowlist.
            RoleRequiredError: Nothing was requested and there is no default role.
        """
        if requested:
            return self._narrowed(requested, self.allowed)
        if self.default is not None:
            return (self.default,)
        raise RoleRequiredError(self.connection)

    def roles_for_identity(
        self, identity: Identity, requested: Sequence[str] | None, *, roles_bound: bool
    ) -> tuple[str, ...]:
        """Roles for a caller: its own allowlisted roles, narrowed to ``requested``.

        Args:
            identity: Verified caller published by the authentication middleware.
            requested: Roles asked for in the body; they may only narrow.
            roles_bound: Whether the authentication mechanism binds roles to
                the identity. ``False`` means the connection declares no
                binding and is single-role by config: *requested* is returned
                as given, for :meth:`roles_for_system` to judge.

        Returns:
            The effective roles for this single request.

        Raises:
            RolesNotBoundError: The identity is anonymous or holds no allowlisted role.
            RoleNotAllowedError: A requested role is not one the caller holds.
        """
        if not roles_bound:
            return tuple(requested or ())
        held = self._held_by(identity)
        if not requested:
            return held
        return self._narrowed(requested, held)

    def _held_by(self, identity: Identity) -> tuple[str, ...]:
        if not identity.is_authenticated:
            self._deny(identity, _Denial.NO_IDENTITY)
        if not identity.roles:
            self._deny(identity, _Denial.NO_ROLE)
        held = tuple(role for role in identity.roles if role in self.allowed)
        if not held:
            self._deny(identity, _Denial.NO_ALLOWLISTED_ROLE)
        return held

    def _narrowed(self, requested: Sequence[str], permitted: Collection[str]) -> tuple[str, ...]:
        for role in requested:
            if role not in permitted:
                raise RoleNotAllowedError(role, connection=self.connection)
        return tuple(dict.fromkeys(requested))

    def _deny(self, identity: Identity, reason: _Denial) -> NoReturn:
        """Log the precise reason of a denial server-side, then refuse with a generic error."""
        _logger.warning(
            StoresEvent.ROLE_AUTHORIZATION_DENIED,
            extra={
                StoresKey.CONNECTION: self.connection,
                **SubjectHasher.installed().fields(identity.subject),
                StoresKey.MECHANISM: identity.mechanism,
                LogField.REASON: reason,
            },
        )
        raise RolesNotBoundError(self.connection)
