"""Projection of verified token claims onto the caller's identity."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from loom.core.identity import RESERVED_ATTRIBUTE_PREFIX, Identity
from loom.http.auth.config import ATTRIBUTE_CLAIM_PREFIX, RESERVED_CLAIMS
from loom.http.event import HttpEvent

_logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class IdentityClaims:
    """Which verified claims make up an identity, whoever verified them.

    Attributes:
        mechanism: Label recorded on every identity built.
        subject_claim: The claim that identifies the caller.
        roles_claim: The claim that grants roles; ``None`` grants none.
        required: The claims that must carry exactly this text.
    """

    mechanism: str
    subject_claim: str
    roles_claim: str | None
    required: Mapping[str, str]

    def identity_from(self, claims: Mapping[str, Any]) -> Identity | None:
        """The identity *claims* describe, or ``None`` when they are not acceptable."""
        if any(claims.get(name) != text for name, text in self.required.items()):
            _logger.debug(HttpEvent.TOKEN_CLAIM_REFUSED)
            return None
        subject = claims.get(self.subject_claim)
        if not isinstance(subject, str) or not subject:
            return None
        return Identity(
            subject=subject,
            roles=self._roles(claims),
            attributes=self._attributes(claims),
            mechanism=self.mechanism,
        )

    def _attributes(self, claims: Mapping[str, Any]) -> dict[str, str]:
        """Project the caller-describing claims onto identity attributes.

        Only string-valued custom claims cross. Namespaced claims take
        precedence over plain claims, and neither can set Loom attributes.
        """
        excluded = RESERVED_CLAIMS | {self.subject_claim, self.roles_claim}
        crossing = {
            name: value
            for name, value in claims.items()
            if name not in excluded and isinstance(value, str)
        }
        namespaced = {
            name.removeprefix(ATTRIBUTE_CLAIM_PREFIX): value
            for name, value in crossing.items()
            if name.startswith(ATTRIBUTE_CLAIM_PREFIX)
        }
        plain = {
            name: value
            for name, value in crossing.items()
            if not name.startswith(ATTRIBUTE_CLAIM_PREFIX)
        }
        return {
            name: value
            for name, value in {**plain, **namespaced}.items()
            if not name.startswith(RESERVED_ATTRIBUTE_PREFIX)
        }

    def _roles(self, claims: Mapping[str, Any]) -> tuple[str, ...]:
        """The roles the configured claim grants; none when no roles claim is configured."""
        if self.roles_claim is None:
            return ()
        if self.roles_claim not in claims:
            _logger.debug(HttpEvent.TOKEN_ROLES_CLAIM_MISSING)
            return ()
        return _roles_from_claim(claims[self.roles_claim])


def _roles_from_claim(value: Any) -> tuple[str, ...]:
    """Read the roles claim as ``str`` or ``list[str]``, refusing anything else.

    Values are never coerced and a malformed claim yields no role at all: a
    list holding one valid role and one number is a broken token, not a
    partially authorized caller.
    """
    roles = [value] if isinstance(value, str) else value
    if isinstance(roles, (list, tuple)) and all(map(_is_role, roles)):
        return tuple(dict.fromkeys(roles))
    return ()


def _is_role(item: Any) -> bool:
    """A non-empty string: the only shape a role takes."""
    return isinstance(item, str) and bool(item)
