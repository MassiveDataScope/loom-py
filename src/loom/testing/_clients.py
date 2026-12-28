"""What the test clients of a composed application share: who calls, and what is substituted."""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from typing import Self

from loom.composition import Application
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.identity import RESERVED_ATTRIBUTE_PREFIX, Identity
from loom.testing.overrides import Override


class ApplicationClient[Client](ABC):
    """The part of a test client that knows the application it calls.

    *Client* is what :meth:`as_caller` returns.

    Attributes:
        application: The application the client composed from its configuration,
            to reach its container; ``None`` when it was built elsewhere.
    """

    application: Application | None

    def as_caller(
        self,
        subject: str,
        *,
        roles: Sequence[str] = (),
        attributes: Mapping[str, str] | None = None,
    ) -> Client:
        """Return a client of the same application whose requests come from *subject*.

        The mechanism ``app.rest.auth`` selects does not run, so a test needs no
        token and one it sends is ignored. Everything after it is the
        application's own: a role the route requires and the caller lacks
        still answers ``403``. Roles are dropped, as deployed, when the mechanism
        provides none (``jwt`` without ``roles_claim``). A public route runs
        anonymous, and so does an application that configures no mechanism.

        Args:
            subject: Stable identifier of the caller.
            roles: Roles the caller holds.
            attributes: Verified facts about the caller, such as its e-mail.

        Returns:
            A client of the same kind, to use while this one, or the handler given to it, is open;
            closing it closes neither.

        Raises:
            InvalidValue: When an attribute starts with ``loom:``, which only
                loom sets.
        """
        attributes = attributes or {}
        reserved = sorted(name for name in attributes if name.startswith(RESERVED_ATTRIBUTE_PREFIX))
        if reserved:
            raise InvalidValue(f"a caller cannot state {reserved}: only loom sets them")
        return self._client_of(Identity(subject=subject, roles=tuple(roles), attributes=attributes))

    @abstractmethod
    def _client_of(self, identity: Identity) -> Client:
        """A client of the same open application whose requests come from *identity*."""

    @contextmanager
    def overriding(self, *overrides: Override) -> Generator[Self]:
        """Apply substitutions to the composed application until the block exits.

        Args:
            *overrides: The substitutions; they exit in reverse order.

        Yields:
            This client.

        Raises:
            RuntimeError: When the client was built over an application composed elsewhere.
            ResolutionError: As :meth:`Override.apply` raises it.
        """
        if self.application is None:
            raise InvalidUse("A composed application is required for overrides")
        with Override.apply_all(self.application.kernel.container, overrides):
            yield self
