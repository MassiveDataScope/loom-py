"""The error of a secret that the running service does not declare."""

from __future__ import annotations

from loom.core.errors.base import SystemError
from loom.core.errors.codes import ErrorCode


class SecretNotGranted(SystemError):
    """A value was read from a secret that the service running it does not declare.

    Nothing was fetched: the service holds no permission on it. Reading a
    ``Secret`` or ``Dsn`` field raises it at :meth:`~loom.core.model.Secret.reveal`;
    reading the secret into a field of another type raises it with the section.

    Args:
        name: The secret, by its name under ``secrets``.
        key: The configuration key that holds it, when known.
    """

    is_retryable = False
    """A configuration error: a retry meets it again."""

    def __init__(self, name: str, key: str = "") -> None:
        held = f"{key} holds secret {name!r}, which" if key else f"secret {name!r}"
        super().__init__(
            f"{held} is not granted to this service: "
            f"add {name!r} to the secrets of the service under services",
            code=ErrorCode.SECRET_NOT_GRANTED,
        )
        self.name = name
        self.key = key

    def under(self, section: str) -> SecretNotGranted:
        """This error, its key read from *section*."""
        return SecretNotGranted(self.name, ".".join(part for part in (section, self.key) if part))

    def __reduce__(self) -> tuple[type[SecretNotGranted], tuple[str, str]]:
        return type(self), (self.name, self.key)


__all__ = ["SecretNotGranted"]
