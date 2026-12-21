"""Configuration errors."""

from __future__ import annotations

from loom.core.errors.base import LoomError


class ConfigError(LoomError):
    """Raised when configuration loading or validation fails.

    Args:
        message: Human-readable description of the failure.

    Example::

        raise ConfigError("Missing required field: db_url")
    """


class SecretFieldError(ConfigError):
    """A secret read into a field that would hold it as plain text.

    ``${secrets:<name>}`` reaches only a ``Secret``, ``Dsn``, ``RedactedMap``
    or ``Any``/``object`` field, whether or not the service opens it.

    Args:
        name: The secret, by its name under ``secrets``.
        key: The configuration key that holds it, when known.
    """

    def __init__(self, name: str, key: str = "") -> None:
        held = f"{key} reads" if key else "a field reads"
        super().__init__(
            f"{held} secret {name!r} into a field that would hold it as plain text: "
            "declare the field Secret[...], Dsn or RedactedMap"
        )
        self.name = name
        self.key = key

    def under(self, section: str) -> SecretFieldError:
        """This error, its key read from *section*."""
        return SecretFieldError(self.name, ".".join(part for part in (section, self.key) if part))

    def __reduce__(self) -> tuple[type[SecretFieldError], tuple[str, str]]:
        return type(self), (self.name, self.key)
