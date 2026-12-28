"""What every engine's connection settings share: the standard keys' home and their guards.

Each engine declares one connection type in its package of
:mod:`loom.core.connections`, and every context using that engine declares the
same type or a subclass adding only its own keys. This module imports no driver.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from types import MappingProxyType
from typing import Any, ClassVar, Self

from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import mask_dsn
from loom.core.model.types import PositiveInt

redact_uri = mask_dsn


class ConnectionSettings(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Base of every engine's connection settings.

    Wherever an engine has the concept, its type names it the same way and in
    the same unit: ``url``, ``username`` and ``password``, ``connect_timeout``
    and ``read_timeout`` in seconds, ``max_attempts`` counting the first one,
    and ``pool.size`` / ``pool.timeout`` under a :class:`ConnectionPool`. Each
    engine type translates them to its driver in ``client_options()``.

    ``forbid_unknown_fields`` is inherited; a subclass repeats
    ``frozen=True, kw_only=True``: msgspec applies ``kw_only`` per class only,
    and type checkers refuse a subclass of a frozen class not declared frozen.

    A password is a :class:`~loom.core.model.redaction.Secret` and an address
    is a :class:`~loom.core.model.redaction.Dsn`, so the struct's own repr
    hides them. ``_RETIRED_KEYS`` maps each key the engine's sections no
    longer take to the key path replacing it, and ``_RETIRED_HINTS`` adds a
    note to the error of a retired key whose replacement needs one (a change
    of unit), for :meth:`reject_retired`.
    """

    _RETIRED_KEYS: ClassVar[Mapping[str, str]] = MappingProxyType({})
    _RETIRED_HINTS: ClassVar[Mapping[str, str]] = MappingProxyType({})

    @classmethod
    def retired_keys(cls) -> Mapping[str, str]:
        """Return each key this connection's sections no longer take, mapped to its replacement."""
        return cls._RETIRED_KEYS

    @classmethod
    def retired_hints(cls) -> Mapping[str, str]:
        """Return the note added to the error of each retired key that needs one."""
        return cls._RETIRED_HINTS

    @classmethod
    def reject_retired(cls, data: object, path: str) -> None:
        """Fail when *data*, read from *path*, holds a key this connection no longer takes.

        msgspec would refuse the key as unknown; this names the replacement
        instead, at startup.

        Args:
            data: The section as written; anything but a mapping is left to the decoder.
            path: Dotted path the section was read from.

        Raises:
            ConfigError: Naming the retired key and its ``<path>.<key>`` replacement,
                with the connection's hint for that key when it has one.
        """
        if not isinstance(data, Mapping):
            return
        from loom.core.config.errors import ConfigError

        hints = cls.retired_hints()
        for retired, replacement in cls.retired_keys().items():
            if retired in data:
                hint = f" ({hints[retired]})" if retired in hints else ""
                raise ConfigError(f"{path}.{retired} was removed; use {path}.{replacement}{hint}")

    def as_served(self, service: str | None, path: str) -> Self:
        """This connection with the login *service* takes from the section read at *path*.

        Itself: an engine whose section names a login per service overrides it.
        """
        return self

    def reserved_option_names(
        self, built: Mapping[str, Any], reserved: Collection[str] = ()
    ) -> set[str]:
        """Return connection fields, built options and any additional reserved names."""
        return {*self.__struct_fields__, *built, *reserved}

    def merge_extra(
        self,
        built: Mapping[str, Any],
        extra: Mapping[str, Any],
        *,
        reserved: Collection[str] = (),
    ) -> dict[str, Any]:
        """Merge context options into the driver options built from this connection.

        Raises:
            InvalidValue: When an extra name matches a connection field, a built
                option or an explicitly reserved name, listing the collisions.
        """
        clashes = sorted(self.reserved_option_names(built, reserved).intersection(extra))
        if clashes:
            raise InvalidValue(
                f"{type(self).__name__} already decides {', '.join(clashes)}; "
                "set it on the connection instead"
            )
        return {**built, **extra}

    def require_text(self, field: str) -> None:
        """Refuse a blank connection field; msgspec reports the ``ValueError`` with its path.

        An address is judged on its display form, which is the address itself
        when it holds no secret.

        Raises:
            InvalidValue: When *field* holds no text.
        """
        if not str(getattr(self, field)).strip():
            raise InvalidValue(f"{field} must not be empty")


class ConnectionPool(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``pool`` of a connection: what the client keeps open.

    Args:
        size: Connections the client keeps; ``None`` leaves the engine's default.
    """

    size: PositiveInt | None = None


def omit_none(options: Mapping[str, Any]) -> dict[str, Any]:
    """Return *options* without the ones left ``None``, which keep the driver's default."""
    return {name: value for name, value in options.items() if value is not None}


__all__ = [
    "ConnectionPool",
    "ConnectionSettings",
    "omit_none",
    "redact_uri",
]
