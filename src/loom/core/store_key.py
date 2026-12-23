"""Names shared by model declarations and store configuration."""

from __future__ import annotations

import re
from typing import Final, NewType

StoreKey = NewType("StoreKey", str)
"""Name of a store: the ``<name>`` of its ``stores.<name>`` section."""

DEFAULT_STORE: Final = StoreKey("default")
"""The store of every model that declares no ``__store__``."""

SETTINGS_KEY: Final = "settings"
"""The reserved store name holding the shared settings, and the key of a store's own settings."""

_KEY_PATTERN: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)


def store_key(value: object, *, owner: str) -> StoreKey:
    """Return *value*, which *owner* declares, when it is a valid store key.

    Raises:
        ConfigError: Naming the owner and the value otherwise.
    """
    from loom.core.config.errors import ConfigError
    from loom.core.config.keys import ConfigSection

    if not isinstance(value, str) or not _KEY_PATTERN.fullmatch(value):
        raise ConfigError(
            f"{owner} {value!r} is not a store key: "
            "use letters, digits and underscores, not starting with a digit"
        )
    if value == SETTINGS_KEY:
        raise ConfigError(
            f"{owner} {value!r} is reserved: {ConfigSection.STORES_SETTINGS} holds the shared "
            "settings, so no store can take that name"
        )
    return StoreKey(value)
