"""Startup errors for the keys a section, or the whole configuration, no longer takes."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Final

_RETIRED_PERSISTENCE: Final = {
    "backend": "set stores.default.backend",
    "mongo": "move it to stores.default with backend: mongo",
    "dynamodb": "move it to stores.default with backend: dynamodb",
    "cursors": "move it to stores.settings.cursors",
    "rollback_timeout": "move it to stores.settings.rollback_timeout",
}
"""Keys of ``persistence`` that moved to ``stores``, each with where it went."""

_PERSISTENCE_REMEDY: Final = "the shared store settings live under stores.settings"

_OWN_DATABASE_MAPPINGS: Final = frozenset({"pool", "schema", "connect_args"})
"""Mapping keys of a relational ``database`` section, as opposed to a named database."""

_DATABASE_REMEDY: Final = "database was removed; move it to stores.default with backend: sqlalchemy"

_LAMBDA_REMEDY: Final = (
    "lambda was removed; declare each function as services.<name>, its settings under runtime "
    "with kind: lambda, and move lambda.defaults and lambda.handler to services.defaults.lambda"
)


def retired_lambda_section(section: object) -> list[str]:
    """The retired ``lambda`` section, when the configuration declares it."""
    return [] if section is None else [_LAMBDA_REMEDY]


def retired_database_keys(section: object) -> list[str]:
    """The retired ``database`` and ``database.<name>`` keys of *section*."""
    if section is None:
        return []
    if not isinstance(section, Mapping) or not section:
        return [_DATABASE_REMEDY]
    own = [key for key, value in section.items() if _is_own_database_key(key, value)]
    named = [
        f"database.{key} was removed; move it to stores.{key} with its backend"
        for key in section
        if key not in own
    ]
    return [_DATABASE_REMEDY, *named] if own else named


def _is_own_database_key(key: object, value: object) -> bool:
    """Whether *key* belongs to a relational section rather than naming a database."""
    return not isinstance(value, Mapping) or key in _OWN_DATABASE_MAPPINGS


def retired_persistence_keys(persistence: object) -> list[str]:
    """The retired ``persistence`` keys of *persistence*, each with its replacement."""
    if persistence is None:
        return []
    if not isinstance(persistence, Mapping) or not persistence:
        return [f"persistence was removed; {_PERSISTENCE_REMEDY}"]
    return [
        f"persistence.{key} was removed; {_RETIRED_PERSISTENCE.get(key, _PERSISTENCE_REMEDY)}"
        for key in persistence
    ]


__all__ = ["retired_database_keys", "retired_lambda_section", "retired_persistence_keys"]
