"""How a model's fields are stored in its MongoDB collection.

A model declares it as ``__table__ = MongoCollection(...)``. A model that
declares none is read under its own field names. The primary key is always
stored as ``_id``. The declaration needs no driver.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Final, Literal

import msgspec

from loom.core.config import ConfigError
from loom.core.model.introspection import ModelDeclaration

_DECLARATION: Final = "__table__"
_ID: Final = "_id"


@dataclass(frozen=True, slots=True, kw_only=True)
class MongoCollection:
    """The stored field names of the collection that holds a model.

    ``rename`` applies to the top-level fields; a nested struct keeps its own
    msgspec names.

    Attributes:
        rename: A msgspec ``rename`` value (``"camel"``, ``"pascal"``, ``"kebab"``...)
            giving the stored name of each field; ``None`` keeps the field names.
        field_names: Stored name of a field, which wins over ``rename``. A tuple
            lists names in order: the first non-null value is read.
        normalize_extended_json: Flatten literal Extended JSON wrappers stored as
            data (``{"$date": ...}``) into plain values.
    """

    rename: Literal["lower", "upper", "camel", "pascal", "kebab"] | None = None
    field_names: Mapping[str, str | tuple[str, ...]] = field(default_factory=dict)
    normalize_extended_json: bool = False

    @classmethod
    def declared_by(cls, model: type) -> MongoCollection:
        """Return the collection *model* declares or inherits, else the default one.

        Raises:
            ConfigError: If ``__table__`` is not a ``MongoCollection``.
        """
        declared = getattr(model, _DECLARATION, None)
        if declared is None:
            return cls()
        if isinstance(declared, cls):
            return declared
        raise ConfigError(
            f"{model.__name__}.{_DECLARATION} must be a MongoCollection, "
            f"not a {type(declared).__name__}"
        )

    @classmethod
    def require_field_names(cls, models: Sequence[type]) -> None:
        """Refuse a model stored under other names, which the repository does not apply.

        Raises:
            ConfigError: If a model declares ``rename`` or ``field_names``.
        """
        for model in models:
            declared = getattr(model, _DECLARATION, None)
            if isinstance(declared, cls) and (declared.rename or declared.field_names):
                raise ConfigError(
                    f"{model.__name__}: the Mongo repository does not apply the rename or "
                    f"field_names of {_DECLARATION}, so it would store other names"
                )

    def stored_names(self, model: type) -> dict[str, tuple[str, ...]]:
        """Return the stored names of each field of *model*, in the order they are read.

        Raises:
            ConfigError: If ``rename`` is no msgspec value, ``field_names`` names the
                primary key or a field the model lacks, two fields read one name, or
                the primary key is composite.
        """
        declaration = ModelDeclaration(model)
        fields = tuple(declaration.column_fields)
        key = declaration.primary_key.names
        if len(key) > 1:
            raise ConfigError(f"{model.__name__}: a composite primary key cannot be stored as _id")
        if unknown := [name for name in self.field_names if name not in fields]:
            raise ConfigError(
                f"{model.__name__}: field_names names no field of the model: {', '.join(unknown)}"
            )
        if keyed := [name for name in self.field_names if name in key]:
            raise ConfigError(
                f"{model.__name__}.{keyed[0]} is the primary key, always stored as _id; "
                "remove it from field_names"
            )
        renamed = self._renamed(
            model, tuple(name for name in fields if name not in (*key, *self.field_names))
        )
        stored_as = {**renamed, **self.field_names}
        names = {name: (_ID,) if name in key else self._listed(stored_as[name]) for name in fields}
        counts = Counter(stored for listed in names.values() for stored in set(listed))
        if repeated := sorted(stored for stored, count in counts.items() if count > 1):
            raise ConfigError(f"{model.__name__}: two fields read {', '.join(repeated)}")
        return names

    def _renamed(self, model: type, fields: tuple[str, ...]) -> dict[str, str]:
        try:
            renamed = msgspec.defstruct(model.__name__, list(fields), rename=self.rename)
        except ValueError as exc:
            raise ConfigError(f"{model.__name__}: {_DECLARATION} {exc}") from exc
        return {info.name: info.encode_name for info in msgspec.structs.fields(renamed)}

    @staticmethod
    def _listed(stored: str | tuple[str, ...]) -> tuple[str, ...]:
        return (stored,) if isinstance(stored, str) else stored


__all__ = ["MongoCollection"]
