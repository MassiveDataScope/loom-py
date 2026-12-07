"""Primary-key generation and ``_id`` storage forms for the Mongo repository.

MongoDB has no autoincrement, so loom generates the key on ``create`` /
``create_many`` when the model declares generation and the input carries none.
An :class:`IdPolicy` supplies the id's storage form and declares compatible fills.
The two built-in policies are :class:`Uuid4IdPolicy` (default) and
:class:`ObjectIdPolicy` (opt-in for collections already keyed by
``ObjectId``).

``bson`` ships with ``pymongo`` (``loom-kernel[mongo]``). It is imported at
module level on purpose: this module is only reached through the Mongo
backend, and the persistence registry already turns an ``ImportError`` at
entry-point load into a ``ConfigError`` naming the extra.
"""

from __future__ import annotations

from typing import ClassVar, Protocol

from bson import ObjectId
from bson.errors import InvalidId

from loom.core.model.enums import StoreFill
from loom.stores.mongo.values import to_storage_value


class IdPolicy(Protocol):
    """Translate MongoDB keys and declare which model key fills can be stored."""

    fills: ClassVar[frozenset[StoreFill]]

    def to_storage(self, value: object) -> object:
        """Convert a model-level id into the value stored in ``_id``."""
        ...

    def from_storage(self, value: object) -> object:
        """Convert an ``_id`` value back into the model-level id."""
        ...


class Uuid4IdPolicy:
    """Use the ordinary BSON field encoder and support UUID4 fills.

    A model may annotate its primary key as ``str`` or ``UUID``: the value
    is written to ``_id`` as its string form either way and the output
    struct's annotation restores the type on read.

    Example::

        repository = MongoRepository(
            Article, collection, id_policy=Uuid4IdPolicy(), cursor_codec=codec
        )
    """

    fills: ClassVar[frozenset[StoreFill]] = frozenset({StoreFill.UUID4})

    def to_storage(self, value: object) -> object:
        """Encode the key with the same conversion as an ordinary document field."""
        return to_storage_value(value)

    def from_storage(self, value: object) -> object:
        """Return the stored value unchanged; the struct annotation restores the type."""
        return value


class ObjectIdPolicy:
    """Stores ids as BSON ``ObjectId`` and exposes them as strings.

    Opt in for collections whose documents are already keyed by
    ``ObjectId``. The model declares its primary key as ``str``; a lookup
    with a string that is not a valid ``ObjectId`` matches nothing.

    Example::

        repository = MongoRepository(
            Article, collection, id_policy=ObjectIdPolicy(), cursor_codec=codec
        )
    """

    fills: ClassVar[frozenset[StoreFill]] = frozenset({StoreFill.OBJECT_ID})

    def to_storage(self, value: object) -> object:
        """Preserve native ObjectIds and encode model-level keys."""
        if isinstance(value, str):
            try:
                return ObjectId(value)
            except InvalidId:
                return value
        if isinstance(value, ObjectId):
            return value
        return to_storage_value(value)

    def from_storage(self, value: object) -> object:
        """Return an ``ObjectId`` as its 24-character hex string."""
        return str(value) if isinstance(value, ObjectId) else value


__all__ = ["IdPolicy", "ObjectIdPolicy", "Uuid4IdPolicy"]
