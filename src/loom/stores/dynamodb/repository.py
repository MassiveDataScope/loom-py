"""DynamoDB implementation of the repository contract.

DynamoDB is a key-value / document store, not a relational engine. This
repository implements faithfully only what DynamoDB supports natively through
the item primary key: ``get_by_id``, ``create``, ``create_many``, ``update`` and
``delete``. A lookup by another field, listing and counting need a full table
scan or a secondary index, so the class declares none of ``FieldReadable``,
``Listable`` or ``Countable``: the auto-CRUD gate mounts no list route over it
and the DI container binds no such capability.

A ``ServerDefault.NOW`` field left empty on create and a ``ServerOnUpdate.NOW``
field on every update receive the current UTC time, as in the Mongo repository.

Model-to-table mapping is intentionally simple: every model is stored in the
single table configured under ``stores.<name>.table``. The item key is the
model's single ``primary_key`` field, stored under its own name, unless the
model declares ``__table__ = DynamoDBTable(...)``: then the key is stored as
``pk`` and ``sk``, and a composite id is a tuple in key order.
:class:`~loom.stores.dynamodb.table.KeyLayout` answers both.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Executor
from decimal import Decimal, DecimalException
from typing import Any, ClassVar, Generic, cast

import msgspec

from loom.core.concurrency import run_in_executor
from loom.core.connections.aws import aws_error_code
from loom.core.errors import Conflict, InvalidValue
from loom.core.model.convert import to_struct
from loom.core.model.enums import StoreFill
from loom.core.model.introspection import ModelDeclaration, ModelKeys
from loom.core.stores.repository import (
    BulkCreatable,
    Creatable,
    Deletable,
    IdT,
    OnConflict,
    OutputT,
    Readable,
    Updatable,
)
from loom.core.stores.repository.record import (
    CLIENT_FILL_GENERATORS,
    RecordCreation,
    RecordUpdate,
    RecordWrite,
    RecordWrites,
    WriteCapabilities,
)
from loom.core.stores.uow.coordinator import Participant
from loom.core.stores.uow.scope import InvocationScope
from loom.stores.dynamodb.table import KeyLayout

_CONDITIONAL_CHECK_FAILED = "ConditionalCheckFailedException"
_CONDITION_FAILED_REASON = "ConditionalCheckFailed"
_NOTHING_WRITTEN = frozenset({_CONDITIONAL_CHECK_FAILED, "TransactionCanceledException"})
_TRANSACTION_LIMIT = 100

_SERIALIZATION_FAILURE = "{}: cannot serialize value for DynamoDB"


class DynamoDBRepository(
    RecordCreation[OutputT],
    RecordUpdate[OutputT],
    Readable[OutputT],
    Creatable[OutputT],
    BulkCreatable[OutputT],
    Updatable[OutputT],
    Deletable[OutputT],
    Generic[OutputT, IdT],
):
    """Key-value repository backed by a single boto3 low-level ``dynamodb`` client.

    The low-level client (not the resource) is used because it is thread-safe:
    every operation runs on a worker thread, and a shared client
    can be called from multiple worker threads concurrently. Items cross the
    wire as low-level ``AttributeValue`` dicts (``{"S": ...}``, ``{"N": ...}``);
    :class:`boto3.dynamodb.types.TypeSerializer` /
    :class:`~boto3.dynamodb.types.TypeDeserializer` translate them to and from
    plain Python values, preserving the ``float``↔``Decimal`` round-trip
    DynamoDB requires.

    Args:
        client: A boto3 low-level ``dynamodb`` client (or a compatible object
            exposing ``get_item`` / ``put_item`` / ``delete_item`` /
            ``transact_write_items`` with the client-shaped ``TableName`` + ``AttributeValue`` API).
        table_name: Name of the DynamoDB table backing this repository.
        model: The Loom struct model this repository is bound to. Its
            ``primary_key`` fields become the DynamoDB key.
        executor: Threads the blocking client calls run on; ``None`` uses the
            event loop's default executor.

    Raises:
        ConfigError: If the model's primary key is composite and it declares no
            ``__table__``, its ``__table__`` does not fit it, or it declares a
            business key without deriving its primary key from it.
    """

    backend_name: ClassVar[str] = "dynamodb"

    def __init__(
        self,
        client: Any,
        table_name: str,
        model: type[msgspec.Struct],
        *,
        executor: Executor | None = None,
        generators: Mapping[StoreFill, Callable[[], Any]] = CLIENT_FILL_GENERATORS,
    ) -> None:
        from boto3.dynamodb.types import (  # type: ignore[import-untyped]
            TypeDeserializer,
            TypeSerializer,
        )
        from botocore.exceptions import ClientError  # type: ignore[import-untyped]

        ModelKeys.require_hashed_business_key(model, backend="DynamoDB")
        self._client = client
        self._executor = executor
        self._table_name = table_name
        self._model = model
        self._writes = RecordWrites(
            model, WriteCapabilities({**CLIENT_FILL_GENERATORS, **generators})
        )
        self._store = ModelDeclaration(model).store
        self._layout = KeyLayout.of(model)
        self._column_fields = frozenset(ModelDeclaration(model).column_fields.keys())
        self._serializer = TypeSerializer()
        self._deserializer = TypeDeserializer()
        self._client_error = ClientError

    @property
    def model(self) -> type[msgspec.Struct]:
        """Loom model bound to the repository."""
        return self._model

    @property
    def entity_name(self) -> str:
        """Model table name, the cache namespace shared with every backend.

        Distinct from ``table_name``: several models may share one DynamoDB
        table, but each keeps its own cache namespace.
        """
        return self._writes.schema.entity_name

    async def get_by_id(self, obj_id: IdT, profile: str = "default") -> OutputT | None:
        """Fetch one entity by its key via ``GetItem``."""
        response = await run_in_executor(
            self._executor,
            self._client.get_item,
            TableName=self._table_name,
            Key=self._encode_key(obj_id),
        )
        item = response.get("Item")
        if item is None:
            return None
        return self._to_output(self._decode_item(item))

    async def _insert(
        self, writes: Sequence[RecordWrite], on_conflict: OnConflict
    ) -> tuple[OutputT, ...]:
        """Persist new items, each conditioned on its key not existing yet.

        One item uses a conditional ``PutItem``. With ``ERROR`` larger batches
        are written with ``TransactWriteItems`` in
        chunks of 100: each chunk is atomic, the batch as a whole is not, so
        a conflict in a later chunk leaves the earlier chunks written. A key
        repeated in *writes* raises before anything is written. With
        ``IGNORE`` every item is written with its own conditional
        ``PutItem`` and an item whose key exists is skipped.

        Args:
            writes: Prepared records to persist.
            on_conflict: Whether an existing key raises (``ERROR``) or skips
                its item (``IGNORE``).

        Returns:
            The written output structs in input order: one per input with
            ``ERROR``, only the written items with ``IGNORE``.

        Raises:
            Conflict: With ``ERROR``, on a key that already exists or is
                repeated in *writes*.
        """
        items = [self._stored_values(write) for write in writes]
        if on_conflict is OnConflict.ERROR:
            self._refuse_repeated_keys(items)
        puts = [self._new_item_put(item) for item in items]
        if on_conflict is OnConflict.IGNORE:
            written = []
            for item, put in zip(items, puts, strict=True):
                try:
                    await self._put_new(put)
                except Conflict:
                    continue
                written.append(item)
        elif len(puts) == 1:
            await self._put_new(puts[0])
            written = items
        else:
            for start in range(0, len(puts), _TRANSACTION_LIMIT):
                await self._put_all_new(puts[start : start + _TRANSACTION_LIMIT])
            written = items
        return tuple(self._to_output(item) for item in written)

    async def _apply(self, obj_id: IdT, write: RecordWrite) -> OutputT | None:
        """Update decided attributes, returning the complete item from DynamoDB."""
        changes = self._stored_values(write)
        names = {"#pk": self._layout.partition_attribute}
        values = {}
        assignments = []
        for index, (name, value) in enumerate(changes.items()):
            attribute, placeholder = f"#f{index}", f":v{index}"
            names[attribute] = name
            values[placeholder] = self._encode_value(value)
            assignments.append(f"{attribute} = {placeholder}")
        try:
            response = await self._write(
                self._client.update_item,
                TableName=self._table_name,
                Key=self._encode_key(obj_id),
                ConditionExpression="attribute_exists(#pk)",
                UpdateExpression="SET " + ", ".join(assignments),
                ExpressionAttributeNames=names,
                ExpressionAttributeValues=values,
                ReturnValues="ALL_NEW",
            )
        except self._client_error as exc:
            if aws_error_code(exc) == _CONDITIONAL_CHECK_FAILED:
                return None
            raise
        return self._to_output(self._decode_item(response["Attributes"]))

    async def delete(self, obj_id: IdT) -> bool:
        """Delete an item by its key, returning whether it existed."""
        try:
            await self._write(
                self._client.delete_item,
                TableName=self._table_name,
                Key=self._encode_key(obj_id),
                ConditionExpression="attribute_exists(#pk)",
                ExpressionAttributeNames={"#pk": self._layout.partition_attribute},
            )
        except self._client_error as exc:
            if aws_error_code(exc) == _CONDITIONAL_CHECK_FAILED:
                return False
            raise
        return True

    def _new_item_put(self, item: dict[str, Any]) -> dict[str, Any]:
        """Return the ``PutItem`` arguments that write *item* only when its key is absent."""
        return {
            "TableName": self._table_name,
            "Item": self._encode_item(item),
            "ConditionExpression": "attribute_not_exists(#pk)",
            "ExpressionAttributeNames": {"#pk": self._layout.partition_attribute},
        }

    async def _put_new(self, put: dict[str, Any]) -> None:
        """Send a prepared put conditioned on its key not existing.

        Raises:
            Conflict: If an item with the same key already exists.
        """
        try:
            await self._write(self._client.put_item, **put)
        except self._client_error as exc:
            if aws_error_code(exc) == _CONDITIONAL_CHECK_FAILED:
                raise self._conflict() from None
            raise

    async def _put_all_new(self, puts: list[dict[str, Any]]) -> None:
        """Send prepared puts in one transaction that is cancelled when any key exists.

        Raises:
            Conflict: If an item with the same key already exists.
        """
        try:
            await self._write(
                self._client.transact_write_items,
                TransactItems=[{"Put": put} for put in puts],
            )
        except self._client_error as exc:
            reasons = exc.response.get("CancellationReasons", [])
            if any(reason.get("Code") == _CONDITION_FAILED_REASON for reason in reasons):
                raise self._conflict() from None
            raise

    def _refuse_repeated_keys(self, items: list[dict[str, Any]]) -> None:
        """Raise on the first key *items* carry twice.

        Raises:
            Conflict: If a key repeats.
        """
        seen: set[tuple[Any, ...]] = set()
        for item in items:
            key = self._layout.identity_in(item)
            if key in seen:
                raise self._conflict()
            seen.add(key)

    def _conflict(self) -> Conflict:
        """The error for an item whose key repeats another's, naming the key fields only."""
        fields = " and ".join(self._layout.key.names)
        return Conflict(f"{self._model.__name__} with the same {fields} already exists.")

    def _check_write(self) -> tuple[InvocationScope | None, Participant | None]:
        """Pass a write through the invocation scope's checkpoint, on the event loop."""
        scope = InvocationScope.find_current()
        if scope is None:
            return None, None
        return scope, scope.participant_for(self._store, self._client, write=True, record=False)

    async def _write(self, call: Callable[..., Any], **kwargs: Any) -> Any:
        """Run one client write, checked before the call and recorded once it may have landed.

        A failed condition or a cancelled transaction wrote nothing and is
        not recorded; a timeout or any other failure may have written, and is.
        Cancellation of the caller leaves the submitted write uncertain.
        """
        scope, participant = self._check_write()
        landed = True
        try:
            return await run_in_executor(self._executor, call, **kwargs)
        except asyncio.CancelledError as exc:
            landed = False
            exc.add_note("The DynamoDB write may still land after cancellation.")
            if participant is not None:
                participant.record_uncertain_write(exc)
            raise
        except self._client_error as exc:
            landed = aws_error_code(exc) not in _NOTHING_WRITTEN
            raise
        finally:
            if landed and scope is not None and participant is not None:
                scope.record_write(participant)

    def _stored_values(self, write: RecordWrite) -> dict[str, Any]:
        """Encode decided attributes as plain Python values."""
        try:
            return cast(dict[str, Any], msgspec.to_builtins(dict(write.values)))
        except (TypeError, ValueError):
            raise InvalidValue(
                f"{self._model.__name__}: cannot encode values for DynamoDB"
            ) from None

    def _to_output(self, item: dict[str, Any]) -> OutputT:
        """Build the model output struct from a stored item, ignoring unknown attrs."""
        kwargs = {key: value for key, value in item.items() if key in self._column_fields}
        return cast(OutputT, to_struct(self._model, kwargs))

    def _encode_value(self, value: Any) -> dict[str, Any]:
        """Serialize a plain Python value to a low-level ``AttributeValue`` dict.

        Floats are converted to ``Decimal`` first because DynamoDB — and
        ``TypeSerializer`` — reject native floats.
        """
        numbers = self._to_dynamodb_numbers(value)
        try:
            return cast("dict[str, Any]", self._serializer.serialize(numbers))
        except (DecimalException, TypeError, ValueError):
            raise InvalidValue(_SERIALIZATION_FAILURE.format(self._model.__name__)) from None

    def _decode_value(self, value: dict[str, Any]) -> Any:
        """Deserialize a low-level ``AttributeValue`` dict back to a Python value.

        DynamoDB numbers arrive as ``Decimal``; they are narrowed back to
        ``int``/``float`` to match what was originally stored.
        """
        return _decimals_to_number(self._deserializer.deserialize(value))

    def _encode_item(self, item: dict[str, Any]) -> dict[str, Any]:
        """Serialize a full item, named by field, to stored ``AttributeValue`` form."""
        stored = self._layout.to_stored(item)
        return {key: self._encode_value(value) for key, value in stored.items()}

    def _decode_item(self, item: dict[str, Any]) -> dict[str, Any]:
        """Deserialize a full stored item to plain Python values named by field."""
        return self._layout.to_fields(
            {key: self._decode_value(value) for key, value in item.items()}
        )

    def _encode_key(self, obj_id: Any) -> dict[str, Any]:
        """Build the low-level ``Key`` dict of the item *obj_id* names.

        Each value is converted with :func:`msgspec.to_builtins`, as ``create``
        stores it, so a key such as a ``UUID`` matches its stored form.

        Raises:
            InvalidValue: If the key is composite and *obj_id* is not a tuple of
                one value per key field.
        """
        return {
            attribute: self._encode_value(msgspec.to_builtins(value))
            for attribute, value in self._layout.key_of(obj_id).items()
        }

    def _to_dynamodb_numbers(self, value: Any) -> Any:
        """Convert nested floats to Decimal and translate unsupported numbers."""
        if isinstance(value, float):
            value = Decimal(str(value))
        if isinstance(value, Decimal) and not value.is_finite():
            raise InvalidValue(_SERIALIZATION_FAILURE.format(self._model.__name__))
        if isinstance(value, dict):
            return {key: self._to_dynamodb_numbers(item) for key, item in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._to_dynamodb_numbers(item) for item in value]
        return value


def _decimals_to_number(value: Any) -> Any:
    """Recursively convert DynamoDB ``Decimal`` back to ``int``/``float``."""
    if isinstance(value, Decimal):
        as_int = int(value)
        return as_int if as_int == value else float(value)
    if isinstance(value, dict):
        return {key: _decimals_to_number(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_decimals_to_number(item) for item in value]
    return value
