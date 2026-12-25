"""A DynamoDB table on moto: create it, read back what a repository stored, count transactions."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

KEY = "id"


class MotoTable:
    """One table on a DynamoDB client.

    Attributes:
        client: The DynamoDB client the table was created on.
        name: The table name.
    """

    def __init__(self, client: Any, name: str, key: str = KEY) -> None:
        self.client = client
        self.name = name
        self.key = key

    @classmethod
    def create(
        cls,
        client: Any,
        name: str,
        key_type: str = "N",
        *,
        key: str = KEY,
        sort_key: str | None = None,
    ) -> MotoTable:
        """Create the table *name* on *client*, keyed by *key* of type *key_type* (N or S).

        *sort_key* adds a sort key of type S.
        """
        schema = [{"AttributeName": key, "KeyType": "HASH"}]
        attributes = [{"AttributeName": key, "AttributeType": key_type}]
        if sort_key is not None:
            schema.append({"AttributeName": sort_key, "KeyType": "RANGE"})
            attributes.append({"AttributeName": sort_key, "AttributeType": "S"})
        client.create_table(
            TableName=name,
            KeySchema=schema,
            AttributeDefinitions=attributes,
            BillingMode="PAY_PER_REQUEST",
        )
        return cls(client, name, key)

    def items(self) -> list[dict[str, Any]]:
        """Every item in ``AttributeValue`` form, in scan order."""
        pages = self.client.get_paginator("scan").paginate(TableName=self.name)
        return [item for page in pages for item in page["Items"]]

    def items_by_id(self) -> dict[str, dict[str, Any]]:
        """Every item in ``AttributeValue`` form, keyed by the text of its partition key."""
        return {str(next(iter(item[self.key].values()))): item for item in self.items()}

    @contextmanager
    def record_calls(self) -> Iterator[list[tuple[str, dict[str, Any]]]]:
        """Yield the operation names and parameters submitted to DynamoDB."""
        calls: list[tuple[str, dict[str, Any]]] = []

        def capture(params: dict[str, Any], model: Any, **_: Any) -> None:
            calls.append((model.name, dict(params)))

        event = "before-parameter-build.dynamodb"
        self.client.meta.events.register(event, capture)
        try:
            yield calls
        finally:
            self.client.meta.events.unregister(event, capture)

    @contextmanager
    def record_transactions(self) -> Iterator[list[int]]:
        """Yield the size of every ``TransactWriteItems`` the client commits, in order."""
        sizes: list[int] = []
        sent: list[int] = []

        def remember_size(params: dict[str, Any], **_: Any) -> None:
            sent.append(len(params["TransactItems"]))

        def keep_committed(parsed: dict[str, Any], **_: Any) -> None:
            size = sent.pop()
            if "Error" not in parsed:
                sizes.append(size)

        before = "before-parameter-build.dynamodb.TransactWriteItems"
        after = "after-call.dynamodb.TransactWriteItems"
        self.client.meta.events.register(before, remember_size)
        self.client.meta.events.register(after, keep_committed)
        try:
            yield sizes
        finally:
            self.client.meta.events.unregister(before, remember_size)
            self.client.meta.events.unregister(after, keep_committed)
