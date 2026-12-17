"""Verify the explicit limit contract shared by database source builders."""

from __future__ import annotations

from collections.abc import Callable
from typing import cast

import pytest

from loom.etl.declarative.source import FromDynamoDB, FromMongo
from loom.etl.declarative.source._specs import DynamoDBSourceSpec, MongoSourceSpec


class TestSourceBuilderLimit:
    @pytest.mark.parametrize("builder", [FromMongo, FromDynamoDB], ids=["mongo", "dynamodb"])
    def test_none_cannot_remove_an_existing_limit(
        self, builder: type[FromMongo] | type[FromDynamoDB]
    ) -> None:
        limited = builder("orders").limit(1)

        with pytest.raises(TypeError, match=r"^limit must be an int$"):
            limited.limit(cast("int", None))

    @pytest.mark.parametrize(
        "spec",
        [
            lambda: MongoSourceSpec(alias="orders", collection="orders", limit=cast("int", 1.5)),
            lambda: DynamoDBSourceSpec(alias="orders", table="orders", limit=cast("int", 1.5)),
        ],
        ids=["mongo", "dynamodb"],
    )
    def test_spec_rejects_a_fractional_limit(self, spec: Callable[[], object]) -> None:
        with pytest.raises(TypeError, match=r"^limit must be an int$"):
            spec()
