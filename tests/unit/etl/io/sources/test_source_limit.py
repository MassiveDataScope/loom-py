"""Verify the explicit limit contract shared by database source builders."""

from __future__ import annotations

from typing import cast

import pytest

from loom.etl.declarative.source import FromDynamoDB, FromMongo


class TestSourceBuilderLimit:
    @pytest.mark.parametrize("builder", [FromMongo, FromDynamoDB], ids=["mongo", "dynamodb"])
    def test_none_cannot_remove_an_existing_limit(
        self, builder: type[FromMongo] | type[FromDynamoDB]
    ) -> None:
        limited = builder("orders").limit(1)

        with pytest.raises(TypeError, match=r"^limit must be an int$"):
            limited.limit(cast("int", None))
