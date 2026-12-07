"""Compiled write schema and class-local caching."""

from __future__ import annotations

from collections.abc import Sequence

import pytest

from loom.core.errors import InvalidType
from loom.core.model import BaseModel, BusinessKey, ColumnField, KeyHash
from loom.core.model.keys import KeyAlgorithm
from loom.core.stores.repository.record import WriteSchema
from loom.testing import InMemoryRepository, make

from .contract._doubles import OffsetRecord


class TestWriteSchema:
    def test_one_patch_type_is_published_per_model(self) -> None:
        assert WriteSchema.of(OffsetRecord).patch_type is WriteSchema.of(OffsetRecord).patch_type

    @pytest.mark.parametrize(
        ("nullable", "invalid"), [(False, True), (True, False)], ids=["invalid", "valid"]
    )
    def test_unresolved_model_can_be_retried(self, nullable: bool, invalid: bool) -> None:
        model = type(
            "DeferredRecord",
            (BaseModel,),
            {
                "__module__": __name__,
                "__annotations__": {"id": int, "value": "LaterValue"},
                "id": ColumnField(primary_key=True),
                "value": ColumnField(nullable=nullable),
            },
        )

        with pytest.raises(NameError, match="LaterValue"):
            InMemoryRepository(model)

        model.LaterValue = int | None
        if invalid:
            with pytest.raises(InvalidType, match="nullable contradicts"):
                InMemoryRepository(model)
        else:
            assert InMemoryRepository(model) is not None


class TestDerivedCreation:
    async def test_omitted_derived_id_is_hashed_once(self) -> None:
        calls = []

        class CountingHash(KeyHash):
            def digest(self, canonical_values: Sequence[str]) -> str:
                calls.append(tuple(canonical_values))
                return super().digest(canonical_values)

        class Member(BaseModel):
            __business_key__ = BusinessKey("code")

            id: str = ColumnField(
                primary_key=True, derived=make(CountingHash, algorithm=KeyAlgorithm.SHA256)
            )
            code: str

        await InMemoryRepository(Member).create({"code": "first"})

        assert calls == [("first",)]
