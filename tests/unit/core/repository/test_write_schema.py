"""Compiled write schema and class-local caching."""

from __future__ import annotations

import gc
import weakref
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import msgspec
import pytest

from loom.core.errors import InvalidType
from loom.core.model import BaseModel, ColumnField
from loom.core.model.class_store import stored_on_class
from loom.core.model.convert import to_struct
from loom.core.stores.repository.record import RecordLayout
from loom.testing import InMemoryRepository

from .contract._doubles import OffsetRecord


class TestWriteSchema:
    def test_repositories_share_one_patch_type_per_model(self) -> None:
        first = InMemoryRepository(OffsetRecord)
        second = InMemoryRepository(OffsetRecord)

        assert first._writes._schema.patch_type is second._writes._schema.patch_type

    @pytest.mark.parametrize(
        "compile_fields",
        [RecordLayout.from_struct, lambda model: to_struct(model, {"value": 1})],
        ids=["record-layout", "conversion-plan"],
    )
    def test_field_metadata_dies_with_the_struct(
        self, compile_fields: Callable[[type[msgspec.Struct]], object]
    ) -> None:
        model = msgspec.defstruct("Temporary", [("value", int)])
        reference = weakref.ref(model)
        compile_fields(model)
        del model
        gc.collect()
        assert reference() is None

    def test_overlapping_compilers_return_the_published_value(self) -> None:
        barrier = Barrier(2, timeout=5)

        @stored_on_class("__loom_test_value__")
        def compile_value(model: type) -> object:
            barrier.wait()
            return object()

        class DeferredModel:
            pass

        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = pool.map(compile_value, (DeferredModel, DeferredModel))

        assert first is second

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
