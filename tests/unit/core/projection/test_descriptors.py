"""Unit tests for the projection descriptor registry and its two sides."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.errors import InternalError
from loom.core.projection.loaders import (
    CountLoader,
    ExistsLoader,
    JoinFieldsLoader,
    _MemoryCountLoader,
    build_memory_loader,
    is_projection_descriptor,
    projection_descriptor,
    projection_descriptor_types,
    resolve_model_reference,
)
from loom.stores.sqlalchemy.loaders import (
    _SQL_LOADER_FACTORIES,
    SqlProjection,
    _SqlCountLoader,
    _SqlExistsLoader,
    _SqlJoinFieldsLoader,
)
from loom.testing import make
from tests.unit.core.doubles import AcmeNote


class _CustomLoader:
    """A user-supplied loader that is not a registered descriptor."""

    model = AcmeNote

    def load_from_object(self, obj: Any) -> int:
        _ = obj
        return 0


class _CountSubclass(CountLoader):
    """A descriptor specialisation, to pin subclass resolution on both sides."""


# Every registered descriptor needs one sample instance here: the completeness
# test below fails when a new descriptor is added without one.
_DESCRIPTOR_SAMPLES: tuple[Any, ...] = (
    make(CountLoader, model=AcmeNote),
    make(ExistsLoader, model=AcmeNote),
    make(JoinFieldsLoader, model=AcmeNote, value_columns=("id",)),
)


class TestRegistryCompleteness:
    def test_every_descriptor_has_a_sql_factory(self) -> None:
        missing = [
            descriptor.__name__
            for descriptor in projection_descriptor_types()
            if descriptor not in _SQL_LOADER_FACTORIES
        ]

        assert missing == []

    def test_every_descriptor_builds_a_memory_loader(self) -> None:
        for descriptor in _DESCRIPTOR_SAMPLES:
            memory_loader = descriptor.build_memory_loader("notes")

            assert callable(getattr(memory_loader, "load_from_object", None))

    def test_every_descriptor_is_covered_by_a_sample(self) -> None:
        covered = {type(sample) for sample in _DESCRIPTOR_SAMPLES}

        assert covered == set(projection_descriptor_types())

    def test_sql_factory_table_has_no_entry_without_a_descriptor(self) -> None:
        unregistered = [
            descriptor.__name__
            for descriptor in _SQL_LOADER_FACTORIES
            if descriptor not in projection_descriptor_types()
        ]

        assert unregistered == []


class TestIsProjectionDescriptor:
    @pytest.mark.parametrize("descriptor", _DESCRIPTOR_SAMPLES)
    def test_true_for_a_registered_descriptor(self, descriptor: Any) -> None:
        assert is_projection_descriptor(descriptor) is True

    def test_true_for_a_descriptor_subclass(self) -> None:
        assert is_projection_descriptor(make(_CountSubclass, model=AcmeNote)) is True

    def test_false_for_a_custom_loader(self) -> None:
        assert is_projection_descriptor(_CustomLoader()) is False


class TestBuildMemoryLoader:
    def test_delegates_to_the_descriptor(self) -> None:
        loader = build_memory_loader(make(CountLoader, model=AcmeNote), "notes")

        assert loader == _MemoryCountLoader(relation="notes")

    def test_join_fields_carries_its_value_columns(self) -> None:
        loader = build_memory_loader(
            make(JoinFieldsLoader, model=AcmeNote, value_columns=("id", "title")), "notes"
        )

        assert loader.value_columns == ("id", "title")

    def test_returns_a_custom_loader_unchanged(self) -> None:
        custom = _CustomLoader()

        assert build_memory_loader(custom, "notes") is custom


class TestBuildSqlLoader:
    @pytest.mark.parametrize(
        ("descriptor", "expected"),
        [
            pytest.param(make(CountLoader, model=AcmeNote), _SqlCountLoader, id="count"),
            pytest.param(make(ExistsLoader, model=AcmeNote), _SqlExistsLoader, id="exists"),
            pytest.param(
                make(JoinFieldsLoader, model=AcmeNote, value_columns=("id",)),
                _SqlJoinFieldsLoader,
                id="join-fields",
            ),
            pytest.param(make(_CountSubclass, model=AcmeNote), _SqlCountLoader, id="subclass"),
        ],
    )
    def test_selects_the_registered_loader(
        self, sql_projection: SqlProjection, descriptor: Any, expected: type
    ) -> None:
        loader = sql_projection.build_loader(descriptor)

        assert isinstance(loader, expected)

    def test_returns_a_custom_loader_unchanged(self, sql_projection: SqlProjection) -> None:
        custom = _CustomLoader()

        assert sql_projection.build_loader(custom) is custom


class TestResolveModelReference:
    def test_returns_a_direct_class(self) -> None:
        assert resolve_model_reference(AcmeNote) is AcmeNote

    def test_calls_a_lambda_wrapped_forward_reference(self) -> None:
        assert resolve_model_reference(lambda: AcmeNote) is AcmeNote

    def test_returns_none_when_the_callable_raises(self) -> None:
        def broken() -> type:
            raise RuntimeError("not importable yet")

        assert resolve_model_reference(broken) is None

    def test_returns_none_for_a_non_type_value(self) -> None:
        assert resolve_model_reference("Note") is None


class TestUnbackedDescriptor:
    def test_registration_is_idempotent(self, unbacked_descriptor: type[Any]) -> None:
        projection_descriptor(unbacked_descriptor)

        assert projection_descriptor_types().count(unbacked_descriptor) == 1

    def test_build_sql_loader_raises_for_a_descriptor_without_a_factory(
        self, unbacked_descriptor: type[Any], sql_projection: SqlProjection
    ) -> None:
        loader = make(unbacked_descriptor, model=AcmeNote)

        with pytest.raises(InternalError, match="no SQL-path loader factory"):
            sql_projection.build_loader(loader)
