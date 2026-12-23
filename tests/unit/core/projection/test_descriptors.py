"""Unit tests for the projection descriptor registry and its two sides."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.errors import InternalError
from loom.core.model.introspection import ModelDeclaration
from loom.core.projection.loaders import (
    CountLoader,
    ExistsLoader,
    JoinFieldsLoader,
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


_CASES = (
    (make(CountLoader, model=AcmeNote), _SqlCountLoader),
    (make(ExistsLoader, model=AcmeNote), _SqlExistsLoader),
    (make(JoinFieldsLoader, model=AcmeNote, value_columns=("id", "title")), _SqlJoinFieldsLoader),
)


class TestDescriptorRegistry:
    def test_descriptor_types_match_the_sql_factory_table(self) -> None:
        assert set(projection_descriptor_types()) == set(_SQL_LOADER_FACTORIES)

    def test_samples_cover_descriptors(self) -> None:
        assert {type(descriptor) for descriptor, _ in _CASES} == set(projection_descriptor_types())

    @pytest.mark.parametrize(("descriptor", "_sql_type"), _CASES, ids=["count", "exists", "join"])
    def test_registered_descriptors_build_memory_loaders(
        self, descriptor: Any, _sql_type: type
    ) -> None:
        assert callable(descriptor.build_memory_loader("notes").load_from_object)

    @pytest.mark.parametrize(("descriptor", "_sql_type"), _CASES, ids=["count", "exists", "join"])
    def test_recognizes_registered_descriptors(self, descriptor: Any, _sql_type: type) -> None:
        assert is_projection_descriptor(descriptor) is True

    def test_recognizes_subclasses(self) -> None:
        assert is_projection_descriptor(make(_CountSubclass, model=AcmeNote)) is True

    def test_does_not_recognize_custom_loaders(self) -> None:
        assert is_projection_descriptor(_CustomLoader()) is False


class TestDescriptorRelationLookup:
    def test_explicit_via_takes_precedence_over_declared_relations(self) -> None:
        declaration = make(ModelDeclaration, model=object)
        loader = make(CountLoader, model=AcmeNote, via="notes")
        assert declaration.relation_name_for(loader) == "notes"


class TestBuildSqlLoader:
    @pytest.mark.parametrize(
        ("descriptor", "expected"),
        [*_CASES, (make(_CountSubclass, model=AcmeNote), _SqlCountLoader)],
        ids=["count", "exists", "join", "subclass"],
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
