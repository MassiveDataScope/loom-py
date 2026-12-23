"""SqlCompilation: its public batch compile and the compile-order sort it uses."""

from __future__ import annotations

from sqlalchemy import MetaData

from loom.core.model import BaseModel, ColumnField
from loom.core.stores.catalog import DEFAULT_STORE
from loom.stores.sqlalchemy.schema import SqlCompilation


class _A: ...


class _B: ...


class _C: ...


class _D: ...


class TestCompileOrder:
    def test_dependencies_come_before_their_dependents(self) -> None:
        deps = {_C: frozenset({_B}), _B: frozenset({_A}), _A: frozenset[type]()}
        assert SqlCompilation._compile_order([_C, _B, _A], deps) == [_A, _B, _C]

    def test_independent_models_keep_their_input_order(self) -> None:
        assert SqlCompilation._compile_order([_C, _A, _B], {}) == [_C, _A, _B]

    def test_ties_are_released_in_input_order(self) -> None:
        deps = {
            _D: frozenset({_B, _C}),
            _C: frozenset({_A}),
            _B: frozenset({_A}),
        }
        assert SqlCompilation._compile_order([_D, _C, _B, _A], deps) == [_A, _C, _B, _D]

    def test_dependencies_outside_the_set_are_ignored(self) -> None:
        deps = {_A: frozenset({_D}), _B: frozenset({_A})}
        assert SqlCompilation._compile_order([_B, _A], deps) == [_A, _B]

    def test_cyclic_models_are_appended_in_input_order(self) -> None:
        deps = {
            _A: frozenset({_B}),
            _B: frozenset({_A}),
            _D: frozenset({_A}),
        }
        assert SqlCompilation._compile_order([_D, _B, _A, _C], deps) == [_C, _D, _B, _A]

    def test_a_self_dependency_is_treated_as_a_cycle(self) -> None:
        deps = {_A: frozenset({_A})}
        assert SqlCompilation._compile_order([_A, _B], deps) == [_B, _A]

    def test_an_empty_input_yields_an_empty_order(self) -> None:
        assert SqlCompilation._compile_order([], {}) == []


class _Shelf(BaseModel):
    __tablename__ = "compilation_shelves"

    id: int = ColumnField(primary_key=True, autoincrement=True)


class _Book(BaseModel):
    __tablename__ = "compilation_books"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    shelf_id: int = ColumnField(foreign_key="compilation_shelves.id")


class TestCompileAll:
    def test_compiles_every_model_of_the_batch_for_its_store(self) -> None:
        compilation = SqlCompilation.for_metadata(MetaData())

        compilation.compile_all(_Book, _Shelf, store=DEFAULT_STORE)

        assert compilation.sa_model(_Book) is not None
        assert compilation.sa_model(_Shelf) is not None
        assert compilation.core_model(_Book) is not None

    def test_an_uncompiled_model_has_no_mapping(self) -> None:
        compilation = SqlCompilation.for_metadata(MetaData())

        assert (compilation.sa_model(_Book), compilation.core_model(_Book)) == (None, None)
