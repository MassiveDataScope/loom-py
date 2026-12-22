"""Unit tests for relation-based projection loaders."""

from types import SimpleNamespace
from typing import Any

import pytest

from loom.core.errors import InvalidType
from loom.core.projection.loaders import CountLoader, ExistsLoader, JoinFieldsLoader
from loom.testing import make


class TestMemoryLoaders:
    @pytest.mark.parametrize(
        ("descriptor", "relation", "expected"),
        [
            pytest.param(make(CountLoader, model=SimpleNamespace), [1, 2], 2, id="count-list"),
            pytest.param(make(CountLoader, model=SimpleNamespace), None, 0, id="count-none"),
            pytest.param(make(ExistsLoader, model=SimpleNamespace), [], False, id="exists-empty"),
            pytest.param(
                make(JoinFieldsLoader, model=SimpleNamespace, value_columns=("id", "title")),
                [SimpleNamespace(id=1, title="x"), SimpleNamespace(id=2, title="y")],
                [{"id": 1, "title": "x"}, {"id": 2, "title": "y"}],
                id="join-list",
            ),
            pytest.param(
                make(JoinFieldsLoader, model=SimpleNamespace, value_columns=("id",)),
                SimpleNamespace(id=7, title="owner"),
                [{"id": 7}],
                id="join-single",
            ),
        ],
    )
    def test_reads_related_values(self, descriptor: Any, relation: Any, expected: Any) -> None:
        loader = descriptor.build_memory_loader("notes")
        actual = loader.load_from_object(SimpleNamespace(notes=relation))
        assert (type(actual), actual) == (type(expected), expected)

    @pytest.mark.parametrize(
        ("relation", "entity"),
        [("notes", "_Bare"), ("items", "MyEntity"), ("attachments", "SomeModel")],
        ids=["notes", "items", "attachments"],
    )
    def test_missing_relation_names_relation_and_entity(self, relation: str, entity: str) -> None:
        loader = make(CountLoader, model=SimpleNamespace).build_memory_loader(relation)
        missing = type(entity, (), {})()

        with pytest.raises(InvalidType, match=f"relation '{relation}' on {entity}"):
            loader.load_from_object(missing)
