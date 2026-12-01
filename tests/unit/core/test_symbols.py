import types

import pytest

from loom.core.symbols import qualified_name


class Outer:
    class Inner: ...


class TestQualifiedName:
    @pytest.mark.parametrize(
        ("obj", "expected"),
        [
            pytest.param(Outer.Inner, f"{__name__}.Outer.Inner", id="nested-class"),
            pytest.param(qualified_name, "loom.core.symbols.qualified_name", id="function"),
            pytest.param(list[int], "builtins.list", id="generic-alias"),
        ],
    )
    def test_it_is_the_module_and_the_qualname(
        self, obj: type | types.GenericAlias, expected: str
    ) -> None:
        assert qualified_name(obj) == expected
