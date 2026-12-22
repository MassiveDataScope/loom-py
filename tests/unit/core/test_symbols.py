import types
from collections.abc import Callable
from functools import partial

import pytest

from loom.core.errors import InvalidValue
from loom.core.symbols import import_symbol, qualified_name


class Outer:
    class Inner: ...


class CallableObject:
    def __call__(self) -> None:
        pass


class TestQualifiedName:
    @pytest.mark.parametrize(
        ("obj", "expected"),
        [
            pytest.param(Outer.Inner, f"{__name__}.Outer.Inner", id="nested-class"),
            pytest.param(qualified_name, "loom.core.symbols.qualified_name", id="function"),
            pytest.param(list[int], "builtins.list", id="generic-alias"),
            pytest.param(partial(pow, 2), "builtins.pow", id="partial"),
            pytest.param(CallableObject(), f"{__name__}.CallableObject", id="callable-instance"),
        ],
    )
    def test_it_is_the_module_and_the_qualname(
        self, obj: type | types.GenericAlias | Callable[..., object], expected: str
    ) -> None:
        assert qualified_name(obj) == expected


class TestImportSymbol:
    @pytest.mark.parametrize(
        "reference",
        ["no_separator", ":symbol", "module:", ".relative:Symbol", "..parent:Symbol"],
        ids=["no-separator", "no-module", "no-symbol", "relative", "parent-relative"],
    )
    def test_a_reference_outside_absolute_module_symbol_form_is_invalid(
        self, reference: str
    ) -> None:
        with pytest.raises(InvalidValue, match=r"^a reference is not in module:symbol form$"):
            import_symbol(reference)
