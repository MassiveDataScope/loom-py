import pytest

from loom.core.symbols import qualified_name


class Outer:
    class Inner: ...


@pytest.mark.parametrize(
    ("obj", "expected"),
    [
        (Outer.Inner, f"{__name__}.Outer.Inner"),
        (qualified_name, "loom.core.symbols.qualified_name"),
    ],
)
def test_a_qualified_name_is_module_and_qualname(obj: object, expected: str) -> None:
    assert qualified_name(obj) == expected
