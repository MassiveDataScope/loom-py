import pytest

from loom.core.errors import InvalidValue
from loom.core.symbols import import_symbol


class TestImportSymbol:
    @pytest.mark.parametrize(
        "reference",
        ["no_separator", ":symbol", "module:", ".relative:Symbol", "..parent:Symbol"],
        ids=["no-separator", "no-module", "no-symbol", "relative", "parent-relative"],
    )
    def test_a_reference_outside_absolute_module_symbol_form_is_invalid(
        self, reference: str
    ) -> None:
        with pytest.raises(InvalidValue, match="a reference is not in module:symbol form"):
            import_symbol(reference)
