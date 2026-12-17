from __future__ import annotations

import pytest

from loom.core.routing import DefaultingRouteResolver, LogicalRef
from loom.testing import make

_ORDERS_INPUT = "orders-input"


class TestRouting:
    def test_logical_ref_normalizes_strings_and_rejects_empty_values(self) -> None:
        ref = LogicalRef.of(_ORDERS_INPUT)

        assert ref == make(LogicalRef, value=_ORDERS_INPUT)
        assert ref.ref == _ORDERS_INPUT
        assert str(ref) == _ORDERS_INPUT

        with pytest.raises(ValueError, match="non-empty"):
            LogicalRef("")

    def test_an_existing_reference_keeps_its_identity(self) -> None:
        ref = make(LogicalRef, value=_ORDERS_INPUT)

        assert LogicalRef.of(ref) is ref

    def test_defaulting_route_resolver_prefers_override_then_default(self) -> None:
        resolver = DefaultingRouteResolver(
            default="default-target",
            overrides={"orders": "orders-target"},
            kind="test target",
        )

        assert resolver.resolve("orders") == "orders-target"
        assert resolver.resolve(make(LogicalRef, value="missing")) == "default-target"

    def test_defaulting_route_resolver_raises_when_no_target_exists(self) -> None:
        resolver: DefaultingRouteResolver[str] = DefaultingRouteResolver(
            default=None,
            overrides={},
            kind="test target",
        )

        with pytest.raises(KeyError, match="route not found"):
            resolver.resolve("orders")
