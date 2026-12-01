from __future__ import annotations

import pytest

from loom.core.expr import EqExpr, RootRef, evaluate_expr, resolve_path
from loom.core.model import LoomFrozenStruct


class _Payload(LoomFrozenStruct, frozen=True):
    country: str
    amount: int
    tags: tuple[str, ...]


class _Message(LoomFrozenStruct, frozen=True):
    payload: _Payload
    meta: dict[str, bytes]


class TestExpressions:
    def test_path_ref_builds_attribute_and_item_paths(self) -> None:
        msg = RootRef("message")

        assert msg.payload.country.path == ("payload", "country")
        assert msg.meta["risk"].path == ("meta", "risk")

    def test_comparison_builds_expression_node(self) -> None:
        msg = RootRef("message")
        expr = msg.payload.country == "ES"

        assert isinstance(expr, EqExpr)
        assert expr.right == "ES"

    def test_evaluate_expr_resolves_composed_predicates(self) -> None:
        msg = RootRef("message")
        message = _Message(
            payload=_Payload(country="ES", amount=1500, tags=("paid", "priority")),
            meta={"risk": b"high"},
        )
        expr = (
            (msg.payload.country == "ES")
            & msg.payload.amount.between(1000, 2000)
            & msg.payload.tags.isin({("paid", "priority")})
            & (msg.meta["risk"] == b"high")
        )

        assert evaluate_expr(expr, {"message": message}) is True

    def test_evaluate_expr_supports_negation_and_or(self) -> None:
        msg = RootRef("message")
        message = _Message(
            payload=_Payload(country="FR", amount=20, tags=("paid",)),
            meta={},
        )
        expr = ~((msg.payload.country == "ES") | (msg.payload.amount > 1000))

        assert evaluate_expr(expr, {"message": message}) is True

    @pytest.mark.parametrize(
        ("build", "amount", "expected"),
        [
            pytest.param(lambda ref: ref == 5, 5, True, id="eq"),
            pytest.param(lambda ref: ref != 5, 5, False, id="ne"),
            pytest.param(lambda ref: ref > 5, 6, True, id="gt"),
            pytest.param(lambda ref: ref >= 5, 4, False, id="ge"),
            pytest.param(lambda ref: ref < 5, 4, True, id="lt"),
            pytest.param(lambda ref: ref <= 5, 6, False, id="le"),
        ],
    )
    def test_comparison_evaluates_through_operator_table(self, build, amount, expected) -> None:
        roots = {"message": {"amount": amount}}

        assert evaluate_expr(build(RootRef("message")["amount"]), roots) is expected

    def test_resolve_path_reads_a_dict_field_by_key(self) -> None:
        message = _Message(payload=_Payload(country="FR", amount=1, tags=()), meta={"k": b"v"})

        assert resolve_path(message, ("meta", "k")) == b"v"
