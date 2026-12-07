"""``RecordLayout`` gives the values a struct persists when it is created."""

from __future__ import annotations

import gc
import weakref
from collections.abc import Callable
from enum import StrEnum
from typing import Any
from unittest.mock import patch

import msgspec
import pytest

from loom.core.command import Command
from loom.core.model import BaseModel, Cardinality, ColumnField, RelationField
from loom.core.model.convert import to_struct
from loom.core.stores.repository.record import RecordLayout
from loom.rest.autocrud import GeneratedCrud
from loom.testing import make


class _Shade(StrEnum):
    DARK = "dark"


class _Wrapped(msgspec.Struct):
    shade: _Shade


class _Gift(Command, frozen=True):
    gift_name: str
    wrap_count: int = 0
    labels: list[str] = []
    note: str | msgspec.UnsetType = msgspec.UNSET


class _Plain(msgspec.Struct):
    label: str = msgspec.UNSET


class _Optional(msgspec.Struct):
    count: int | msgspec.UnsetType = 3


class _Listed(msgspec.Struct):
    counts: list[int | msgspec.UnsetType]


class _Tagged(msgspec.Struct, tag="tagged", tag_field="kind"):
    size: int = 1


class _Rack(BaseModel):
    __tablename__ = "record_layout_racks"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    trays: list[dict[str, object]] = RelationField(
        foreign_key="rack_id", cardinality=Cardinality.ONE_TO_MANY
    )


class _Tray(BaseModel):
    __tablename__ = "record_layout_trays"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=32)
    capacity: int = 10
    marks: list[str] = []


class TestRecordLayout:
    @pytest.mark.parametrize(
        "compile_fields",
        [RecordLayout.from_struct, lambda model: to_struct(model, {"value": 1})],
        ids=["record-layout", "conversion-plan"],
    )
    def test_field_metadata_dies_with_the_struct(
        self, compile_fields: Callable[[type[msgspec.Struct]], object]
    ) -> None:
        model = msgspec.defstruct("Temporary", [("value", int)])
        reference = weakref.ref(model)
        compile_fields(model)
        del model
        gc.collect()
        assert reference() is None

    def test_a_field_left_at_its_default_is_included(self) -> None:
        values = RecordLayout.from_struct(_Gift).to_values(_Gift(gift_name="a"))

        assert values == {"gift_name": "a", "wrap_count": 0, "labels": []}

    def test_an_unset_field_is_left_out_and_a_set_one_kept(self) -> None:
        layout = RecordLayout.from_struct(_Gift)

        assert "note" not in layout.to_values(_Gift(gift_name="a"))
        assert layout.to_values(_Gift(gift_name="a", note="n"))["note"] == "n"

    def test_renamed_fields_are_keyed_by_their_field_name(self) -> None:
        assert set(RecordLayout.from_struct(_Gift).to_values(_Gift(gift_name="a"))) >= {"gift_name"}

    def test_it_matches_the_wire_form_of_a_struct_with_no_defaults(self) -> None:
        class Plain(Command, frozen=True):
            gift_name: str
            wrap_count: int

        plain = Plain(gift_name="a", wrap_count=2)
        wire = msgspec.to_builtins(plain)
        internal = {"giftName": "gift_name", "wrapCount": "wrap_count"}

        assert RecordLayout.from_struct(Plain).to_values(plain) == {
            internal[key]: value for key, value in wire.items()
        }

    def test_values_are_not_converted(self) -> None:
        wrapped = _Wrapped(shade=_Shade.DARK)

        assert RecordLayout.from_struct(_Wrapped).to_values(wrapped) == {"shade": _Shade.DARK}

    def test_the_layout_of_a_type_is_built_once(self) -> None:
        assert RecordLayout.from_struct(_Gift) is RecordLayout.from_struct(_Gift)

    def test_a_model_keeps_its_defaults(self) -> None:
        tray = _Tray(name="t")

        assert RecordLayout.from_struct(_Tray).to_values(tray) == {
            "name": "t",
            "capacity": 10,
            "marks": [],
        }

    def test_an_unloaded_relation_is_left_out(self) -> None:
        values = RecordLayout.from_struct(_Rack).to_values(_Rack(name="r"))

        assert "trays" not in values

    def test_a_plain_annotated_field_left_unset_is_left_out(self) -> None:
        assert RecordLayout.from_struct(_Plain).to_values(_Plain()) == {}

    @pytest.mark.parametrize(
        ("struct_type", "row", "values"),
        [
            pytest.param(_Optional, _Optional(count=msgspec.UNSET), {}, id="unset-capable-unset"),
            pytest.param(_Optional, _Optional(), {"count": 3}, id="unset-capable-set"),
            pytest.param(
                _Listed,
                _Listed(counts=msgspec.UNSET),
                {},
                id="unset-inside-a-list",
            ),
        ],
    )
    def test_top_level_unset_values_are_left_out(
        self, struct_type: type[msgspec.Struct], row: msgspec.Struct, values: dict[str, Any]
    ) -> None:
        assert RecordLayout.from_struct(struct_type).to_values(row) == values

    def test_a_tagged_struct_returns_only_its_fields(self) -> None:
        assert RecordLayout.from_struct(_Tagged).to_values(make(_Tagged)) == {"size": 1}

    def test_a_derived_create_input_keeps_its_defaulted_fields(self) -> None:
        create_input: type[Any] = GeneratedCrud(_Tray).create_input()

        values = RecordLayout.from_struct(create_input).to_values(create_input(name="t"))

        assert (values["capacity"], values["marks"]) == (10, [])

    def test_no_conversion_runs_for_a_row(self) -> None:
        row = _Gift(gift_name="a")
        layout = RecordLayout.from_struct(_Gift)

        with patch.object(msgspec, "to_builtins", side_effect=AssertionError) as converter:
            layout.to_values(row)

        assert converter.call_count == 0
