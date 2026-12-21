"""How a declared read decodes the JSON columns a source declares."""

from __future__ import annotations

import json
from pathlib import Path

import msgspec
import polars as pl
from deltalake import write_deltalake
from polars.testing import assert_frame_equal

from loom.etl.declarative import Format
from loom.etl.declarative.source import FromFile, FromTable
from loom.etl.engines.polars._declared_read import PolarsDeclaredRead
from loom.etl.engines.polars._reader import PolarsSourceReader
from loom.testing import make
from tests.unit.etl.compiler.probes import compile_source
from tests.unit.etl.doubles import lake
from tests.unit.etl.engines.doubles import table_path


class AcmePayload(msgspec.Struct):
    event_type: str
    user_id: int


class Customer(msgspec.Struct, rename="camel"):
    given_name: str
    order_count: int


def _raw() -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": [1, 2, 3],
            "payload": [
                json.dumps({"event_type": "click", "user_id": 7}),
                None,
                "null",
            ],
            "tags": [json.dumps(["a", "b"]), json.dumps([]), None],
        }
    )


_EVENTS = (
    compile_source(
        FromTable("raw.events").parse_json("payload", AcmePayload).parse_json("tags", list[str])
    )
    .source_bindings[0]
    .spec
)


class TestDeclaredJsonDecode:
    def test_decodes_the_columns_a_from_table_declares(self) -> None:
        decoded = make(PolarsDeclaredRead, json_columns=_EVENTS.json_columns).apply(_raw())

        assert decoded.schema["payload"] == pl.Struct(
            {"event_type": pl.String, "user_id": pl.Int64}
        )
        assert decoded.schema["tags"] == pl.List(pl.String)
        assert decoded["payload"].to_list() == [{"event_type": "click", "user_id": 7}, None, None]
        assert decoded["tags"].to_list() == [["a", "b"], [], None]
        assert decoded["id"].to_list() == [1, 2, 3]

    def test_keeps_the_frame_kind(self) -> None:
        eager = make(PolarsDeclaredRead, json_columns=_EVENTS.json_columns).apply(_raw())
        lazy = make(PolarsDeclaredRead, json_columns=_EVENTS.json_columns).apply(_raw().lazy())

        assert isinstance(eager, pl.DataFrame)
        assert isinstance(lazy, pl.LazyFrame)
        assert_frame_equal(lazy.collect(), eager)

    def test_decodes_the_columns_a_from_file_declares(self) -> None:
        source = (
            compile_source(
                FromFile("s3://bucket/events.json", format=Format.JSON).parse_json(
                    "payload", AcmePayload
                )
            )
            .source_bindings[0]
            .spec
        )
        decoded = PolarsDeclaredRead(json_columns=source.json_columns).apply(
            _raw().select("payload")
        )

        assert decoded["payload"].to_list()[0] == {"event_type": "click", "user_id": 7}

    def test_fills_a_camel_case_sub_entity_by_its_encode_names(self) -> None:
        frame = pl.DataFrame({"customer": [json.dumps({"givenName": "Ada", "orderCount": 3})]})
        source = (
            compile_source(FromTable("raw.orders").parse_json("customer", Customer))
            .source_bindings[0]
            .spec
        )

        decoded = PolarsDeclaredRead(json_columns=source.json_columns).apply(frame)

        assert decoded["customer"].to_list() == [{"givenName": "Ada", "orderCount": 3}]

    def test_the_reader_decodes_the_columns_its_source_declares(self, tmp_path: Path) -> None:
        write_deltalake(str(table_path(tmp_path, _EVENTS.table_ref)), _raw(), mode="overwrite")

        read = PolarsSourceReader(lake(tmp_path)).read(_EVENTS, None).collect()

        assert_frame_equal(
            read, make(PolarsDeclaredRead, json_columns=_EVENTS.json_columns).apply(_raw())
        )
