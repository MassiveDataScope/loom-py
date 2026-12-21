"""A declaration says where its data is, for the records and spans that name it."""

from __future__ import annotations

import pytest

from loom.etl.declarative._format import Format
from loom.etl.declarative._located import LocatedSpec
from loom.etl.declarative.source import FromClickHouse, FromFile, FromTable
from loom.etl.declarative.target import IntoClickHouse, IntoFile, IntoTable, IntoTemp
from loom.etl.declarative.target._client import IntoClient
from loom.etl.event import ETLKey

_LOCATIONS: dict[str, tuple[LocatedSpec, str | None, dict[str, str]]] = {
    "table-source": (
        FromTable("raw.orders")._to_spec("orders"),
        "raw.orders",
        {ETLKey.TABLE: "raw.orders"},
    ),
    "clickhouse-source": (
        FromClickHouse("raw.orders").unbounded()._to_spec("orders"),
        "raw.orders",
        {ETLKey.TABLE: "raw.orders"},
    ),
    "file-source": (
        FromFile("s3://lake/in.csv", format=Format.CSV)._to_spec("orders"),
        "s3://lake/in.csv",
        {ETLKey.URI: "s3://lake/in.csv"},
    ),
    "table-target": (
        IntoTable("staging.a").replace()._to_spec(),
        "staging.a",
        {ETLKey.TABLE: "staging.a"},
    ),
    "file-target": (
        IntoFile("s3://lake/out.csv", format=Format.CSV)._to_spec(),
        "s3://lake/out.csv",
        {ETLKey.URI: "s3://lake/out.csv"},
    ),
    "client-target": (IntoClient()._to_spec(), "client", {}),
    "clickhouse-target": (IntoClickHouse("orders")._to_spec(), None, {}),
    "temp-target": (IntoTemp("orders")._to_spec(), None, {}),
}


class TestLocatedSpec:
    @pytest.mark.parametrize(
        ("spec", "location", "fields"), _LOCATIONS.values(), ids=list(_LOCATIONS)
    )
    def test_a_spec_names_its_location(
        self, spec: LocatedSpec, location: str | None, fields: dict[str, str]
    ) -> None:
        assert (spec.location, spec.location_fields) == (location, fields)
