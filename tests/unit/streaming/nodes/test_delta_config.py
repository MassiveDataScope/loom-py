"""Tests for Delta sink configuration parsing."""

from __future__ import annotations

import pytest

from loom.core.errors import InvalidType, InvalidValue
from loom.streaming.nodes._table import DeltaSinkConfig


class TestDeltaSinkConfig:
    def test_delta_sink_config_parses_staging_and_writer_properties(self) -> None:
        config = DeltaSinkConfig.from_config(
            {
                "uri": "s3://lake/cdc_events",
                "table": "cdc_events",
                "partition_by": ["year", "month"],
                "target_file_size": 134_217_728,
                "spool_max_bytes": 1_024,
                "staging": {
                    "compression": "zstd",
                },
                "writer_properties": {
                    "compression": "SNAPPY",
                    "max_row_group_size": 256,
                },
            },
            default_table="cdc_events",
        )

        assert config.uri == "s3://lake/cdc_events"
        assert config.table == "cdc_events"
        assert config.partition_by == ("year", "month")
        assert config.target_file_size == 134_217_728
        assert config.spool_max_bytes == 1_024
        assert config.staging_compression == "zstd"
        assert config.writer_properties.compression == "SNAPPY"
        assert config.writer_properties.max_row_group_size == 256

    def test_delta_sink_config_defaults_the_row_group_size(self) -> None:
        config = DeltaSinkConfig.from_config({"uri": "s3://lake/events"}, default_table="events")

        assert config.writer_properties.max_row_group_size == 10_000

    @pytest.mark.parametrize(
        ("staging", "codec"),
        [
            ({}, "uncompressed"),
            ({"compression": None}, "uncompressed"),
            ({"compression": ""}, "uncompressed"),
            ({"compression": "  LZ4 "}, "lz4"),
            ({"compression": "ZSTD"}, "zstd"),
        ],
        ids=["absent", "none", "empty", "padded-lz4", "upper-zstd"],
    )
    def test_delta_sink_config_normalizes_the_staging_compression(
        self, staging: dict[str, object], codec: str
    ) -> None:
        config = DeltaSinkConfig.from_config(
            {"uri": "s3://lake/events", "staging": staging}, default_table="events"
        )

        assert config.staging_compression == codec

    def test_delta_sink_config_refuses_an_unknown_staging_compression(self) -> None:
        with pytest.raises(InvalidValue, match="Invalid IPC compression"):
            DeltaSinkConfig.from_config(
                {"uri": "s3://lake/events", "staging": {"compression": "gzip"}},
                default_table="events",
            )

    def test_delta_sink_config_refuses_part_max_records(self) -> None:
        with pytest.raises(ValueError, match="unknown key 'part_max_records'"):
            DeltaSinkConfig.from_config(
                {"uri": "s3://lake/events", "part_max_records": 128}, default_table="events"
            )

    def test_delta_sink_config_refuses_an_unknown_staging_key(self) -> None:
        with pytest.raises(ValueError, match="unknown key 'staging.compresion'"):
            DeltaSinkConfig.from_config(
                {"uri": "s3://lake/events", "staging": {"compresion": "zstd"}},
                default_table="events",
            )

    @pytest.mark.parametrize("key", ["staging", "writer_properties"])
    def test_delta_sink_config_refuses_a_section_key_that_is_not_a_mapping(self, key: str) -> None:
        with pytest.raises(InvalidType, match=f"'{key}' must be a mapping"):
            DeltaSinkConfig.from_config(
                {"uri": "s3://lake/events", key: "zstd"}, default_table="events"
            )
