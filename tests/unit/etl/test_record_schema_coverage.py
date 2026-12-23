"""The stored schema of a lineage record follows the fields of its dataclass."""

from __future__ import annotations

import dataclasses

import pytest

from loom.etl.lineage._records import (
    LineageRecord,
    PipelineRunRecord,
    ProcessRunRecord,
    StepRunRecord,
)


class TestRecordSchemaCoverage:
    @pytest.mark.parametrize("record_type", [PipelineRunRecord, ProcessRunRecord, StepRunRecord])
    def test_the_schema_has_the_fields_in_their_order(
        self, record_type: type[LineageRecord]
    ) -> None:
        """Spark places the columns by position; ``event`` is not stored."""
        fields = [field.name for field in dataclasses.fields(record_type)]
        fields.remove("event")

        assert [column.name for column in record_type.schema] == fields
