"""Writers that do not implement upsert delete_flag refuse it."""

from __future__ import annotations

import pytest

from loom.etl.declarative.expr._refs import TableRef
from loom.etl.declarative.target import UnsupportedUpsertDeleteFlagError
from loom.etl.declarative.target._table import UpsertSpec
from tests.unit.etl.engines.doubles import RecordingWritePolicy


class TestWritePolicyUpsertDeleteFlag:
    def test_write_policy_refuses_upsert_delete_flag_when_the_writer_does_not_implement_it(
        self,
    ) -> None:
        spec = UpsertSpec(
            table_ref=TableRef("test.orders"),
            declared_keys=("id",),
            delete_flag="_deleted",
        )
        with pytest.raises(
            UnsupportedUpsertDeleteFlagError,
            match=r"does not support upsert\(delete_flag='_deleted'\)",
        ):
            RecordingWritePolicy().write([1], spec, None)
