"""Shared write operations and their mutation contract."""

from typing import Any

import pytest

from loom.core.errors import InvalidValue
from loom.core.stores.repository import OnConflict, record

from ._doubles import DetailedRecord, StampedRecord


class TestRecordOperations:
    def test_inherits_the_core_operations(self, repository: Any) -> None:
        implementation = type(repository)
        assert (implementation.create, implementation.create_many, implementation.update) == (
            record.RecordCreation.create,
            record.RecordCreation.create_many,
            record.RecordUpdate.update,
        )

    @pytest.mark.parametrize(
        ("write", "shape"),
        [
            pytest.param(lambda repo, cmd: repo.create(cmd), lambda row: row, id="single"),
            pytest.param(
                lambda repo, cmd: repo.create_many([cmd]), lambda row: (row,), id="singleton"
            ),
        ],
    )
    async def test_creation_reports_the_stored_row(
        self, collecting_scope: Any, open_repository: Any, write: Any, shape: Any
    ) -> None:
        async with open_repository(StampedRecord) as repository:
            async with collecting_scope(repository) as scope:
                command = {"id": 17, "label": "new"}
                result = await write(repository, command)
                stored = await repository.get_by_id(17)

            assert (stored.id, stored.label) == (17, "new")
            assert result == shape(stored)
            assert scope.mutations is not None
            (mutation,) = scope.mutations
            assert (mutation.op, mutation.ids, mutation.changed_fields) == (
                "create",
                (17,),
                frozenset({"id", "label", "created_at", "updated_at"}),
            )

    async def test_update_reports_only_written_columns(
        self, collecting_scope: Any, open_repository: Any
    ) -> None:
        async with open_repository(StampedRecord) as repository:
            await repository.create({"id": 17, "label": "new"})
            async with collecting_scope(repository) as scope:
                await repository.update(17, {"label": "revised"})

            assert scope.mutations is not None
            (mutation,) = scope.mutations
            assert (mutation.op, mutation.ids, mutation.changed_fields) == (
                "update",
                (17,),
                frozenset({"label", "updated_at"}),
            )

    async def test_non_writes_leave_the_collector_empty(
        self, collecting_scope: Any, open_repository: Any
    ) -> None:
        async with open_repository(StampedRecord) as repository:
            command = {"id": 17, "label": "new"}
            await repository.create(command)
            async with collecting_scope(repository) as scope:
                await repository.update(17, {})
                await repository.update(18, {"label": "missing"})
                await repository.create_many([command], on_conflict=OnConflict.IGNORE)
                with pytest.raises(InvalidValue, match="required columns missing: label"):
                    await repository.create({"id": 18})

            assert scope.mutations == []

    async def test_event_tag_uses_the_stored_json_shape(
        self, collecting_scope: Any, open_repository: Any
    ) -> None:
        async with (
            open_repository(DetailedRecord) as repository,
            collecting_scope(repository) as scope,
        ):
            await repository.create({"item_id": 17, "label": "item", "detail": {"amount": 9}})

        (event,) = scope.mutations
        assert "contract_detailed_records:detail:{'amount': 9}" in event.tags
