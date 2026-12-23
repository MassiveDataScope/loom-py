"""Shared write operations and their mutation contract."""

from typing import Any

import pytest

from loom.core.stores.repository import record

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

    @pytest.mark.parametrize(
        "non_write", ["empty-patch", "missing", "ignored", "rejected"], indirect=True
    )
    async def test_non_writes_leave_the_collector_empty(
        self, collecting_scope: Any, open_repository: Any, non_write: Any
    ) -> None:
        async with open_repository(StampedRecord) as repository:
            command = {"id": 17, "label": "new"}
            await repository.create(command)
            async with collecting_scope(repository) as scope:
                await non_write(repository, command)

            assert scope.mutations == []

    async def test_event_tags_exclude_json_columns(
        self, collecting_scope: Any, open_repository: Any
    ) -> None:
        async with (
            open_repository(DetailedRecord) as repository,
            collecting_scope(repository) as scope,
        ):
            await repository.create({"item_id": 17, "label": "item", "detail": {"amount": 9}})

        (event,) = scope.mutations
        assert event.tags == {
            "contract_detailed_records:id:17",
            "contract_detailed_records:item_id:17",
            "contract_detailed_records:label:item",
            "contract_detailed_records:count:0",
            "contract_detailed_records:list",
        }
