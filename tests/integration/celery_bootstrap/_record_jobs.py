from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from celery import Celery

from loom.core.command import Command, CommandField
from loom.core.job import JobService
from loom.core.job.callback import JobCallback
from loom.core.job.job import Job
from loom.core.model import BaseModel, ColumnField
from loom.core.use_case import Input
from loom.core.use_case.invoker import ApplicationInvoker
from loom.core.use_case.markers import Exists, Load, LoadById, OnMissing
from loom.core.use_case.use_case import UseCase
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from tests.helpers.acme_recording_callbacks import (
    AcmeCallbackSink,
    AcmeRecordFailureCallback,
    AcmeRecordSuccessCallback,
)


@dataclass(frozen=True, slots=True)
class EagerApp:
    app: Celery
    callback_sink: AcmeCallbackSink


class _Record(BaseModel):
    __tablename__ = "records_celery_integration"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    name: str = ColumnField(length=120)


class _CreateRecordCommand(Command, frozen=True):
    name: str = CommandField()


class _RenameRecordCommand(Command, frozen=True):
    name: str = CommandField()


class _RecordLookupCommand(Command, frozen=True):
    name: str = CommandField()


class _DispatchRecordCommand(Command, frozen=True):
    name: str = CommandField()
    should_fail: bool = False


class _CreateRecordUseCase(UseCase[_Record, _Record]):
    async def execute(self, cmd: _CreateRecordCommand = Input()) -> _Record:
        return cast(_Record, await self.main_repo.create(cmd))


class _GetRecordByIdUseCase(UseCase[_Record, _Record]):
    async def execute(
        self,
        record_id: int,
        record: _Record = LoadById(_Record, by="record_id"),
    ) -> _Record:
        return record


class _RenameRecordUseCase(UseCase[_Record, _Record]):
    async def execute(
        self,
        record_id: int,
        cmd: _RenameRecordCommand = Input(),
        record: _Record = LoadById(_Record, by="record_id"),
    ) -> _Record:
        updated = await self.main_repo.update(record.id, cmd)
        if updated is None:
            raise RuntimeError("record must exist before update")
        return cast(_Record, updated)


class _LoadRecordByNameUseCase(UseCase[_Record, int]):
    async def execute(
        self,
        cmd: _RecordLookupCommand = Input(),
        record: _Record | None = Load(
            _Record,
            from_command="name",
            against="name",
            on_missing=OnMissing.RETURN_NONE,
        ),
    ) -> int:
        del cmd
        return int(record.id) if record is not None else -1


class _ExistsRecordByNameUseCase(UseCase[_Record, bool]):
    async def execute(
        self,
        cmd: _RecordLookupCommand = Input(),
        exists_record: bool = Exists(_Record, from_command="name", against="name"),
    ) -> bool:
        del cmd
        return exists_record


class _CreateRecordViaUseCaseJob(Job[int]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, cmd: _CreateRecordCommand = Input()) -> int:
        created = await self._app.invoke(_CreateRecordUseCase, payload={"name": cmd.name})
        return int(created.id)


class _GetRecordViaLoadByIdJob(Job[str]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, record_id: int) -> str:
        loaded = await self._app.invoke(_GetRecordByIdUseCase, params={"record_id": record_id})
        return str(loaded.name)


class _RenameRecordViaLoadByIdJob(Job[str]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, record_id: int, cmd: _RenameRecordCommand = Input()) -> str:
        updated = await self._app.invoke(
            _RenameRecordUseCase,
            params={"record_id": record_id},
            payload={"name": cmd.name},
        )
        return str(updated.name)


class _LoadRecordByNameJob(Job[int]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, cmd: _RecordLookupCommand = Input()) -> int:
        result = await self._app.invoke(_LoadRecordByNameUseCase, payload={"name": cmd.name})
        return int(result)


class _ExistsRecordByNameJob(Job[bool]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, cmd: _RecordLookupCommand = Input()) -> bool:
        result = await self._app.invoke(_ExistsRecordByNameUseCase, payload={"name": cmd.name})
        return bool(result)


class _CreateRecordInlineJob(Job[int]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, cmd: _CreateRecordCommand = Input()) -> int:
        created = await self._app.invoke(_CreateRecordUseCase, payload={"name": cmd.name})
        return int(created.id)


class _AlwaysFailJob(Job[None]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def execute(self) -> None:
        raise RuntimeError("forced job failure")


class _DispatchChildJobUseCase(UseCase[_Record, bool]):
    def __init__(self, jobs: JobService) -> None:
        super().__init__()
        self._jobs = jobs

    async def execute(self, cmd: _DispatchRecordCommand = Input()) -> bool:
        on_success: type[JobCallback] | None = None
        on_failure: type[JobCallback] | None = None
        job_type: type[Job[Any]]

        if cmd.should_fail:
            job_type = _AlwaysFailJob
            on_failure = AcmeRecordFailureCallback
        else:
            job_type = _CreateRecordInlineJob
            on_success = AcmeRecordSuccessCallback

        self._jobs.dispatch_after_commit(
            job_type,
            payload={"name": cmd.name},
            on_success=on_success,
            on_failure=on_failure,
        )
        return True


class _DispatchChildJobOrchestratorJob(Job[bool]):
    __queue__ = "default"
    __countdown__ = 0
    __timeout__ = None
    __priority__ = 0

    def __init__(self, app: ApplicationInvoker) -> None:
        self._app = app

    async def execute(self, cmd: _DispatchRecordCommand = Input()) -> bool:
        return bool(
            await self._app.invoke(
                _DispatchChildJobUseCase,
                payload={"name": cmd.name, "should_fail": cmd.should_fail},
            )
        )


class _RecordRepository(SQLAlchemyRepository[_Record, int]):
    pass


_JOBS = (
    _CreateRecordViaUseCaseJob,
    _GetRecordViaLoadByIdJob,
    _RenameRecordViaLoadByIdJob,
    _LoadRecordByNameJob,
    _ExistsRecordByNameJob,
    _CreateRecordInlineJob,
    _AlwaysFailJob,
    _DispatchChildJobOrchestratorJob,
)
