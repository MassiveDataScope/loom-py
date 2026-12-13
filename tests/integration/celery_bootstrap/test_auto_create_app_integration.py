from __future__ import annotations

from ._record_jobs import (
    EagerApp,
    _CreateRecordViaUseCaseJob,
    _DispatchChildJobOrchestratorJob,
    _ExistsRecordByNameJob,
    _GetRecordViaLoadByIdJob,
    _LoadRecordByNameJob,
    _RenameRecordViaLoadByIdJob,
)


class TestAutoCreateAppIntegration:
    def test_create_app_executes_job_that_invokes_use_case(self, eager_app: EagerApp) -> None:
        celery_app = eager_app.app
        callback_sink = eager_app.callback_sink

        create_task = celery_app.tasks[f"loom.job.{_CreateRecordViaUseCaseJob.__qualname__}"]
        get_task = celery_app.tasks[f"loom.job.{_GetRecordViaLoadByIdJob.__qualname__}"]
        rename_task = celery_app.tasks[f"loom.job.{_RenameRecordViaLoadByIdJob.__qualname__}"]
        load_task = celery_app.tasks[f"loom.job.{_LoadRecordByNameJob.__qualname__}"]
        exists_task = celery_app.tasks[f"loom.job.{_ExistsRecordByNameJob.__qualname__}"]

        created = create_task.apply(kwargs={"payload": {"name": "alpha"}})
        assert created.result == 1
        assert get_task.apply(kwargs={"params": {"record_id": 1}}).result == "alpha"

        renamed = rename_task.apply(
            kwargs={"params": {"record_id": 1}, "payload": {"name": "omega"}}
        )
        assert renamed.result == "omega"

        assert load_task.apply(kwargs={"payload": {"name": "omega"}}).result == 1
        assert load_task.apply(kwargs={"payload": {"name": "missing"}}).result == -1
        assert exists_task.apply(kwargs={"payload": {"name": "omega"}}).result is True
        assert exists_task.apply(kwargs={"payload": {"name": "missing"}}).result is False

        dispatch_task = celery_app.tasks[
            f"loom.job.{_DispatchChildJobOrchestratorJob.__qualname__}"
        ]
        assert dispatch_task.apply(kwargs={"payload": {"name": "callback-ok"}}).result is True
        failed_dispatch = dispatch_task.apply(
            kwargs={"payload": {"name": "callback-fail", "should_fail": True}}
        )
        assert failed_dispatch.result is True

        assert any("callback-ok" in entry for entry in callback_sink.successes)
        assert any("callback-fail" in entry for entry in callback_sink.failures)
