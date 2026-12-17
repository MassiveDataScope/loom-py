"""The factory, executor and callback log the entry point tests share."""

from __future__ import annotations

import asyncio
import contextvars
from collections.abc import Callable, Coroutine, Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest
from celery import Celery

from loom.celery.runner import _CeleryProcessBridge, _WorkerTasks
from loom.composition import create_app
from loom.core.di.container import LoomContainer
from loom.core.di.scope import Scope
from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.execution import current_execution
from loom.core.identity import ANONYMOUS, Identity, current_identity, reset_identity, set_identity
from loom.core.job.callback import CallbackOutcome
from loom.core.job.config import JobSettings
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.use_case.factory import UseCaseFactory
from loom.serverless.aws.lambda_ import LambdaRuntime
from loom.serverless.aws.lambda_.triggers.http import LambdaHTTPHandler
from loom.testing import LambdaTestClient, make
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.composition import WithOverrides, write_project

from .doubles import (
    ALICE,
    AcmeAuthenticator,
    AcmeRouted,
    AcmeSession,
    CallbackLog,
    probe_factory,
)


@pytest.fixture(autouse=True)
def no_execution_left_open() -> Iterator[None]:
    """No test leaves an execution open or an ambient identity set."""
    yield
    assert current_execution() is None, "an execution was left open"
    assert current_identity() is ANONYMOUS, "an ambient identity was left set"


@pytest.fixture
def as_alice() -> Iterator[None]:
    """The ambient identity is alice, as a transport that authenticated her sets it."""
    token = set_identity(ALICE)
    try:
        yield
    finally:
        reset_identity(token)


@pytest.fixture
def authenticated(caller: Identity | None) -> Iterator[None]:
    """The transport authenticated the request as ``caller`` (from ``CALLERS``), if any."""
    token = None if caller is None else set_identity(caller)
    try:
        yield
    finally:
        if token is not None:
            reset_identity(token)


@pytest.fixture
def callback_log() -> CallbackLog:
    return CallbackLog()


@pytest.fixture
def factory(callback_log: CallbackLog) -> UseCaseFactory:
    return probe_factory(callback_log)


@pytest.fixture
def compiler() -> UseCaseCompiler:
    """A compiler that has compiled the routed use case, as a kernel would."""
    compiler = UseCaseCompiler()
    compiler.compile(AcmeRouted)
    return compiler


@pytest.fixture
def executor(compiler: UseCaseCompiler) -> UseCaseExecutor:
    return UseCaseExecutor(compiler)


@pytest.fixture
def lambda_route_client(
    tmp_path: Path,
    caller: Identity | None,
    installed: InstalledEntryPoints,
    auth_installer: AuthInstaller,
) -> Iterator[LambdaTestClient]:
    auth = AcmeAuthenticator(caller) if caller is not None else None
    route = {"use_case": f"{AcmeRouted.__module__}:AcmeRouted", "method": "GET", "path": "/"}
    packages = (auth_installer.package(auth),) if auth is not None else ()
    config = write_project(
        tmp_path,
        packages=packages,
        rest={
            "auth": {"custom": auth is not None},
            "interfaces": {"routes": {"prefix": "/acme", "routes": [route]}},
        },
    )

    def register(container: LoomContainer) -> None:
        container.register(AcmeSession, AcmeSession, scope=Scope.REQUEST)

    runtime = WithOverrides(LambdaRuntime(), register)
    handler = create_app(config, runtime=runtime, environment="test", installed=installed)
    assert isinstance(handler, LambdaHTTPHandler)
    try:
        yield LambdaTestClient(handler)
    finally:
        handler.close()


class _ContextFreeBridge:
    """An async bridge whose coroutines start in an empty context: no context variable crosses."""

    is_alive = True

    def run(self, coro: Coroutine[Any, Any, Any], *, timeout: float | None = None) -> Any:
        return contextvars.Context().run(asyncio.run, coro)

    def shutdown(self) -> None:
        """Nothing to release."""


@pytest.fixture
def celery_app() -> Celery:
    app = Celery("acme", set_as_current=False)
    app.conf.task_always_eager = True
    return app


@pytest.fixture
def worker_tasks(
    celery_app: Celery, factory: UseCaseFactory, executor: UseCaseExecutor
) -> _WorkerTasks:
    return make(
        _WorkerTasks,
        celery_app=celery_app,
        factory=factory,
        executor=executor,
        bridge=make(_CeleryProcessBridge),
        settings=make(JobSettings),
    )


@pytest.fixture
def succeed(worker_tasks: _WorkerTasks) -> Callable[[type[Any]], Any]:
    """Register the success callback task of a callback class and apply it eagerly."""

    def apply(callback: type[Any], **link: Any) -> Any:
        task = worker_tasks.register_callback(callback, CallbackOutcome.SUCCESS)
        kwargs = {"job_id": "acme-job", "context": {}, **link}
        return task.apply(args=("acme-result",), kwargs=kwargs)

    return apply


@pytest.fixture(params=["portal", "context-free"], ids=["portal", "context-free"])
def bridged_tasks(
    request: pytest.FixtureRequest, worker_tasks: _WorkerTasks
) -> Iterator[_WorkerTasks]:
    """Run callbacks on an anyio portal or on a bridge that starts in an empty context."""
    bridge = worker_tasks.bridge
    if request.param == "context-free":
        bridge = make(_CeleryProcessBridge, _bridge=_ContextFreeBridge())
    bridge.initialize()
    try:
        yield replace(worker_tasks, bridge=bridge)
    finally:
        bridge.shutdown()
