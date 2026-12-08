"""The Lambda ``http`` route and ``jobs`` envelope build inside the execution.

Each serves through the shared entry points (the router runtime and the job
runner) with the Lambda pieces in front: the Starlette route of a compiled
route, and ``run_envelope`` with the invocation's timeout.
"""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any, cast

from starlette.applications import Starlette
from starlette.testclient import TestClient

from loom.core.engine.compiler import UseCaseCompiler
from loom.core.engine.executor import UseCaseExecutor
from loom.core.identity import Identity
from loom.core.identity.wire import Delegation
from loom.core.job.config import JobSettings
from loom.core.job.envelope import JobEnvelope
from loom.core.job.policy import Redelivery
from loom.core.observability.observability import Observability
from loom.core.use_case.factory import UseCaseFactory
from loom.rest.compiler import RestInterfaceCompiler
from loom.rest.fastapi.app import CompiledApi
from loom.serverless.aws.lambda_._jobs import JobConsumer, job_runner
from loom.serverless.aws.lambda_.triggers.http import (
    _RouteEndpoint,  # pyright: ignore[reportPrivateUsage]
)
from loom.testing import make

from .doubles import ALICE, CALLERS, AcmeProbeJob, AcmeRecordingFactory, AcmeRoutes, as_caller


class TestLambdaHttpRoute:
    @CALLERS
    def test_builds_and_runs_inside_one_execution_as_the_request_caller(
        self,
        factory: UseCaseFactory,
        compiler: UseCaseCompiler,
        caller: Identity | None,
        subject: str,
    ) -> None:
        [compiled] = RestInterfaceCompiler(compiler).compile(AcmeRoutes)
        api = make(
            CompiledApi, routes=(compiled,), factory=factory, executor=UseCaseExecutor(compiler)
        )
        app = Starlette(routes=[_RouteEndpoint(compiled, api, Observability.noop()).as_route()])

        response = TestClient(as_caller(app, caller)).get("/acme/")  # type: ignore[arg-type]

        assert response.json() == {
            "built_as": subject,
            "runs_as": subject,
            "same_execution": True,
            "ambient": subject,
        }


class TestLambdaJobsEnvelope:
    async def test_builds_inside_an_execution_as_the_envelope_caller(
        self, factory: UseCaseFactory, executor: UseCaseExecutor
    ) -> None:
        built: list[AcmeProbeJob] = []
        kernel = SimpleNamespace(
            factory=AcmeRecordingFactory(factory, built), executor=executor, execution_observer=None
        )
        application = SimpleNamespace(
            kernel=kernel, observability=Observability.noop(), job_settings=JobSettings()
        )
        envelope = make(JobEnvelope, job="AcmeProbeJob", identity=Delegation(ALICE, None).encoded())

        await JobConsumer(
            application.job_settings, job_runner(cast(Any, application), Redelivery.SAME)
        ).run_envelope(
            envelope,
            AcmeProbeJob,
            None,
            None,
            attempt=1,
            postponements=0,
        )

        [job] = built
        assert job.session.caller == ALICE
        assert job.session.execution is job.ran_in
