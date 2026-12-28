"""Call an HTTP application in process, composed from its own configuration.

:class:`ApiTestClient` is Starlette's ``TestClient`` over the application
``create_app`` builds from the project's configuration: its routes,
middleware, authentication, roles and error bodies are the deployed ones. A
test replaces only what it states. Needs the ``rest`` and ``testing`` extras.

Usage::

    with ApiTestClient("config.yaml", environment="test") as client:
        assert client.get("/orders/7").status_code == 401
        assert client.as_caller("ada").get("/orders/7").status_code == 200
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, Self

from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.types import ASGIApp, Receive, Scope, Send

from loom.composition import Project
from loom.connections.aws import AwsClients
from loom.core.errors import InvalidValue
from loom.core.identity import Identity
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing._clients import ApplicationClient
from loom.testing.overrides import Override, OverrideRuntime


class ApiTestClient(ApplicationClient[TestClient], TestClient):
    """A ``TestClient`` of the application a configuration declares, served as a server would.

    Use it as a context manager: entering it opens the application, with its
    start-up checks, and leaving it closes it. An error no route handles
    answers ``500``, as deployed, instead of being raised in the test.

    Args:
        app: The application ``create_app`` returned; or a configuration path, or
            none for the default config directory, composed here as ``create_app``
            would, with a metrics registry of its own.
        overrides: Repositories and instances to substitute while composing; with a
            configuration path only.
        aws: Recording or fake AWS clients that the composition shares between its
            stores, job transports and container; with a configuration path only.
        **options: Keyword arguments of ``create_app`` (``environment``,
            ``config_dir``, ...); with a configuration path only.

    Raises:
        InvalidValue: When *overrides*, *aws* or *options* come with an application.
    """

    __test__ = False

    def __init__(
        self,
        app: FastAPI | str | None = None,
        *,
        overrides: Sequence[Override] = (),
        aws: AwsClients | None = None,
        **options: Any,
    ) -> None:
        self.application = None
        if app is None or isinstance(app, str):
            paths = () if app is None else (app,)
            runtime = FastAPIRuntime(metrics_registry=CollectorRegistry())
            self.application = Project.load(*paths, **options).compose(
                OverrideRuntime(runtime, tuple(overrides), aws=aws)
            )
            app = runtime.mount(self.application)
        elif overrides or options or aws is not None:
            raise InvalidValue("overrides, aws and create_app options need a configuration path")
        super().__init__(app, raise_server_exceptions=False)

    def _client_of(self, identity: Identity) -> TestClient:
        return _CallerTestClient(self, identity)


@dataclass(frozen=True)
class _CallerApp:
    """Serves each request of *app* as *identity*."""

    app: ASGIApp
    identity: Identity

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        with AuthenticationMiddleware.stating(self.identity):
            await self.app(scope, receive, send)


class _CallerTestClient(TestClient):
    """Calls the application *opened* keeps open, on its event loop, as *identity*."""

    def __init__(self, opened: TestClient, identity: Identity) -> None:
        super().__init__(_CallerApp(opened.app, identity), raise_server_exceptions=False)
        self.portal = opened.portal
        self.app_state.update(opened.app_state)

    def __enter__(self) -> Self:
        """Open nothing: the application belongs to the client that opened it."""
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
