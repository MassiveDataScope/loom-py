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
from typing import Any, Self, override

from fastapi import FastAPI
from fastapi.testclient import TestClient
from prometheus_client import CollectorRegistry
from starlette.types import ASGIApp, Receive, Scope, Send

from loom.composition import Project
from loom.connections.aws import AwsClients
from loom.core.errors import InvalidUse, InvalidValue
from loom.core.identity import Identity
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.http.fastapi.runtime import FastAPIRuntime
from loom.testing._clients import ApplicationClient
from loom.testing.overrides import Override, OverrideRuntime


class _OpenAppClient(TestClient):
    """A ``TestClient`` that calls its application only while it is open.

    Starlette's own serves without the lifespan: the start-up checks never run
    and each request gets an event loop of its own.
    """

    @override
    def send(self, *args: Any, **kwargs: Any) -> Any:
        """Send a request, or raise ``InvalidUse`` when the application is not open."""
        if self.portal is None:
            raise InvalidUse("the application is not open: use `with ApiTestClient(...) as client`")
        return super().send(*args, **kwargs)


class ApiTestClient(ApplicationClient[TestClient], _OpenAppClient):
    """A ``TestClient`` of the application a configuration declares, served as a server would.

    Use it as a context manager: entering it opens the application, with its
    start-up checks, and leaving it closes it; a request outside the block raises
    ``InvalidUse``. An error no route handles answers ``500``, as deployed, instead
    of being raised in the test.

    Args:
        app: The application ``create_app`` returned; or a configuration path, or
            none for the default config directory, composed here as ``create_app``
            would.
        overrides: Repositories and instances to substitute while composing; with a
            configuration path only.
        aws: Recording or fake AWS clients that the composition shares between its
            stores, job transports and container; with a configuration path only.
        metrics_registry: Prometheus registry of the metrics; a new one when omitted, so
            several applications fit in one process; with a configuration path only.
        **options: The other keyword arguments of ``create_app`` (``environment``,
            ``config_dir``, ...); with a configuration path only.

    Raises:
        InvalidValue: When any of them comes with an application.
    """

    def __init__(
        self,
        app: FastAPI | str | None = None,
        *,
        overrides: Sequence[Override] = (),
        aws: AwsClients | None = None,
        metrics_registry: CollectorRegistry | None = None,
        **options: Any,
    ) -> None:
        self.application = None
        if app is None or isinstance(app, str):
            paths = () if app is None else (app,)
            runtime = FastAPIRuntime(metrics_registry=metrics_registry or CollectorRegistry())
            self.application = Project.load(*paths, **options).compose(
                OverrideRuntime(runtime, tuple(overrides), aws=aws)
            )
            app = runtime.mount(self.application)
        elif overrides or options or aws is not None or metrics_registry is not None:
            raise InvalidValue(
                "overrides, aws, metrics_registry and create_app options need a configuration path"
            )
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


class _CallerTestClient(_OpenAppClient):
    """Calls the application *opened* keeps open, on its event loop, as *identity*."""

    def __init__(self, opened: TestClient, identity: Identity) -> None:
        super().__init__(_CallerApp(opened.app, identity), raise_server_exceptions=False)
        self._opened = opened

    @override
    def send(self, *args: Any, **kwargs: Any) -> Any:
        """Send a request on the event loop and lifespan state *opened* has now."""
        self.portal = self._opened.portal
        self.app_state.update(self._opened.app_state)
        return super().send(*args, **kwargs)

    def __enter__(self) -> Self:
        """Open nothing: the application belongs to the client that opened it."""
        return self

    def __exit__(self, *args: object) -> None:
        self.close()
