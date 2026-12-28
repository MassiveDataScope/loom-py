"""Call a Lambda HTTP service in process, as API Gateway would, with an ``httpx`` client.

:class:`LambdaTestClient` is an ``httpx.Client`` whose transport turns each
request into an API Gateway event, HTTP API payload 2.0 by default or REST API
(``event_format="v1"``), and answers with what the real handler returned:
Mangum, the middleware and the authentication all run. Needs the ``lambda``
and ``testing`` extras.

Usage::

    with LambdaTestClient("config.yaml", service="orders", environment="test") as client:
        assert client.get("/orders/7").status_code == 401
        assert client.as_caller("ada").get("/orders/7").status_code == 200
"""

from __future__ import annotations

import base64
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, cast

import httpx

from loom.composition import Project
from loom.connections.aws import AwsClients
from loom.core.errors import InvalidValue
from loom.core.identity import Identity
from loom.http.auth.middleware import AuthenticationMiddleware
from loom.serverless.aws.lambda_.handler import LambdaHandler, LambdaRuntime
from loom.testing._clients import ApplicationClient
from loom.testing.overrides import Override, OverrideRuntime
from loom.testing.serverless import EventFormat, LambdaEvent

HttpHandler = Callable[[dict[str, Any], Any], dict[str, Any]]


class LambdaTestClient(ApplicationClient[httpx.Client], httpx.Client):
    """An ``httpx.Client`` served by a Lambda HTTP service, like Starlette's ``TestClient``.

    Args:
        app: The handler ``create_app`` returned, which the caller closes; or a
            configuration path, or none for the default config directory, composed
            here as ``create_app`` would with ``LambdaRuntime(service=service)``
            and closed with the client.
        service: The service to serve, by its name under ``services``; with a
            configuration path only.
        event_format: ``"v2"`` for HTTP API events, ``"v1"`` for REST API ones.
        aws: Recording or fake AWS clients that the composition shares between its
            stores, job transports and container; with a configuration path only.
        **options: Keyword arguments of ``create_app`` (``environment``,
            ``modules``, ...); with a configuration path only.

    Attributes:
        application: The application composed from a configuration path, to
            reach its container; ``None`` for a handler built elsewhere.

    Raises:
        InvalidValue: When *service*, *aws* or *options* come with a handler.
    """

    def __init__(
        self,
        app: HttpHandler | str | None = None,
        *,
        service: str | None = None,
        event_format: EventFormat = "v2",
        overrides: Sequence[Override] = (),
        aws: AwsClients | None = None,
        **options: Any,
    ) -> None:
        self.application = None
        owned: LambdaHandler | None = None
        if app is None or isinstance(app, str):
            paths = () if app is None else (app,)
            runtime = LambdaRuntime(service=service)
            self.application = Project.load(*paths, service=service, **options).compose(
                OverrideRuntime(runtime, tuple(overrides), aws=aws)
            )
            owned = runtime.mount(self.application)
            app = cast(HttpHandler, owned)
        elif service is not None or options or aws is not None:
            raise InvalidValue("service, aws and create_app options need a configuration path")
        self._served = _LambdaTransport(app, event_format, owned)
        super().__init__(transport=self._served, base_url="http://testserver")

    def _client_of(self, identity: Identity) -> httpx.Client:
        transport = _CallerTransport(self._served, identity)
        return httpx.Client(transport=transport, base_url=self.base_url)


class _LambdaTransport(httpx.BaseTransport):
    """Answers each request with *handler*; closing it closes *owned*, the handler composed."""

    def __init__(
        self, handler: HttpHandler, event_format: EventFormat, owned: LambdaHandler | None
    ) -> None:
        self._handler = handler
        self._event_format: EventFormat = event_format
        self._owned = owned

    def close(self) -> None:
        if self._owned is not None:
            self._owned.close()

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        result = self._handler(_event(request, self._event_format), None)
        headers = [*(result.get("headers") or {}).items()]
        for name, values in (result.get("multiValueHeaders") or {}).items():
            headers.extend((name, value) for value in values)
        headers.extend(("set-cookie", cookie) for cookie in result.get("cookies") or ())
        body: str = result.get("body") or ""
        content = base64.b64decode(body) if result.get("isBase64Encoded") else body.encode()
        return httpx.Response(result["statusCode"], headers=headers, content=content)


@dataclass(frozen=True)
class _CallerTransport(httpx.BaseTransport):
    """Sends each request through *served* as *identity*; closing it leaves *served* open."""

    served: httpx.BaseTransport
    identity: Identity

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        with AuthenticationMiddleware.stating(self.identity):
            return self.served.handle_request(request)


def _event(request: httpx.Request, event_format: EventFormat) -> dict[str, Any]:
    """The API Gateway event of *request*."""
    headers: dict[str, str] = {}
    for name, value in request.headers.multi_items():
        headers[name] = f"{headers[name]},{value}" if name in headers else value
    return LambdaEvent.http(
        request.method,
        request.url.path,
        query=request.url.query.decode(),
        headers=headers,
        body=request.read(),
        event_format=event_format,
    )
