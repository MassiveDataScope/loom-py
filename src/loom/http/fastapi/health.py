"""``GET /health``: aggregated readiness of each store.

The route is registered ahead of every interface router so a catch-all route
can never capture it. It answers without credentials unless
``app.rest.health_public`` is ``false``.

Internal module: consumed by :meth:`loom.http.fastapi.runtime.FastAPIRuntime.mount`.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from http import HTTPStatus
from time import monotonic

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute

from loom.rest._selection import InterfaceCompilationError

HEALTH_PATH = "/health"
"""Path of the readiness route every auto-bootstrapped application serves."""

ReadinessProbe = Callable[[], Awaitable[bool]]
"""Asynchronous probe answering whether a backend can serve."""

PROBE_TTL_SECONDS = 2.0
"""Seconds a probe result is served from memory before the backend is asked again."""

PROBE_TIMEOUT_SECONDS = 5.0
"""Seconds a probe may run before it is abandoned and reported as not ready."""


class _CachedProbe:
    """Readiness probe memoised for a short TTL, single-flight and time-bounded.

    Concurrent callers share one in-flight probe; a result is reused until
    :data:`PROBE_TTL_SECONDS` elapse; a probe exceeding
    :data:`PROBE_TIMEOUT_SECONDS` counts as not ready.
    """

    def __init__(self, probe: ReadinessProbe) -> None:
        self._probe = probe
        self._lock = asyncio.Lock()
        self._result: bool | None = None
        self._expires_at = 0.0

    async def __call__(self) -> bool:
        async with self._lock:
            if self._result is not None and monotonic() < self._expires_at:
                return self._result
            self._result = await self._bounded_probe()
            self._expires_at = monotonic() + PROBE_TTL_SECONDS
            return self._result

    async def _bounded_probe(self) -> bool:
        try:
            return await asyncio.wait_for(self._probe(), PROBE_TIMEOUT_SECONDS)
        except TimeoutError:
            return False


class HealthEndpoint:
    """``GET /health``: the readiness of each store, from probes cached and time-bounded.

    The response is ``{"status": "ok" | "degraded", "backends": {name: bool}}``
    with ``503`` when any backend is not ready; with no probe it reports no
    backends and is always ``ok``. Each probe is wrapped in its own
    :class:`_CachedProbe`: its result is cached for :data:`PROBE_TTL_SECONDS`,
    concurrent requests share one probe, and one running longer than
    :data:`PROBE_TIMEOUT_SECONDS` reports that backend alone as not ready.

    Args:
        probes: Each store's probe, by the key the response reports it under
            (:meth:`~loom.composition.Application.readiness_probes`).
    """

    def __init__(self, probes: Mapping[str, ReadinessProbe]) -> None:
        self._probes = {key: _CachedProbe(probe) for key, probe in probes.items()}

    def mount_on(self, app: FastAPI) -> None:
        """Register the route ahead of every route already on *app*."""
        route = APIRoute(HEALTH_PATH, self._answer, methods=["GET"], include_in_schema=False)
        app.router.routes.insert(0, route)

    def reject_collision(self, app: FastAPI) -> None:
        """Refuse to start when another route of *app* declares the literal ``/health``.

        A business route compiled to it would never answer, hidden behind the
        readiness route.

        Raises:
            InterfaceCompilationError: When more than one route declares
                :data:`HEALTH_PATH`.
        """
        declared = [
            route for route in app.router.routes if getattr(route, "path", None) == HEALTH_PATH
        ]
        if len(declared) > 1:
            raise InterfaceCompilationError(
                f"{HEALTH_PATH!r} is reserved for the readiness route, but another route "
                "compiles to it. Declare that interface under a different prefix."
            )

    async def _answer(self) -> JSONResponse:
        backends = {key: await probe() for key, probe in self._probes.items()}
        ready = all(backends.values())
        return JSONResponse(
            {"status": "ok" if ready else "degraded", "backends": backends},
            status_code=HTTPStatus.OK if ready else HTTPStatus.SERVICE_UNAVAILABLE,
        )


__all__ = [
    "HEALTH_PATH",
    "PROBE_TIMEOUT_SECONDS",
    "PROBE_TTL_SECONDS",
    "HealthEndpoint",
    "ReadinessProbe",
]
