"""FastAPI-specific REST layer for Loom.

Provides the FastAPI binding for compiled REST interfaces:
- :class:`~loom.rest.fastapi.response.MsgspecJSONResponse` — zero-copy JSON response.
- :meth:`~loom.rest.fastapi.router.FastAPIRouter.mount` — binds compiled routes to FastAPI.
- :class:`~loom.rest.fastapi.runtime.FastAPIRuntime` — the HTTP runtime of ``create_app``.
- :func:`~loom.rest.fastapi.app.create_fastapi_app` — composition root.
- :func:`~loom.rest.fastapi.auto.describe_fastapi_app` — application self-description.
"""

from loom.rest.fastapi.app import create_fastapi_app
from loom.rest.fastapi.auto import create_app, describe_fastapi_app
from loom.rest.fastapi.response import MsgspecJSONResponse
from loom.rest.fastapi.router import FastAPIRouter
from loom.rest.fastapi.runtime import FastAPIRuntime

__all__ = [
    "FastAPIRuntime",
    "MsgspecJSONResponse",
    "FastAPIRouter",
    "create_app",
    "create_fastapi_app",
    "describe_fastapi_app",
]
