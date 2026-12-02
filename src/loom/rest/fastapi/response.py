"""MsgspecJSONResponse — zero-copy JSON response for FastAPI.

Uses ``msgspec.json.encode`` to serialise response content directly to bytes,
bypassing the stdlib ``json`` module and Pydantic's serialisation pipeline.
No double-serialisation occurs: the bytes are written to the response body
exactly once.

Supports any type that ``msgspec.json.encode`` accepts: plain Python types
(``dict``, ``list``, ``str``, ``int``, etc.), ``msgspec.Struct`` instances,
and ``dataclasses``. A type msgspec declines — a strict ``pydantic.BaseModel``
result, a ``list`` of them, or an envelope holding one — falls through to
``enc_hook``, which renders it through the loom type instead.

Usage::

    from loom.rest.fastapi.response import MsgspecJSONResponse

    @app.get("/items/{item_id}")
    async def get_item(item_id: int) -> MsgspecJSONResponse:
        item = await repo.get(item_id)
        return MsgspecJSONResponse(content=item)
"""

from __future__ import annotations

from http import HTTPStatus
from typing import Any, Self

import msgspec
from starlette.responses import Response

from loom.core.errors import InvalidType, UnsupportedBoundaryType
from loom.core.model import loom_type_of
from loom.core.tracing import get_trace_id
from loom.core.use_case.outcome import Created
from loom.http.asgi import ErrorField
from loom.rest.constants import LOCATION_HEADER
from loom.rest.errors import INTERNAL_ERROR_MESSAGE

_INTERNAL_ERROR_CODE = "internal_error"


class MsgspecJSONResponse(Response):
    """FastAPI ``Response`` subclass that encodes content with ``msgspec.json``.

    Drop-in replacement for ``fastapi.responses.JSONResponse`` with two
    advantages:

    - Native ``msgspec.Struct`` serialisation — no ``dict`` conversion needed.
    - Single encoding pass — content is written directly to bytes with no
      intermediate JSON string or Pydantic round-trip.

    Args:
        content: Any object supported by ``msgspec.json.encode``.
        status_code: HTTP status code.  Defaults to ``200``.
        headers: Additional response headers.
        media_type: Defaults to ``"application/json"``.
        background: Optional Starlette background task.

    Example::

        return MsgspecJSONResponse(content=my_struct, status_code=201)
    """

    media_type = "application/json"

    @classmethod
    def internal_error(cls) -> Self:
        """Return the generic 500 response with the active trace id or an empty string."""
        return cls(
            status_code=HTTPStatus.INTERNAL_SERVER_ERROR,
            content={
                ErrorField.CODE: _INTERNAL_ERROR_CODE,
                ErrorField.MESSAGE: INTERNAL_ERROR_MESSAGE,
                ErrorField.TRACE_ID: get_trace_id() or "",
            },
        )

    @classmethod
    def from_created(cls, created: Created[Any]) -> Self:
        """Return a 201 with the created value and its location when provided."""
        headers = None if created.location is None else {LOCATION_HEADER: created.location}
        return cls(content=created.value, status_code=HTTPStatus.CREATED, headers=headers)

    def render(self, content: object) -> bytes:
        """Encode ``content`` to JSON bytes using ``msgspec.json.encode``.

        Args:
            content: Object to serialise.

        Returns:
            UTF-8 encoded JSON bytes.

        Raises:
            TypeError: ``content``, or a value nested inside it, is a type
                neither msgspec nor pydantic can render.
            pydantic_core.PydanticSerializationError: A nested
                ``pydantic.BaseModel`` fails its own serialisation; pydantic
                raises it directly and it propagates unchanged.
        """
        return msgspec.json.encode(content, enc_hook=_to_builtins)


def _to_builtins(obj: Any) -> Any:
    """Render a type ``msgspec.json.encode`` cannot handle on its own.

    Runs only for a type msgspec declines — a strict ``pydantic.BaseModel``
    nested inside the response, most often — so a Struct, a builtin or
    ``None`` keeps paying for a single encode pass.

    Raises:
        TypeError: ``obj``'s type is not a boundary type either library
            knows how to render.
    """
    try:
        return loom_type_of(type(obj)).to_builtins(obj)
    except UnsupportedBoundaryType as exc:
        raise InvalidType(str(exc)) from exc
