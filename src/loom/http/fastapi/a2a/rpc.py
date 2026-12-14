"""JSON-RPC 2.0 envelope and responses for the A2A endpoint.

``fasta2a.schema`` supplies the wire response and error types. A failed
run exposes its stable code and fixed public detail.
"""

from __future__ import annotations

from typing import Any, Final

import msgspec
from fasta2a.schema import (
    ContentTypeNotSupportedError,
    InternalError,
    InvalidParamsError,
    InvalidRequestError,
    JSONParseError,
    JSONRPCError,
    JSONRPCResponse,
    MethodNotFoundError,
    PushNotificationNotSupportedError,
    TaskNotFoundError,
    UnsupportedOperationError,
)
from pydantic import ValidationError
from starlette.responses import Response

from loom.ai.errors import AgentRunErrorCode
from loom.core.model import LoomFrozenStruct
from loom.http.errors import INTERNAL_ERROR_MESSAGE
from loom.http.fastapi.agents.response import AgentJSONResponse

_JSONRPC_VERSION: Final = "2.0"


class RpcEnvelope(LoomFrozenStruct, kw_only=True):
    """Decoded JSON-RPC fields, with the ID available before method validation."""

    jsonrpc: msgspec.Raw = msgspec.Raw()
    id: int | str | None = None
    method: msgspec.Raw = msgspec.Raw()
    params: msgspec.Raw = msgspec.Raw()

    @classmethod
    def decode(cls, body: bytes) -> RpcEnvelope:
        """Read the request ID after checking the whole body as UTF-8 JSON.

        Raises:
            RpcFault: ``-32700`` for invalid UTF-8 or JSON grammar, ``-32600`` for
                a non-object body or an unreadable ID.
        """
        try:
            body.decode("utf-8")
            _SYNTAX_DECODER.decode(body)
        except (UnicodeDecodeError, msgspec.DecodeError) as exc:
            raise RpcFault.parse_error() from exc
        try:
            return _ENVELOPE_DECODER.decode(body)
        except msgspec.ValidationError as exc:
            raise RpcFault.invalid_request(str(exc)) from exc

    def require_method(self) -> str:
        """Return the requested method, refusing anything that is not JSON-RPC 2.0.

        Validated after the ID has been read, so the refusal still echoes it.

        Raises:
            RpcFault: ``-32600`` when the envelope is not a JSON-RPC 2.0 request.
        """
        try:
            version = _STRING_DECODER.decode(self.jsonrpc)
            method = _STRING_DECODER.decode(self.method)
        except msgspec.DecodeError:
            pass
        else:
            if version == _JSONRPC_VERSION and method and self.id is not None:
                return method
        raise RpcFault.invalid_request(
            "'jsonrpc' must be '2.0', 'method' a non-empty string and 'id' a string or an integer"
        )

    def result(self, result: object) -> JSONRPCResponse[Any, Any]:
        """Answer a successful call with its request ID."""
        return JSONRPCResponse(jsonrpc=_JSONRPC_VERSION, id=self.id, result=result)


_SYNTAX_DECODER = msgspec.json.Decoder(msgspec.Raw)
_ENVELOPE_DECODER = msgspec.json.Decoder(RpcEnvelope)
_STRING_DECODER = msgspec.json.Decoder(str)


class RpcFault(Exception):
    """A failure already shaped as the JSON-RPC error it answers with."""

    def __init__(self, error: JSONRPCError[Any, Any]) -> None:
        super().__init__(str(error["message"]))
        self.error = error

    def response(self, request_id: int | str | None) -> Response:
        """Answer HTTP 200 carrying the JSON-RPC error and the available request ID."""
        body: JSONRPCResponse[Any, Any] = JSONRPCResponse(
            jsonrpc=_JSONRPC_VERSION, id=request_id, error=self.error
        )
        return AgentJSONResponse(content=body)

    @classmethod
    def unsupported(cls, method: str) -> RpcFault:
        """Refuse an A2A method declared unsupported by the publication."""
        return cls(
            UnsupportedOperationError(
                code=-32004,
                message="This operation is not supported",
                data={
                    "method": method,
                    "reason": "the agent card does not advertise this operation",
                },
            )
        )

    @classmethod
    def method_not_found(cls, method: str) -> RpcFault:
        """Refuse an unrecognized method."""
        return cls(
            MethodNotFoundError(code=-32601, message="Method not found", data={"method": method})
        )

    @classmethod
    def invalid_params(cls, reason: str) -> RpcFault:
        """Refuse invalid parameters on a decoded call."""
        return cls(
            InvalidParamsError(code=-32602, message="Invalid parameters", data={"reason": reason})
        )

    @classmethod
    def invalid_message(cls, error: ValidationError) -> RpcFault:
        """Name the first invalid path in the A2A 0.3 message parameters."""
        location = error.errors(include_input=False, include_url=False, include_context=False)[0][
            "loc"
        ]
        path = ".".join(("params", *map(str, location[:3])))
        return cls.invalid_params(f"'{path}' does not match the A2A 0.3 message schema")

    @classmethod
    def content_type_not_supported(cls) -> RpcFault:
        """Refuse a message containing a part of a kind the agent cannot read."""
        return cls(
            ContentTypeNotSupportedError(
                code=-32005,
                message="Incompatible content types",
                data={"reason": "'params.message.parts' accepts parts of kind 'text' only"},
            )
        )

    @classmethod
    def push_not_supported(cls) -> RpcFault:
        """Refuse push configuration for an agent without push notifications."""
        return cls(
            PushNotificationNotSupportedError(
                code=-32003, message="Push notification not supported"
            )
        )

    @classmethod
    def task_not_found(cls, reason: str) -> RpcFault:
        """Refuse a request for a task that is unavailable."""
        return cls(
            TaskNotFoundError(code=-32001, message="Task not found", data={"reason": reason})
        )

    @classmethod
    def invalid_request(cls, reason: str) -> RpcFault:
        """Refuse an invalid JSON-RPC envelope."""
        return cls(
            InvalidRequestError(
                code=-32600, message="Request payload validation error", data={"reason": reason}
            )
        )

    @classmethod
    def parse_error(cls) -> RpcFault:
        """Refuse a body that could not be parsed as JSON."""
        return cls(JSONParseError(code=-32700, message="Invalid JSON payload"))

    @classmethod
    def run_failed(cls, code: AgentRunErrorCode) -> RpcFault:
        """Answer a run failure with its stable code and public detail."""
        return cls(
            InternalError(
                code=-32603,
                message="Internal error",
                data={"code": str(code), "detail": code.public_detail},
            )
        )

    @classmethod
    def unexpected(cls) -> RpcFault:
        """Answer an unexpected exception with generic public data."""
        return cls(
            InternalError(
                code=-32603,
                message="Internal error",
                data={
                    "code": str(AgentRunErrorCode.PROVIDER_UNAVAILABLE),
                    "detail": INTERNAL_ERROR_MESSAGE,
                },
            )
        )
