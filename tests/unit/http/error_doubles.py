"""Application errors that declare, or misdeclare, the HTTP answer the mapper sends."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from enum import StrEnum
from http import HTTPStatus
from typing import Any

from loom.core.errors import CodedError, Forbidden, NotFound, RateLimited
from loom.core.errors.codes import ErrorCode
from loom.http._asgi import ErrorField

LEAKY = "postgresql://db.internal:5432/orders"
"""A connection string no error body may show."""

QUERY_MESSAGE = "upstream refused the sale quote"
"""The message :class:`QueryFailed` publishes."""

FAILED_QUERY = "query/tasar-venta"
"""The query name :class:`QueryFailed` and :class:`HiddenUpstream` publish."""

FIXED_500 = "An unexpected error occurred"
"""The message loom sends for a 5xx whose own message is not public."""


class QueryCode(StrEnum):
    BAD_GATEWAY = "bad_gateway"


class AppKey(StrEnum):
    TENANT = "tenant"


class QueryFailed(CodedError):
    """The pricing query did not answer; the client may see which query."""

    http_status = HTTPStatus.BAD_GATEWAY
    public_message = True

    def __init__(self, message: str = QUERY_MESSAGE, *, failed: str = FAILED_QUERY) -> None:
        super().__init__(message, code=QueryCode.BAD_GATEWAY)
        self.failed = failed

    def public_detail(self) -> Mapping[str, Any]:
        return {"failed": self.failed}


class HiddenUpstream(CodedError):
    """A 502 whose message names a host and must stay off the wire."""

    http_status = HTTPStatus.BAD_GATEWAY

    def __init__(self) -> None:
        super().__init__(LEAKY, code=QueryCode.BAD_GATEWAY)

    def public_detail(self) -> Mapping[str, Any]:
        return {"failed": FAILED_QUERY}


class PublicDetail(CodedError):
    """Declares a 409 whose detail mixes plain, application and Loom key objects."""

    http_status = 409

    def __init__(self) -> None:
        super().__init__("locked", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return {"hint": "retry", AppKey.TENANT: "acme", ErrorField.REASON: "held"}


class OverridesMessage(CodedError):
    """A 5xx that tries to replace the message loom writes."""

    public_message = True

    def __init__(self) -> None:
        super().__init__("leaked-message-host", code=ErrorCode.SYSTEM_ERROR)

    def public_detail(self) -> Mapping[str, Any]:
        return {"message": "leaked-field-value"}


class OverridesEntity(NotFound):
    """A not-found that tries to replace the entity loom writes."""

    public_message = True

    def public_detail(self) -> Mapping[str, Any]:
        return {"entity": "leaked-field-value"}


class MissingAndRefused(NotFound, Forbidden):
    """A not-found that is also a refusal, whose public detail repeats the refusal's reason."""

    public_message = True

    def __init__(self) -> None:
        CodedError.__init__(self, "User with id=1 not found", code=ErrorCode.NOT_FOUND)
        self.entity, self.id, self.reason, self.missing = "User", 1, "owner-only", ()

    def public_detail(self) -> Mapping[str, Any]:
        return {"reason": "leaked-field-value"}


class RaisingDetail(CodedError):
    """A conflict whose public detail raises instead of answering."""

    def __init__(self) -> None:
        super().__init__("secret-raise-host", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        raise RuntimeError("secret-raise-value")


class NonMappingDetail(RaisingDetail):
    """A conflict whose public detail is not a mapping."""

    def public_detail(self) -> Any:
        return None


class InvalidStatus(RaisingDetail):
    """A conflict that declares a status no error may answer with."""

    http_status = 200

    def public_detail(self) -> Mapping[str, Any]:
        return {}


class _ShiftingKeys(Mapping[str, Any]):
    """A mapping that yields ``hint`` on its first iteration and ``message`` after."""

    def __init__(self) -> None:
        self._reads = 0

    def __iter__(self) -> Iterator[str]:
        self._reads += 1
        return iter(["hint"] if self._reads == 1 else ["message"])

    def __len__(self) -> int:
        return 1

    def __getitem__(self, key: str) -> str:
        return "visible"


class ShiftingDetail(CodedError):
    """A conflict whose public detail changes its keys between two reads."""

    def __init__(self) -> None:
        super().__init__("shifting", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return _ShiftingKeys()


class _HintedKeys(Iterator[str]):
    """Yields ``message``; its length hint asks the mapping for its length."""

    def __init__(self, mapping: Mapping[str, Any]) -> None:
        self._mapping = mapping
        self._keys = iter(["message"])

    def __next__(self) -> str:
        return next(self._keys)

    def __length_hint__(self) -> int:
        return len(self._mapping)


class _RaisingReservedValue(Mapping[str, Any]):
    """A mapping whose reserved ``message`` value raises when read, even through a length."""

    def __iter__(self) -> Iterator[str]:
        return _HintedKeys(self)

    def __len__(self) -> int:
        return sum(1 for _ in self.items())

    def __getitem__(self, key: str) -> str:
        raise RuntimeError("secret-value-read")


class ReservedRaisingDetail(CodedError):
    """A conflict whose public detail names a reserved key whose value raises."""

    def __init__(self) -> None:
        super().__init__("reserved-raising", code=ErrorCode.CONFLICT)

    def public_detail(self) -> Mapping[str, Any]:
        return _RaisingReservedValue()


class QuotaLimited(RateLimited, Mapping[str, str]):
    """A rate limit that is its own public detail and moves its retry delay when read."""

    def public_detail(self) -> Mapping[str, str]:
        return self

    def __iter__(self) -> Iterator[str]:
        return iter(("quota",))

    def __len__(self) -> int:
        return 1

    def __getitem__(self, key: str) -> str:
        if key != "quota":
            raise KeyError(key)
        self.retry_after = 9
        return "orders"


class Recoding(CodedError):
    """A conflict whose public detail hook rewrites the error code."""

    def __init__(self) -> None:
        super().__init__("recoded", code=ErrorCode.CONFLICT)

    def public_detail(self) -> dict[str, Any]:
        recoded: Any = "changed_by_the_hook"
        self.code = recoded
        return {}


class DeclaredError(CodedError):
    """A system error declaring *http_status*, *public_message* and a public *detail*."""

    def __init__(
        self,
        http_status: object = None,
        *,
        message: str = "secret-host",
        public_message: object = False,
        detail: Mapping[str, Any] | None = None,
    ) -> None:
        super().__init__(message, code=ErrorCode.SYSTEM_ERROR)
        declared: Any = http_status
        self.http_status = declared
        flag: Any = public_message
        self.public_message = flag
        self._detail = dict(detail or {})

    def public_detail(self) -> Mapping[str, Any]:
        return self._detail
