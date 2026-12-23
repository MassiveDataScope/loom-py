"""Retired dispatcher, parser and response names no longer resolve."""

from __future__ import annotations

import pkgutil

import pytest

from loom.http.fastapi._response import MsgspecJSONResponse


class TestRemovedSurface:
    @pytest.mark.parametrize(
        "name",
        [
            "loom.rest.dispatcher",
            "loom.core.transport",
            "loom.http.errors:HttpErrorMapper.to_http",
            "loom.http.errors:HttpErrorMapper.http_exception_of",
            "loom.http.fastapi._error_handlers:internal_error_response",
            "loom.http.fastapi._response:created_response",
            "loom.rest:PydanticCommandParser",
            "loom.rest.parser",
            "loom.rest._constants:PROFILE_DEFAULT",
            "loom.rest:RestUseCaseDispatcher",
        ],
        ids=str,
    )
    def test_the_name_no_longer_resolves(self, name: str) -> None:
        with pytest.raises((ImportError, AttributeError)):
            pkgutil.resolve_name(name)

    def test_internal_error_replacement_returns_500(self) -> None:
        assert MsgspecJSONResponse.internal_error().status_code == 500
