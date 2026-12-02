"""Retired dispatcher, parser and response names no longer resolve."""

from __future__ import annotations

import pkgutil

import pytest


class TestRemovedSurface:
    @pytest.mark.parametrize(
        "name",
        [
            "loom.rest.dispatcher",
            "loom.core.transport",
            "loom.rest.errors:HttpErrorMapper.to_http",
            "loom.rest.errors:HttpErrorMapper.http_exception_of",
            "loom.rest.fastapi._errors:http_exception_of",
            "loom.rest.fastapi.response:created_response",
            "loom.rest:PydanticCommandParser",
            "loom.rest:RestUseCaseDispatcher",
        ],
        ids=str,
    )
    def test_the_name_no_longer_resolves(self, name: str) -> None:
        with pytest.raises((ImportError, AttributeError)):
            pkgutil.resolve_name(name)
