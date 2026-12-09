"""Fixtures shared by the FastAPI authentication wiring tests."""

from __future__ import annotations

import pytest
from fastapi import FastAPI


@pytest.fixture
def tenant_route_app() -> FastAPI:
    app = FastAPI()

    @app.get("/{tenant}")
    async def tenant(tenant: str) -> dict[str, str]:
        return {"tenant": tenant}

    return app
