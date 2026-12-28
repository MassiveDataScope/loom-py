"""A served service connects to Postgres as the database user that names it."""

from __future__ import annotations

import secrets

import pytest
from sqlalchemy import text
from sqlalchemy.engine import URL, make_url

from loom.core.config import ConfigContext
from loom.stores.sqlalchemy.session_manager import SessionManager
from loom.testing import make
from tests.helpers.composition import composition_project
from tests.integration.rls.conftest import UserConnection
from tests.unit.composition.doubles import ServiceServing


class TestServiceLogin:
    @pytest.mark.parametrize("url_user", [None, "postgres"], ids=["no-url-user", "another-user"])
    async def test_the_served_service_is_the_session_user(
        self, database_uri: str, created_roles: set[str], url_user: str | None
    ) -> None:
        user = f"worker_{secrets.token_hex(4)}"
        created_roles.add(user)
        await make(UserConnection, url=database_uri).execute(
            f"CREATE ROLE {user} LOGIN PASSWORD 'worker-pw'"
        )
        address = make_url(database_uri)
        url = URL.create(
            "postgresql+asyncpg",
            username=url_user,
            host=address.host,
            port=address.port,
            database=address.database,
        ).render_as_string()
        ctx = ConfigContext.from_dict(
            {
                "app": {"name": "shop"},
                "services": {"worker": {"stores": ["default"]}},
                "stores": {
                    "default": {
                        "backend": "sqlalchemy",
                        "url": url,
                        "password": "worker-pw",
                        "schema": {
                            "mode": "external",
                            "database_users": {
                                user: {"login": True, "access": "write", "service": "worker"}
                            },
                        },
                    },
                    "settings": {"cursors": {"signing": "ephemeral"}},
                },
            }
        )
        application = composition_project(ctx).compose(ServiceServing("worker"))
        manager = application.kernel.container.resolve(SessionManager)

        async with manager.session() as session:
            session_user = await session.scalar(text("SELECT session_user"))
        await manager.close()

        assert (make_url(url).username, session_user) == (url_user, user)
