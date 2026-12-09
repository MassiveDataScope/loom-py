"""Doubles shared by the ``loom.core.stores.sql`` unit tests."""

from __future__ import annotations

from collections.abc import Callable

from loom.core.stores.sql.config import SqlConnectionConfig
from loom.core.stores.sql.service import SqlQueryService
from tests.helpers.sql import FakeSqlExecutor

ServiceFactory = Callable[[FakeSqlExecutor, SqlConnectionConfig], SqlQueryService]
"""Build a ``SqlQueryService`` over one fake ``analytics`` connection."""
