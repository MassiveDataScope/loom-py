"""Start real SQLite transactions at the first SQL statement in pytest.

The ``loom_sqlite`` entry point enables this for SQLAlchemy engines during a
pytest run. Use ``-p no:loom_sqlite`` to keep the driver's legacy behavior.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, cast

if TYPE_CHECKING:
    from typing import Protocol

    import pytest
    from sqlalchemy.engine import Connection

    class _SQLiteDBAPIConnection(Protocol):
        isolation_level: str | None


def pytest_configure(config: pytest.Config) -> None:
    """Install the SQLite transaction listeners for the duration of this run."""
    try:
        from sqlalchemy import event
        from sqlalchemy.engine import Engine
    except ModuleNotFoundError as error:
        if error.name != "sqlalchemy":
            raise
        return

    event.listen(Engine, "engine_connect", _leave_begin_to_sqlalchemy)
    config.add_cleanup(lambda: event.remove(Engine, "engine_connect", _leave_begin_to_sqlalchemy))
    event.listen(Engine, "begin", _begin)
    config.add_cleanup(lambda: event.remove(Engine, "begin", _begin))


def _leave_begin_to_sqlalchemy(connection: Connection) -> None:
    """Disable the SQLite driver's implicit BEGIN on each connection."""
    if connection.dialect.name == "sqlite":
        driver = cast("_SQLiteDBAPIConnection", connection.connection.dbapi_connection)
        driver.isolation_level = None


def _begin(connection: Connection) -> None:
    """Start the SQLite transaction before SQLAlchemy executes its first statement."""
    if connection.dialect.name == "sqlite":
        connection.exec_driver_sql("BEGIN")
