"""SQLite transactions under the automatically loaded pytest plugin."""

from sqlalchemy import Engine


class TestSQLiteSavepoints:
    def test_outer_rollback_undoes_a_released_savepoint_after_a_read(
        self, sqlite_savepoint_engine: Engine
    ) -> None:
        read_orders = "SELECT id FROM orders"
        with sqlite_savepoint_engine.connect() as connection:
            connection.exec_driver_sql(read_orders)

            with connection.begin_nested():
                connection.exec_driver_sql("INSERT INTO orders (id) VALUES (1)")
            connection.rollback()

            assert connection.exec_driver_sql(read_orders).all() == []

    def test_the_driver_leaves_begin_to_sqlalchemy(self, sqlite_savepoint_engine: Engine) -> None:
        with sqlite_savepoint_engine.connect() as connection:
            assert connection.connection.dbapi_connection.isolation_level is None
