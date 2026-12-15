"""Plugin discovery with the testing extra alone."""

from importlib.util import find_spec

import pytest


class TestSQLitePlugin:
    def test_entry_point_loads_without_sqlalchemy(self, pytestconfig: pytest.Config) -> None:
        assert find_spec("sqlalchemy") is None
        assert pytestconfig.pluginmanager.hasplugin("loom_sqlite")
