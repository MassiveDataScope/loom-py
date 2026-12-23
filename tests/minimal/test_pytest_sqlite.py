"""Plugin discovery with the testing extra alone.

Only the CI model lane, which installs the testing extra without SQLAlchemy,
can reach this case; elsewhere it is skipped.
"""

from importlib.util import find_spec

import pytest


@pytest.mark.skipif(
    find_spec("sqlalchemy") is not None, reason="needs an install without SQLAlchemy"
)
class TestSQLitePlugin:
    def test_entry_point_loads_without_sqlalchemy(self, pytestconfig: pytest.Config) -> None:
        assert find_spec("sqlalchemy") is None
        assert pytestconfig.pluginmanager.hasplugin("loom_sqlite")
