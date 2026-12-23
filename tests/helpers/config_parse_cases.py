"""Tagged YAML scalars and their safe diagnostics at both config boundaries."""

import pytest

TAGGED_SCALARS = (
    pytest.param(b"a:\n  secret: !!int PROBECANARY\n", "ValueError", id="int"),
    pytest.param(b"a:\n  secret: !!float PROBECANARY\n", "ValueError", id="float"),
    pytest.param(b"a:\n  secret: !!bool PROBECANARY\n", "KeyError", id="bool"),
    pytest.param(b"a:\n  secret: !!timestamp PROBECANARY\n", "AttributeError", id="timestamp"),
    pytest.param(
        b"a:\n  secret: !!binary PROBECANARY*\n", "invalid YAML at line 2, column 11", id="binary"
    ),
)
