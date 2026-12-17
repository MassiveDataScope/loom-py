"""Error precedence when several configuration overrides are invalid."""

import pytest

from loom.core.config.errors import ConfigError
from loom.core.config.overrides import load_application_config
from loom.core.environment import Environment
from tests.unit.core.config.doubles import YamlTree


class TestOverrideErrorPrecedence:
    @pytest.mark.parametrize(
        ("first", "second", "error"),
        [
            ("LOOM__APP__NAME", "LOOM__app__name", (ConfigError, "set the same key")),
            ("LOOM__APP__ENTRY", "LOOM__CONFIG__EXTRA", (ConfigError, "where it is reviewed")),
            ("LOOM__APP__JOB_SERVICE", "LOOM__APP__ENTRY", (TypeError, "incompatible container")),
        ],
        ids=["collision-before-allowlist", "allowlist-before-parse", "merge-in-key-order"],
    )
    def test_first_error(
        self,
        yaml_tree: YamlTree,
        monkeypatch: pytest.MonkeyPatch,
        first: str,
        second: str,
        error: tuple[type[Exception], str],
    ) -> None:
        yaml_tree({"base.yaml": "config: {}\napp: [sample]\n"})
        monkeypatch.setenv(first, "[")
        monkeypatch.setenv(second, "jobs")
        kind, message = error

        with pytest.raises(kind, match=message):
            load_application_config(yaml_tree.path("base.yaml"), environment=Environment.PRODUCTION)
