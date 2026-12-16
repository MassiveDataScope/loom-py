"""Error precedence when several configuration overrides are invalid."""

from pathlib import Path

import pytest
from pytest import MonkeyPatch

from loom.core.config.errors import ConfigError
from loom.core.config.overrides import load_application_config
from loom.core.environment import Environment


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
        tmp_path: Path,
        monkeypatch: MonkeyPatch,
        first: str,
        second: str,
        error: tuple[type[Exception], str],
    ) -> None:
        path = tmp_path / "base.yaml"
        path.write_text("config: {}\napp: [sample]\n", encoding="utf-8")
        monkeypatch.setenv(first, "[")
        monkeypatch.setenv(second, "jobs")
        config_path = str(path)
        kind, message = error

        with pytest.raises(kind, match=message):
            load_application_config(config_path, environment=Environment.PRODUCTION)
