"""The composition builds its cursor codec only when stores.settings.cursors is configured."""

from __future__ import annotations

from dataclasses import replace
from typing import Any

import pytest

from loom.composition import Project, Recipe
from loom.composition.phases import build_stores
from loom.core.config import ConfigContext, ConfigError
from loom.core.stores.repository import CursorCodec
from tests.helpers.composition import SQLITE_STORE
from tests.unit.composition.conftest import RecordingStores

_SQLITE = {"default": SQLITE_STORE}
_EPHEMERAL = {"settings": {"cursors": {"signing": "ephemeral"}}}
_CONFIGURED = {"stores": {**_SQLITE, **_EPHEMERAL}}


class TestStoreCursorCodec:
    @pytest.mark.parametrize(
        ("raw", "connection_only", "uses_disabled"),
        [
            pytest.param({}, False, True, id="no-stores"),
            pytest.param({"stores": _SQLITE}, False, True, id="sqlalchemy-without-keys"),
            pytest.param(
                {"stores": {"default": {"backend": "none"}}}, False, True, id="declared-none"
            ),
            pytest.param({"stores": _SQLITE}, True, True, id="connection-only-without-keys"),
            pytest.param(_CONFIGURED, True, True, id="connection-only-with-signing"),
            pytest.param(_CONFIGURED, False, False, id="configured"),
        ],
    )
    def test_the_store_receives_its_recipe_codec(
        self,
        raw: dict[str, Any],
        connection_only: bool,
        uses_disabled: bool,
        cursor_project: Project,
        cursor_recipe: Recipe,
        recording_stores: RecordingStores,
    ) -> None:
        project = replace(cursor_project, config=ConfigContext.from_dict(raw))
        build_stores(project, replace(cursor_recipe, connection_only=connection_only))

        (context,) = recording_stores.contexts
        codec = context.cursor_codec
        assert (type(codec), codec is CursorCodec.disabled()) == (CursorCodec, uses_disabled)

    def test_cursor_settings_without_a_signing_key_fail_naming_the_section(
        self, cursor_project: Project, cursor_recipe: Recipe
    ) -> None:
        ctx = ConfigContext.from_dict(
            {"stores": {**_SQLITE, "settings": {"cursors": {"signing": "signed"}}}}
        )
        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.current_key_id"):
            build_stores(replace(cursor_project, config=ctx), cursor_recipe)

    def test_an_absent_section_builds_the_disabled_codec(self, cursor_recipe: Recipe) -> None:
        codec = cursor_recipe.build_cursor_codec(ConfigContext.from_dict({}))

        assert codec is CursorCodec.disabled()

    def test_a_configured_section_builds_the_codec(self, cursor_recipe: Recipe) -> None:
        ctx = ConfigContext.from_dict({"stores": _EPHEMERAL})

        assert isinstance(cursor_recipe.build_cursor_codec(ctx), CursorCodec)
