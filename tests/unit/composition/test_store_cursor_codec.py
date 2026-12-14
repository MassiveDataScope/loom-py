"""The composition builds its cursor codec only when stores.settings.cursors is configured."""

from __future__ import annotations

from typing import Any

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.stores import StorePluginContext
from loom.core.stores.repository import CursorCodec
from tests.helpers.composition import SQLITE_STORE
from tests.unit.composition.doubles import CursorStore

_SQLITE = {"default": SQLITE_STORE}
_EPHEMERAL = {"settings": {"cursors": {"signing": "ephemeral"}}}


class TestStoreCursorCodec:
    @pytest.mark.parametrize(
        ("raw", "connection_only", "uses_disabled"),
        [
            ({}, False, True),
            ({"stores": _SQLITE}, False, True),
            ({"stores": {"default": {"backend": "none"}}}, False, True),
            ({"stores": _SQLITE}, True, True),
            ({"stores": {**_SQLITE, **_EPHEMERAL}}, True, True),
            ({"stores": {**_SQLITE, **_EPHEMERAL}}, False, False),
        ],
        ids=[
            "no-stores",
            "sqlalchemy-without-keys",
            "declared-none",
            "connection-only-without-keys",
            "connection-only-with-signing",
            "configured",
        ],
    )
    def test_the_store_receives_its_recipe_codec(
        self,
        raw: dict[str, Any],
        connection_only: bool,
        uses_disabled: bool,
        cursor_store: CursorStore,
        store_contexts: list[StorePluginContext],
    ) -> None:
        cursor_store.build(raw, connection_only=connection_only)

        (context,) = store_contexts
        codec = context.cursor_codec
        assert (type(codec), codec is CursorCodec.disabled()) == (CursorCodec, uses_disabled)

    def test_cursor_settings_without_a_signing_key_fail_naming_the_section(
        self, cursor_store: CursorStore
    ) -> None:
        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.current_key_id"):
            cursor_store.build(
                {"stores": {**_SQLITE, "settings": {"cursors": {"signing": "signed"}}}}
            )

    def test_an_absent_section_builds_the_disabled_codec(self, cursor_store: CursorStore) -> None:
        codec = cursor_store.recipe.build_cursor_codec(ConfigContext.from_dict({}))

        assert codec is CursorCodec.disabled()

    def test_a_configured_section_builds_the_codec(self, cursor_store: CursorStore) -> None:
        ctx = ConfigContext.from_dict({"stores": _EPHEMERAL})

        assert isinstance(cursor_store.recipe.build_cursor_codec(ctx), CursorCodec)
