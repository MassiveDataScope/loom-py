from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from typing import Protocol

import pytest
from sqlalchemy import MetaData

from loom.core.authz import Decision, ElevableScope, Grant, Scope
from loom.core.authz.elevation import ElevationFrame
from loom.core.config import ConfigError
from loom.core.errors import InvalidValue
from loom.core.identity import Identity, reset_identity, set_identity
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.redaction import Dsn
from loom.core.model.types import Integer, String, Text
from loom.core.stores.database import DatabaseConfig, SchemaConfig
from loom.stores.sqlalchemy.alembic import StoreSchema
from loom.stores.sqlalchemy.rls import DeferredScopedSettings, register_scope_source
from loom.stores.sqlalchemy.rls.sources import bind_sources, clear_scope_sources
from loom.stores.sqlalchemy.schema import compile_all, scoped_tables
from loom.stores.sqlalchemy.session_settings import (
    SET_SETTINGS,
    SessionSettings,
    settings_statement,
)
from loom.testing import make


class Note(BaseModel, RowScoped):
    __tablename__ = "notes"
    key: str = ScopedField(String(36), primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True, autoincrement=True)
    editor: str = ScopedField(Text, scope="editor", on="write", elevable=True)
    region: int = ScopedField(Integer, scope="region", on="read")


@pytest.fixture(autouse=True)
def _clean_sources() -> Iterator[None]:
    clear_scope_sources()
    yield
    clear_scope_sources()


def _application(**sources: str) -> StoreSchema:
    metadata = MetaData()
    compile_all(Note, metadata=metadata)
    return StoreSchema(
        models=(Note,),
        metadata=metadata,
        database=DatabaseConfig(
            url=Dsn("postgresql+asyncpg://u:p@localhost/db"), schema=SchemaConfig()
        ),
        bootstrap=None,
        scoped=scoped_tables(metadata),
        scope_sources=sources
        or {"holder": "identity.subject", "editor": "request.editor", "region": "identity.region"},
    )


class ScopeProvider(Protocol):
    def __call__(
        self,
        application: StoreSchema | None = None,
        *,
        application_settings: SessionSettings | None = None,
    ) -> Callable[[], Mapping[str, str]]: ...


@pytest.fixture
def scope_provider() -> ScopeProvider:
    """The session provider of ``application``, the ``Note`` schema by default, with extra keys."""

    def provider(
        application: StoreSchema | None = None,
        *,
        application_settings: SessionSettings | None = None,
    ) -> Callable[[], Mapping[str, str]]:
        schema = _application() if application is None else application
        return DeferredScopedSettings.from_schema(schema).provider(
            schema.scoped, application_settings
        )

    return provider


class TestScopeSources:
    def test_three_part_keys_are_accepted_by_the_settings_statement(self) -> None:
        clause, params = settings_statement(
            {"loom.scope.holder": "x", "loom.scope.editor.any": "on"}
        )

        assert str(clause) == SET_SETTINGS
        assert json.loads(params["settings"]) == {
            "loom.scope.holder": "x",
            "loom.scope.editor.any": "on",
        }

    def test_a_registered_request_source_is_published_under_request_and_cannot_repeat(self) -> None:
        register_scope_source("editor", lambda: "ana")

        assert bind_sources({"editor": "request.editor"}, path="p")["editor"]() == "ana"
        with pytest.raises(InvalidValue, match="editor"):
            register_scope_source("editor", lambda: "bob")

    def test_identity_bindings_read_the_subject_and_the_verified_attributes(self) -> None:
        sources = bind_sources(
            {"holder": "identity.subject", "region": "identity.region", "lost": "identity.missing"},
            path="p",
        )
        token = set_identity(Identity(subject="sub-1", attributes={"region": "7"}))
        try:
            assert {scope: source() for scope, source in sources.items()} == {
                "holder": "sub-1",
                "region": "7",
                "lost": None,
            }
        finally:
            reset_identity(token)

    def test_a_provider_keeps_the_sources_registered_when_it_was_built(
        self, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: "ana")
        provider = scope_provider()
        clear_scope_sources()
        register_scope_source("editor", lambda: "bob")

        assert provider()["loom.scope.editor"] == "ana"

    def test_an_unregistered_request_source_is_a_configuration_error(
        self, scope_provider: ScopeProvider
    ) -> None:
        with pytest.raises(ConfigError, match=r"request\.editor"):
            scope_provider()

    @pytest.mark.parametrize("binding", ["env.spare", "request.spare"])
    def test_a_binding_no_model_declares_is_validated_too(
        self, binding: str, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: "ana")
        application = _application(
            holder="identity.subject",
            editor="request.editor",
            region="identity.region",
            spare=binding,
        )

        with pytest.raises(ConfigError, match=r"scopes\.spare"):
            scope_provider(application)

    def test_the_provider_emits_every_key_as_empty_when_nobody_is_authenticated(
        self, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: None)
        provider = scope_provider()

        assert provider() == {
            "loom.scope.holder": "",
            "loom.scope.editor": "",
            "loom.scope.editor.any": "",
            "loom.scope.region": "",
            "loom.actor.subject": "",
            "loom.actor.mechanism": "",
            "loom.actor.on_behalf_of": "",
            "loom.trace_id": "",
        }

    async def test_the_provider_emits_the_resolved_values_and_the_elevation_flags(
        self,
        editor_scope: ElevableScope,
        scope_provider: ScopeProvider,
    ) -> None:
        register_scope_source("editor", lambda: "ana")
        provider = scope_provider()
        scope = Scope.from_segments("sub-1")
        decision = make(Decision, is_allowed=True, grant=make(Grant, role="editor", scope=scope))
        token = set_identity(Identity(subject="sub-1", attributes={"region": "7"}))
        try:
            async with ElevationFrame.open(owns_transaction=True):
                await editor_scope.elevate(decision, at=scope)
                assert provider() == {
                    "loom.scope.holder": "sub-1",
                    "loom.scope.editor": "ana",
                    "loom.scope.editor.any": "on",
                    "loom.scope.region": "7",
                    "loom.actor.subject": "sub-1",
                    "loom.actor.mechanism": "",
                    "loom.actor.on_behalf_of": "",
                    "loom.trace_id": "",
                }
        finally:
            reset_identity(token)

    def test_non_string_source_values_are_rendered_as_text(
        self, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: 42)
        provider = scope_provider()

        assert provider()["loom.scope.editor"] == "42"

    def test_only_elevable_scopes_get_a_flag(self, scope_provider: ScopeProvider) -> None:
        register_scope_source("editor", lambda: "ana")
        provider = scope_provider()

        assert "loom.scope.holder.any" not in provider()
        assert "loom.scope.region.any" not in provider()

    def test_application_settings_are_merged_but_may_not_touch_the_loom_namespace(
        self, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: "ana")
        merged = scope_provider(application_settings=lambda: {"shop.locale": "es"})
        assert merged()["shop.locale"] == "es"

        intruding = scope_provider(application_settings=lambda: {"loom.scope.holder": "x"})
        with pytest.raises(
            ValueError, match="application settings may not use the loom. namespace"
        ):
            intruding()

    def test_an_application_provider_returning_none_still_yields_every_scope_key(
        self, scope_provider: ScopeProvider
    ) -> None:
        register_scope_source("editor", lambda: "ana")
        provider = scope_provider(application_settings=lambda: None)

        assert set(provider()) == {
            "loom.scope.holder",
            "loom.scope.editor",
            "loom.scope.editor.any",
            "loom.scope.region",
            "loom.actor.subject",
            "loom.actor.mechanism",
            "loom.actor.on_behalf_of",
            "loom.trace_id",
        }
