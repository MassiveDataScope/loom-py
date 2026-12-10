"""``SQLAlchemyStorePlugin`` serves the store the host hands it, never ``stores.default`` by fiat.

ADR 0008: each store has its own section, metadata and metrics label, and
every message about its schema names its own section.
"""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import MetaData

from loom.connections.aws import AwsClients
from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.environment import Environment
from loom.core.errors import InvalidType
from loom.core.model import (
    BaseModel,
    Cardinality,
    ColumnField,
    ProjectionField,
    RelationField,
    RowScoped,
    ScopedField,
)
from loom.core.model.types import Integer
from loom.core.projection.loaders import ExistsLoader
from loom.core.stores import StoreWiring
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.profile import SERVER_PROFILE, StorePluginContext
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.plugin import SQLAlchemyStorePlugin
from loom.stores.sqlalchemy.schema import compile_all, compile_model
from loom.testing import make
from tests.helpers.persistence import catalog_of
from tests.unit.core.backend._doubles import (
    Assignment,
    AssignmentLink,
    Customer,
    Group,
    GroupMembership,
    Request,
    ScopedCustomer,
)
from tests.unit.core.locator_fixtures.cross_store import (
    AUDIT_STORE,
    DEFAULT_STORE_MEMBERSHIP_ERROR,
    SQLITE_STORE,
    Local,
    Remote,
)

_MAIN = StoreKey("main")
_POSTGRES = "postgresql+asyncpg://app:secret@db.invalid/app"


class _Entry(BaseModel, RowScoped):
    __tablename__ = "store_audit_entries"
    __store__ = AUDIT_STORE

    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True)


class ExplicitLocal(Local):
    __tablename__ = Local.__tablename__
    __store__ = _MAIN
    has_children: bool = ProjectionField(loader=make(ExistsLoader, model=Remote), default=False)


class UntypedLocal(BaseModel):
    __tablename__ = Local.__tablename__
    __store__ = _MAIN
    id: int = ColumnField(primary_key=True)
    children: list[dict[str, object]] = RelationField(
        foreign_key="remote_children.parent_id", cardinality=Cardinality.ONE_TO_MANY
    )


class MainAssignment(Assignment):
    __tablename__ = Assignment.__tablename__
    __store__ = _MAIN


class AuditLink(AssignmentLink):
    __tablename__ = AssignmentLink.__tablename__
    __store__ = AUDIT_STORE


class AuditCustomer(ScopedCustomer):
    __tablename__ = ScopedCustomer.__tablename__
    __store__ = AUDIT_STORE


class LocalGroup(Group):
    __tablename__ = Group.__tablename__
    __store__ = DEFAULT_STORE
    members: list[AuditCustomer] = RelationField(
        foreign_key="group_id",
        cardinality=Cardinality.MANY_TO_MANY,
        secondary=GroupMembership.__tablename__,
    )


class AuditProjectionRequest(Request):
    __tablename__ = Request.__tablename__
    has_approver: bool = ProjectionField(
        loader=make(ExistsLoader, model=Remote, via="approver"), default=False
    )


class ProjectionOnlyRequest(BaseModel):
    __tablename__ = "projection_only_requests"
    id: int = ColumnField(primary_key=True)
    has_approver: bool = ProjectionField(loader=make(ExistsLoader, model=Remote), default=False)


class AuditReceipt(BaseModel):
    __tablename__ = "audit_receipts"
    __store__ = AUDIT_STORE
    id: int = ColumnField(primary_key=True)
    parent_id: int = ColumnField(foreign_key="parents.id")
    parent: Local | None = RelationField(
        foreign_key="parents.id", cardinality=Cardinality.MANY_TO_ONE
    )


class LocalProjection(BaseModel):
    __store__ = _MAIN
    __tablename__ = "local_projections"
    id: int = ColumnField(primary_key=True)
    children: list[dict[str, object]] = RelationField(
        foreign_key="remote_children.parent_id", cardinality=Cardinality.ONE_TO_MANY
    )
    has_children: bool = ProjectionField(loader=make(ExistsLoader, model=Remote), default=False)


class _Labels:
    """A pool-metrics sink recording the label each engine is reported under."""

    def __init__(self) -> None:
        self.labels: list[str] = []

    def register_engine(self, engine: Any, database: str) -> None:
        self.labels.append(database)

    def observe_checkout(self, database: str, seconds: float) -> None: ...

    def count_checkout_timeout(self, database: str) -> None: ...


def _context(**stores: dict[str, Any]) -> ConfigContext:
    return ConfigContext.from_dict(
        {
            "stores": {**stores, "settings": {"cursors": {"signing": "ephemeral"}}},
        }
    )


def _build(
    ctx: ConfigContext,
    store: StoreKey,
    *models: type[BaseModel],
    pool_metrics: _Labels | None = None,
) -> StoreWiring:
    context = StorePluginContext(
        SERVER_PROFILE,
        pool_metrics=pool_metrics,
        catalog=catalog_of(ctx),
        store=store,
        cursor_codec=CursorCodec.from_context(ctx),
        aws=AwsClients(),
    )
    return SQLAlchemyStorePlugin().build(ctx, models, context)


class TestBackendStores:
    @pytest.mark.parametrize(
        ("local", "store", "match"),
        [
            pytest.param(
                Local,
                DEFAULT_STORE,
                DEFAULT_STORE_MEMBERSHIP_ERROR,
                id="implicit-default-owner",
            ),
            pytest.param(
                AuditReceipt,
                AUDIT_STORE,
                r"Local belongs to store 'default'.*for store 'audit'",
                id="implicit-default-target",
            ),
            pytest.param(
                LocalProjection,
                _MAIN,
                r"Remote belongs to store 'audit'.*for store 'main'",
                id="projection",
            ),
        ],
    )
    def test_preparation_refuses_dependencies_in_another_catalog_store(
        self, local: type[BaseModel], store: StoreKey, match: str
    ) -> None:
        ctx = _context(default=SQLITE_STORE, main=SQLITE_STORE, audit=SQLITE_STORE)
        groups = catalog_of(ctx).models_by_store((local,))
        wiring = _build(ctx, store, *groups[store])

        with pytest.raises(InvalidType, match=match):
            wiring.prepare_models(groups[store])

    def test_direct_compilation_refuses_dependencies_between_explicit_stores(self) -> None:
        with pytest.raises(
            InvalidType,
            match=r"ExplicitLocal\.children targets Remote in store 'audit', "
            r"but the owner is in store 'main'",
        ):
            compile_all(ExplicitLocal, metadata=MetaData())

    def test_direct_compilation_checks_projections_before_resolving_untyped_relations(self) -> None:
        with pytest.raises(
            InvalidType,
            match=r"LocalProjection\.has_children targets Remote in store 'audit', "
            r"but the owner is in store 'main'",
        ):
            compile_all(LocalProjection, metadata=MetaData())

    def test_direct_compilation_accepts_an_unassigned_target(self) -> None:
        metadata = MetaData()
        compile_all(AuditReceipt, metadata=metadata)

        assert set(metadata.tables) == {"audit_receipts", "parents", "remote_children"}

    def test_qualified_foreign_key_cannot_resolve_to_another_store(self) -> None:
        with pytest.raises(
            InvalidType,
            match=r"UntypedLocal\.children targets Remote in store 'audit', "
            r"but the owner is in store 'main'",
        ):
            compile_all(UntypedLocal, Remote, metadata=MetaData())

    def test_publication_checks_the_store_of_a_staged_model(self) -> None:
        metadata = MetaData()
        compile_model(Local, metadata=metadata)

        with pytest.raises(
            InvalidType, match=r"Local belongs to store 'default'.*for store 'audit'"
        ):
            compile_all(Remote, store=AUDIT_STORE, metadata=metadata)

    def test_many_to_many_cannot_resolve_an_association_in_another_store(self) -> None:
        with pytest.raises(
            InvalidType,
            match=r"MainAssignment\.linked_items targets AuditLink in store 'audit', "
            r"but the owner is in store 'main'",
        ):
            compile_all(MainAssignment, AuditLink, metadata=MetaData())

    @pytest.mark.parametrize(
        ("models", "name"),
        [
            pytest.param((Customer,), "Customer", id="relation-free"),
            pytest.param((Remote, Customer), "Customer", id="mixed"),
            pytest.param((Request,), "Request", id="related"),
        ],
    )
    def test_managed_compilation_refuses_models_outside_the_supplied_store(
        self, models: tuple[type, ...], name: str
    ) -> None:
        metadata = MetaData()

        with pytest.raises(
            InvalidType,
            match=rf"{name} belongs to store 'default'.*for store 'audit'",
        ):
            compile_all(*models, store=AUDIT_STORE, metadata=metadata)

        assert not metadata.tables

    @pytest.mark.parametrize(
        "model",
        [
            pytest.param(AuditProjectionRequest, id="with-relation"),
            pytest.param(ProjectionOnlyRequest, id="without-relation"),
        ],
    )
    def test_publication_checks_the_store_of_a_staged_projection(self, model: type) -> None:
        metadata = MetaData()
        compile_model(model, metadata=metadata)

        with pytest.raises(InvalidType, match=DEFAULT_STORE_MEMBERSHIP_ERROR):
            compile_all(Customer, store=DEFAULT_STORE, metadata=metadata)

    def test_many_to_many_checks_the_resolved_target_store(self) -> None:
        with pytest.raises(InvalidType, match=r"targets AuditCustomer in store 'audit'"):
            compile_all(LocalGroup, GroupMembership, metadata=MetaData())

    def test_it_reads_the_section_of_the_store_it_serves(self) -> None:
        ctx = _context(
            default=SQLITE_STORE,
            audit={
                "backend": "sqlalchemy",
                "url": "sqlite+aiosqlite:///",
                "schema": {"naming_convention": {"primary": "pk_%(table_name)s"}},
            },
        )

        _build(ctx, DEFAULT_STORE)
        with pytest.raises(ConfigError, match=r"stores\.audit\.schema\.naming_convention"):
            _build(ctx, AUDIT_STORE)

    def test_its_pool_is_measured_under_the_store_key(self) -> None:
        labels = _Labels()
        ctx = _context(
            default={"backend": "sqlalchemy", "url": _POSTGRES},
            audit={"backend": "sqlalchemy", "url": _POSTGRES},
        )

        _build(ctx, DEFAULT_STORE, pool_metrics=labels)
        _build(ctx, AUDIT_STORE, pool_metrics=labels)

        assert labels.labels == ["default", "audit"]

    async def test_startup_checks_name_the_section_of_the_store_they_check(self) -> None:
        ctx = _context(audit=SQLITE_STORE)
        wiring = _build(ctx, AUDIT_STORE, _Entry)
        wiring.prepare_models((_Entry,))

        with pytest.raises(
            ConfigError, match=r"set stores\.audit\.schema\.allow_unprotected_dialect"
        ):
            await wiring.startup_checks()

    def test_row_level_security_bindings_are_named_under_the_store_they_belong_to(self) -> None:
        schema = {"mode": "external", "scopes": {"tenant": "identity.subject"}}
        ctx = _context(audit={"backend": "sqlalchemy", "url": _POSTGRES, "schema": schema})
        wiring = _build(ctx, AUDIT_STORE, _Entry)

        with pytest.raises(ConfigError) as caught:
            wiring.prepare_models((_Entry,))

        assert str(caught.value) == "stores.audit.schema.scopes is missing a source for: holder"

    def test_omitted_scopes_are_refused_with_the_schema_load_message(self) -> None:
        schema = {"mode": "external"}
        ctx = _context(audit={"backend": "sqlalchemy", "url": _POSTGRES, "schema": schema})
        wiring = _build(ctx, AUDIT_STORE, _Entry)

        with pytest.raises(ConfigError) as caught:
            wiring.prepare_models((_Entry,))

        assert str(caught.value) == (
            "stores.audit.schema.scopes is required when a model is RowScoped: "
            "run `loom schema init <schema>` to write the derived names"
        )

    def test_every_store_of_an_application_registers_the_one_codec_the_host_built(self) -> None:
        """Two codecs in one container would each refuse the other's cursors: the second is
        an error.
        """
        ctx = _context(
            default=SQLITE_STORE,
            audit=SQLITE_STORE,
        )
        codec = CursorCodec.from_context(ctx)
        container = LoomContainer()
        container.register_instance(Environment, Environment.TEST)

        for store in (DEFAULT_STORE, AUDIT_STORE):
            context = StorePluginContext(
                SERVER_PROFILE,
                catalog=catalog_of(ctx),
                store=store,
                cursor_codec=codec,
                aws=AwsClients(),
            )
            SQLAlchemyStorePlugin().build(ctx, (), context).repo_registration_module(container)

        assert container.resolve(CursorCodec) is codec
