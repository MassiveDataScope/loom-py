"""``MongoStorePlugin``: config section, wiring shape, model preparation and readiness."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pytest

import loom.connections.mongo.client as mongo_island
from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.model import BaseModel, ColumnField, KeyHash
from loom.core.stores import StoreWiring
from loom.core.stores.catalog import DEFAULT_STORE, StoreKey
from loom.core.stores.profile import SERVER_PROFILE, WORKER_PROFILE, RuntimeProfile
from loom.core.stores.repository import Creatable
from loom.core.stores.uow.coordinator import OrderedCommits
from loom.core.stores.uow.scope import Frame, InvocationScope
from loom.stores.mongo.event import MongoEvent, MongoKey
from loom.stores.mongo.plugin import MongoStorePlugin
from loom.stores.mongo.repository import MongoRepository
from loom.stores.mongo.uow import MongoSessions, MongoUnitOfWorkFactory
from loom.testing import make
from tests.helpers.encrypted_models import AcmeSealedAccount, AcmeSealedArchive
from tests.helpers.persistence import build_backend, catalog_of

from ._fake import FakeClientMongoStorePlugin, FakeMongoClient
from .doubles import Article, ArticleCreate

_SRC = Path(__file__).resolve().parents[5] / "src"

_MISSING_EXTRA_SCRIPT = """
import sys
sys.modules["pymongo"] = None
sys.modules["bson"] = None

from loom.core.config import ConfigContext, ConfigError
from loom.core.plugins.entrypoints import InstalledEntryPoints
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog

no_store = ConfigContext.from_dict({})
catalog = StoreCatalog.from_config(no_store, installed=InstalledEntryPoints.read())
try:
    catalog.resolve_plugin(DEFAULT_STORE, default="mongo")
except ConfigError as exc:
    assert "loom-kernel[mongo]" in str(exc), str(exc)
else:
    raise SystemExit("resolving the 'mongo' plugin did not fail without pymongo")
"""


class AcmeMongoDerived(BaseModel):
    """Derives its key but declares no business key to derive it from."""

    __tablename__ = "derived"

    id: str = ColumnField(primary_key=True, derived=KeyHash.sha256())


class AcmeMongoTicket(BaseModel):
    """Key loom would have to mint, but whose annotation cannot hold a generated id."""

    __tablename__ = "tickets"

    id: int = ColumnField(primary_key=True)
    subject: str = ColumnField(length=32)


def _ctx(section: dict[str, Any] | None, cursors: dict[str, Any] | None = None) -> ConfigContext:
    settings = {"cursors": {"signing": "ephemeral"} if cursors is None else cursors}
    stores: dict[str, Any] = {"settings": settings}
    if section is not None:
        stores["default"] = {"backend": "mongo", **section}
    config: dict[str, Any] = {"app": {"name": "demo"}, "stores": stores}
    return ConfigContext.from_dict(config)


def _wiring(
    fake_client: FakeMongoClient,
    section: dict[str, Any],
    models: Sequence[type[BaseModel]] = (),
) -> StoreWiring:
    return build_backend(
        FakeClientMongoStorePlugin(fake_client), _ctx(section), models, SERVER_PROFILE
    )


_SECTION: dict[str, Any] = {"url": "mongodb://localhost:27017", "database": "demo"}


class TestMongoStorePluginRegistration:
    def test_backend_is_registered_under_its_name(self) -> None:
        plugin = catalog_of(_ctx(_SECTION)).resolve_plugin(DEFAULT_STORE, default="none")

        assert isinstance(plugin, MongoStorePlugin)
        assert MongoStorePlugin.name == "mongo"

    def test_missing_section_is_a_config_error(self) -> None:
        ctx = _ctx(None)
        backend = MongoStorePlugin()

        with pytest.raises(ConfigError, match="stores.default"):
            build_backend(backend, ctx, (), SERVER_PROFILE)

    def test_a_missing_cursor_key_fails_the_build_naming_the_opt_out(self) -> None:
        backend = FakeClientMongoStorePlugin(FakeMongoClient())
        ctx = _ctx(_SECTION, cursors={})

        with pytest.raises(ConfigError, match=r"stores\.settings\.cursors\.signing: ephemeral"):
            build_backend(backend, ctx, (), SERVER_PROFILE)

    def test_wiring_shape(self) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION, (Article,))

        assert isinstance(wiring.uow_factory, MongoUnitOfWorkFactory)
        assert MongoStorePlugin.repository_type is MongoRepository
        assert wiring.readiness is not None


class RecordedClientOptions:
    """Record the options sent to the PyMongo constructor."""

    def __init__(self) -> None:
        self.seen: list[dict[str, Any]] = []

    def __call__(self, **options: Any) -> FakeMongoClient:
        self.seen.append(options)
        return FakeMongoClient()


@pytest.fixture
def client_options(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    recorder = RecordedClientOptions()
    monkeypatch.setattr(mongo_island, "AsyncMongoClient", recorder)
    return recorder.seen


class TestMongoClientOptions:
    @pytest.mark.parametrize(
        ("profile", "max_size", "wait_ms"),
        [
            (SERVER_PROFILE, 10, 10000),
            (WORKER_PROFILE, 2, 30000),
        ],
        ids=["server", "worker"],
    )
    def test_client_uses_profile_pool(
        self,
        client_options: list[dict[str, Any]],
        profile: RuntimeProfile,
        max_size: int,
        wait_ms: int,
    ) -> None:
        build_backend(MongoStorePlugin(), _ctx(_SECTION), (), profile)

        assert client_options[0]["maxPoolSize"] == max_size
        assert client_options[0]["waitQueueTimeoutMS"] == wait_ms
        assert client_options[0]["minPoolSize"] == 0
        assert client_options[0]["maxIdleTimeMS"] == 1800000

    def test_explicit_pool_values_win_key_by_key(
        self, client_options: list[dict[str, Any]]
    ) -> None:
        build_backend(
            MongoStorePlugin(),
            _ctx({**_SECTION, "pool": {"size": 8, "timeout": 2, "recycle": 60}}),
            (),
            SERVER_PROFILE,
        )

        assert client_options[0]["maxPoolSize"] == 13
        assert client_options[0]["waitQueueTimeoutMS"] == 2000
        assert client_options[0]["maxIdleTimeMS"] == 60000
        assert client_options[0]["minPoolSize"] == 0

    def test_store_without_pool_section_gets_profile(
        self, client_options: list[dict[str, Any]]
    ) -> None:
        build_backend(MongoStorePlugin(), _ctx(_SECTION), (), WORKER_PROFILE)

        assert client_options[0]["maxPoolSize"] == 2

    def test_explicit_overflow_wins_over_profile(
        self, client_options: list[dict[str, Any]]
    ) -> None:
        build_backend(
            MongoStorePlugin(),
            _ctx({**_SECTION, "pool": {"max_overflow": 1}}),
            (),
            SERVER_PROFILE,
        )

        assert client_options[0]["maxPoolSize"] == 6

    def test_client_forwards_explicit_server_selection_timeout(
        self,
        client_options: list[dict[str, Any]],
    ) -> None:
        build_backend(
            MongoStorePlugin(),
            _ctx({**_SECTION, "server_selection_timeout": 2}),
            (),
            SERVER_PROFILE,
        )

        assert client_options[0]["serverSelectionTimeoutMS"] == 2000

    def test_client_forwards_uri_and_aware_datetime_option(
        self,
        client_options: list[dict[str, Any]],
    ) -> None:
        build_backend(MongoStorePlugin(), _ctx(_SECTION), (), SERVER_PROFILE)

        assert client_options[0]["host"] == "mongodb://localhost:27017"
        assert client_options[0]["tz_aware"] is True

    def test_pre_ping_is_accepted_without_a_driver_option(
        self, client_options: list[dict[str, Any]]
    ) -> None:
        build_backend(
            MongoStorePlugin(),
            _ctx({**_SECTION, "pool": {"pre_ping": False}}),
            (),
            SERVER_PROFILE,
        )

        assert "pre_ping" not in client_options[0]

    def test_unknown_section_key_is_a_config_error(self) -> None:
        section = {**_SECTION, "transactoins": True}
        client = FakeMongoClient()

        with pytest.raises(ConfigError, match="transactoins"):
            _wiring(client, section)

    @pytest.mark.parametrize("transactions", [False, True], ids=["plain", "transactional"])
    def test_build_logs_the_unit_of_work_mode(
        self, caplog: pytest.LogCaptureFixture, transactions: bool
    ) -> None:
        with caplog.at_level(logging.INFO, logger=MongoStorePlugin.__module__):
            _wiring(FakeMongoClient(), {**_SECTION, "transactions": transactions})

        chosen = caplog.records[-1]
        assert chosen.msg == MongoEvent.UNIT_OF_WORK_CHOSEN
        assert chosen.__dict__[MongoKey.TRANSACTIONS] is transactions

    def test_prepare_models_accepts_a_manually_supplied_integer_key(self) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION, (AcmeMongoTicket,))

        wiring.prepare_models((AcmeMongoTicket,))

    def test_prepare_models_rejects_a_derived_key_without_a_business_key(self) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION, (AcmeMongoDerived,))

        with pytest.raises(ValueError, match="AcmeMongoDerived: derived key 'id' needs"):
            wiring.prepare_models((AcmeMongoDerived,))

    @pytest.mark.parametrize(
        ("model", "refusal"),
        [
            pytest.param(
                AcmeSealedAccount,
                r"AcmeSealedAccount declares encrypted columns \(iban\).*MongoDB",
                id="own",
            ),
            pytest.param(
                AcmeSealedArchive,
                r"AcmeSealedArchive\.accounts holds .*AcmeSealedAccount\.iban.*MongoDB",
                id="nested",
            ),
        ],
    )
    def test_prepare_models_refuses_an_encrypted_column(
        self, model: type[BaseModel], refusal: str
    ) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION, (model,))

        with pytest.raises(ConfigError, match=refusal):
            wiring.prepare_models((model,))

    def test_prepare_models_accepts_models_with_a_client_or_generated_key(self) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION, (Article,))

        wiring.prepare_models((Article,))

    async def test_readiness_is_true_when_ping_answers(self) -> None:
        wiring = _wiring(FakeMongoClient(), _SECTION)

        assert wiring.readiness is not None
        assert await wiring.readiness() is True

    async def test_readiness_is_false_and_logged_when_ping_fails(
        self, caplog: pytest.LogCaptureFixture
    ) -> None:
        client = FakeMongoClient()
        client.ping_error = ConnectionError("no primary")
        wiring = _wiring(client, _SECTION)

        assert wiring.readiness is not None
        with caplog.at_level(logging.WARNING, logger=MongoStorePlugin.__module__):
            assert await wiring.readiness() is False

        failure = caplog.records[-1]
        assert failure.msg == MongoEvent.READINESS_PROBE_FAILED
        assert failure.exc_info is not None
        assert failure.exc_info[0] is ConnectionError

    async def test_lifespan_closes_the_client_on_shutdown(self) -> None:
        client = FakeMongoClient()
        wiring = _wiring(client, _SECTION)

        async with wiring.lifespan_init():
            assert client.closed is False

        assert client.closed is True

    @pytest.mark.parametrize(
        ("section", "expected_sessions"),
        [
            pytest.param(_SECTION, 0, id="default-no-op"),
            pytest.param({**_SECTION, "transactions": True}, 1, id="transactional"),
        ],
    )
    async def test_transactions_flag_selects_the_unit_of_work(
        self, section: dict[str, Any], expected_sessions: int
    ) -> None:
        client = FakeMongoClient()
        wiring = _wiring(client, section)

        assert wiring.uow_factory is not None
        async with wiring.uow_factory.create():
            pass

        assert len(client.sessions) == expected_sessions


_AUDIT = StoreKey("audit")


def _audit_store(fake_client: FakeMongoClient) -> StoreWiring:
    """Wire a transactional Mongo store under a key other than ``default``."""
    section = {"backend": "mongo", **_SECTION, "transactions": True}
    ctx = ConfigContext.from_dict(
        {
            "app": {"name": "demo"},
            "stores": {
                "default": section,
                "audit": section,
                "settings": {"cursors": {"signing": "ephemeral"}},
            },
        }
    )
    return build_backend(
        FakeClientMongoStorePlugin(fake_client), ctx, (Article,), SERVER_PROFILE, store=_AUDIT
    )


class TestMongoStoreUnitOfWork:
    async def test_a_store_s_repositories_write_in_its_own_unit_of_work_session(self) -> None:
        client = FakeMongoClient()
        wiring = _audit_store(client)
        container = LoomContainer()
        wiring.repo_registration_module(container)
        assert wiring.uow_factory is not None
        coordinator = OrderedCommits({_AUDIT: wiring.uow_factory})

        async with (
            InvocationScope.open(coordinator) as scope,
            scope.frame(make(Frame, primary=_AUDIT)),
        ):
            await container.resolve(Creatable[Article]).create(ArticleCreate(slug="a", title="A"))
            active = container.resolve((MongoSessions, _AUDIT)).active_session

        assert client.collection("articles").last_session is client.sessions[0]
        assert active is client.sessions[0]

    async def test_a_store_s_unit_of_work_entered_by_hand_serves_its_repositories(self) -> None:
        client = FakeMongoClient()
        wiring = _audit_store(client)
        container = LoomContainer()
        wiring.repo_registration_module(container)
        assert wiring.uow_factory is not None

        async with wiring.uow_factory.create():
            await container.resolve(Creatable[Article]).create(ArticleCreate(slug="a", title="A"))

        assert client.collection("articles").last_session is client.sessions[0]

    def test_missing_extra_names_it(self) -> None:
        """US2 s6: without pymongo, selecting the backend names ``loom-kernel[mongo]``."""
        result = subprocess.run(
            [sys.executable, "-c", _MISSING_EXTRA_SCRIPT],
            capture_output=True,
            text=True,
            check=False,
            env={**os.environ, "PYTHONPATH": str(_SRC)},
        )

        assert result.returncode == 0, result.stderr
