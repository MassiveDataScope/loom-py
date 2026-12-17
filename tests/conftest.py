"""Root test configuration and golden testing fixtures."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Mapping
from contextlib import AbstractAsyncContextManager, nullcontext
from datetime import UTC, datetime, tzinfo
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest
from hypothesis import settings
from omegaconf import OmegaConf

from loom.connections.resolvers import built_in_resolvers
from loom.core.config.errors import ConfigError
from loom.core.engine.plan import ExecutionPlan
from loom.core.environment import Environment
from loom.core.environment_variables import ENVIRONMENT_VARIABLE, LAMBDA_FUNCTION_VARIABLE
from loom.core.identity import IdentityContext
from loom.core.identity import context as identity_context
from loom.core.logger.subject import SubjectHasher
from loom.core.model.enums import StoreFill
from loom.core.plugins.entrypoints import InstalledEntryPoints, list_entry_points
from loom.core.resources import Resource
from loom.testing import make
from loom.testing.golden import GoldenHarness, _serialize_result
from loom.testing.jobs import JobTestData
from tests.helpers.auth_installer import AuthInstaller
from tests.helpers.aws import ACCOUNT, FAKE_KEY, REGION, drop_sdk_overrides, is_moto_answering
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.extras import BOTO3_ISLAND, without_extra
from tests.helpers.installed import environment_entry_points
from tests.helpers.loggers import (  # noqa: F401
    CapturedLog,
    CapturingHandler,
    LambdaLoggerHandler,
    install_subject_key,
    root_logger_kept,
)

if TYPE_CHECKING:
    from loom.core.stores.database import SchemaConfig
    from loom.core.stores.repository import CursorCodec
    from loom.stores.sqlalchemy.plugin import _Store
    from loom.stores.sqlalchemy.session_manager import SessionManager
    from tests.helpers.jobs import JobActivity
    from tests.helpers.package_writer import ScanPackage
    from tests.helpers.persistence import CheckStoreAt, SessionManagerAt
    from tests.unit.core.repository.contract._doubles import BackendCase

pytest_plugins = [
    "pytester",
    "tests.helpers.compiled_routes",
    "tests.helpers.composition",
    "tests.helpers.log_standard",
    "tests.helpers.package_writer",
    "tests.helpers.served_error",
]

settings.register_profile("default", derandomize=True, max_examples=25, database=None)
settings.register_profile("ci", derandomize=True, max_examples=100, database=None)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))

_GOLDEN_DIR = Path(__file__).parent / "golden"
_PLANS_DIR = _GOLDEN_DIR / "plans"
_OUTPUTS_DIR = _GOLDEN_DIR / "outputs"
_BUILTIN_RESOLVER_NAMES = tuple(resolver.name for resolver in built_in_resolvers())


@pytest.fixture
def window() -> Iterator[float]:
    """Set a one-minute delegation window and restore the process setting after the test."""
    previous = identity_context._max_delegation_seconds  # pyright: ignore[reportPrivateUsage]
    IdentityContext.limit_delegation_to(60.0)
    try:
        yield 60.0
    finally:
        IdentityContext.limit_delegation_to(previous)


@pytest.fixture
def past_the_window(window: float, monkeypatch: pytest.MonkeyPatch) -> Callable[[], None]:
    """Move the clock past the window of a delegation starting now, when called."""
    late = time.time() + window + 1

    def move() -> None:
        monkeypatch.setattr(time, "time", lambda: late)

    return move


@pytest.fixture
def switches(caplog: pytest.LogCaptureFixture) -> CapturedLog:
    """Every identity switch reported during the test, its callers keyed."""
    install_subject_key()
    caplog.set_level(logging.DEBUG, logger=identity_context.__name__)
    return CapturedLog(caplog, identity_context.__name__)


@pytest.fixture
def ephemeral_cursor_codec() -> CursorCodec:
    from loom.core.stores.repository import CursorCodec

    return CursorCodec(signing="ephemeral")


@pytest.fixture
async def session_manager_at() -> AsyncIterator[SessionManagerAt]:
    """Open managers through ``open_session_manager_at``; close them when the test ends."""
    from tests.helpers.persistence import open_session_manager_at

    managers: list[SessionManager] = []

    def open_at(url: str | None = None, **options: Any) -> SessionManager:
        manager = open_session_manager_at(url, **options)
        managers.append(manager)
        return manager

    yield open_at
    for manager in managers:
        await manager.close()


@pytest.fixture
def check_store(session_manager_at: SessionManagerAt) -> CheckStoreAt:
    """Open SQLAlchemy stores at ``url`` for the startup checks; managers close at teardown.

    Without ``url`` the store never connects: Postgres when ``session_settings``
    is given, which is what the session manager accepts with it, SQLite otherwise.
    """
    from loom.core.stores.catalog import DEFAULT_STORE
    from loom.core.stores.database import SchemaConfig
    from loom.stores.sqlalchemy.plugin import _Store
    from loom.testing import make

    def open_store(
        *, schema: SchemaConfig | None = None, session_settings: Any = None, url: str | None = None
    ) -> _Store:
        if url is None:
            url = (
                "postgresql+asyncpg://u:p@localhost/db"
                if session_settings is not None
                else "sqlite+aiosqlite://"
            )
        return make(
            _Store,
            key=DEFAULT_STORE,
            path="stores.default",
            schema=schema or SchemaConfig(),
            session_manager=session_manager_at(url, session_settings=session_settings),
        )

    return open_store


@pytest.fixture
def open_repository(
    case: BackendCase,
) -> Callable[..., AbstractAsyncContextManager[Any]]:
    """Open a repository of a given model over a fresh empty store, as ``repository`` does."""
    return case.repository_factory


@pytest.fixture
async def repository(
    open_repository: Callable[..., AbstractAsyncContextManager[Any]],
) -> AsyncIterator[Any]:
    async with open_repository() as repo:
        yield repo


@pytest.fixture
async def seeded(repository: Any) -> Any:
    """The repository with :data:`SEED` persisted, one ``create`` per row."""
    from tests.unit.core.repository.contract._doubles import SEED

    for row in SEED:
        await repository.create(row)
    return repository


@pytest.fixture
def stored_row() -> Callable[[Any, Any], Awaitable[Mapping[str, Any] | None]]:
    """Read each repository's physical data without its output conversion."""

    import msgspec
    from sqlalchemy import select

    from loom.stores.dynamodb.repository import DynamoDBRepository
    from loom.stores.mongo.repository import MongoRepository
    from loom.stores.sqlalchemy.schema import get_compiled
    from loom.testing.in_memory import InMemoryRepository

    async def read(repository: Any, obj_id: Any) -> Mapping[str, Any] | None:
        if isinstance(repository, InMemoryRepository):
            raw = repository._store.get(repository._key.values_of(obj_id))
            return None if raw is None else msgspec.structs.asdict(raw)
        if isinstance(repository, MongoRepository):
            return await repository._collection.find_one({"_id": obj_id})
        if isinstance(repository, DynamoDBRepository):
            response = repository._client.get_item(
                TableName=repository._table_name, Key=repository._encode_key(obj_id)
            )
            item = response.get("Item")
            return None if item is None else repository._decode_item(item)
        compiled: Any = get_compiled(repository.model, metadata=repository.session_manager.metadata)
        table = compiled.__table__
        keys = zip(table.primary_key.columns, repository._id_values(obj_id), strict=True)
        async with repository.session_manager.engine.connect() as connection:
            rows = await connection.execute(
                select(table).where(*(col == value for col, value in keys))
            )
            row = rows.mappings().one_or_none()
        return row

    return read


@pytest.fixture(params=["create", "patch"])
def write_command(request: pytest.FixtureRequest) -> Callable[..., Awaitable[Any]]:
    """Apply the supplied fields on creation or to a row seeded for patch."""

    async def write(
        repository: Any, baseline: Mapping[str, Any], supplied: Mapping[str, Any]
    ) -> Any:
        if request.param == "create":
            return await repository.create({**baseline, **supplied})
        await repository.create(baseline)
        return await repository.update(1, supplied)

    return write


@pytest.fixture(params=["single", "bulk"])
def insert_command(request: pytest.FixtureRequest) -> Callable[..., Awaitable[Any]]:
    """Insert one command through the single or bulk entry point."""
    from loom.core.stores.repository import OnConflict

    async def insert(repository: Any, command: Mapping[str, Any]) -> Any:
        if request.param == "single":
            return await repository.create(command)
        (created,) = await repository.create_many([command], on_conflict=OnConflict.IGNORE)
        return created

    return insert


@pytest.fixture
def timestamp_now(case: BackendCase) -> Callable[[tzinfo | None], datetime]:
    """Read the UTC instant with the offset that a given field can retain."""

    def now(offset: tzinfo | None) -> datetime:
        return datetime.now(UTC).replace(tzinfo=offset if case.keeps_datetime_offsets else None)

    return now


@pytest.fixture
def fixed_clock_repository(
    case: BackendCase, open_repository: Callable[..., AbstractAsyncContextManager[Any]]
) -> Callable[..., AbstractAsyncContextManager[Any]]:
    """Open with a fixed UTC instant where the store accepts a client clock."""
    if not case.accepts_clock:
        return open_repository

    def open_at(
        model: type, *, clock: Callable[[], datetime] | None = None
    ) -> AbstractAsyncContextManager[Any]:
        return open_repository(
            model, generators={StoreFill.NOW: clock or (lambda: datetime(2040, 1, 1, tzinfo=UTC))}
        )

    return open_at


@pytest.fixture
def jobs() -> JobTestData:
    """Return valid job test data with copy methods for each scenario."""
    return JobTestData()


@pytest.fixture
def activity() -> JobActivity:
    """Return the record the jobs of a test write to; register it in their kernel."""
    from tests.helpers.jobs import JobActivity

    return JobActivity()


@pytest.fixture
def clear_builtin_resolvers() -> Iterator[None]:
    """Unregister the built-in resolvers before and after the test."""

    def clear() -> None:
        for name in _BUILTIN_RESOLVER_NAMES:
            if OmegaConf.has_resolver(name):
                OmegaConf.clear_resolver(name)

    clear()
    yield
    clear()


@pytest.fixture(autouse=True)
def _bare_environment(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Drop the SDK overrides and the proxy variables, and let every host bypass a proxy.

    The ``loom_isolation`` plugin already replaced the host's AWS setup. A ``live`` test keeps
    the environment it was given.
    """
    if request.node.get_closest_marker("live"):
        return
    drop_sdk_overrides(monkeypatch)
    for name in tuple(os.environ):
        if name.lower().endswith("_proxy"):
            monkeypatch.delenv(name)
    monkeypatch.setenv("NO_PROXY", "*")
    monkeypatch.setenv("no_proxy", "*")


@pytest.fixture
def mocked_aws(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Serve every AWS service from moto, in ``REGION`` and the account of ``ACCOUNT``.

    Raises:
        AssertionError: When moto still answers after the test, which means a mock leaked.
    """
    from moto import mock_aws

    monkeypatch.setenv("AWS_DEFAULT_REGION", REGION)
    monkeypatch.setenv("MOTO_ACCOUNT_ID", ACCOUNT)
    with mock_aws():
        yield
    assert not is_moto_answering(), "moto still answers after the test: a mock was left running"


@pytest.fixture
def island(monkeypatch: pytest.MonkeyPatch) -> FakeAwsIsland:
    """The fake AWS island, handing out a mock client per build."""
    return FakeAwsIsland().install(monkeypatch)


@pytest.fixture
def absent_boto3(monkeypatch: pytest.MonkeyPatch) -> None:
    """The ``aws`` extra is absent."""
    without_extra(monkeypatch, ["boto3"], [BOTO3_ISLAND])


@pytest.fixture
def dev_profile(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """A config file with the profile ``dev``, fake keys included; returns the profile name."""
    config = tmp_path / "config"
    config.write_text(
        f"[profile dev]\nregion = {REGION}\naws_access_key_id = {FAKE_KEY}\n"
        f"aws_secret_access_key = {FAKE_KEY}\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("AWS_CONFIG_FILE", str(config))
    return "dev"


@pytest.fixture
def memfs() -> Iterator[Any]:
    """Return fsspec's in-memory filesystem, emptied before and after the test."""
    fsspec = pytest.importorskip("fsspec")
    fs = fsspec.filesystem("memory")
    fs.store.clear()
    fs.pseudo_dirs[:] = [""]
    yield fs
    fs.store.clear()
    fs.pseudo_dirs[:] = [""]


def pytest_addoption(parser: pytest.Parser) -> None:
    parser.addoption(
        "--update-golden",
        action="store_true",
        default=False,
        help="Regenerate golden snapshot files instead of comparing them.",
    )


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Run reload-based contract tests last, and let ``live`` tests use the network.

    Some ETL contract tests intentionally call ``importlib.reload`` on modules.
    Running those tests early can invalidate class/enum identity assumptions
    in already-imported tests from other folders.

    Keep collection deterministic by pushing any test file containing reload
    helpers to the end of the global test run.
    """

    reloads: dict[Path, bool] = {}

    def reloads_modules(item: pytest.Item) -> bool:
        path = Path(str(item.path))
        if path not in reloads:
            try:
                text = path.read_text(encoding="utf-8")
            except OSError:
                text = ""
            reloads[path] = any(
                call in text
                for call in ("importlib.reload(", "_reload_module(", "_reload_modules(")
            )
        return reloads[path]

    items.sort(key=reloads_modules)
    for item in items:
        if item.get_closest_marker("live"):
            item.add_marker(pytest.mark.enable_socket)


@pytest.fixture
def update_golden(request: pytest.FixtureRequest) -> bool:
    """Return ``True`` when the ``--update-golden`` flag is active."""
    return bool(request.config.getoption("--update-golden"))


@pytest.fixture
def assert_plan_snapshot(update_golden: bool) -> Any:
    """Fixture that compares an ExecutionPlan against a stored JSON snapshot.

    On first run (no snapshot file) the snapshot is written automatically.
    Pass ``--update-golden`` to force-regenerate existing snapshots.

    Example::

        def test_my_plan(assert_plan_snapshot):
            plan = compiler.get_plan(MyUseCase)
            assert_plan_snapshot(plan, "my_use_case")
    """

    def _assert(plan: ExecutionPlan, name: str) -> None:
        snapshot_path = _PLANS_DIR / f"{name}.json"
        current = json.dumps(plan.snapshot(), indent=2, sort_keys=True)

        if update_golden or not snapshot_path.exists():
            _PLANS_DIR.mkdir(parents=True, exist_ok=True)
            snapshot_path.write_text(current)
            return

        stored = snapshot_path.read_text()
        assert current == stored, (
            f"ExecutionPlan snapshot mismatch for '{name}'.\n"
            f"Run with --update-golden to regenerate.\n"
            f"Expected:\n{stored}\n\nActual:\n{current}"
        )

    return _assert


@pytest.fixture
def golden_harness() -> GoldenHarness:
    """Return a fresh :class:`~loom.testing.golden.GoldenHarness` instance."""
    return GoldenHarness()


@pytest.fixture
def assert_output_snapshot(update_golden: bool) -> Any:
    """Fixture that compares a use-case output against a stored JSON snapshot.

    Example::

        async def test_output(assert_output_snapshot, golden_harness):
            harness.inject_repo(IRepo, FakeRepo())
            result = await harness.run(MyUseCase, payload={"name": "x"})
            assert_output_snapshot(result, "my_use_case_create")
    """

    def _assert(result: Any, name: str) -> None:
        snapshot_path = _OUTPUTS_DIR / f"{name}.json"
        current = json.dumps(_serialize_result(result), indent=2, sort_keys=True)

        if update_golden or not snapshot_path.exists():
            _OUTPUTS_DIR.mkdir(parents=True, exist_ok=True)
            snapshot_path.write_text(current)
            return

        stored = snapshot_path.read_text()
        assert current == stored, (
            f"Output snapshot mismatch for '{name}'.\n"
            f"Run with --update-golden to regenerate.\n"
            f"Expected:\n{stored}\n\nActual:\n{current}"
        )

    return _assert


@pytest.fixture(autouse=True)
def _entry_points_read_afresh() -> Iterator[None]:
    """Read the installed entry points afresh in each test.

    ``list_entry_points`` keeps each group for the life of the process; a test
    that replaces ``entry_points`` or installs a distribution would otherwise
    resolve plugins from what an earlier test read.
    """
    list_entry_points.cache_clear()
    yield
    list_entry_points.cache_clear()


@pytest.fixture(scope="session", autouse=True)
def installed() -> InstalledEntryPoints:
    """The entry points of the environment as it was at session start.

    Autouse, so each worker reads before any test puts a directory on ``sys.path``.
    """
    return environment_entry_points()


@pytest.fixture(scope="session", autouse=True)
def _test_environment() -> Iterator[None]:
    """Run the whole suite in the ``test`` environment, as ``LOOM_ENV=test`` would.

    Without it every application the suite builds would start as production,
    loom's default, and run the deploy checks. A test about the production
    path names the environment itself, or removes the variable.
    """
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv(ENVIRONMENT_VARIABLE, Environment.TEST.value)
        yield


@pytest.fixture(scope="module", autouse=True)
def root_logger_kept_per_module() -> Iterator[None]:
    """Keep a module's logging setup, such as an app a module fixture composes, in that module."""
    with root_logger_kept():
        yield


@pytest.fixture(autouse=True)
def restored_root_logger() -> Iterator[None]:
    """Give every test an INFO root logger and leave it as found."""
    with root_logger_kept() as root:
        root.setLevel(logging.INFO)
        yield


@pytest.fixture
def auth_installer(scanned_package: ScanPackage) -> AuthInstaller:
    """Bind the authenticator a test uses without overriding the runtime."""
    return AuthInstaller(scanned_package)


@pytest.fixture
def refusing_resource() -> Callable[[str, str], Resource]:
    """Make a resource whose check refuses startup with the given message."""

    def resource(name: str, message: str) -> Resource:
        async def refuse() -> None:
            raise ConfigError(message)

        return make(Resource, name=name, manager=nullcontext, check=refuse)

    return resource


@pytest.fixture(autouse=True)
def keyless_subject_hasher() -> Iterator[None]:
    """Start every test keyless and already warned, and give the process its hasher back.

    A process that never installed one cannot be restored through the public API: it comes
    back keyless.
    """
    process_hasher = SubjectHasher.installed()
    SubjectHasher().install()
    yield
    process_hasher.install()


@pytest.fixture
def rendering() -> CapturingHandler:
    """A handler on the root logger that keeps what reaches it, its fields rendered."""
    handler = CapturingHandler()
    logging.getLogger().addHandler(handler)
    return handler


@pytest.fixture
def runtime_handler(monkeypatch: pytest.MonkeyPatch) -> LambdaLoggerHandler:
    """The Lambda runtime's handler on the root logger, in a process that runs as a function."""
    monkeypatch.setenv(LAMBDA_FUNCTION_VARIABLE, "billing-handler")
    runtime = LambdaLoggerHandler()
    logging.getLogger().addHandler(runtime)
    return runtime
