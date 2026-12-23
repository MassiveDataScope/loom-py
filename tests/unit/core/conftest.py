"""Session doubles and SQLite session managers shared by the core suites.

The unit of work and the ``@transactional`` decorator both drive a session
through a session manager, so the controllable session and the manager that
records its scope exits live here, once, for both subtrees. The repository and
cache suites open real in-memory SQLite managers through one factory.

The SQLite factory loads SQLAlchemy on demand so the model suite can use
this conftest with only the ``testing`` extra.
"""

from __future__ import annotations

import asyncio
import weakref
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator, Sequence
from contextlib import asynccontextmanager
from importlib.metadata import Distribution, EntryPoint
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Protocol, cast

import pytest
import yaml

from loom.core.concurrency import run_to_completion
from loom.core.environment_variables import ENVIRONMENT_VARIABLE
from loom.core.model import LoomStruct
from loom.core.stores.catalog import DEFAULT_STORE
from loom.core.stores.repository.registry import repository_for
from tests.helpers.deploy_checks import BILLING_WITHOUT_ITS_GATEWAY, CheckCalls
from tests.helpers.persistence import SessionManagerAt
from tests.helpers.store_plugins import AUDIT_WITHOUT_ITS_DRIVER
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.locator_fixtures.cross_store import SQLITE_STORE

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

    from loom.stores.mongo.uow import MongoUnitOfWork
    from loom.stores.sqlalchemy.session_manager import SessionManager
    from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

SessionManagerFactory = Callable[[type], Awaitable["SessionManager"]]


class DriverCloseProbe(asyncio.Event):
    """The driver waits on a future whose lifetime depends on its cleanup task."""

    def __init__(self) -> None:
        super().__init__()
        self.started = asyncio.Event()
        self.pending: weakref.ReferenceType[asyncio.Future[bool]]
        self.finished = False
        self.close_task: int | None = None
        self.invalidate_task: int | None = None

    async def wait(self) -> bool:
        ready = asyncio.get_running_loop().create_future()
        self.pending = weakref.ref(ready)
        self.close_task = id(asyncio.current_task())
        self.started.set()
        result = await ready
        self.finished = True
        return result

    def session_class(self) -> type[AsyncSession]:
        from sqlalchemy.ext.asyncio import AsyncSession

        probe = self

        class ObservedSession(AsyncSession):
            async def close(self) -> None:
                await probe.wait()
                await super().close()

            async def invalidate(self) -> None:
                probe.invalidate_task = id(asyncio.current_task())
                await super().invalidate()

        return ObservedSession


class EntryOfADistribution(Protocol):
    """The ``entry_of_a_distribution`` fixture."""

    def __call__(self, entry: EntryPoint, *, name: str, requires: Sequence[str]) -> EntryPoint: ...


@pytest.fixture
def check_calls() -> CheckCalls:
    """Checks and preparers that record when they run."""
    return CheckCalls()


@pytest.fixture
def entry_of_a_distribution(tmp_path: Path) -> EntryOfADistribution:
    """Return *entry* as the distribution *name*, which declares *requires*, registers it."""

    def register(entry: EntryPoint, *, name: str, requires: Sequence[str]) -> EntryPoint:
        dist_info = tmp_path / f"{name.replace('-', '_')}-0.1.0.dist-info"
        dist_info.mkdir()
        requirements = "".join(f"Requires-Dist: {requirement}\n" for requirement in requires)
        (dist_info / "METADATA").write_text(
            f"Metadata-Version: 2.1\nName: {name}\nVersion: 0.1.0\n{requirements}"
        )
        (dist_info / "entry_points.txt").write_text(
            f"[{entry.group}]\n{entry.name} = {entry.value}\n"
        )
        (registered,) = Distribution.at(dist_info).entry_points
        return registered

    return register


@pytest.fixture
def billing_of_a_distribution(entry_of_a_distribution: EntryOfADistribution) -> EntryPoint:
    """``BILLING_WITHOUT_ITS_GATEWAY`` as ``acme-billing`` registers it.

    The ``gateway`` and ``sandbox`` extras of the distribution require ``acme-gateway``.
    """
    return entry_of_a_distribution(
        BILLING_WITHOUT_ITS_GATEWAY,
        name="acme-billing",
        requires=('acme-gateway>=1; extra == "gateway"', 'acme_gateway; extra == "sandbox"'),
    )


@pytest.fixture
def audit_of_the_kernel(entry_of_a_distribution: EntryOfADistribution) -> EntryPoint:
    """``AUDIT_WITHOUT_ITS_DRIVER`` as a ``loom-kernel`` whose ``audit`` extra installs its driver.

    Its other extras install ``pymongo``, ``boto3``, ``fastapi`` (two of them) and
    ``Typing-Extensions``; ``msgspec`` is required by none.
    """
    return entry_of_a_distribution(
        AUDIT_WITHOUT_ITS_DRIVER,
        name="loom-kernel",
        requires=(
            "acme-driver>=1; extra == 'audit'",
            "pymongo>=4.18.3,<5.0; extra == 'mongo'",
            "boto3>=1.35; extra == 'aws'",
            "fastapi>=0.115; extra == 'rest'",
            "fastapi>=0.115; extra == 'lambda'",
            "Typing-Extensions>=4; extra == 'typing'",
            "msgspec>=0.18",
        ),
    )


@pytest.fixture
def driver_close_probe() -> DriverCloseProbe:
    return DriverCloseProbe()


@pytest.fixture
def observed_sql_manager(
    session_manager_at: SessionManagerAt, driver_close_probe: DriverCloseProbe
) -> SessionManager:
    manager = session_manager_at()
    manager.session_factory.class_ = driver_close_probe.session_class()
    return manager


@pytest.fixture(params=("sqlalchemy", "mongo"))
def unit_of_work_with_close_probe(
    request: pytest.FixtureRequest, driver_close_probe: DriverCloseProbe
) -> SQLAlchemyUnitOfWork | MongoUnitOfWork:
    if request.param == "sqlalchemy":
        from loom.stores.sqlalchemy.uow import SQLAlchemyUnitOfWork

        return SQLAlchemyUnitOfWork(request.getfixturevalue("observed_sql_manager"))
    from loom.stores.mongo.uow import MongoUnitOfWork
    from tests.unit.core.repository.mongo._fake import FakeMongoClient

    client = FakeMongoClient()
    client.end_gate = driver_close_probe
    return MongoUnitOfWork(cast(Any, client), DEFAULT_STORE)


class RecordingSession:
    """A session double that records its transaction steps and fails or waits when scripted.

    Args:
        in_transaction: What ``in_transaction()`` answers.
        bind: What ``get_bind()`` answers, for the code that reads the engine of a session.
    """

    def __init__(self, *, in_transaction: bool = False, bind: Any = None) -> None:
        self.calls: list[str] = []
        self.is_in_transaction = in_transaction
        self._bind = bind
        self._scripted: dict[str, Callable[[], Awaitable[None]]] = {}

    def count(self, step: str) -> int:
        """How many times *step* ran."""
        return self.calls.count(step)

    def fail_on(self, step: str, error: BaseException) -> None:
        """Make *step* raise *error* every time it runs."""

        async def raise_error() -> None:
            raise error

        self._scripted[step] = raise_error

    def run_on(self, step: str, action: Callable[[], Awaitable[None]]) -> None:
        """Replace the body of *step* with *action*, which a test can make wait or fail."""
        self._scripted[step] = action

    def in_transaction(self) -> bool:
        return self.is_in_transaction

    def get_bind(self) -> Any:
        return self._bind

    async def flush(self) -> None:
        await self._run("flush")

    async def commit(self) -> None:
        await self._run("commit")

    async def rollback(self) -> None:
        await self._run("rollback")

    async def invalidate(self) -> None:
        await self._run("invalidate")

    async def close(self) -> None:
        await self._run("close")

    async def _run(self, step: str) -> None:
        self.calls.append(step)
        action = self._scripted.get(step)
        if action is not None:
            await action()


def make_session() -> RecordingSession:
    """Return a session double whose transaction methods are awaitable."""
    return RecordingSession()


class RecordingSessionManager:
    """Session manager double whose scope counts its exits and may fail to close.

    Args:
        session: Session yielded by the scope.
        exit_error: Raised when the scope closes, standing in for a broken pool.
        log: Appended with ``"session_closed"`` on every exit, so a test can
            order the close against the post-commit hooks.
    """

    store = "default"

    def __init__(
        self,
        session: Any,
        *,
        exit_error: Exception | None = None,
        log: list[str] | None = None,
        url: Any = None,
    ) -> None:
        self.engine = SimpleNamespace(
            url=url
            or SimpleNamespace(drivername="sqlite+aiosqlite", host=None, port=None, database=None)
        )
        self._session = session
        self._exit_error = exit_error
        self._log = log
        self.exits = 0

    @asynccontextmanager
    async def session(
        self, *, close: Callable[[Any], Awaitable[None]] | None = None
    ) -> AsyncIterator[Any]:
        try:
            yield self._session
        finally:
            await run_to_completion(self._close(close), timeout=1)

    async def _close(self, close: Callable[[Any], Awaitable[None]] | None) -> None:
        if close is not None:
            await close(self._session)
        self.exits += 1
        if self._log is not None:
            self._log.append("session_closed")
        if self._exit_error is not None:
            raise self._exit_error


@pytest.fixture
def session_double() -> RecordingSession:
    """A fresh session double that records ``commit``, ``rollback`` and the other steps."""
    return make_session()


@pytest.fixture
def sqlite_manager_for(session_manager_at: SessionManagerAt) -> SessionManagerFactory:
    """Open in-memory SQLite managers with a model's tables created.

    Every manager the factory opened is disposed when the test ends.
    """
    from loom.stores.sqlalchemy.schema import compile_all, get_compiled

    async def open_for(model: type) -> SessionManager:
        compile_all(model)
        manager = session_manager_at()
        compiled = get_compiled(model)
        assert compiled is not None
        async with manager.engine.begin() as connection:
            await connection.run_sync(compiled.metadata.create_all)
        return manager

    return open_for


@pytest.fixture
def registered_repository() -> Iterator[RepositoryRegistrationFactory]:
    attribute = "__loom_repository__"
    absent = object()
    previous: dict[type[LoomStruct], object] = {}

    def register(model: type[LoomStruct], repository_type: type) -> type:
        previous.setdefault(model, model.__dict__.get(attribute, absent))
        return repository_for(model)(repository_type)

    yield register

    for model, value in previous.items():
        if value is not absent:
            setattr(model, attribute, value)
        elif attribute in model.__dict__:
            delattr(model, attribute)


@pytest.fixture
def cross_store_config(tmp_path: Path) -> Path:
    path = tmp_path / "loom.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "app": {
                    "name": "fixture",
                    "packages": ["tests.unit.core.locator_fixtures.cross_store"],
                },
                "stores": {"default": SQLITE_STORE, "audit": SQLITE_STORE.copy()},
            }
        )
    )
    return path


@pytest.fixture
def no_selector(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(ENVIRONMENT_VARIABLE, raising=False)
