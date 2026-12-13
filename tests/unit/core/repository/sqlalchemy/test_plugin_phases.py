"""Prepare, check and open are three steps. Open does not check, and close does not forget."""

from __future__ import annotations

from contextlib import nullcontext
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.pool import QueuePool

from loom.core.config import ConfigError
from loom.core.model import BaseModel, ColumnField, RowScoped, ScopedField
from loom.core.model.types import Integer
from loom.stores.sqlalchemy.schema import get_compiled
from tests.unit.core.repository.sqlalchemy.conftest import SQLAlchemyWiringAt


class Plain(BaseModel):
    __tablename__ = "phase_items"
    id: int = ColumnField(Integer, primary_key=True)


class Scoped(BaseModel, RowScoped):
    __tablename__ = "phase_scoped"
    holder: int = ScopedField(Integer, primary_key=True, scope="holder")
    id: int = ColumnField(Integer, primary_key=True)


class TestBackendPhases:
    async def test_startup_checks_keep_the_memory_database(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        """SQLite's one connection is the database: checking must not dispose it."""
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Plain)
        wiring.prepare_models((Plain,))

        await wiring.startup_checks()
        manager = wiring.uow_factory._session_manager  # type: ignore[union-attr]
        async with manager.session() as session:
            names = (await session.execute(text("SELECT name FROM sqlite_master"))).scalars()

        assert "phase_items" in set(names)

    async def test_opening_does_not_verify_an_external_schema(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Plain, mode="external")
        wiring.prepare_models((Plain,))

        async with wiring.lifespan_init():
            pass
        with pytest.raises(ConfigError, match="phase_items"):
            await wiring.startup_checks()

    async def test_closing_leaves_the_compiled_model(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Plain)
        wiring.prepare_models((Plain,))
        metadata = wiring.uow_factory._session_manager.metadata  # type: ignore[union-attr]

        async with wiring.lifespan_init():
            pass

        assert get_compiled(Plain, metadata=metadata) is not None

    def test_prepare_compiles_into_the_store_and_leaves_the_shared_registry_alone(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at("sqlite+aiosqlite://", Plain)

        wiring.prepare_models((Plain,))

        metadata = wiring.uow_factory._session_manager.metadata  # type: ignore[union-attr]
        assert set(metadata.tables) == {"phase_items"}
        assert get_compiled(Plain) is None

    def test_prepare_binds_scoped_settings_before_any_check(
        self, sqlalchemy_wiring_at: SQLAlchemyWiringAt
    ) -> None:
        wiring = sqlalchemy_wiring_at(
            "postgresql+asyncpg://app:secret@localhost/app",
            Scoped,
            mode="external",
            scopes={"holder": "identity.subject"},
        )
        manager = wiring.uow_factory._session_manager  # type: ignore[union-attr]
        with pytest.raises(RuntimeError, match="before startup"):
            manager.current_settings()

        wiring.prepare_models((Scoped,))

        assert manager.current_settings()

    @pytest.mark.parametrize("mode", ["create_all", "external"], ids=["passes", "refuses"])
    async def test_startup_checks_empty_a_queued_pool(
        self, tmp_path: Path, sqlalchemy_wiring_at: SQLAlchemyWiringAt, mode: str
    ) -> None:
        wiring = sqlalchemy_wiring_at(
            f"sqlite+aiosqlite:///{tmp_path / 'phase.db'}", Plain, mode=mode
        )
        wiring.prepare_models((Plain,))
        manager = wiring.uow_factory._session_manager  # type: ignore[union-attr]

        async with manager.lifespan():
            with (
                pytest.raises(ConfigError, match="phase_items")
                if mode == "external"
                else nullcontext()
            ):
                await wiring.startup_checks()
            pool = manager.engine.sync_engine.pool
            assert isinstance(pool, QueuePool)
            assert pool.checkedin() == 0
            assert pool.checkedout() == 0
            if mode == "create_all":
                async with manager.session() as session:
                    names = (
                        await session.execute(text("SELECT name FROM sqlite_master"))
                    ).scalars()
                assert "phase_items" in set(names)
