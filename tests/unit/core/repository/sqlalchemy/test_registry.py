"""SQLAlchemy repository registration."""

from __future__ import annotations

import pytest

from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidType
from loom.core.stores.repository import CursorCodec
from loom.stores.sqlalchemy.registry import SQLAlchemyRepositoryBuilder
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from tests.helpers.persistence import SessionManagerAt
from tests.unit.core._doubles import RepositoryRegistrationFactory
from tests.unit.core.repository._doubles import OrderView, OrderViewRepository


class TestSQLAlchemyRegistration:
    def test_registered_family_repository_over_a_non_persistible_model_is_refused_at_installation(
        self,
        registered_repository: RepositoryRegistrationFactory,
        ephemeral_cursor_codec: CursorCodec,
        session_manager_at: SessionManagerAt,
    ) -> None:
        registered_repository(OrderView, OrderViewRepository)
        install = make(
            SQLAlchemyRepositoryBuilder,
            session_manager=session_manager_at(),
            cursor_codec=ephemeral_cursor_codec,
        ).registration_module((), repository_type=SQLAlchemyRepository, logical_models=(OrderView,))

        with pytest.raises(
            InvalidType, match="^SQLAlchemyRepository cannot serve non-persistible type OrderView$"
        ):
            install(LoomContainer())
