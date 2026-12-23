from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Self

import msgspec

from loom.core.errors import UnknownKey
from loom.core.stores.repository import CursorCodec
from loom.core.stores.repository.registry import (
    RepositoryBuildContext,
    RepositoryRegistration,
    get_repository_registration,
)
from loom.stores.sqlalchemy.registry import SQLAlchemyRepositoryBuilder
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.stores.sqlalchemy.session_manager import SessionManager

ScenarioDict = dict[str, list[msgspec.Struct]]


@dataclass(slots=True)
class EntityHarness:
    repository: Any
    service: Any | None = None


class RepositoryIntegrationHarness:
    """Test harness for integration tests over repository implementations."""

    def __init__(
        self,
        *,
        session_manager: SessionManager,
        entities: Mapping[str, EntityHarness],
        load_order: tuple[str, ...] = (),
    ) -> None:
        self.session_manager = session_manager
        self._entities: dict[str, EntityHarness] = dict(entities)
        self._load_order = load_order
        for entity_name, context in self._entities.items():
            setattr(self, entity_name, context)

    @classmethod
    def from_models(
        cls,
        *,
        session_manager: SessionManager,
        cursor_codec: CursorCodec,
        models: Mapping[str, type[Any]],
        repositories: Mapping[str, Any] | None = None,
        load_order: tuple[str, ...] = (),
    ) -> Self:
        """Build a repository integration harness with generic/default repositories.

        A supplied repository is used as is. Otherwise a model's repository is
        built the way a SQLAlchemy store builds it: by the registered builder when
        one is declared, as the registered ``SQLAlchemyRepository`` subclass or a
        plain ``SQLAlchemyRepository`` over the session manager, or, for a
        registered class outside that family, with no arguments.

        Args:
            session_manager: Shared SQLAlchemy session manager.
            cursor_codec: Codec the default repositories issue and verify cursors
                with; ``CursorCodec(signing="ephemeral")`` suits most tests.
            models: Mapping ``entity_key -> model class``.
            repositories: Optional mapping ``entity_key -> repository instance``.
            load_order: Optional seed load order.

        Returns:
            Configured repository integration harness.
        """
        store_builder = SQLAlchemyRepositoryBuilder(
            session_manager=session_manager, cursor_codec=cursor_codec
        )
        entities: dict[str, EntityHarness] = {}
        for entity_name, model in models.items():
            repository = None
            if repositories is not None:
                repository = repositories.get(entity_name)
            if repository is None:
                registration = get_repository_registration(model) or RepositoryRegistration(
                    model=model, repository_type=SQLAlchemyRepository
                )
                repository = registration.builder_for(store_builder, SQLAlchemyRepository)(
                    RepositoryBuildContext(
                        model=model, repository_type=registration.repository_type
                    )
                )
            entities[entity_name] = EntityHarness(repository=repository)

        return cls(
            session_manager=session_manager,
            entities=entities,
            load_order=load_order,
        )

    def __getattr__(self, name: str) -> EntityHarness:
        entity = self._entities.get(name)
        if entity is None:
            raise AttributeError(name)
        return entity

    async def load(self, scenario: ScenarioDict) -> None:
        execution_order: list[str] = [name for name in self._load_order if name in scenario]
        execution_order.extend(name for name in scenario if name not in execution_order)

        for entity_name in execution_order:
            entity_context = self._entities.get(entity_name)
            if entity_context is None:
                raise UnknownKey(
                    "an entity in the execution order is not registered in "
                    "RepositoryIntegrationHarness"
                )
            for contract in scenario.get(entity_name, []):
                await entity_context.repository.create(contract)
