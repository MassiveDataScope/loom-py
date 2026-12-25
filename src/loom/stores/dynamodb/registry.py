from __future__ import annotations

from collections.abc import Sequence
from concurrent.futures import Executor
from dataclasses import dataclass
from typing import Any

from loom.core.model import BaseModel, LoomStruct
from loom.core.stores.catalog import StoreKey
from loom.core.stores.repository import (
    RepositoryBuildContext,
    RepositoryRegistrationModule,
)
from loom.stores.dynamodb.table import DynamoDBTable

__all__ = ["DynamoDBRepositoryBuilder"]


@dataclass(frozen=True)
class DynamoDBRepositoryBuilder:
    """Repository builder for DynamoDB-backed models.

    A frozen dataclass injected with the shared boto3 ``dynamodb`` client and
    the configured table name. It builds ``context.repository_type`` over
    them: ``DynamoDBRepository`` for a default model, the registered subclass
    otherwise. Every model is bound to the same table — the simple,
    config-driven mapping the DynamoDB backend uses. Install its registration
    module so every repository shares the client and threads.

    Args:
        dynamo_client: Shared boto3 low-level ``dynamodb`` client.
        table_name: Name of the DynamoDB table backing every model.
        executor: Threads the repositories run their blocking client calls on;
            ``None`` uses the event loop's default executor.
    """

    dynamo_client: Any
    table_name: str
    executor: Executor | None = None

    def __call__(self, context: RepositoryBuildContext, /) -> Any:
        """Build ``context.repository_type`` for ``context.model``."""
        return context.repository_type(
            client=self.dynamo_client,
            table_name=self.table_name,
            model=context.model,
            executor=self.executor,
        )

    def registration_module(
        self,
        models: Sequence[type[BaseModel]],
        *,
        store: StoreKey,
        repository_type: type[Any],
        logical_models: Sequence[type[LoomStruct]] = (),
    ) -> RepositoryRegistrationModule:
        """Build the DI module for the store's repository bindings.

        A builder already registered for the store takes precedence. Every
        model the module binds shares one table, so all need one ``__table__``
        shape.

        Args:
            models: Persistible models to register repositories for.
            store: Key of the store the repositories belong to.
            repository_type: The default repository class and the family whose
                registered subclasses use the store's builder by default.
            logical_models: Extra models with explicit repository registrations.

        Raises:
            ConfigError: If a bound model's ``__table__`` does not fit it, or
                the bound models differ in shape.
        """
        module = RepositoryRegistrationModule.for_store(
            models=models,
            explicit_models=logical_models,
            builder=self,
            repository_type=repository_type,
            store=store,
        )
        DynamoDBTable.require_one_shape([spec.registration.model for spec in module.specs])
        return module
