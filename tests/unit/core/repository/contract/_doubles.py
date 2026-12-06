"""Shared capability declarations for repository contract cases."""

from loom.core.stores.repository.registration import RepositoryCapabilities
from loom.stores.dynamodb.repository import DynamoDBRepository
from loom.stores.mongo.repository import MongoRepository
from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make
from loom.testing.in_memory import InMemoryRepository

STANDARD_CAPABILITIES = {
    backend: frozenset(make(RepositoryCapabilities, repository_type=backend).standard_protocols())
    for backend in (InMemoryRepository, SQLAlchemyRepository, DynamoDBRepository, MongoRepository)
}


class LabelProjection:
    def load_from_object(self, obj: object, context: object) -> list[str]:
        del obj, context
        return ["projected"]
