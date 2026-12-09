from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol, TypeVar

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model import LoomStruct
from loom.core.model.introspection import ModelDeclaration

if TYPE_CHECKING:
    from loom.core.di.container import LoomContainer

_LOOM_REPOSITORY_ATTR = "__loom_repository__"
DefaultT = TypeVar("DefaultT", bound=type | None)


@dataclass(frozen=True)
class RepositoryBuildContext:
    """Context available to repository builders.

    Carries the model being built, the repository class to build and,
    optionally, the DI container.  Prefer injecting infrastructure
    dependencies into your builder at construction time (e.g. as dataclass
    fields) rather than resolving them here.  Access ``container`` only when
    late resolution is unavoidable — for example, when the dependency itself
    is registered after the builder is decorated.

    Args:
        model: The Loom struct model whose repository is being built.
        container: The active DI container.  ``None`` in test harnesses that
            build repositories without a full container.
        repository_type: The class to build: the store's repository class for
            a default model, the registered class otherwise.
    """

    model: type[LoomStruct]
    container: LoomContainer | None = None
    repository_type: type[Any] = field(kw_only=True)


class RepositoryBuilder(Protocol):
    """Build the repository a binding serves.

    The one construction path of every repository, default or registered.
    A store builder receives its infrastructure through its constructor and
    builds ``context.repository_type`` over it; a builder declared with
    ``repository_for`` may build anything.
    """

    def __call__(self, context: RepositoryBuildContext, /) -> Any: ...


@dataclass(frozen=True)
class RepositoryRegistration:
    """Repository registration metadata for a logical Loom type.

    The ``repository_for`` decorator stores declared registrations on the
    model class as ``__loom_repository__``. Default bindings, overrides and
    the test harness can also construct registrations directly.

    Capability DI keys (e.g. ``Readable[Product]``, custom Protocol classes)
    are inferred from the repository class when
    ``RepositoryRegistrationModule.for_store`` snapshots the store's bindings.
    """

    model: type[LoomStruct]
    repository_type: type[Any]
    builder: RepositoryBuilder | None = None

    def builder_for(
        self, store_builder: RepositoryBuilder, store_repository_type: type[Any]
    ) -> RepositoryBuilder:
        """Choose the builder of this registration once, for the store that serves it.

        Args:
            store_builder: The builder of the store's repository family.
            store_repository_type: The store's repository base class.

        Returns:
            The declared builder when there is one; else ``store_builder`` when
            the registered class belongs to the store's family; else a builder
            that calls the registered class with no arguments.

        Raises:
            InvalidType: If the store builder is selected for a non-persistible model.
        """
        if self.builder is not None:
            return self.builder
        if issubclass(self.repository_type, store_repository_type):
            if ModelDeclaration(self.model).persistible_model is None:
                raise InvalidType(
                    f"{store_repository_type.__qualname__} cannot serve non-persistible type "
                    f"{self.model.__qualname__}"
                )
            return store_builder
        return lambda context: context.repository_type()

    @staticmethod
    def repository_type_for(model: type[LoomStruct], default: DefaultT) -> type | DefaultT:
        """Resolve the repository class that serves a model in REST.

        A registration declared on the model takes precedence over the supplied default.
        """
        registration = get_repository_registration(model)
        return registration.repository_type if registration is not None else default


@dataclass(frozen=True)
class RepositoryToken:
    """Internal DI token used for main-repository resolution."""

    model: type[LoomStruct]


def repository_for(
    model: type[LoomStruct],
    *,
    builder: RepositoryBuilder | None = None,
) -> Callable[[type[Any]], type[Any]]:
    """Register a repository implementation for a Loom logical type.

    Stores the registration as ``__loom_repository__`` on the model class —
    no global state is written.

    Capability DI keys are detected automatically from the repository's direct
    base classes.  Any Protocol class declared as a direct base is registered
    as an additional DI binding, alongside the standard ``-able`` capability
    generics (``Readable[Model]``, ``Creatable[Model]``, …) inferred from the
    MRO.

    Args:
        model: The Loom struct model this repository is bound to.
        builder: Optional custom factory called with a
            :class:`RepositoryBuildContext` to construct the repository.

    Raises:
        InvalidValue: If another repository is already registered for ``model``.

    Example — custom capability protocol::

        class IProductRepository(Readable[Product], Protocol):
            async def find_by_sku(self, sku: str) -> Product | None: ...

        @repository_for(Product)
        class ProductRepository(SQLAlchemyRepository[Product, int], IProductRepository):
            async def find_by_sku(self, sku: str) -> Product | None:
                ...

        class GetProductUseCase(UseCase[Product, Product | None, IProductRepository]):
            async def execute(self, sku: str) -> Product | None:
                return await self.main_repo.find_by_sku(sku)

    Example — custom builder with DI dependencies::

        @repository_for(TaskView, builder=lambda ctx: MyRepo(ctx.container.resolve(Dep)))
        class MyTaskRepo(TaskViewRepo):
            ...
    """

    def decorator(repository_type: type[Any]) -> type[Any]:
        existing = get_repository_registration(model)
        if existing is not None and existing.repository_type is not repository_type:
            raise InvalidValue(
                f"Repository already registered for model {model.__qualname__}: "
                f"{existing.repository_type.__qualname__}"
            )
        registration = RepositoryRegistration(
            model=model,
            repository_type=repository_type,
            builder=builder,
        )
        setattr(model, _LOOM_REPOSITORY_ATTR, registration)
        return repository_type

    return decorator


def get_repository_registration(model: type[LoomStruct]) -> RepositoryRegistration | None:
    """Return the registration declared directly on the model, if any."""
    return model.__dict__.get(_LOOM_REPOSITORY_ATTR)
