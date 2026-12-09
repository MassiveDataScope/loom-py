from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, cast, get_origin

from loom.core.config import ConfigError
from loom.core.di.container import LoomContainer
from loom.core.di.introspection import KeyDependency, RepoDependency
from loom.core.di.scope import Scope
from loom.core.model import BaseModel, LoomStruct
from loom.core.model.inference import Annotation
from loom.core.stores.catalog import StoreKey, store_binding
from loom.core.stores.repository.capabilities import (
    BulkCreatable,
    Countable,
    Creatable,
    Deletable,
    FieldReadable,
    Listable,
    Readable,
    RepoFor,
    Updatable,
)
from loom.core.stores.repository.registry import (
    RepositoryBuildContext,
    RepositoryBuilder,
    RepositoryRegistration,
    RepositoryToken,
    get_repository_registration,
)

_STANDARD_PROTOCOLS: tuple[Any, ...] = (
    Readable,
    FieldReadable,
    Creatable,
    BulkCreatable,
    Updatable,
    Deletable,
    Listable,
    Countable,
)


class RepositoryDecorator(Protocol):
    """Binding key for the hook applied to every repository this module builds.

    A single slot: registering a second decorator replaces the first, it
    does not compose.  The provider looks it up when it runs, so the order
    in which the decorator and the repository module reach the container
    does not matter.
    """

    def __call__(self, repository: Any) -> Any: ...


def is_standard_capability(annotation: object) -> bool:
    """Return whether *annotation* is a parametrised standard capability.

    Args:
        annotation: A type annotation such as ``Listable[Order]``.

    Returns:
        ``True`` for ``Protocol[Model]`` whose origin is one of the standard
        ``-able`` capability protocols; ``False`` for anything else, including
        the bare protocol and ``RepoFor[Model]``.
    """
    return get_origin(annotation) in _STANDARD_PROTOCOLS


def is_direct_protocol(cls: type) -> bool:
    """True when *cls* explicitly declares ``Protocol`` as a base.

    Uses the Python internal ``_is_protocol`` marker written on the class's
    own ``__dict__`` — not inherited — so concrete implementations of a
    Protocol are not mistaken for protocol declarations.
    """
    return bool(cls.__dict__.get("_is_protocol"))


def classify_key(annotation: object) -> KeyDependency | RepoDependency | None:
    """``RepoFor[Model]`` is the repository of ``Model``; a class or protocol, a key.

    A parametrised standard capability (``Listable[Order]``) or a protocol
    alias (``Port[Order]``) is a key as written. Any other generic, such as
    ``tuple[str, ...]``, is a value, not a dependency: ``None``.
    """
    model = Annotation(annotation).generic_type_arg(RepoFor)
    if model is not None:
        return RepoDependency(model)
    origin = get_origin(annotation)
    if (
        isinstance(annotation, type)
        or is_standard_capability(annotation)
        or (isinstance(origin, type) and is_direct_protocol(origin))
    ):
        return KeyDependency(annotation)
    return None


@dataclass(frozen=True, slots=True)
class RepositoryCapabilities:
    """Inspect a repository class for standard and custom protocol bindings."""

    repository_type: type

    def standard_protocols(self) -> tuple[type, ...]:
        """Return implemented standard protocols in declaration order."""
        mro = set(self.repository_type.__mro__)
        return tuple(protocol for protocol in _STANDARD_PROTOCOLS if protocol in mro)

    def standard_keys_for(self, model: type[LoomStruct]) -> tuple[Any, ...]:
        """Return the standard protocol keys specialised for the model."""
        return tuple(cast(Any, protocol)[model] for protocol in self.standard_protocols())

    def keys_for(self, model: type[LoomStruct]) -> tuple[Any, ...]:
        """Return standard keys followed by custom protocol keys from ``__orig_bases__``.

        Specialized generic bases expose the original base declarations here.
        A class declared only as ``class Repo(Port)`` with a plain protocol
        contributes no custom key.
        """
        keys = list(self.standard_keys_for(model))
        for base in getattr(self.repository_type, "__orig_bases__", ()):
            origin: Any = getattr(base, "__origin__", base)
            if (
                isinstance(origin, type)
                and is_direct_protocol(origin)
                and origin not in _STANDARD_PROTOCOLS
            ):
                keys.append(origin)
        return tuple(keys)


@dataclass(frozen=True, slots=True)
class RepositoryBindingSpec:
    """Describe one model's repository binding, the class it builds and its capability aliases."""

    binding_key: RepositoryToken
    capability_keys: tuple[Any, ...]
    registration: RepositoryRegistration

    @classmethod
    def serving(cls, registration: RepositoryRegistration) -> RepositoryBindingSpec:
        """Describe the binding with the registered repository's standard and custom keys."""
        return cls(
            binding_key=RepositoryToken(registration.model),
            capability_keys=RepositoryCapabilities(registration.repository_type).keys_for(
                registration.model
            ),
            registration=registration,
        )

    @classmethod
    def default(cls, model: type[BaseModel], repository_type: type) -> RepositoryBindingSpec:
        """Describe the binding for a default-built model using the backend's standard keys."""
        return cls(
            binding_key=RepositoryToken(model),
            capability_keys=RepositoryCapabilities(repository_type).standard_keys_for(model),
            registration=RepositoryRegistration(model=model, repository_type=repository_type),
        )

    def provider(self, container: LoomContainer, builder: RepositoryBuilder) -> Callable[[], Any]:
        """Build a provider that builds the repository and looks up its decorator on resolution."""
        context = RepositoryBuildContext(
            model=self.binding_key.model,
            container=container,
            repository_type=self.registration.repository_type,
        )

        def provide() -> Any:
            repository = builder(context)
            decorator = container.resolve_or_none(RepositoryDecorator)
            return repository if decorator is None else decorator(repository)

        return provide

    def bind(self, container: LoomContainer, provider: Callable[[], Any]) -> None:
        """Bind the repository and alias its capabilities to the same instance.

        Raises:
            ConfigError: If a capability already has an independent binding.
        """
        container.register_default(self.binding_key, provider, scope=Scope.APPLICATION)
        container.register_repo(self.binding_key.model, self.binding_key)
        for key in self.capability_keys:
            if container.is_alias_of(key, self.binding_key):
                continue
            if container.is_registered(key):
                raise ConfigError(
                    f"Repository capability {key!r} is bound independently; "
                    "use Override.repository(Model, double) in loom.testing"
                )
            container.register_alias(key, self.binding_key)


@dataclass(frozen=True, slots=True, kw_only=True)
class RepositoryRegistrationModule:
    """Snapshot repository bindings for a store and install them into a container.

    Explicit registrations bind their declaring model. The remaining persistible
    models are built by the store's builder and expose only standard capabilities.
    """

    specs: tuple[RepositoryBindingSpec, ...]
    builder: RepositoryBuilder
    repository_type: type[Any]
    store: StoreKey
    dependencies: Callable[[LoomContainer], None] | None = None

    @classmethod
    def for_store(
        cls,
        *,
        models: Sequence[type[BaseModel]],
        explicit_models: Sequence[type[LoomStruct]] = (),
        builder: RepositoryBuilder,
        repository_type: type[Any],
        store: StoreKey,
        dependencies: Callable[[LoomContainer], None] | None = None,
    ) -> RepositoryRegistrationModule:
        """Snapshot registered and default bindings before container installation.

        Args:
            models: Persistible models the store serves.
            explicit_models: Extra models with explicit ``repository_for`` registrations.
            builder: The store's builder, registered under
                ``store_binding(RepositoryBuilder, store)`` unless one is there already.
            repository_type: The store's repository base class: the class default
                models are built as, and the family whose registered subclasses the
                store's builder builds.
            store: Key of the store the repositories belong to.
            dependencies: Registers the store's own infrastructure; runs only after
                every binding's builder is chosen, so a failed builder selection
                leaves the container as it was.
        """
        specs: dict[type[LoomStruct], RepositoryBindingSpec] = {}
        for model in dict.fromkeys((*explicit_models, *models)):
            registration = get_repository_registration(model)
            if registration is not None:
                specs[registration.model] = RepositoryBindingSpec.serving(registration)

        for model in models:
            if model not in specs:
                specs[model] = RepositoryBindingSpec.default(model, repository_type)
        return cls(
            specs=tuple(specs.values()),
            builder=builder,
            repository_type=repository_type,
            store=store,
            dependencies=dependencies,
        )

    def __call__(self, container: LoomContainer) -> None:
        """Register the store-keyed builder and install repository providers.

        Choose each binding's builder once before registering any dependencies or
        bindings. Look up the store builder only when a repository is built, so
        its dependencies may also be registered after this module.
        """
        builder_key = store_binding(RepositoryBuilder, self.store)

        def store_lookup(context: RepositoryBuildContext) -> Any:
            return container.resolve(builder_key)(context)

        selections = [
            (spec, spec.registration.builder_for(store_lookup, self.repository_type))
            for spec in self.specs
        ]
        if self.dependencies is not None:
            self.dependencies(container)
        if not container.is_registered(builder_key):
            container.register_instance(builder_key, self.builder)

        for spec, builder in selections:
            spec.bind(container, spec.provider(container, builder))
