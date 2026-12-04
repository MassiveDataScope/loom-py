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
    DefaultRepositoryBuilder,
    RepositoryBuildContext,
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
    """Describe one model's repository binding and its capability aliases."""

    binding_key: RepositoryToken
    capability_keys: tuple[Any, ...]
    registration: RepositoryRegistration | None = None

    @classmethod
    def serving(
        cls,
        model: type[LoomStruct],
        repository_type: type,
        registration: RepositoryRegistration | None = None,
    ) -> RepositoryBindingSpec:
        """Describe the binding for a model and the capabilities of its repository class.

        An optional registration makes `provider()` use the registered builder.
        """
        return cls(
            binding_key=RepositoryToken(model),
            capability_keys=RepositoryCapabilities(repository_type).keys_for(model),
            registration=registration,
        )

    @classmethod
    def default(
        cls, model: type[BaseModel], default_repository_type: type | None
    ) -> RepositoryBindingSpec:
        """Describe the binding for a default-built model using the backend's standard keys."""
        keys = (
            ()
            if default_repository_type is None
            else RepositoryCapabilities(default_repository_type).standard_keys_for(model)
        )
        return cls(binding_key=RepositoryToken(model), capability_keys=keys)

    def provider(
        self,
        container: LoomContainer,
        *,
        build_registered_repository: Callable[
            [RepositoryBuildContext, RepositoryRegistration], Any
        ],
        builder_key: object,
    ) -> Callable[[], Any]:
        """Build a provider that looks up the repository decorator on resolution."""
        model = self.binding_key.model
        context = RepositoryBuildContext(model=model, container=container)
        registration = self.registration

        def provide() -> Any:
            if registration is not None:
                repository = build_registered_repository(context, registration)
            else:
                repository = container.resolve(builder_key)(context)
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
    models use the store's default builder and expose only standard capabilities.
    """

    specs: tuple[RepositoryBindingSpec, ...]
    build_registered_repository: Callable[[RepositoryBuildContext, RepositoryRegistration], Any]
    default_builder: DefaultRepositoryBuilder
    store: StoreKey

    @classmethod
    def for_store(
        cls,
        *,
        models: Sequence[type[BaseModel]],
        explicit_models: Sequence[type[LoomStruct]] = (),
        build_registered_repository: Callable[
            [RepositoryBuildContext, RepositoryRegistration], Any
        ],
        default_repository_type: type | None = None,
        default_builder: DefaultRepositoryBuilder,
        store: StoreKey,
    ) -> RepositoryRegistrationModule:
        """Snapshot registered and default bindings before container installation."""
        specs: dict[type[LoomStruct], RepositoryBindingSpec] = {}
        for model in dict.fromkeys((*explicit_models, *models)):
            registration = get_repository_registration(model)
            if registration is not None:
                specs[registration.model] = RepositoryBindingSpec.serving(
                    registration.model, registration.repository_type, registration
                )

        for model in models:
            if model not in specs:
                specs[model] = RepositoryBindingSpec.default(model, default_repository_type)
        return cls(
            specs=tuple(specs.values()),
            build_registered_repository=build_registered_repository,
            default_builder=default_builder,
            store=store,
        )

    def __call__(self, container: LoomContainer) -> None:
        """Register the store-keyed builder and install repository providers."""
        builder_key = store_binding(DefaultRepositoryBuilder, self.store)
        if not container.is_registered(builder_key):
            container.register_instance(builder_key, self.default_builder)
        for spec in self.specs:
            provider = spec.provider(
                container,
                build_registered_repository=self.build_registered_repository,
                builder_key=builder_key,
            )
            spec.bind(container, provider)
