"""Auto-CRUD route and UseCase generators.

Generates concrete :class:`~loom.core.use_case.use_case.UseCase` subclasses and
:class:`~loom.rest.model.RestRoute` objects for the five standard CRUD operations,
given a domain model type.

The generated classes are cached per model — multiple interfaces sharing the same
model reuse the same UseCase classes.

NOTE: This module intentionally omits ``from __future__ import annotations`` so
that annotation expressions are evaluated eagerly at class-definition time.
The factory functions capture ``model`` as a closure variable and embed it
directly in the ``execute`` signature, making ``typing.get_type_hints`` work
without requiring the model name to be present in the module's global namespace.

Usage::

    from loom.rest.autocrud import GeneratedCrud

    routes = GeneratedCrud(User).routes(include=("create", "get", "list"))
"""

from collections.abc import Callable
from typing import Any, ClassVar, cast, get_type_hints

import msgspec

from loom.core.command import Command
from loom.core.errors import InvalidValue, NotFound
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.repository.capabilities import (
    Creatable,
    Deletable,
    Listable,
    Readable,
    Updatable,
)
from loom.core.stores.repository.query import CursorResult, PageResult, QuerySpec
from loom.core.stores.repository.registration import RepositoryCapabilities
from loom.core.stores.repository.registry import RepositoryRegistration
from loom.core.use_case.constants import KEY_SEPARATOR, CrudOp
from loom.core.use_case.keys import get_use_case_key, set_use_case_key
from loom.core.use_case.markers import Input
from loom.core.use_case.registry import model_entity_key
from loom.core.use_case.use_case import UseCase

__all__ = ["CRUD_OP_CAPABILITY", "GeneratedCrud"]


_ALL_OPS: tuple[CrudOp, ...] = tuple(CrudOp)

_OP_METHOD: dict[str, str] = {
    CrudOp.CREATE: "POST",
    CrudOp.GET: "GET",
    CrudOp.LIST: "GET",
    CrudOp.UPDATE: "PATCH",
    CrudOp.DELETE: "DELETE",
}
_ID_ROUTE_PATH = "/{id}"
_OP_PATH: dict[str, str] = {
    CrudOp.CREATE: "/",
    CrudOp.GET: _ID_ROUTE_PATH,
    CrudOp.LIST: "/",
    CrudOp.UPDATE: _ID_ROUTE_PATH,
    CrudOp.DELETE: _ID_ROUTE_PATH,
}
_OP_STATUS: dict[str, int] = {CrudOp.CREATE: 201}
_BY_ID_OPS = frozenset({CrudOp.GET, CrudOp.UPDATE, CrudOp.DELETE})

CRUD_OP_CAPABILITY: dict[CrudOp, type] = {
    CrudOp.CREATE: Creatable,
    CrudOp.GET: Readable,
    CrudOp.LIST: Listable,
    CrudOp.UPDATE: Updatable,
    CrudOp.DELETE: Deletable,
}
"""Repository capability protocol each CRUD operation needs."""


class GeneratedCrud:
    """The commands, use cases and routes generated from one model declaration."""

    __slots__ = ("_model",)

    _use_case_cache: ClassVar[dict[type[Any], dict[str, Any]]] = {}

    def __init__(self, model: type[Any]) -> None:
        self._model = model

    def _id_coerce(self) -> Callable[[Any], Any]:
        """Return ``int`` coercer when model declares ``id: int``, else identity.

        Returns:
            ``int`` builtin if the ``id`` field annotation is ``int``,
            otherwise an identity callable that returns the value unchanged.
        """
        try:
            hints = get_type_hints(self._model)
        except Exception:
            return lambda x: x
        return int if hints.get("id") is int else (lambda x: x)

    def _id_annotation(self) -> Any:
        """Return the declared ``id`` annotation for path-parameter typing."""
        try:
            hints = get_type_hints(self._model)
        except Exception:
            return str
        annotation = hints.get("id", str)
        return annotation if annotation is not Any else str

    def _server_generated_names(self) -> frozenset[str]:
        """Return field names that are server-assigned and must not appear in write inputs.

        Excludes primary keys, autoincrement columns, columns with server defaults,
        and fields derived from the business key.

        Returns:
            Frozenset of field names that the server generates automatically.
        """
        excluded: set[str] = set()
        for name, info in ModelDeclaration(self._model).column_fields().items():
            f = info.field
            if f.primary_key or f.key_fill is not None:
                excluded.add(name)
        return frozenset(excluded)

    def create_input(self) -> type[Command]:
        """Derive a ``{ModelName}CreateInput`` command with only user-writable fields.

        Excluded: primary keys, autoincrement columns, server-default columns,
        relations, and projections.  Types are taken from ``get_type_hints(model)``
        without ``include_extras`` so that ``Annotated`` metadata is stripped while
        ``Optional`` unions are preserved.

        Returns:
            A ``Command`` subclass named ``{ModelName}CreateInput``.
        """
        model = self._model
        excluded = self._server_generated_names()
        writable_names = set(ModelDeclaration(model).column_fields().keys()) - excluded
        hints = get_type_hints(model)
        field_defs: list[tuple[str, Any, Any]] = []
        for field in msgspec.structs.fields(model):
            name = field.name
            if name not in writable_names or name not in hints:
                continue
            default = field.default
            if field.default_factory is not msgspec.NODEFAULT:
                default = msgspec.field(default_factory=field.default_factory)
            elif default is msgspec.UNSET:
                default = msgspec.NODEFAULT
            field_defs.append((name, hints[name], default))
        return cast(
            type[Command],
            msgspec.defstruct(
                f"{model.__name__}CreateInput",
                field_defs,
                bases=(Command,),
                module=__name__,
                kw_only=True,
                frozen=True,
            ),
        )

    def update_input(self) -> type[Command]:
        """Derive a ``{ModelName}UpdateInput`` command with all writable fields optional.

        Every included field has its type widened to ``T | UnsetType`` and its default
        set to ``msgspec.UNSET``, giving PATCH semantics: fields absent from the
        request body remain ``UNSET`` and are not written to the database.

        Returns:
            A ``Command`` subclass named ``{ModelName}UpdateInput``.
        """
        model = self._model
        excluded = self._server_generated_names()
        writable_names = set(ModelDeclaration(model).column_fields().keys()) - excluded
        hints = get_type_hints(model)
        field_defs: list[tuple[str, Any, Any]] = [
            (name, hints[name] | msgspec.UnsetType, msgspec.UNSET)
            for sf in msgspec.structs.fields(model)
            for name in (sf.name,)
            if name in writable_names and name in hints
        ]
        return cast(
            type[Command],
            msgspec.defstruct(
                f"{model.__name__}UpdateInput",
                field_defs,
                bases=(Command,),
                module=__name__,
                kw_only=True,
                frozen=True,
            ),
        )

    def _make_create(self, create_input: type[Any]) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that creates a new entity via the main repository.

        Args:
            create_input: Derived struct containing only user-writable fields.

        Returns:
            A concrete UseCase subclass named ``AutoCreate<ModelName>``.
        """

        model = self._model

        class AutoCreate(UseCase[model, model]):  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            async def execute(self, cmd: create_input = Input()) -> model:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                return await self.main_repo.create(cmd)  # type: ignore[no-any-return]

        AutoCreate.__name__ = f"AutoCreate{model.__name__}"
        AutoCreate.__qualname__ = f"AutoCreate{model.__name__}"
        AutoCreate.__module__ = __name__
        AutoCreate.__doc__ = f"Create a new {model.__name__}."
        return AutoCreate

    def _make_get(
        self,
        id_type: Any,
        coerce: Callable[[Any], Any],
    ) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that fetches a single entity by id.

        Args:
            coerce: Callable that converts the raw path-param string to the id type.

        Returns:
            A concrete UseCase subclass named ``AutoGet<ModelName>``.
        """

        model = self._model

        class AutoGet(UseCase[model, model]):  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            async def execute(
                self,
                id: id_type,  # pyright: ignore[reportInvalidTypeForm]
                profile: str = "default",
            ) -> model:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                entity = await self.main_repo.get_by_id(coerce(id), profile=profile)
                if entity is None:
                    raise NotFound(model.__name__, id=coerce(id))
                return cast(model, entity)  # type: ignore[valid-type]

        AutoGet.__name__ = f"AutoGet{model.__name__}"
        AutoGet.__qualname__ = f"AutoGet{model.__name__}"
        AutoGet.__module__ = __name__
        AutoGet.__doc__ = f"Get a {model.__name__} by id."
        return AutoGet

    def _make_list(self) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that lists entities via a QuerySpec.

        Returns:
            A concrete UseCase subclass named ``AutoList<ModelName>``.
        """

        model = self._model

        class AutoList(UseCase[model, model]):  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            async def execute(
                self,
                query: QuerySpec,
                profile: str = "default",
            ) -> PageResult[model] | CursorResult[model]:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                repo: Any = self.main_repo
                return await repo.list_with_query(query, profile=profile)  # type: ignore[no-any-return]

        AutoList.__name__ = f"AutoList{model.__name__}"
        AutoList.__qualname__ = f"AutoList{model.__name__}"
        AutoList.__module__ = __name__
        AutoList.__doc__ = f"List {model.__name__} with filtering, sorting and pagination."
        return AutoList

    def _make_update(
        self,
        update_input: type[Any],
        id_type: Any,
        coerce: Callable[[Any], Any],
    ) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that applies a partial update to an entity.

        Args:
            update_input: Derived struct with all fields optional (PATCH semantics).
            coerce: Callable that converts the raw path-param string to the id type.

        Returns:
            A concrete UseCase subclass named ``AutoUpdate<ModelName>``.
        """

        model = self._model

        class AutoUpdate(UseCase[model, model]):  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            async def execute(
                self,
                id: id_type,  # pyright: ignore[reportInvalidTypeForm]
                cmd: update_input = Input(),  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            ) -> model:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                updated = await self.main_repo.update(coerce(id), cmd)
                if updated is None:
                    raise NotFound(model.__name__, id=coerce(id))
                return cast(model, updated)  # type: ignore[valid-type]

        AutoUpdate.__name__ = f"AutoUpdate{model.__name__}"
        AutoUpdate.__qualname__ = f"AutoUpdate{model.__name__}"
        AutoUpdate.__module__ = __name__
        AutoUpdate.__doc__ = f"Partially update an existing {model.__name__}."
        return AutoUpdate

    def _make_delete(
        self,
        id_type: Any,
        coerce: Callable[[Any], Any],
    ) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that deletes an entity by id.

        Args:
            coerce: Callable that converts the raw path-param string to the id type.

        Returns:
            A concrete UseCase subclass named ``AutoDelete<ModelName>``.
        """

        model = self._model

        class AutoDelete(UseCase[model, model]):  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            async def execute(self, id: id_type) -> bool:  # pyright: ignore[reportInvalidTypeForm]
                return await self.main_repo.delete(coerce(id))

        AutoDelete.__name__ = f"AutoDelete{model.__name__}"
        AutoDelete.__qualname__ = f"AutoDelete{model.__name__}"
        AutoDelete.__module__ = __name__
        AutoDelete.__doc__ = f"Delete a {model.__name__} by id."
        return AutoDelete

    def use_cases(self) -> dict[str, Any]:
        """Return cached (or freshly built) UseCase classes for all five operations.

        The returned dict contains the five operation keys (``"create"``, ``"get"``,
        ``"list"``, ``"update"``, ``"delete"``) plus ``"create_input"`` and
        ``"update_input"`` holding the derived write-input structs.

        Returns:
            Mapping of operation name to UseCase class, plus input struct entries.
        """
        model = self._model
        if model in self._use_case_cache:
            return self._use_case_cache[model]
        coerce = self._id_coerce()
        id_type = self._id_annotation()
        create_input = self.create_input()
        update_input = self.update_input()
        result: dict[str, Any] = {
            CrudOp.CREATE: self._make_create(create_input),
            CrudOp.GET: self._make_get(id_type, coerce),
            CrudOp.LIST: self._make_list(),
            CrudOp.UPDATE: self._make_update(update_input, id_type, coerce),
            CrudOp.DELETE: self._make_delete(id_type, coerce),
            "create_input": create_input,
            "update_input": update_input,
        }
        entity = model_entity_key(model)
        for operation in _ALL_OPS:
            use_case_type = cast(type[Any], result[operation])
            set_use_case_key(use_case_type, f"{entity}{KEY_SEPARATOR}{operation}")
        self._use_case_cache[model] = result
        return result

    @staticmethod
    def supported_crud_ops(repository_type: type[Any]) -> frozenset[CrudOp]:
        """Return the CRUD operations *repository_type* declares a capability for.

        Args:
            repository_type: The repository class that will serve the model.

        Returns:
            The operations whose protocol in :data:`CRUD_OP_CAPABILITY` is in
            ``RepositoryCapabilities(repository_type).standard_protocols()``.
        """
        capabilities = RepositoryCapabilities(repository_type).standard_protocols()
        return frozenset(op for op, proto in CRUD_OP_CAPABILITY.items() if proto in capabilities)

    def _supported_ops(self) -> tuple[CrudOp, ...]:
        """Return the CRUD ops to mount for *model* when ``include`` is empty.

        Delegates to :meth:`supported_crud_ops` for the class an explicit
        ``repository_for`` registration names.  Without a registration the model
        is served by the default repository the store backend builds later,
        so every operation is mounted.  A model with a composite primary key gets
        no ``/{id}`` operation, since one path segment cannot carry its key.

        Returns:
            The supported operations in :data:`CRUD_OP_CAPABILITY` order.
        """
        repository_type = RepositoryRegistration.repository_type_for(self._model, default=None)
        supported = (
            frozenset(_ALL_OPS)
            if repository_type is None
            else self.supported_crud_ops(repository_type)
        )
        if self._composite_key():
            supported -= _BY_ID_OPS
        return tuple(op for op in CRUD_OP_CAPABILITY if op in supported)

    def _composite_key(self) -> tuple[str, ...] | None:
        """Return the key columns of *model* when its primary key is composite, else ``None``."""
        try:
            names = ModelDeclaration(self._model).id_attributes()
        except ValueError:
            return None
        return names if len(names) > 1 else None

    @staticmethod
    def crud_op_of(use_case_type: type[Any]) -> CrudOp:
        """Return the CRUD operation a generated use case implements.

        Derived from the use-case key ``<entity>:<operation>`` that
        :meth:`use_cases` sets on every generated class.

        Args:
            use_case_type: A use case class produced by :meth:`routes`.

        Returns:
            The operation the class implements.

        Raises:
            ValueError: When the class was not generated by this module.
        """
        key = get_use_case_key(use_case_type)
        if key is None:
            raise InvalidValue(f"{use_case_type.__qualname__} is not a generated CRUD use case")
        _entity, _separator, operation = key.rpartition(KEY_SEPARATOR)
        try:
            return CrudOp(operation)
        except ValueError as exc:
            raise InvalidValue(
                f"{use_case_type.__qualname__} is not a generated CRUD use case"
            ) from exc

    def routes(
        self,
        include: tuple[str, ...],
    ) -> "tuple[Any, ...]":
        """Return ``RestRoute`` objects for the requested CRUD operations.

        Lazily imports :class:`~loom.rest.model.RestRoute` to avoid circular
        imports at module load time.

        Args:
            include: Subset of operation names to expose.  If empty, the
                supported operations are derived automatically from the
                repository's ``-able`` capability protocols via its MRO.
                An explicit list is honoured as-is.

        Returns:
            Tuple of :class:`~loom.rest.model.RestRoute` instances, one per
            requested operation.

        Raises:
            ValueError: If *include* names a ``/{id}`` operation and the model's
                primary key is composite.
        """
        from loom.rest.model import RestRoute

        model = self._model
        key = self._composite_key()
        by_id = [str(op) for op in include if op in _BY_ID_OPS]
        if key is not None and by_id:
            raise InvalidValue(
                f"{model.__name__} has the composite primary key ({', '.join(key)}); "
                f"the /{{id}} path cannot address one row, so {', '.join(by_id)} "
                "cannot be generated"
            )
        ops = include or self._supported_ops()
        use_cases = self.use_cases()
        return tuple(
            RestRoute(
                use_case=use_cases[op],
                method=_OP_METHOD[op],
                path=_OP_PATH[op],
                status_code=_OP_STATUS.get(op, 200),
            )
            for op in ops
            if op in _OP_METHOD
        )
