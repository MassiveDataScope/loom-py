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

import functools
from collections.abc import Awaitable, Callable, Mapping
from types import MappingProxyType
from typing import Any, ClassVar, cast, get_type_hints

import msgspec

from loom.core.command import Command
from loom.core.errors import BoundaryValidationError, InvalidValue, NotFound
from loom.core.model.introspection import ModelDeclaration
from loom.core.stores.repository.capabilities import (
    Creatable,
    Deletable,
    Listable,
    Readable,
    Updatable,
)
from loom.core.stores.repository.query import CursorResult, PageResult, QuerySpec
from loom.core.stores.repository.record import WriteSchema
from loom.core.use_case.constants import KEY_SEPARATOR, CrudOp
from loom.core.use_case.keys import set_use_case_key
from loom.core.use_case.markers import Input
from loom.core.use_case.use_case import UseCase

__all__ = ["GeneratedCrud"]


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

_CRUD_OP_CAPABILITY: dict[CrudOp, type] = {
    CrudOp.CREATE: Creatable,
    CrudOp.GET: Readable,
    CrudOp.LIST: Listable,
    CrudOp.UPDATE: Updatable,
    CrudOp.DELETE: Deletable,
}
"""Repository capability protocol each CRUD operation needs."""


class GeneratedCrud:
    """The commands, use cases and routes generated from one model declaration."""

    _use_case_cache: ClassVar[dict[type[Any], Mapping[str, Any]]] = {}

    def __init__(self, model: type[Any]) -> None:
        self._model = model

    @functools.cached_property
    def _type_hints(self) -> dict[str, Any]:
        """The model's resolved annotations, read once for every generated piece."""
        return get_type_hints(self._model)

    def _id_coerce(self) -> Callable[[Any], Any]:
        """Return ``int`` coercer when model declares ``id: int``, else identity."""
        return int if self._type_hints.get("id") is int else (lambda x: x)

    def _id_annotation(self) -> Any:
        """Return the declared ``id`` annotation for path-parameter typing."""
        annotation = self._type_hints.get("id", str)
        return annotation if annotation is not Any else str

    def create_input(self) -> type[Command]:
        """Derive a ``{ModelName}CreateInput`` command with only user-writable fields.

        Caller-assigned keys are included. Derived values and every column the store
        fills on creation are excluded.

        Returns:
            A ``Command`` subclass named ``{ModelName}CreateInput``.
        """
        model = self._model
        schema = WriteSchema.of(model)
        writable_names = schema.create_input_names
        hints = self._type_hints
        field_defs: list[tuple[str, Any, Any]] = []
        for field in msgspec.structs.fields(model):
            name = field.name
            if name not in writable_names or name not in hints:
                continue
            default = field.default
            if field.default_factory is not msgspec.NODEFAULT:
                default = msgspec.field(default_factory=field.default_factory)
            annotation = hints[name]
            if default is msgspec.UNSET:
                if name in schema.required and name not in schema.creation_fills:
                    default = msgspec.NODEFAULT
                else:
                    annotation |= msgspec.UnsetType
            field_defs.append((name, annotation, default))
        return Command.define(f"{model.__name__}CreateInput", field_defs, module=__name__)

    def update_input(self) -> type[Command]:
        """Derive a ``{ModelName}UpdateInput`` command with all writable fields optional.

        Every included field has its type widened to ``T | UnsetType`` and its default
        set to ``msgspec.UNSET``, giving PATCH semantics: fields absent from the
        request body remain ``UNSET`` and are not written to the database. The key and
        every column the store fills on creation are excluded.

        Returns:
            A ``Command`` subclass named ``{ModelName}UpdateInput``.
        """
        model = self._model
        schema = WriteSchema.of(model)
        hints = get_type_hints(schema.patch_type)
        field_defs = [
            (field.name, hints[field.name], field.default)
            for field in msgspec.structs.fields(schema.patch_type)
            if field.name not in schema.primary_key.names
            and field.name not in schema.creation_fills
        ]
        return Command.define(f"{model.__name__}UpdateInput", field_defs, module=__name__)

    @staticmethod
    async def _write_response(write: Awaitable[Any]) -> Any:
        """Expose a repository's rejected write as invalid REST input."""
        try:
            return await write
        except InvalidValue as exc:
            raise BoundaryValidationError(str(exc)) from exc

    def _make_create(self, create_input: type[Any]) -> type[UseCase[Any, Any]]:
        """Generate a UseCase that creates a new entity via the main repository.

        Args:
            create_input: Derived struct containing only user-writable fields.

        Returns:
            A concrete UseCase subclass named ``AutoCreate<ModelName>``.
        """

        model = self._model

        class AutoCreate(
            UseCase[model, model, _CRUD_OP_CAPABILITY[CrudOp.CREATE][model]]  # type: ignore[valid-type,misc]  # ty: ignore[invalid-type-form]
        ):
            async def execute(self, cmd: create_input = Input()) -> model:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                return await GeneratedCrud._write_response(self.main_repo.create(cmd))  # type: ignore[no-any-return]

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

        class AutoGet(
            UseCase[model, model, _CRUD_OP_CAPABILITY[CrudOp.GET][model]]  # type: ignore[valid-type,misc]  # ty: ignore[invalid-type-form]
        ):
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

        class AutoList(
            UseCase[model, model, _CRUD_OP_CAPABILITY[CrudOp.LIST][model]]  # type: ignore[valid-type,misc]  # ty: ignore[invalid-type-form]
        ):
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

        class AutoUpdate(
            UseCase[model, model, _CRUD_OP_CAPABILITY[CrudOp.UPDATE][model]]  # type: ignore[valid-type,misc]  # ty: ignore[invalid-type-form]
        ):
            async def execute(
                self,
                id: id_type,  # pyright: ignore[reportInvalidTypeForm]
                cmd: update_input = Input(),  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
            ) -> model:  # type: ignore[valid-type]  # ty: ignore[invalid-type-form]
                updated = await GeneratedCrud._write_response(
                    self.main_repo.update(coerce(id), cmd)
                )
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

        class AutoDelete(
            UseCase[model, model, _CRUD_OP_CAPABILITY[CrudOp.DELETE][model]]  # type: ignore[valid-type,misc]  # ty: ignore[invalid-type-form]
        ):
            async def execute(self, id: id_type) -> bool:  # pyright: ignore[reportInvalidTypeForm]
                return await self.main_repo.delete(coerce(id))  # type: ignore[no-any-return]

        AutoDelete.__name__ = f"AutoDelete{model.__name__}"
        AutoDelete.__qualname__ = f"AutoDelete{model.__name__}"
        AutoDelete.__module__ = __name__
        AutoDelete.__doc__ = f"Delete a {model.__name__} by id."
        return AutoDelete

    def use_cases(self) -> Mapping[str, Any]:
        """Return cached (or freshly built) UseCase classes for all five operations.

        The read-only mapping contains the five operation keys (``"create"``, ``"get"``,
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
        entity = ModelDeclaration(model).entity_key
        for operation in _ALL_OPS:
            use_case_type = cast(type[Any], result[operation])
            set_use_case_key(use_case_type, f"{entity}{KEY_SEPARATOR}{operation}")
        return self._use_case_cache.setdefault(model, MappingProxyType(result))

    def _composite_key(self) -> tuple[str, ...] | None:
        """Return the key columns of *model* when its primary key is composite, else ``None``."""
        try:
            names = ModelDeclaration(self._model).id_attributes
        except ValueError:
            return None
        return names if len(names) > 1 else None

    def operations(self, include: tuple[str, ...]) -> tuple[CrudOp, ...]:
        """The operations generated for *include*, in its order.

        Args:
            include: Operation names to generate; unknown names are left out.
                If empty, every operation the model's primary key can address.

        Raises:
            InvalidValue: If *include* names a ``/{id}`` operation and the model's
                primary key is composite.
        """
        key = self._composite_key()
        by_id = [str(op) for op in include if op in _BY_ID_OPS]
        if key is not None and by_id:
            raise InvalidValue(
                f"{self._model.__name__} has the composite primary key ({', '.join(key)}); "
                f"the /{{id}} path cannot address one row, so {', '.join(by_id)} "
                "cannot be generated"
            )
        if not include:
            return tuple(op for op in _ALL_OPS if key is None or op not in _BY_ID_OPS)
        return tuple(CrudOp(op) for op in include if op in _OP_METHOD)

    def routes(
        self,
        include: tuple[str, ...],
        public: tuple[str, ...] = (),
    ) -> "tuple[Any, ...]":
        """Return ``RestRoute`` objects for the operations generated for *include*.

        Lazily imports :class:`~loom.rest.model.RestRoute` to avoid circular
        imports at module load time.

        Args:
            include: As :meth:`operations`.
            public: Operations whose routes are served without credentials;
                each generated route carries ``public`` accordingly.
                :meth:`~loom.rest.model.RestInterface.declared_routes` refuses
                a name that is not generated.

        Returns:
            Tuple of :class:`~loom.rest.model.RestRoute` instances, one per
            generated operation.

        Raises:
            InvalidValue: As :meth:`operations`.
        """
        from loom.rest.model import RestRoute

        use_cases = self.use_cases()
        return tuple(
            RestRoute(
                use_case=use_cases[op],
                method=_OP_METHOD[op],
                path=_OP_PATH[op],
                status_code=_OP_STATUS.get(op, 200),
                public=op in public,
            )
            for op in self.operations(include)
        )
