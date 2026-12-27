from contextlib import suppress
from typing import Any, ClassVar

import msgspec
from msgspec import UNSET

from loom.core.errors import InvalidType
from loom.core.model.field import ColumnFieldSpec
from loom.core.model.inference import UNRESOLVED_ANNOTATION_ERRORS, ClassAnnotations
from loom.core.model.introspection import ModelDeclaration, ModelKeys
from loom.core.model.projection import Projection
from loom.core.model.redaction import MASK, Secret
from loom.core.model.relation import Relation
from loom.core.model.struct import LoomStruct

_KEY_FOR = "key_for"
_COLUMN_NAMES = "__loom_column_names__"
_COLUMN_NAMESPACE = "c"
_DERIVES_KEY = "__derives_key__"
_MASKED = Secret(MASK)


class ColumnNames:
    """The column names of one model, read as attributes: ``Order.c.total == "total"``.

    Immutable. Reading a name the model does not declare raises
    ``AttributeError`` naming the model and the field.
    """

    __slots__ = ("_model", "_names")

    def __init__(self, model: Any) -> None:
        """Build the namespace of *model*: its fields, without relations or projections.

        Raises:
            InvalidType: If the model declares a field named ``c``.
        """
        if _COLUMN_NAMESPACE in model.__struct_fields__:
            raise InvalidType(
                f"{model.__name__}.{_COLUMN_NAMESPACE} cannot be a field: "
                "it is the namespace of column names"
            )
        declaration = ModelDeclaration(model)
        loaded_on_demand = declaration.relations.keys() | declaration.projections.keys()
        object.__setattr__(self, "_model", model.__name__)
        object.__setattr__(
            self,
            "_names",
            tuple(field for field in model.__struct_fields__ if field not in loaded_on_demand),
        )

    def __getattr__(self, name: str) -> str:
        if name in self._names:
            return name
        raise AttributeError(f"{self._model} has no column {name!r}; columns: {self._names}")

    def __setattr__(self, name: str, value: Any) -> None:
        raise AttributeError(f"{self._model}.c is read-only")

    def __dir__(self) -> list[str]:
        return list(self._names)


class LoomStructMeta(msgspec.StructMeta):
    """Metaclass that intercepts ``Relation`` and ``Projection`` assignments
    before ``StructMeta`` processes the class body.

    Each intercepted attribute is replaced with ``UNSET`` as its default,
    and the type annotation is widened to ``T | UnsetType`` so that
    ``omit_defaults=True`` strips unloaded fields from serialisation output.
    Column and key declarations are validated once their references resolve.
    """

    def __new__(
        cls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> Any:
        kwargs.setdefault("frozen", True)
        kwargs.setdefault("kw_only", True)
        kwargs.setdefault("omit_defaults", True)
        kwargs.setdefault("rename", "camel")

        columns: dict[str, ColumnFieldSpec] = {}
        relations: dict[str, Relation] = {}
        projections: dict[str, Projection] = {}
        annotations = ClassAnnotations(namespace)
        hints = annotations.hints
        if _KEY_FOR in hints:
            raise InvalidType(
                f"{name}.{_KEY_FOR} cannot be a field: it is the method that derives the key"
            )

        defaults: dict[str, Any] = {}
        for attr_name, value in namespace.items():
            if isinstance(value, ColumnFieldSpec):
                columns[attr_name] = value
                defaults[attr_name] = LoomStructMeta._struct_default(value)
                continue

            if isinstance(value, Relation):
                relations[attr_name] = value
            elif isinstance(value, Projection):
                projections[attr_name] = value
            else:
                continue

            defaults[attr_name] = UNSET
            annotations.admit_unset(attr_name)

        has_local_key_derivation = any(spec.field.derived is not None for spec in columns.values())
        has_inherited_key_derivation = any(getattr(base, _DERIVES_KEY, False) for base in bases)
        own_post_init = namespace.get("__post_init__")
        if has_local_key_derivation or (has_inherited_key_derivation and own_post_init is not None):
            namespace["__post_init__"] = LoomStructMeta._deriving_post_init(
                own_post_init or LoomStructMeta._inherited_post_init(bases)
            )

        namespace.update(defaults)
        namespace["__annotations__"] = hints
        struct_cls: Any = super().__new__(cls, name, bases, namespace, **kwargs)
        struct_cls.__loom_columns__ = columns
        struct_cls.__loom_relations__ = relations
        struct_cls.__loom_projections__ = projections
        setattr(struct_cls, _DERIVES_KEY, has_local_key_derivation or has_inherited_key_derivation)
        struct_cls.__loom_column_names__ = ColumnNames(struct_cls)
        with suppress(NameError):
            ModelDeclaration.column_sources(struct_cls)
            with suppress(LookupError):
                ModelDeclaration(struct_cls).read_business_key()
        return struct_cls

    @property
    def c(cls) -> ColumnNames:
        """The column names of this model, one attribute per column field."""
        names: ColumnNames = getattr(cls, _COLUMN_NAMES)
        return names

    @staticmethod
    def _struct_default(spec: ColumnFieldSpec) -> Any:
        """Return the struct default *spec* declares; a callable one becomes a default factory."""
        default = spec.field.default
        return msgspec.field(default_factory=default) if callable(default) else default

    @staticmethod
    def _deriving_post_init(application_post_init: Any) -> Any:
        """Build a post-init hook that fills derived fields before the application hook."""

        def __post_init__(self: Any) -> None:
            derived = ModelKeys.derived_key(type(self))
            if derived is not None:
                derived.fill_unset(self)
            if application_post_init is not None:
                application_post_init(self)

        return __post_init__

    @staticmethod
    def _inherited_post_init(bases: tuple[type, ...]) -> Any:
        return next((base.__post_init__ for base in bases if hasattr(base, "__post_init__")), None)


class BaseModel(LoomStruct, metaclass=LoomStructMeta):
    """Base for all loom domain models.

    A subclass with its own string ``__tablename__`` represents a table.
    Without one, it is a plain Loom model with fields and metadata.
    Column metadata is optional via ``ColumnField(...)``. ``__store__`` names
    the store holding the model, ``default`` when left out
    (:attr:`loom.core.model.introspection.ModelDeclaration.store`). A model default factory must
    return a value of the declared field type, as Loom trusts its result.
    """

    __tablename__: ClassVar[str]
    __store__: ClassVar[str]

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """Each field's name and displayed value.

        An encrypted column, and a projection that carries one, shows as
        ``***``. When the annotations cannot be resolved, so these are unknown,
        every value does.
        """
        declaration = ModelDeclaration(type(self))
        try:
            hidden = declaration.encrypted_columns.union(declaration.encrypted_projections)
        except UNRESOLVED_ANNOTATION_ERRORS:
            hidden = frozenset(self.__struct_fields__)
        return [
            (name, _MASKED if name in hidden and value not in (None, UNSET) else value)
            for name, value in super().__rich_repr__()
        ]

    @classmethod
    def key_for(cls, row: object) -> str:
        """Return the id the model derives from the business key of *row*.

        *row* is a model instance, any object with the business-key fields as
        attributes (a command, a ``Struct``) or a mapping (an ETL row); the
        model reads only its business-key fields, in the declared order, and
        ignores the rest.

        Raises:
            InvalidType: If the model derives no key.
            BoundaryValidationError: If a business-key field is missing, has
                no value or has no canonical form.
        """
        derived = ModelKeys.derived_key(cls)
        if derived is None:
            raise InvalidType(f"{cls.__name__} derives no key")
        return derived.id_for(row)
