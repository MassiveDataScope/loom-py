"""Core inference of the column type of every annotated field, settled once.

A field declares its column type with ``Annotated`` or ``ColumnField``; otherwise
it is inferred from the annotation, and a field with no type loom can infer comes
back undeclared with its reason. JSON fields carry the shape of what they store.
"""

from __future__ import annotations

import sys
import typing
from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum
from types import UnionType
from typing import (
    Annotated,
    Any,
    ClassVar,
    Final,
    Literal,
    NotRequired,
    Required,
    Union,
    get_args,
    get_origin,
    get_type_hints,
    is_typeddict,
)
from uuid import UUID

import msgspec
from typing_extensions import ReadOnly

from loom.core.model.class_store import stored_on_class
from loom.core.model.field import ColumnFieldSpec, Field
from loom.core.model.types import (
    JSON,
    BigInteger,
    Boolean,
    Bytes,
    ColumnKind,
    ColumnType,
    Date,
    DateTime,
    Float,
    JsonMarker,
    String,
    Text,
    Time,
    Uuid,
)

if sys.version_info >= (3, 14):
    import annotationlib


class ClassAnnotations:
    """Read and resolve annotations before a struct metaclass consumes the namespace."""

    def __init__(self, namespace: dict[str, Any]) -> None:
        self.hints: dict[str, Any] = namespace.get("__annotations__", {})
        if "__annotations__" not in namespace and sys.version_info >= (3, 14):
            annotate = annotationlib.get_annotate_from_class_namespace(namespace)
            if annotate is not None:
                namespace.pop("__annotate__", None)
                namespace.pop("__annotate_func__", None)
                try:
                    self.hints = annotationlib.call_annotate_function(
                        annotate, annotationlib.Format.VALUE
                    )
                except UNRESOLVED_ANNOTATION_ERRORS:
                    self.hints = annotationlib.call_annotate_function(
                        annotate, annotationlib.Format.STRING
                    )

        module = sys.modules.get(namespace.get("__module__", ""))
        self._scope = {"typing": typing, **(vars(module) if module else {}), **namespace}

    def resolve(self, annotation: Any) -> Any:
        """Resolve class annotations, including nested forward references."""
        holder = type("_AnnotationHolder", (), {"__annotations__": {"annotation": annotation}})
        return get_type_hints(
            holder, globalns=self._scope, localns=self._scope, include_extras=True
        )["annotation"]

    def admit_unset(self, name: str) -> None:
        """Widen the annotation of *name* to ``T | UnsetType``, when the class annotates it."""
        if name not in self.hints:
            return
        hint = self.hints[name]
        resolved = self.resolve(hint) if isinstance(hint, str) else hint
        self.hints[name] = resolved | msgspec.UnsetType


def resolve_type_hints(obj: Any, *, include_extras: bool = False) -> dict[str, Any]:
    """Return the resolved annotations of *obj*, or ``{}`` when they cannot be resolved.

    An annotation naming a class that is not importable from the defining
    module — a forward reference to a model declared elsewhere, for instance —
    is not fatal for callers that read annotations as one source of evidence
    among several. They treat a missing hint as "unknown" and fall back to
    other signals, so an empty mapping is the useful answer here.

    Args:
        obj: Class, function, or module whose annotations should be resolved.
        include_extras: Keep ``Annotated[T, ...]`` metadata instead of stripping it.

    Returns:
        Mapping of attribute name to resolved annotation, empty when unresolvable.
    """
    try:
        return get_type_hints(obj, include_extras=include_extras)
    except Exception:
        return {}


@dataclass(frozen=True, slots=True)
class Opaque:
    """JSON whose inner structure is not described."""


@dataclass(frozen=True, slots=True)
class StructShape:
    """JSON that is an object with these fields."""

    fields: tuple[ResolvedField, ...]


@dataclass(frozen=True, slots=True)
class ListShape:
    """JSON that is a list of items of one resolved type."""

    item: ResolvedField


JsonShape = Opaque | StructShape | ListShape


@dataclass(frozen=True, slots=True)
class ResolvedField:
    """The column type of one field, settled once from its annotation.

    ``column_type`` is ``None`` when the field is undeclared; its ``reason`` says
    what is missing. ``shape`` describes the JSON stored in a
    ``JSON`` column and is ``None`` for any other column. ``nullable`` is
    whether the annotation admits ``None``; the field's own constraints are
    merged by the caller.
    """

    name: str
    encode_name: str
    column_type: ColumnType | None
    nullable: bool
    reason: str | None = None
    shape: JsonShape | None = None

    @property
    def is_undeclared(self) -> bool:
        """Whether no column type could be settled and the field needs a declaration."""
        return self.column_type is None

    @property
    def stores_json_text(self) -> bool:
        """Whether the field is JSON whose structure is not described, so it is kept as text."""
        return isinstance(self.shape, Opaque)


@dataclass(frozen=True, slots=True)
class FieldDeclaration:
    """What a field declares before any inference: its column type, if any, and its ``Field``."""

    column_type: ColumnType | None
    field: Field
    derives_in_annotation: bool = False


@dataclass(frozen=True, slots=True)
class FieldSource:
    """One annotated field of a class, as its reader found it."""

    name: str
    encode_name: str
    annotation: Any
    default: Any
    default_factory: Any = msgspec.NODEFAULT

    def declaration(self, declared: ColumnFieldSpec | None = None) -> FieldDeclaration:
        """The column type and ``Field`` this field declares, before any inference.

        A ``ColumnField`` supplies the ``Field``, and its column type wins over the
        one in ``Annotated``; without one, ``Annotated`` supplies both.
        ``derives_in_annotation`` tells whether any ``Field`` in ``Annotated``
        declares ``derived=``, whichever ``Field`` wins.
        """
        column_type: ColumnType | None = None
        field = Field()
        derives_in_annotation = False
        for entry in Annotation(self.annotation).column_base.metadata:
            if isinstance(entry, ColumnType):
                column_type = entry
            elif isinstance(entry, Field):
                field = entry
                derives_in_annotation = derives_in_annotation or entry.derived is not None
        if declared is None:
            return FieldDeclaration(column_type, field, derives_in_annotation)
        return FieldDeclaration(
            declared.column_type or column_type, declared.field, derives_in_annotation
        )


@dataclass(frozen=True, slots=True)
class ColumnBase:
    """An annotation stripped of its ``Optional``, ``Annotated`` and qualifier layers.

    ``metadata`` holds what its ``Annotated`` layers carried.
    """

    annotation: Any
    metadata: tuple[Any, ...]

    @property
    def is_json_text(self) -> bool:
        """Whether its metadata marks it as JSON kept as text."""
        return any(isinstance(entry, JsonMarker) for entry in self.metadata)

    @property
    def column_type(self) -> ColumnType | _Undeclared:
        """The column type this annotation infers, else why it has none."""
        if self.is_json_text:
            return Text
        union = Annotation(self.annotation).union_column_type
        if union is not None:
            return union
        form = get_origin(self.annotation) or self.annotation
        undeclared = next((reason for known, reason in _UNDECLARED_FORMS if form is known), None)
        return undeclared or AnnotatedClass(form).column_type


@dataclass(frozen=True, slots=True)
class Annotation:
    """One type annotation, asked what it admits and what it stands for."""

    hint: Any

    @property
    def members(self) -> tuple[Any, ...] | None:
        """The members of a Union, normalising ``X | Y`` and ``Union[X, Y]``, else ``None``."""
        if isinstance(self.hint, UnionType):
            return self.hint.__args__
        if getattr(self.hint, "__origin__", None) is Union:
            return getattr(self.hint, "__args__", ())
        return None

    @property
    def alternatives(self) -> tuple[Any, ...]:
        """The members of a Union, or the hint alone when it is not one."""
        members = self.members
        return (self.hint,) if members is None else members

    def admits(self, member: Any) -> bool:
        """Whether the annotation is *member*, or accepts it through a Union member.

        It looks through ``Annotated``, qualifiers and unions, not inside other generics, so
        ``list[int | None]`` admits neither ``int`` nor ``None``. A ``Literal`` admits
        ``NoneType`` when ``None`` is one of its values.
        """
        inner = self.inner_layer
        if inner is not None:
            return Annotation(inner).admits(member)
        if get_origin(self.hint) is Literal:
            return member is type(None) and None in get_args(self.hint)
        members = self.members
        if members is None:
            return self.hint is member
        return any(Annotation(candidate).admits(member) for candidate in members)

    def mentions(self, predicate: Callable[[Any], bool]) -> bool:
        """Whether *predicate* holds for the hint or any type argument, at any depth."""
        return predicate(self.hint) or any(
            Annotation(argument).mentions(predicate) for argument in get_args(self.hint)
        )

    def without(self, absent: Any) -> Any:
        """The hint with *absent* dropped from its Union; ``Any`` when nothing else remains.

        The hint comes back unchanged when it is not a Union, unless it is *absent* itself.
        A Union is rebuilt from the members left, retaining Annotated metadata.
        """
        if get_origin(self.hint) is Annotated:
            inner, *metadata = get_args(self.hint)
            return Annotated[Annotation(inner).without(absent), *metadata]
        if self.hint is absent:
            return Any
        members = self.members
        if members is None:
            return self.hint
        kept = [member for member in members if member is not absent]
        return Union[tuple(kept)] if kept else Any  # noqa: UP007

    @property
    def inner_args(self) -> tuple[Any, ...] | None:
        """The non-``None``, non-``UnsetType`` members of a Union; ``None`` if not one."""
        members = self.members
        if members is None:
            return None
        return tuple(a for a in members if a is not type(None) and a is not msgspec.UnsetType)

    @property
    def without_optional(self) -> Any:
        """The single type of a union once ``None`` and ``UnsetType`` are dropped, else the hint."""
        args = self.inner_args
        if args is not None and len(args) == 1:
            return args[0]
        return self.hint

    @property
    def union_column_type(self) -> ColumnType | _Undeclared | None:
        """The column type of a union: ``JSON`` when every member infers it, else undeclared.

        ``None`` and ``UnsetType`` members are ignored; ``None`` when it is not a union.
        """
        members = self.inner_args
        if members is None:
            return None
        found = {Annotation(member).column_base.column_type for member in members}
        if found == {JSON}:
            return JSON
        return _Undeclared("a union of types that are not all JSON")

    @property
    def inner_layer(self) -> Any:
        """The annotation inside one ``Annotated`` or qualifier layer, else ``None``."""
        origin = get_origin(self.hint)
        if origin is Annotated or origin in _QUALIFIERS:
            return get_args(self.hint)[0]
        return None

    @property
    def admits_none(self) -> bool:
        """Whether the annotation accepts ``None``."""
        return self.admits(type(None))

    @property
    def column_base(self) -> ColumnBase:
        """Strip ``Optional``, ``Annotated`` and qualifier layers, in any order.

        The qualifiers are ``Required``, ``NotRequired``, ``ReadOnly`` and ``Final``.
        """
        layer = self
        metadata: tuple[Any, ...] = ()
        while True:
            layer = Annotation(layer.without_optional)
            inner = layer.inner_layer
            if inner is None:
                return ColumnBase(layer.hint, metadata)
            if get_origin(layer.hint) is Annotated:
                metadata += layer.hint.__metadata__
            layer = Annotation(inner)

    @property
    def origin_type(self) -> type[Any]:
        """The class the stripped annotation stands for, ``object`` when it is not one.

        A generic stands for its origin, so ``list[int]`` stands for ``list``.
        """
        base = Annotation(self.column_base.annotation)
        if base.members is not None:
            return object
        candidate = get_origin(base.hint) or base.hint
        return candidate if isinstance(candidate, type) else object

    @property
    def resolved(self) -> ResolvedField:
        """The column type of this bare annotation, as a field named ``value``.

        Like :meth:`AnnotatedClass.resolve`, it never raises on an annotation it cannot map.
        """
        source = FieldSource("value", "value", self.hint, msgspec.NODEFAULT)
        return _Resolver(frozenset()).resolve(source)

    @staticmethod
    def _first_union_match(
        members: tuple[Any, ...], resolve: Callable[[Annotation], type | None]
    ) -> type | None:
        """Return the first non-``None`` result of *resolve* over *members*.

        Args:
            members: Union members, as returned by :attr:`Annotation.inner_args`.
            resolve: Walker applied to each member.

        Returns:
            The first resolved class, or ``None`` when no member resolves.
        """
        for member in members:
            result = resolve(Annotation(member))
            if result is not None:
                return result
        return None

    def model_type(self) -> type | None:
        """Unwrap list, Union and ``UnsetType`` layers down to the concrete class.

        ``list[Note]``, ``Note | UnsetType`` and ``list[Note] | None`` all resolve
        to ``Note``. An annotation whose innermost element is not a class, such as
        ``list[dict[str, Any]]``, resolves to ``None``.

        Returns:
            The wrapped class, or ``None`` when the annotation wraps no class.
        """
        union_args = self.inner_args
        if union_args is not None:
            return self._first_union_match(union_args, Annotation.model_type)

        origin = getattr(self.hint, "__origin__", None)
        args: tuple[Any, ...] = getattr(self.hint, "__args__", ())

        if origin is list and len(args) == 1:
            return Annotation(args[0]).model_type()

        return self.hint if isinstance(self.hint, type) else None

    def list_element_type(self) -> type | None:
        """Return ``T`` for a ``list[T]`` annotation, or ``None`` when there is no list.

        Unlike :meth:`model_type` a list layer is required, so a bare
        ``Note`` yields ``None``. The union arms produced when ``LoomStructMeta``
        widens a relation field to ``list[T] | UnsetType`` are unwrapped first.

        Returns:
            The list element class, or ``None`` when absent or not a class.
        """
        union_args = self.inner_args
        if union_args is not None:
            return self._first_union_match(union_args, Annotation.list_element_type)

        if get_origin(self.hint) is list:
            args = get_args(self.hint)
            if args and isinstance(args[0], type):
                return args[0]
        return None

    def generic_type_arg(self, origin: Any) -> type | None:
        """Return the single class argument of ``origin[X]``, such as ``X`` in ``RepoFor[X]``.

        Args:
            origin: The generic origin the annotation is expected to parametrise.

        Returns:
            The class argument, or ``None`` when the origin differs, the annotation
            is not generic, or its argument is not a single class.
        """
        if get_origin(self.hint) is not origin:
            return None
        args = get_args(self.hint)
        if len(args) != 1 or not isinstance(args[0], type):
            return None
        return args[0]


UNRESOLVED_ANNOTATION_ERRORS: Final = (NameError, AttributeError, TypeError, SyntaxError)
"""What resolving the annotations of a class raises when one cannot be resolved."""


@dataclass(frozen=True, slots=True)
class AnnotatedClass:
    """A class whose annotated fields are columns or JSON members."""

    target: Any

    @staticmethod
    @stored_on_class("__loom_fields__")
    def _read(target: type) -> tuple[FieldSource, ...]:
        """The annotated fields of *target*, read once per class.

        A msgspec struct reads ``msgspec.structs.fields``, which keeps ``Annotated``
        and ``encode_name``; any other annotated class reads its type hints without
        ``ClassVar``, and its encode name is its name.
        """
        if issubclass(target, msgspec.Struct):
            return tuple(
                FieldSource(
                    info.name, info.encode_name, info.type, info.default, info.default_factory
                )
                for info in msgspec.structs.fields(target)
            )
        hints = get_type_hints(target, include_extras=True)
        return tuple(
            FieldSource(name, name, annotation, msgspec.NODEFAULT)
            for name, annotation in hints.items()
            if annotation is not ClassVar and get_origin(annotation) is not ClassVar
        )

    @property
    def fields(self) -> tuple[FieldSource, ...]:
        """The annotated fields; an annotation naming something unimportable raises."""
        return self._read(self.target)

    @property
    def is_readable(self) -> bool:
        """Whether its annotations could be read, so its fields can be listed."""
        try:
            self._read(self.target)
        except (NameError, TypeError):
            return False
        return True

    @property
    def is_record(self) -> bool:
        """Whether it is a class with at least one readable annotated field."""
        return isinstance(self.target, type) and self.is_readable and bool(self.fields)

    @property
    def column_type(self) -> ColumnType | _Undeclared:
        """The column type a field annotated with this class infers, else why it has none."""
        if not isinstance(self.target, type):
            return _Undeclared(f"the annotation {self.target!r}")
        rule = self._scalar_rule
        if rule is not None:
            return rule
        if issubclass(self.target, _CONTAINERS) or self.is_record or is_typeddict(self.target):
            return JSON
        if not self.is_readable:
            return _Undeclared(
                f"{self.target.__name__}, a class whose annotations could not be resolved"
            )
        return _Undeclared(f"{self.target.__name__}, a class that is not a record")

    @property
    def _scalar_rule(self) -> ColumnType | _Undeclared | None:
        if not issubclass(self.target, Enum):
            return _SCALAR_COLUMN_TYPES.get(self.target)
        return next(
            (
                _SCALAR_COLUMN_TYPES[mixin]
                for mixin in self.target.__mro__
                if mixin in _SCALAR_COLUMN_TYPES
            ),
            None,
        )

    def resolve(
        self,
        declared: Mapping[str, ColumnFieldSpec] | None = None,
        *,
        exclude: Collection[str] = (),
    ) -> tuple[ResolvedField, ...]:
        """Resolve the column type of every annotated field, in declaration order.

        Declared markers win over inference. It never raises on an annotation it
        cannot map: the field comes back undeclared with its reason. Only an
        annotation naming something that cannot be imported fails, as it does for
        ``typing.get_type_hints``.

        Args:
            declared: ``ColumnField`` declarations by field name.
            exclude: Field names that are not columns, such as relations.
        """
        declared = declared or {}
        return tuple(
            self.resolve_field(source, source.declaration(declared.get(source.name)))
            for source in self.fields
            if source.name not in exclude
        )

    def resolve_field(self, source: FieldSource, declaration: FieldDeclaration) -> ResolvedField:
        """The column type of *source*, one of these fields, under its *declaration*."""
        return _Resolver(frozenset({self.target})).resolve(source, declaration)

    def type_hints(self, *, include_extras: bool = False) -> dict[str, Any]:
        """Resolve the class annotations, returning an empty mapping when resolution fails."""
        return resolve_type_hints(self.target, include_extras=include_extras)


@dataclass(frozen=True, slots=True)
class _Undeclared:
    reason: str


_SCALAR_COLUMN_TYPES: Final[Mapping[type, ColumnType | _Undeclared]] = {
    int: BigInteger,
    float: Float,
    bool: Boolean,
    bytes: Bytes,
    bytearray: Bytes,
    str: String(),
    datetime: DateTime(tz=True),
    date: Date,
    time: Time,
    UUID: Uuid,
    Decimal: _Undeclared("a Decimal"),
    timedelta: _Undeclared("a timedelta"),
    Enum: _Undeclared("a plain Enum"),
}

_UNDECLARED_FORMS: Final[tuple[tuple[Any, _Undeclared], ...]] = (
    (Any, _Undeclared("Any")),
    (Literal, _Undeclared("a Literal")),
)

_QUALIFIERS: Final = (Required, NotRequired, ReadOnly, Final)

_CONTAINERS: Final = (list, tuple, set, frozenset, dict)


@dataclass(frozen=True, slots=True)
class _Resolver:
    """Resolves fields below the classes already being expanded in ``path``.

    A class met again on its own path is a recursion and resolves to
    :class:`Opaque` instead of expanding without end.
    """

    path: frozenset[type]

    def resolve(
        self, source: FieldSource, declaration: FieldDeclaration | None = None
    ) -> ResolvedField:
        """The column type of *source* under *declaration*, by default its own."""
        if declaration is None:
            declaration = source.declaration()
        column_base = Annotation(source.annotation).column_base
        base = column_base.annotation
        if declaration.column_type is not None:
            return self._resolved_field(source, base, declaration.column_type)
        found = column_base.column_type
        if isinstance(found, _Undeclared):
            return self._resolved_field(source, base, None, found.reason)
        if declaration.field.length is not None and found == String():
            found = String(declaration.field.length)
        return self._resolved_field(source, base, found)

    def _resolved_field(
        self,
        source: FieldSource,
        base: Any,
        column_type: ColumnType | None,
        reason: str | None = None,
    ) -> ResolvedField:
        return ResolvedField(
            name=source.name,
            encode_name=source.encode_name,
            column_type=column_type,
            nullable=Annotation(source.annotation).admits_none,
            reason=reason,
            shape=None if column_type is None else self._shape(column_type, base),
        )

    def _shape(self, column_type: ColumnType, base: Any) -> JsonShape | None:
        if column_type.kind is ColumnKind.POSTGRES_ARRAY:
            return ListShape(ResolvedField("item", "item", column_type.args[0], nullable=True))
        if column_type.portable() != JSON:
            return None
        return self._annotation_shape(base)

    def _annotation_shape(self, base: Any) -> JsonShape:
        if Annotation(base).inner_args is not None:
            return Opaque()
        origin = get_origin(base)
        if origin is list and get_args(base):
            item = FieldSource("item", "item", get_args(base)[0], msgspec.NODEFAULT)
            return ListShape(self.resolve(item))
        if AnnotatedClass(base).is_record and base not in self.path:
            below = _Resolver(self.path | {base})
            return StructShape(
                tuple(below.resolve(source) for source in AnnotatedClass(base).fields)
            )
        return Opaque()
