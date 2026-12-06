"""Valid test instances of any loom type, built by polyfactory."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import is_dataclass
from typing import Any, Generic, TypeGuard, TypeVar, get_args, get_origin

import msgspec
from polyfactory.factories.base import BaseFactory, BuildContext
from polyfactory.factories.dataclass_factory import DataclassFactory
from polyfactory.factories.msgspec_factory import MsgspecFactory
from polyfactory.field_meta import FieldMeta, Null
from polyfactory.utils.predicates import is_optional

from loom.core.model.introspection import ModelDeclaration
from loom.core.model.redaction import Dsn, RedactedMap, Secret

T = TypeVar("T")

_SEED = 20261120


class SampleFactory(DataclassFactory[T], MsgspecFactory[Any], Generic[T]):
    """Base factory for dataclasses and msgspec Structs, deterministic by seed.

    It is registered as a polyfactory base factory, so ``make(Model)`` and every
    nested field of a loom type build with no declaration. Field rules that fit
    one field belong in the type, as ``Annotated[int, msgspec.Meta(ge=0)]``,
    which polyfactory reads. A rule that does not fit one field (a cross-field
    invariant, a reference to another type) gets a subclass in the area that
    owns the type::

        class BackoffFactory(SampleFactory[Backoff]):
            __set_as_default_factory_for_type__ = True

            first_s = Use(lambda: 1.0)
            max_s = Use(lambda: 30.0)

    Once registered this way, ``make(Backoff)`` and any type nesting a
    ``Backoff`` use it.
    """

    __is_base_factory__ = True
    __random_seed__ = _SEED
    __use_defaults__ = True

    @classmethod
    def is_supported_type(cls, value: Any) -> TypeGuard[type[T]]:
        """Report whether *value* is a dataclass or a msgspec Struct."""
        return is_dataclass(value) or MsgspecFactory.is_supported_type(value)

    @classmethod
    def get_model_fields(cls) -> list[FieldMeta]:
        """Read the fields of the model with the reader that matches its kind."""
        if is_dataclass(cls.__model__):
            return super().get_model_fields()
        return super(DataclassFactory, cls).get_model_fields()

    @classmethod
    def get_provider_map(cls) -> dict[Any, Callable[[], Any]]:
        """Add the loom value types to polyfactory's providers, each built from valid text."""
        return {
            **super().get_provider_map(),
            Dsn: lambda: Dsn(f"https://{cls.__faker__.domain_name()}/{cls.__faker__.word()}"),
            RedactedMap: lambda: RedactedMap(
                {cls.__faker__.word(): cls.__faker__.word() for _ in range(2)}
            ),
        }

    @classmethod
    def get_field_value(
        cls,
        field_meta: FieldMeta,
        field_build_parameters: Any | None = None,
        build_context: BuildContext | None = None,
    ) -> Any:
        """Build a ``Secret[T]`` around a generated ``T``; any other field as polyfactory does.

        An optional of one type the caller passed build parameters for is built
        from them as that type, since polyfactory's union branch drops them for a
        type already being built (``child: Node | None`` on ``Node``). An
        optional of several types keeps polyfactory's choice of member.
        """
        member = cls._sole_optional_member(field_meta)
        if field_build_parameters is not None and member is not None:
            return super().get_field_value(member, field_build_parameters, build_context)
        if get_origin(field_meta.annotation) is not Secret:
            return super().get_field_value(field_meta, field_build_parameters, build_context)
        (revealed,) = get_args(field_meta.annotation)
        inner = FieldMeta.from_type(revealed, name=field_meta.name)
        return Secret(super().get_field_value(inner, field_build_parameters, build_context))

    @staticmethod
    def _sole_optional_member(field_meta: FieldMeta) -> FieldMeta | None:
        """The ``T`` of a ``T | None`` field; ``None`` for any other field."""
        members = field_meta.children or []
        if not is_optional(field_meta.annotation) or len(members) != 1:
            return None
        return members[0]

    @classmethod
    def extract_field_build_parameters(
        cls, field_meta: FieldMeta, build_args: dict[str, Any]
    ) -> Any:
        """Take the mapping the caller passed for a nested field, so the field is built from it.

        A field given build parameters is generated from them even when it has a
        default: its ``FieldMeta`` for this build loses the default. polyfactory
        reads the fields afresh on every build, so the mark never outlives it.
        """
        parameters = super().extract_field_build_parameters(field_meta, build_args)
        if parameters is not None:
            field_meta.default = Null
        return parameters

    @classmethod
    def should_use_default_value(cls, field_meta: FieldMeta) -> bool:
        """Leave a field with a declared default to the model, unless it must be generated.

        A field a factory in the chain declares is generated, since a registered
        factory declares a field to replace a default that is not valid on its
        own. So is a ``BaseModel`` column that awaits a value.
        """
        if cls._declares(field_meta.name) or cls._awaits_a_value(field_meta):
            return False
        return super().should_use_default_value(field_meta)

    @classmethod
    def _awaits_a_value(cls, field_meta: FieldMeta) -> bool:
        """Report whether *field_meta* is a ``BaseModel`` column left ``UNSET`` that nothing fills.

        Loom or the store fills a column with a key fill (autoincrement, derived,
        server default) or an on-update value; any other ``UNSET`` column is a
        value the caller owes, so ``make`` generates it as polyfactory does.
        """
        declaration = ModelDeclaration(cls.__model__)
        if field_meta.default is not msgspec.UNSET or declaration.loom_model is None:
            return False
        column = declaration.column_field(field_meta.name)
        return (
            column is not None
            and column.field.fill_on_create is None
            and column.field.fill_on_update is None
            and column.field.derived is None
        )

    @classmethod
    def _declares(cls, name: str) -> bool:
        """Report whether a factory between this class and ``SampleFactory`` declares *name*."""
        for owner in cls.__mro__:
            if owner is SampleFactory:
                return False
            if name in vars(owner):
                return True
        return False

    @classmethod
    def restart_sequence(cls) -> None:
        """Reseed this factory and every subclass, so the next build starts over."""
        cls.seed_random(_SEED)
        for subclass in cls.__subclasses__():
            subclass.restart_sequence()


def make(model: type[T], /, **fields: Any) -> T:
    """Build a valid instance of *model*.

    A value in *fields* is used as given, except a non-empty mapping for a field
    typed as a dataclass or Struct (or an ``Optional`` of one), or a non-empty
    list of mappings for a list of them, which builds that field from those
    values; for an ``Optional`` of more than one type, polyfactory chooses which
    member the mapping builds. A field the caller leaves out keeps the model's
    declared default (``default`` or ``default_factory``). On a ``BaseModel``, a
    column left ``UNSET`` is generated unless loom or the store fills it
    (autoincrement, derived key, server default, on-update value); polyfactory
    generates it from its type, so a column typed ``X | UnsetType`` may come out
    ``UNSET``. A field declared by a registered ``SampleFactory`` subclass comes
    from it. Every other field is generated from a fixed seed, honouring the
    ``Annotated`` constraints of the type, so the same call builds the same
    values except those drawn up to the current time, which can change as the
    clock advances (a ``date`` across days, a ``datetime`` across seconds), and
    those the model's own ``default_factory`` produces (``uuid4``, say), which
    the constructor calls anew for each instance. A test must pass explicitly
    every value it asserts on, because generated values may change.

    Args:
        model: A dataclass or msgspec Struct.
        **fields: Values for the fields the caller cares about.

    Returns:
        A real instance of *model*.
    """
    SampleFactory.restart_sequence()
    builder: type[BaseFactory[T]] = SampleFactory._get_or_create_factory(model)  # noqa: SLF001
    return builder.build(**fields)
