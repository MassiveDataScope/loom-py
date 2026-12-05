"""Framework-wide base struct types.

- :class:`StrictStruct`: a contract the application owns; frozen,
  keyword-only, refuses unknown fields.
- :class:`LoomFrozenStruct`: an immutable value that may carry unknown
  fields, such as an external row.
- :class:`LoomStruct`: mutable, no options.

Every one of them shows secret-named entries of its fields as ``***``.
"""

from __future__ import annotations

from collections.abc import Callable
from reprlib import recursive_repr
from typing import Any, ClassVar, dataclass_transform

import msgspec

from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.redaction import Dsn, Secret, ensure_redacted, mask_structure
from loom.core.symbols import qualified_name


class _PostInit:
    """Run the redaction check, then the struct's own ``__post_init__``."""

    __slots__ = ("_post_init",)

    def __init__(self, post_init: Callable[[msgspec.Struct], None]) -> None:
        self._post_init = post_init

    def _run(self, struct: msgspec.Struct) -> None:
        ensure_redacted(struct)
        self._post_init(struct)


class _CheckedPostInit(_PostInit):
    """What msgspec calls, with the instance. ``super()`` binds it first."""

    __slots__ = ()

    def __get__(
        self,
        instance: msgspec.Struct | None,
        owner: type | None = None,
    ) -> _BoundPostInit | _CheckedPostInit:
        if instance is None:
            return self
        return _BoundPostInit(self._post_init, instance)

    def __call__(self, struct: msgspec.Struct) -> None:
        self._run(struct)


class _BoundPostInit(_PostInit):
    """The same check, bound to one instance for ``super()``."""

    __slots__ = ("_instance",)

    def __init__(
        self,
        post_init: Callable[[msgspec.Struct], None],
        instance: msgspec.Struct,
    ) -> None:
        super().__init__(post_init)
        self._instance = instance

    def __call__(self) -> None:
        self._run(self._instance)


class _RedactingStructMeta(msgspec.StructMeta):
    """Keep redaction active through struct inheritance.

    Inherited Loom hooks check the concrete instance before running its
    validator. A foreign hook can shadow them through multiple inheritance.
    """

    def __new__(
        cls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> _RedactingStructMeta:
        user_post_init = namespace.get("__post_init__")
        if user_post_init is not None:
            namespace["__post_init__"] = _CheckedPostInit(user_post_init)
        elif "__post_init__" in namespace or not cls._inherits_loom_hook(bases):
            namespace["__post_init__"] = ensure_redacted
        return super().__new__(cls, name, bases, namespace, **kwargs)

    @staticmethod
    def _inherits_loom_hook(bases: tuple[type, ...]) -> bool:
        """Check whether the first ``__post_init__`` in the C3 merge is a Loom hook.

        Each pending sequence contains the classes it still requires in order.
        Only a head absent from every tail can be next in the MRO. If no head
        qualifies, class creation itself will report the inconsistent hierarchy.
        """
        pending = [base.__mro__ for base in bases]
        if bases:
            pending.append(bases)

        while pending:
            tails = {id(ancestor) for order in pending for ancestor in order[1:]}
            head = next((order[0] for order in pending if id(order[0]) not in tails), None)
            if head is None:
                return False
            if "__post_init__" in vars(head):
                hook = vars(head)["__post_init__"]
                return hook is ensure_redacted or isinstance(hook, _CheckedPostInit)

            pending = [order[1:] if order[0] is head else order for order in pending]
            pending = [order for order in pending if order]
        return False


class _MaskedDisplay:
    """How every Loom struct displays its fields: secret-named entries show as ``***``.

    A base of :class:`LoomStruct` and :class:`LoomFrozenStruct` (and so of
    :class:`StrictStruct`); it holds no state, so it adds no slot.
    """

    __slots__ = ()
    __struct_fields__: ClassVar[tuple[str, ...]]

    @recursive_repr()
    def __repr__(self) -> str:
        """Show every field as msgspec does, with secret-named entries masked as ``***``.

        A struct met again inside its own fields shows as ``...``, as msgspec shows it.
        """
        shown = ", ".join(f"{name}={value!r}" for name, value in self.__rich_repr__())
        return f"{type(self).__name__}({shown})"

    def __rich_repr__(self) -> list[tuple[str, Any]]:
        """Each field's name and displayed value; ``repr`` and rich show the same."""
        return [(name, self._displayed(getattr(self, name))) for name in self.__struct_fields__]

    @staticmethod
    def _displayed(value: Any) -> Any:
        """*value* with secret-named entries of its mappings, lists and tuples as ``***``.

        A :class:`Secret` or :class:`Dsn` keeps its own display.
        """
        if isinstance(value, (Secret, Dsn)):
            return value
        return mask_structure(value)


class LoomStruct(_MaskedDisplay, msgspec.Struct):
    """Base struct for Loom logical data types.

    ``LoomStruct`` is intentionally neutral. Specialised framework types such
    as responses or persistence models define their own serialisation
    behaviour.
    """

    @classmethod
    def loom_message_type(cls) -> str:
        """Return the stable logical message type for this model class."""
        override = getattr(cls, "__loom_message_type__", None)
        if override is not None:
            return str(override)
        return qualified_name(cls)


@dataclass_transform(frozen_default=True, field_specifiers=(msgspec.field,))
class LoomFrozenStruct(_MaskedDisplay, msgspec.Struct, frozen=True, metaclass=_RedactingStructMeta):
    """Base immutable struct for Loom value contracts.

    Use this for objects that cross a process boundary and are open
    contracts: configuration, wire envelopes and other decoded or encoded
    values. An object that only lives in memory, such as a spec, a plan or
    an internal value object, is a frozen slotted dataclass instead.
    A secret, address or redacted-mapping field must already hold that type:
    a frozen struct cannot wrap a plain value after it is built. The check
    runs before the struct's own ``__post_init__``.
    """

    @classmethod
    def loom_message_type(cls) -> str:
        """Return the stable logical message type for this model class."""
        override = getattr(cls, "__loom_message_type__", None)
        if override is not None:
            return str(override)
        return qualified_name(cls)


class _StrictStructMeta(_RedactingStructMeta):
    """Make each subclass keyword-only (msgspec does not inherit ``kw_only``); keep it frozen."""

    def __new__(
        cls,
        name: str,
        bases: tuple[type, ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> _RedactingStructMeta:
        frozen = kwargs.get("frozen", True)
        if not isinstance(frozen, bool):
            raise InvalidType(f"{name}: frozen must be a bool")
        if not frozen:
            raise InvalidValue(f"{name}: a StrictStruct is frozen; frozen=False is not allowed")
        kwargs.setdefault("kw_only", True)
        return super().__new__(cls, name, bases, namespace, **kwargs)


@dataclass_transform(frozen_default=True, kw_only_default=True, field_specifiers=(msgspec.field,))
class StrictStruct(
    LoomFrozenStruct,
    frozen=True,
    forbid_unknown_fields=True,
    metaclass=_StrictStructMeta,
):
    """Base for contracts the application owns: frozen, keyword-only, closed.

    A subclass may pass ``forbid_unknown_fields=False`` or ``kw_only=False``.
    """
