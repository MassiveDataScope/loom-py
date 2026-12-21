"""The one decoder for configuration.

Every config read passes through :func:`convert_config` and keeps the
``strict`` it has today. :func:`dump_config` masks secrets. Without the encode
hook a dump of a secret, an address or a redacted mapping fails closed.
"""

from __future__ import annotations

import re
from typing import TYPE_CHECKING, Any, Final, TypeVar, cast, get_args, get_origin

import msgspec

from loom.core.config.entry_points import EntryPointGroup
from loom.core.config.errors import SecretFieldError
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.inference import Annotation
from loom.core.model.redaction import (
    MASK,
    Dsn,
    RedactedMap,
    Secret,
    SecretRef,
    mask_structure,
)

if TYPE_CHECKING:
    from loom.core.environment import Environment

T = TypeVar("T")


class _Decoder:
    """Build a ``Secret``, ``Dsn``, ``RedactedMap`` or ``EntryPointGroup`` while decoding config.

    A :class:`~loom.core.model.redaction.SecretRef` stays a reference in a
    ``Secret``, ``Dsn`` or ``object`` field; any other type refuses it. When
    the configuration serves a deployed environment a secret is read only by
    its name: a value written into a ``Secret`` field, or an address written
    with its password into a ``Dsn`` field, is refused. A ``Secret`` or ``Dsn``
    already built passes as it is.

    Args:
        strict: Forwarded to ``msgspec``.
        environment: The environment the configuration serves; ``None`` for
            data no written secret can reach.
    """

    __slots__ = ("_environment", "_strict")

    def __init__(self, strict: bool, environment: Environment | None) -> None:
        self._strict = strict
        self._environment = environment

    def __call__(self, typ: Any, value: Any) -> Any:
        origin = get_origin(typ) or typ
        if typ is object or typ is Any:
            return value
        if isinstance(value, SecretRef):
            return self._reference(typ, origin, value)
        if origin is Secret:
            return self._secret(typ, value)
        if typ is EntryPointGroup:
            return EntryPointGroup.from_declared(value)
        if typ is Dsn or typ is RedactedMap:
            return self._typed(value, typ)
        raise InvalidType(
            f"Decoding objects of type {getattr(typ, '__name__', typ)!r} is unsupported"
        )

    @staticmethod
    def _reference(typ: Any, origin: Any, value: SecretRef) -> Secret[Any] | Dsn:
        if origin is Secret:
            args = get_args(typ)
            return value.typed(args[0] if args else str)
        if typ is Dsn:
            return value.as_dsn()
        raise InvalidType(f"Expected `{getattr(typ, '__name__', typ)}`, got a secret")

    def _secret(self, typ: Any, value: Any) -> Secret[Any]:
        """Decode the inner type and wrap it. A blank string is refused.

        The inner convert names a path of its own. Drop that path so the outer
        convert reports the field that failed, and so the message carries the
        expected type rather than the rejected value.
        """
        args = get_args(typ)
        inner = args[0] if args else str
        if isinstance(value, Secret):
            return value
        if isinstance(value, str) and not value.strip():
            raise InvalidValue("must not be empty")
        self._refuse_written_secret()
        try:
            converted = msgspec.convert(value, type=inner, strict=self._strict, dec_hook=self)
        except msgspec.ValidationError as exc:
            raise InvalidType(str(exc).split(" - at ", 1)[0]) from None
        return Secret(converted)

    def _typed(self, value: Any, target: type[Dsn] | type[RedactedMap]) -> Dsn | RedactedMap:
        """Build ``target`` from a raw value, or return one that already is.

        A string becomes a ``Dsn``. A dict becomes a ``RedactedMap``. msgspec
        calls that dict an ``object`` in the error.
        """
        if isinstance(value, target):
            return cast("Dsn | RedactedMap", value)
        if target is Dsn:
            accepted: type[Any] = str
            expected = "str"
        else:
            accepted = dict
            expected = "object"
        if not isinstance(value, accepted):
            raise InvalidType(f"Expected `{expected}`, got `{type(value).__name__}`")
        built = target(value)
        if isinstance(built, Dsn) and built.carries_secret():
            self._refuse_written_secret()
        return built

    def _refuse_written_secret(self) -> None:
        """Refuse a secret written in the configuration of a deployed environment.

        Raises:
            InvalidValue: In a deployed environment, naming where to declare
                the secret instead; the value is never named.
        """
        if self._environment is not None and self._environment.is_deployed:
            raise InvalidValue(
                "a secret written in the configuration is refused in a deployed environment: "
                "declare secrets.<name> and read ${secrets:<name>}"
            )


def convert_config(
    data: object, target: type[T], *, strict: bool, environment: Environment | None
) -> T:
    """Decode *data* as *target*.

    ``strict`` is the caller's: the loader stays lax and the sections that
    decode strictly stay strict. A secret, an address or a redacted mapping
    is built here. A blank optional address or secret becomes ``None``; a
    blank required one is an error. The error names the path and the expected
    type, never the value.

    Args:
        data: Resolved configuration, already a builtin.
        target: Struct or annotation to build.
        strict: Forwarded to ``msgspec``.
        environment: The environment the configuration serves, as its owner
            resolved it; a deployed one refuses a secret written into a
            ``Secret`` field or an address written with its password. ``None``
            for data no written secret can reach, such as values built in code.

    Returns:
        The decoded value.

    Raises:
        msgspec.ValidationError: When *data* does not match *target*.
        SecretFieldError: When a secret reaches a field that is not
            ``Secret``, ``Dsn``, ``RedactedMap`` or ``Any``/``object``,
            naming its key.
    """
    try:
        return msgspec.convert(
            _blank_optional(data, target),
            type=target,
            strict=strict,
            dec_hook=_Decoder(strict, environment),
        )
    except msgspec.ValidationError as exc:
        _SecretRefs.found_in(data).refuse(exc)
        raise


class _SecretRefs:
    """The secret references of resolved configuration, by the keys that hold them."""

    __slots__ = ("_by_steps",)

    _STEP: Final = re.compile(r"\.([^.\[]+)|\[([^\]]*)\]")

    def __init__(self, by_steps: dict[tuple[str, ...], SecretRef]) -> None:
        self._by_steps = by_steps

    @classmethod
    def found_in(cls, data: object) -> _SecretRefs:
        """Every secret reference of *data*, by the keys and indexes that reach it."""
        found: dict[tuple[str, ...], SecretRef] = {}
        pending: list[tuple[tuple[str, ...], object]] = [((), data)]
        while pending:
            steps, value = pending.pop()
            if isinstance(value, SecretRef):
                found[steps] = value
            elif isinstance(value, dict):
                pending.extend(((*steps, str(key)), item) for key, item in value.items())
            elif isinstance(value, list):
                pending.extend(((*steps, str(index)), item) for index, item in enumerate(value))
        return cls(found)

    def refuse(self, error: msgspec.ValidationError) -> None:
        """Raise :class:`SecretFieldError` when *error* is about a secret reference.

        msgspec names a struct field ``.field``, an index ``[n]`` and a
        mapping entry ``[...]``, which stands for any key.

        Raises:
            SecretFieldError: Naming the secret and its key, relative to the data.
        """
        _message, _separator, written = str(error).rpartition(" - at `$")
        named = [field or entry for field, entry in self._STEP.findall(written.removesuffix("`"))]
        for steps, reference in self._by_steps.items():
            if len(steps) == len(named) and all(
                name in (step, "...") for step, name in zip(steps, named, strict=True)
            ):
                raise SecretFieldError(reference.name, ".".join(steps)) from None


def _blank_optional(data: object, target: Any) -> object:
    """Turn a blank optional address or secret into ``None``.

    A required address still reaches the decoder, which refuses it. Each shape
    copies its container only when a nested value changes.
    """
    if _is_blank_optional(target, data):
        return None
    origin = get_origin(target)
    if Annotation(target).members is not None:
        return _blank_union(data, target)
    if origin in (list, tuple):
        return _blank_sequence(data, target)
    if origin is dict:
        return _blank_mapping(data, target)
    if isinstance(data, dict):
        return _blank_struct(data, target)
    return data


def _blank_union(data: object, target: Any) -> object:
    members = Annotation(target).inner_args or ()
    if not members:
        return data
    return _blank_optional(data, members[0])


def _blank_sequence(data: object, target: Any) -> object:
    args = get_args(target)
    if not isinstance(data, list) or not args:
        return data
    element = args[0]
    items = [_blank_optional(item, element) for item in data]
    if all(new is old for new, old in zip(items, data, strict=True)):
        return data
    return items


def _blank_mapping(data: object, target: Any) -> object:
    args = get_args(target)
    if not isinstance(data, dict) or len(args) != 2:
        return data
    values = {key: _blank_optional(item, args[1]) for key, item in data.items()}
    if all(values[key] is data[key] for key in data):
        return data
    return values


def _blank_struct(data: dict[str, Any], target: object) -> object:
    if not isinstance(target, type) or not issubclass(target, msgspec.Struct):
        return data
    copied = dict(data)
    changed = False
    for field in msgspec.structs.fields(target):
        if field.name not in copied:
            continue
        updated = _blank_optional(copied[field.name], field.type)
        if updated is copied[field.name]:
            continue
        copied[field.name] = updated
        changed = True
    if changed:
        return copied
    return data


def _is_blank_optional(target: Any, data: object) -> bool:
    if not isinstance(data, str) or data.strip():
        return False
    annotation = Annotation(target)
    if not annotation.admits(type(None)):
        return False
    return any(_is_address_or_secret(member) for member in annotation.alternatives)


def _is_address_or_secret(annotation: Any) -> bool:
    origin = get_origin(annotation) or annotation
    return origin is Secret or annotation is Dsn


def dump_config(value: object) -> Any:
    """Return builtins for *value*, with secrets and addresses masked.

    Raises:
        InvalidType: When *value* holds a type this encoder does not know.
    """
    return msgspec.to_builtins(value, enc_hook=_encode)


def _encode(value: Any) -> Any:
    if isinstance(value, Secret):
        return MASK
    if isinstance(value, Dsn):
        return str(value)
    if isinstance(value, RedactedMap):
        return mask_structure(dict(value))
    raise InvalidType(f"Encoding objects of type {type(value).__name__} is unsupported")


__all__ = ["convert_config", "dump_config"]
