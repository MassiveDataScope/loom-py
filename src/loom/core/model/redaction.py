"""Values that stay out of logs, reprs and dumps until a driver is built.

:class:`Secret`, :class:`Dsn` and :class:`RedactedMap` are not strings. ``repr``,
``str`` and ``format`` hide the secret; the driver reads it with :meth:`reveal`.
A mapping or a sequence revealed that way is a copy.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Iterator, Mapping, Sequence
from functools import cache
from itertools import islice
from typing import Any, Generic, NoReturn, Protocol, TypeVar, get_origin

import msgspec

from loom.core.errors import InvalidType, InvalidValue, SecretNotGranted
from loom.core.model.inference import Annotation

T = TypeVar("T")

MASK = "***"
_SECRET_TOKENS = frozenset({"password", "passwd", "pwd", "secret", "token", "apikey", "credential"})
_EXACT_NAMES = frozenset({"webhook_url", "authorization", "cookie", "authmechanismproperties"})
_KEY_EXCEPTIONS = frozenset({"primary_key", "foreign_key", "partition_key", "sort_key"})
_CAMEL_BOUNDARY = re.compile(r"(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")


class Secret(Generic[T]):
    """A credential. Display is always ``***``; the value comes from :meth:`reveal`.

    Args:
        value: The credential. A blank string is refused.

    Raises:
        InvalidValue: When *value* is a blank string. The message does not include it.
    """

    __slots__ = ("_value",)

    def __init__(self, value: T) -> None:
        if isinstance(value, str) and not value.strip():
            raise InvalidValue("must not be empty")
        self._value = value

    def reveal(self) -> T:
        """Return the credential. A mapping or a sequence is a copy."""
        value = self._value
        if isinstance(value, (dict, list)):
            return copy.deepcopy(value)
        return value

    def __repr__(self) -> str:
        return MASK

    def __str__(self) -> str:
        return MASK

    def __format__(self, format_spec: str) -> str:
        return MASK

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Secret):
            return bool(self._value == other._value)
        return bool(self._value == other)

    def __hash__(self) -> int:
        return hash(self._value)


class Dsn:
    """A connection or service address.

    ``repr``, ``str`` and ``format`` keep the scheme, user, host, port, path
    and ordinary query parameters, and replace the password and secret query
    values with ``***``. An address with no secret is shown whole. The text
    the driver dials comes from :meth:`reveal`.

    Args:
        value: The address as written.

    Raises:
        InvalidType: When *value* is not text.
        InvalidValue: When the address carries an empty password. The message
            does not include the address.
    """

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        if not isinstance(value, str):
            raise InvalidType("Expected `str`")
        _reject_empty_password(value)
        self._value = value

    def reveal(self) -> str:
        """Return the address as written, password included."""
        return self._value

    @staticmethod
    def from_section(value: object) -> Dsn | None:
        """The address a resolved configuration section holds, or ``None`` when it holds none.

        - A ``${secrets:<name>}`` reference stays a reference, read when the
          driver reveals it.
        - A :class:`Dsn` is returned as it is.
        - Text is stripped; blank text holds no address.
        - ``None`` holds no address.

        Raises:
            InvalidType: When *value* is of any other type, naming the type, never the value.
        """
        if isinstance(value, SecretRef):
            return value.as_dsn()
        if isinstance(value, Dsn) or value is None:
            return value
        if not isinstance(value, str):
            raise InvalidType(f"Expected an address as `str`, got `{type(value).__name__}`")
        written = value.strip()
        return Dsn(written) if written else None

    @property
    def scheme(self) -> str:
        """The text before ``://``, or the whole address when it has no scheme."""
        return self._value.split("://", 1)[0]

    def query_names(self) -> frozenset[str]:
        """Names of the query parameters, in any order. Values are not returned."""
        _body, query, _fragment = _split_address(self._value)
        return frozenset(name for name, _mark, _item in _query_items(query))

    def carries_secret(self) -> bool:
        """Whether the address carries a password or a secret query value, which its text hides."""
        return mask_dsn(self._value) != self._value

    def has_userinfo(self) -> bool:
        """Whether the authority carries a user, with or without a password."""
        body, _query, _fragment = _split_address(self._value)
        _scheme, separator, rest = body.partition("://")
        return bool(separator) and _userinfo_at(rest) != -1

    def __repr__(self) -> str:
        return mask_dsn(self._value)

    def __str__(self) -> str:
        return mask_dsn(self._value)

    def __format__(self, format_spec: str) -> str:
        return mask_dsn(self._value)

    def __eq__(self, other: object) -> bool:
        if isinstance(other, Dsn):
            return self._value == other._value
        if isinstance(other, str):
            return self._value == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self._value)


class SecretOpener(Protocol):
    """What opens a secret by its name: the secrets of one configuration context."""

    def open(self, name: str, kind: Any = Any) -> Any:
        """The value of secret *name*, read as *kind*.

        Raises:
            SecretNotGranted: When the context does not open *name*.
        """
        ...


class SecretRef(Secret[Any]):
    """A secret by its name under ``secrets``, its value read only by :meth:`reveal`.

    ``${secrets:<name>}`` resolves to a reference with no opener. A
    configuration context binds it to the secrets it opens when a section
    leaves it; :meth:`reveal` then asks them for the value. Equality, hash and
    copies go by the name and never read the value; a reference is not pickled,
    since a secret never leaves its process.

    A reference with no opener raises on :meth:`reveal` and on ``str``: a text
    built around it fails instead of carrying the mask.

    Args:
        name: The secret, by its name under ``secrets``.
        opener: The secrets of the context that read it, or ``None`` before any did.
        kind: The type its value is read as: the inner type of the ``Secret``
            field that holds it, ``str`` for a ``Dsn``, ``Any`` elsewhere.
    """

    __slots__ = ("_kind", "_opener", "name")

    def __init__(self, name: str, opener: SecretOpener | None = None, kind: Any = Any) -> None:
        self.name = name
        self._opener = opener
        self._kind = kind

    def bound(self, opener: SecretOpener) -> SecretRef:
        """This reference, read through *opener*."""
        return SecretRef(self.name, opener, self._kind)

    def typed(self, kind: Any) -> SecretRef:
        """This reference, its value read as *kind*."""
        return SecretRef(self.name, self._opener, kind)

    def reveal(self) -> Any:
        """Return the secret's value, read by the secrets the reference is bound to.

        Raises:
            SecretNotGranted: When the reference is bound to no secrets, or
                they do not open it.
            ConfigError: When the value is not of the type it is read as,
                naming the secret, never the value.
        """
        if self._opener is None:
            raise SecretNotGranted(self.name)
        return self._opener.open(self.name, self._kind)

    def as_dsn(self) -> DsnRef:
        """This secret, read into a :class:`Dsn` field as text."""
        return DsnRef(self.typed(str))

    def __str__(self) -> str:
        if self._opener is None:
            raise SecretNotGranted(self.name)
        return MASK

    def __eq__(self, other: object) -> bool:
        return isinstance(other, SecretRef) and other.name == self.name

    def __hash__(self) -> int:
        return hash((SecretRef, self.name))

    def __copy__(self) -> SecretRef:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> SecretRef:
        return self

    def __reduce__(self) -> NoReturn:
        raise TypeError(
            f"secret {self.name!r} is read in the process that opens it and is not pickled: "
            "pass the configuration and read the secret where it is used"
        )


class DsnRef(Dsn):
    """An address held in a secret, read by its name; it displays as ``***``.

    The address and its parts are read from :meth:`SecretRef.reveal`, each
    time they are asked for.

    Args:
        secret: The reference to the secret holding the address.
    """

    __slots__ = ("_secret",)

    def __init__(self, secret: SecretRef) -> None:
        self._secret = secret

    def reveal(self) -> str:
        """Return the address, read from the secret.

        Raises:
            SecretNotGranted: As :meth:`SecretRef.reveal`.
            ConfigError: When the secret is not text, as :meth:`SecretRef.reveal`.
            InvalidValue: When the address carries an empty password.
        """
        return self._address().reveal()

    @property
    def scheme(self) -> str:
        """The scheme of the address, as :meth:`Dsn.scheme` reads it."""
        return self._address().scheme

    def query_names(self) -> frozenset[str]:
        """The query parameters of the address, as :meth:`Dsn.query_names` reads them."""
        return self._address().query_names()

    def has_userinfo(self) -> bool:
        """Whether the address carries a user, as :meth:`Dsn.has_userinfo` reads it."""
        return self._address().has_userinfo()

    def carries_secret(self) -> bool:
        """Whether the address carries a secret, as :meth:`Dsn.carries_secret` reads it."""
        return self._address().carries_secret()

    def _address(self) -> Dsn:
        return Dsn(self._secret.reveal())

    def __repr__(self) -> str:
        return MASK

    def __str__(self) -> str:
        return str(self._secret)

    def __format__(self, format_spec: str) -> str:
        return MASK

    def __eq__(self, other: object) -> bool:
        return isinstance(other, DsnRef) and other._secret == self._secret

    def __hash__(self) -> int:
        return hash((DsnRef, self._secret))

    def __copy__(self) -> DsnRef:
        return self

    def __deepcopy__(self, memo: dict[int, Any]) -> DsnRef:
        return self

    def __reduce__(self) -> NoReturn:
        self._secret.__reduce__()


class RedactedMap(Mapping[str, Any]):
    """A free mapping whose secret-named values are hidden in display.

    Item access returns what was stored. :meth:`reveal` returns a copy for the
    driver. Nested mappings and sequences follow the same name rule.

    Args:
        value: The mapping as written.

    Raises:
        InvalidType: When *value* is not a mapping.
        InvalidValue: When a secret-named entry is a blank string.
    """

    __slots__ = ("_value",)

    def __init__(self, value: Mapping[str, Any]) -> None:
        if not isinstance(value, Mapping):
            raise InvalidType("Expected `object`")
        copied = _owned_mapping(value)
        _reject_blank_secret_entries(copied, "")
        self._value = copied

    @classmethod
    def empty(cls) -> RedactedMap:
        """A mapping with no entries, for a struct field's default."""
        return cls({})

    def reveal(self) -> dict[str, Any]:
        """Return a copy of the mapping, secrets included.

        Dicts, lists and tuples are copied, and a :class:`SecretRef` at any
        level is its value. Any other object is the one that was stored, so a
        driver keeps a ``mappingproxy`` it was given.

        Raises:
            SecretNotGranted: As :meth:`SecretRef.reveal`.
        """
        return {key: _revealed_copy(item) for key, item in self._value.items()}

    def identity(self) -> tuple[tuple[str, object], ...]:
        """Hashable identity. Its ``repr`` hides secret values."""
        return _identity_mapping(self._value)

    def __getitem__(self, key: str) -> Any:
        return self._value[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._value)

    def __len__(self) -> int:
        return len(self._value)

    def __repr__(self) -> str:
        return repr(mask_structure(self._value))

    def __str__(self) -> str:
        return str(mask_structure(self._value))

    def __format__(self, format_spec: str) -> str:
        return str(mask_structure(self._value))

    def __eq__(self, other: object) -> bool:
        if isinstance(other, RedactedMap):
            return self._value == other._value
        if isinstance(other, Mapping):
            return self._value == other
        return NotImplemented

    def __hash__(self) -> int:
        return hash(self.identity())

    def __deepcopy__(self, memo: dict[int, Any]) -> RedactedMap:
        cloned = RedactedMap(_owned_mapping(self._value))
        memo[id(self)] = cloned
        return cloned


def reveal_for_driver(value: object) -> Any:
    """Return *value* as the driver receives it.

    Args:
        value: A client option or a mapping of them.

    Returns:
        The revealed value. A mapping is walked; anything else is returned
        as stored.
    """
    if isinstance(value, Mapping) and not isinstance(value, RedactedMap):
        return {key: reveal_for_driver(item) for key, item in value.items()}
    if isinstance(value, (Secret, Dsn, RedactedMap)):
        return value.reveal()
    return value


def is_secret_name(name: str) -> bool:
    """Whether *name* is a credential, by token rather than by substring.

    The name is split on ``_``, ``.``, ``-`` and camel-case boundaries, then
    compared in lower case. It is a secret when a token is ``password``,
    ``passwd``, ``pwd``, ``secret``, ``token``, ``apikey`` or ``credential``,
    when the last token is ``key``, or when the whole name is ``webhook_url``,
    ``authorization``, ``cookie`` or ``authmechanismproperties``. ``keyboard``
    and ``passive`` are not secrets. ``primary_key``, ``foreign_key``,
    ``partition_key`` and ``sort_key`` stay visible; ``api_key`` and
    ``signing_key`` do not.

    Args:
        name: A field name, a query parameter or a mapping key.
    """
    stripped = name.strip()
    if not stripped:
        return False
    lowered = stripped.lower()
    compact = re.sub(r"[^a-z0-9]", "", lowered)
    if lowered in _EXACT_NAMES or compact in _EXACT_NAMES:
        return True
    tokens = _tokens(stripped)
    if "_".join(tokens) in _KEY_EXCEPTIONS:
        return False
    if any(token in _SECRET_TOKENS for token in tokens):
        return True
    return bool(tokens) and tokens[-1] == "key"


def mask_dsn(value: str) -> str:
    """Return *value* with its password and secret query values replaced by ``***``.

    The user, host, port, path and ordinary parameters stay. An ``@`` in the
    path does not hide the host. An address with no secret is returned as written.
    """
    body, query, fragment = _split_address(value)
    return _mask_authority(body) + _mask_query(query) + fragment


def _split_address(value: str) -> tuple[str, str, str]:
    """Return the authority, the query including ``?``, and the fragment including ``#``."""
    hash_at = value.find("#")
    if hash_at == -1:
        body, fragment = value, ""
    else:
        body, fragment = value[:hash_at], value[hash_at:]
    query_at = body.find("?")
    if query_at == -1:
        return body, "", fragment
    return body[:query_at], body[query_at:], fragment


def mask_structure(value: Any) -> Any:
    """Return *value* with secret-named entries replaced by ``***``, at every level.

    A value with nothing to mask is returned as it is, without a copy. A
    mapping, list or tuple with something masked is a new ``dict``, ``list``
    or ``tuple`` whose keys and other entries are the ones written. A
    container that holds itself shows the cycle as builtins do: ``{...}``,
    ``[...]`` or ``(...)``.
    """
    return _Masking().masked(value)


def ensure_redacted(struct: msgspec.Struct) -> None:
    """Refuse a secret, address or free mapping stored as plain text.

    Called from struct construction. A :class:`Secret`, :class:`Dsn` or
    :class:`RedactedMap` field that still holds the raw decoded value is a
    leak, because a frozen struct cannot wrap it afterwards.

    Raises:
        InvalidType: Naming the field and the type it must hold, never the value.
        InvalidValue: When an address field is blank, naming the field.
    """
    for name, kind in _redacted_fields(type(struct)):
        value = getattr(struct, name)
        if value is None:
            continue
        if not isinstance(value, kind):
            raise InvalidType(f"{name} must be {kind.__name__}")
        if kind is Dsn and not str(value).strip():
            raise InvalidValue(f"{name} must not be empty")


@cache
def _redacted_fields(
    struct_type: type[msgspec.Struct],
) -> tuple[tuple[str, type[Any]], ...]:
    found: list[tuple[str, type[Any]]] = []
    for field in msgspec.structs.fields(struct_type):
        kind = _redaction_kind(field.type)
        if kind is not None:
            found.append((field.name, kind))
    return tuple(found)


def _redaction_kind(annotation: Any) -> type[Any] | None:
    for option in Annotation(annotation).inner_args or (annotation,):
        origin = get_origin(option) or option
        if origin is Secret:
            return Secret
        if option is Dsn:
            return Dsn
        if option is RedactedMap:
            return RedactedMap
    return None


def _tokens(name: str) -> list[str]:
    split = _CAMEL_BOUNDARY.sub(" ", name).lower()
    return [token for token in re.split(r"[^a-z0-9]+", split) if token]


def _userinfo_at(rest: str) -> int:
    """Index of the ``@`` ending userinfo, or -1.

    A slash before that ``@`` is part of the password. An ``@`` that only
    appears after the path has started is left in the path, so the host stays.
    """
    slash = rest.find("/")
    before_path = slash if slash != -1 else len(rest)
    at = rest.rfind("@", 0, before_path)
    if at != -1:
        return at
    if slash == -1:
        return -1
    at = rest.find("@", slash)
    if at == -1 or ":" not in rest[:at]:
        return -1
    host = rest[at + 1 :]
    if not host or host.startswith("/"):
        return -1
    return at


def _reject_empty_password(value: str) -> None:
    body, query, _fragment = _split_address(value)
    _scheme, separator, rest = body.partition("://")
    if separator:
        at = _userinfo_at(rest)
        if at != -1:
            userinfo = rest[:at]
            if ":" in userinfo and not userinfo.partition(":")[2]:
                raise InvalidValue("password must not be empty")
    for name, mark, item in _query_items(query):
        if mark and is_secret_name(name) and not item.strip():
            raise InvalidValue("password must not be empty")


def _query_items(query: str) -> list[tuple[str, str, str]]:
    if not query:
        return []
    body = query[1:] if query.startswith("?") else query
    items: list[tuple[str, str, str]] = []
    for piece in body.split("&"):
        if not piece:
            continue
        name, mark, item = piece.partition("=")
        items.append((name, mark, item))
    return items


def _mask_authority(body: str) -> str:
    scheme, separator, rest = body.partition("://")
    if not separator:
        return body
    at = _userinfo_at(rest)
    if at == -1:
        return body
    userinfo = rest[:at]
    colon = userinfo.find(":")
    if colon == -1:
        return body
    return f"{scheme}://{userinfo[:colon]}:{MASK}@{rest[at + 1 :]}"


def _mask_query(query: str) -> str:
    if not query:
        return ""
    prefix, body = ("?", query[1:]) if query.startswith("?") else ("", query)
    parts: list[str] = []
    for piece in body.split("&"):
        if not piece:
            parts.append(piece)
            continue
        name, separator, _item = piece.partition("=")
        if separator and is_secret_name(name):
            parts.append(f"{name}={MASK}")
        else:
            parts.append(piece)
    return prefix + "&".join(parts)


class _Masking:
    """One walk of a value, which knows the containers on its current path."""

    __slots__ = ("_path",)

    def __init__(self) -> None:
        self._path: set[int] = set()

    def masked(self, value: Any) -> Any:
        """*value* masked; the same object when nothing inside it changes."""
        if isinstance(value, Secret):
            return MASK
        if isinstance(value, Dsn):
            return str(value)
        if not isinstance(value, (Mapping, list, tuple)):
            return value
        if id(value) in self._path:
            return _Cycle.of(value)
        self._path.add(id(value))
        shown = self._mapping(value) if isinstance(value, Mapping) else self._sequence(value)
        self._path.discard(id(value))
        return shown

    def _mapping(self, value: Mapping[Any, Any]) -> Mapping[Any, Any]:
        masked: dict[Any, Any] | None = None
        for index, (key, item) in enumerate(value.items()):
            shown = self._entry(str(key), item)
            if masked is None and shown is not item:
                masked = dict(islice(value.items(), index))
            if masked is not None:
                masked[key] = shown
        return value if masked is None else masked

    def _sequence(self, value: list[Any] | tuple[Any, ...]) -> list[Any] | tuple[Any, ...]:
        masked: list[Any] | None = None
        for index, item in enumerate(value):
            shown = self.masked(item)
            if masked is None and shown is not item:
                masked = list(value[:index])
            if masked is not None:
                masked.append(shown)
        if masked is None:
            return value
        return tuple(masked) if isinstance(value, tuple) else masked

    def _entry(self, key: str, item: Any) -> Any:
        if item is None:
            return None
        if is_secret_name(key):
            return MASK
        return self.masked(item)


class _Cycle:
    """Where a container meets itself again, shown as builtins show it."""

    __slots__ = ("_shown",)

    def __init__(self, shown: str) -> None:
        self._shown = shown

    @classmethod
    def of(cls, container: Mapping[Any, Any] | list[Any] | tuple[Any, ...]) -> _Cycle:
        """The cycle mark of *container*: ``{...}``, ``[...]`` or ``(...)``."""
        if isinstance(container, Mapping):
            return cls("{...}")
        if isinstance(container, list):
            return cls("[...]")
        return cls("(...)")

    def __repr__(self) -> str:
        return self._shown


def _owned_mapping(value: Mapping[str, Any]) -> dict[str, Any]:
    """Copy a mapping. Nested containers are copied; other objects stay."""
    return {key: _owned_copy(item) for key, item in value.items()}


def _owned_copy(value: Any) -> Any:
    """Copy dicts, lists and tuples. Other objects stay the ones stored.

    ``copy.deepcopy`` pickles an object it does not know, and a cache entry
    may be a ``mappingproxy``. That entry reaches the driver unchanged.
    """
    if isinstance(value, dict):
        return {key: _owned_copy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_owned_copy(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_owned_copy(item) for item in value)
    return value


def _revealed_copy(value: Any) -> Any:
    """Copy as :func:`_owned_copy` does, each :class:`SecretRef` replaced by its value."""
    if isinstance(value, SecretRef):
        return value.reveal()
    if isinstance(value, dict):
        return {key: _revealed_copy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_revealed_copy(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_revealed_copy(item) for item in value)
    return value


def _reject_blank_secret_entries(value: object, prefix: str) -> None:
    if isinstance(value, Mapping):
        for key, item in value.items():
            name = str(key)
            path = f"{prefix}.{name}" if prefix else name
            if is_secret_name(name) and isinstance(item, str) and not item.strip():
                raise InvalidValue("a secret entry must not be empty")
            _reject_blank_secret_entries(item, path)
        return
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray)):
        for item in value:
            _reject_blank_secret_entries(item, prefix)


def _identity_mapping(value: Mapping[str, Any]) -> tuple[tuple[str, object], ...]:
    return tuple(sorted((str(key), _identity_value(str(key), item)) for key, item in value.items()))


def _identity_value(key: str, value: object) -> object:
    if is_secret_name(key):
        return Secret(_freeze(value))
    return _freeze(value)


def _freeze(value: object) -> object:
    if isinstance(value, Mapping):
        return _identity_mapping(value)
    if isinstance(value, (list, tuple)):
        return tuple(_freeze(item) for item in value)
    if isinstance(value, SecretRef):
        return value
    if isinstance(value, Secret):
        return Secret(_freeze(value.reveal()))
    if isinstance(value, Dsn):
        return value
    if isinstance(value, RedactedMap):
        return value.identity()
    return value


__all__ = [
    "MASK",
    "Dsn",
    "DsnRef",
    "RedactedMap",
    "Secret",
    "SecretOpener",
    "SecretRef",
    "ensure_redacted",
    "is_secret_name",
    "mask_dsn",
    "mask_structure",
    "reveal_for_driver",
]
