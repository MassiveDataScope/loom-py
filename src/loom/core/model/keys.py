"""Business keys, and the primary keys derived from them.

A business key names the fields that identify one entity at the model's grain.
A derived key is a primary key computed from those fields with a fixed
formula, so the same business key gives the same id in every store. This module
owns the formula and the canonical form of every value it hashes.
"""

from __future__ import annotations

import hashlib
import unicodedata
import uuid
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from dataclasses import field as dataclass_field
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import Enum, StrEnum
from operator import attrgetter, itemgetter
from typing import Any
from uuid import UUID

import msgspec

from loom.core.errors import BoundaryValidationError, InvalidType, InvalidUse, InvalidValue

CANONICAL_TYPES: tuple[type, ...] = (str, int, Decimal, date, UUID, Enum)
"""The classes a business-key field may be annotated with, ``bool`` and ``datetime`` included."""


def canonical_form(value: object) -> str:
    """Return the one string that stands for *value* inside a derived key.

    ``str`` is Unicode NFC, as given: no case folding or trimming. ``int`` is
    decimal and ``bool`` is ``true`` or ``false``. An ``Enum`` is its value.
    A ``Decimal`` is its normalized plain form, so ``1.10`` and ``1.1`` agree.
    A ``datetime`` is converted to UTC and written in ISO 8601 with
    microseconds and ``Z``. A ``date`` is ISO 8601 and a ``UUID`` is lowercase
    hyphenated.

    Raises:
        InvalidType: If the value's type has no canonical form.
        InvalidValue: If the value is a naive ``datetime`` or a non-finite ``Decimal``.
    """
    match value:
        case Enum():
            return canonical_form(value.value)
        case bool():
            return "true" if value else "false"
        case str():
            return _nfc(value)
        case int():
            return str(value)
        case Decimal():
            return _canonical_decimal(value)
        case datetime():
            return _canonical_datetime(value)
        case date():
            return value.isoformat()
        case UUID():
            return str(value)
        case _:
            raise InvalidType(f"{type(value).__name__} has no canonical form")


def _nfc(text: str) -> str:
    return text if unicodedata.is_normalized("NFC", text) else unicodedata.normalize("NFC", text)


def is_canonical_type(python_type: type) -> bool:
    """Whether values annotated *python_type* have a canonical form.

    An ``Enum`` qualifies when each of its members' values does.
    """
    if not issubclass(python_type, CANONICAL_TYPES):
        return False
    if issubclass(python_type, Enum):
        return all(is_canonical_type(type(member.value)) for member in python_type)
    return True


def _canonical_decimal(value: Decimal) -> str:
    if not value.is_finite():
        raise InvalidValue("a non-finite Decimal has no canonical form")
    return "0" if value == 0 else format(value.normalize(), "f")


def _canonical_datetime(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise InvalidValue("a naive datetime has no canonical form; give it a timezone")
    utc = value.astimezone(UTC).replace(tzinfo=None)
    return f"{utc.isoformat(timespec='microseconds')}Z"


class KeyAlgorithm(StrEnum):
    """The closed set of formulas that turn a business key into an id."""

    UUID5 = "uuid5"
    SHA256 = "sha256"


@dataclass(frozen=True, slots=True)
class KeyHash:
    """The formula that turns the canonical strings of a business key into an id.

    The strings, in order, are encoded as a JSON list and hashed: ``uuid5``
    returns the UUID text under *namespace*, ``sha256`` the hex digest. Build
    it with :meth:`uuid5` or :meth:`sha256`; applications read a derived id
    through ``Model.key_for``, not through the formula.
    """

    algorithm: KeyAlgorithm
    namespace: UUID | None = None

    @classmethod
    def uuid5(cls, namespace: UUID) -> KeyHash:
        """Derive a ``uuid5`` text under *namespace*; the namespace is part of the formula."""
        return cls(KeyAlgorithm.UUID5, namespace)

    @classmethod
    def sha256(cls) -> KeyHash:
        """Derive the SHA-256 hex digest."""
        return cls(KeyAlgorithm.SHA256)

    @property
    def label(self) -> str:
        """The formula as text, for error messages."""
        if self.namespace is None:
            return self.algorithm.value
        return f"{self.algorithm.value}({self.namespace})"

    def digest(self, canonical_values: Sequence[str]) -> str:
        """Return the id of the business key whose canonical strings are *canonical_values*."""
        encoded = msgspec.json.encode(list(canonical_values))
        if self.algorithm is KeyAlgorithm.UUID5 and self.namespace is not None:
            return str(uuid.uuid5(self.namespace, encoded.decode()))
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class BusinessKey:
    """The fields that identify one entity at the model's grain; unique over all of them.

    History rows include their time or version field, events their timestamp,
    multi-tenant tables their tenant. Declare it as ``__business_key__`` on the
    model. Startup refuses an unknown or nullable field.

    Raises:
        InvalidValue: If no field is named, or one is named twice.
    """

    fields: tuple[str, ...]

    def __init__(self, *fields: str) -> None:
        if not fields:
            raise InvalidValue("BusinessKey needs at least one field")
        if len(set(fields)) != len(fields):
            raise InvalidValue("BusinessKey repeats a field")
        object.__setattr__(self, "fields", fields)


@dataclass(frozen=True, slots=True)
class KeyMismatch:
    """A row whose derived *field* does not hold the value its business key derives."""

    row: Mapping[str, Any]
    expected: str
    field: str


@dataclass(frozen=True, slots=True)
class DerivedField:
    """A field a business key fills, and the formula that fills it."""

    name: str
    key_hash: KeyHash


def _as_tuple(getter: Callable[[Any], Any], count: int) -> Callable[[Any], tuple[Any, ...]]:
    """Make *getter*, an ``attrgetter`` or ``itemgetter``, return a tuple for any *count*."""
    if count == 1:
        return lambda row: (getter(row),)
    return getter


@dataclass(frozen=True, slots=True)
class PrimaryKey:
    """The primary-key fields of one model and the id form a repository takes for them.

    A single-column key is its value; a composite key is a tuple holding every
    key value in key order.

    Attributes:
        model_name: The model the key belongs to, named in refusals.
        names: The primary-key field names, in key order.
        annotations: The declared field types, in the same order.
    """

    model_name: str
    names: tuple[str, ...]
    annotations: tuple[Any, ...]

    def require_declared(self) -> None:
        """Refuse a model without primary-key fields."""
        if not self.names:
            raise InvalidValue(f"No primary key field found on {self.model_name}")

    def values_of(self, obj_id: Any) -> tuple[Any, ...]:
        """Return the key values *obj_id* names, one per key field.

        Raises:
            InvalidValue: If the key is composite and *obj_id* is not a tuple of
                one value per key field.
        """
        if len(self.names) == 1:
            return (obj_id,)
        if isinstance(obj_id, tuple) and len(obj_id) == len(self.names):
            return obj_id
        raise InvalidValue(
            f"{self.model_name} has the composite primary key ({', '.join(self.names)}); "
            f"pass a tuple of {len(self.names)} values in that order"
        )

    def values_in(self, row: Any) -> tuple[Any, ...]:
        """Return the key values *row* holds, ``None`` for a field it lacks."""
        return tuple(getattr(row, name, None) for name in self.names)

    def id_of(self, row: Any) -> Any:
        """Return the id of *row* in the form :meth:`values_of` accepts."""
        values = self.values_in(row)
        return values[0] if len(values) == 1 else values

    def without_same_id(self, values: dict[str, Any], obj_id: Any) -> dict[str, Any]:
        """Remove matching primary-key fields, refusing a different or malformed id."""
        try:
            identity = self.values_of(obj_id)
        except InvalidValue as exc:
            raise InvalidUse(str(exc)) from exc
        for name, annotation, expected in zip(self.names, self.annotations, identity, strict=True):
            if name not in values:
                continue
            refusal = f"{self.model_name}.{name}: cannot change primary key"
            try:
                supplied = msgspec.convert(values.pop(name), type=annotation)
            except msgspec.ValidationError as exc:
                raise InvalidUse(refusal) from exc
            if supplied != expected:
                raise InvalidUse(refusal)
        return values


@dataclass(frozen=True, slots=True)
class DerivedKey:
    """The primary-key field of a model and the formula that fills it from its business key.

    ``companions`` are the other fields the same business key fills, each with
    its own formula. The getters that read the business-key fields are built
    once, here, so a call reads, canonicalises and hashes.
    """

    model: str
    field: str
    business_key: BusinessKey
    key_hash: KeyHash
    companions: tuple[DerivedField, ...] = ()
    fixed_fields: frozenset[str] = dataclass_field(init=False, repr=False, compare=False)
    _from_attributes: Callable[[Any], tuple[Any, ...]] = dataclass_field(
        init=False, repr=False, compare=False
    )
    _from_items: Callable[[Any], tuple[Any, ...]] = dataclass_field(
        init=False, repr=False, compare=False
    )
    _derived_fields: tuple[DerivedField, ...] = dataclass_field(
        init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        names = self.business_key.fields
        fixed = frozenset((*names, *(derived.name for derived in self.companions)))
        object.__setattr__(self, "fixed_fields", fixed)
        object.__setattr__(self, "_from_attributes", _as_tuple(attrgetter(*names), len(names)))
        object.__setattr__(self, "_from_items", _as_tuple(itemgetter(*names), len(names)))
        derived_fields = (DerivedField(self.field, self.key_hash), *self.companions)
        object.__setattr__(self, "_derived_fields", derived_fields)

    def id_for(self, row: object) -> str:
        """Return the id *row* derives, reading only the business-key fields from it.

        *row* is a mapping or any object with the fields as attributes; its
        other fields are ignored.

        Raises:
            BoundaryValidationError: If a business-key field is missing, has
                no value or has no canonical form.
        """
        return self.key_hash.digest(self._canonical_values(row))

    def fill_unset(self, model: msgspec.Struct) -> None:
        """Store *model*'s business-key text in NFC, then fill each derived field left unset.

        The derived fields stay unset while a business-key field has no value.
        """
        self.normalize_text(model)
        if not self.companions:
            unset = () if getattr(model, self.field) is not msgspec.UNSET else self._derived_fields
        else:
            unset = tuple(
                derived
                for derived in self._derived_fields
                if getattr(model, derived.name) is msgspec.UNSET
            )
        if not unset or not self.has_every_field(model):
            return
        for name, value in self._expected_values(model, unset).items():
            msgspec.structs.force_setattr(model, name, value)

    def normalize_text(self, model: msgspec.Struct) -> None:
        """Store the NFC form of each ``str`` business-key field of *model*, in place.

        The id hashes the NFC form, so the stored value must be that form for
        the business key to stay unique per id. A field already in NFC is not
        written, which works on a frozen model.
        """
        for name in self.business_key.fields:
            value = getattr(model, name, None)
            if isinstance(value, str) and _nfc(value) != value:
                msgspec.structs.force_setattr(model, name, _nfc(value))

    def has_every_field(self, row: object) -> bool:
        """Whether *row* holds a value for every business-key field."""
        try:
            values = self._read(row)
        except BoundaryValidationError:
            return False
        return not any(map(self._has_no_value, values))

    def complete(self, values: dict[str, Any]) -> dict[str, Any]:
        """Return *values* with each derived field filled from the business key.

        Raises:
            BoundaryValidationError: If *values* carries a derived value other
                than the one its formula gives, or a business-key field is
                missing or has no value. It names the field and the business
                key, never the values.
        """
        values = self._with_normalized_text(values)
        expected = self._expected_values(values, self._derived_fields)
        self._check_expected(values, expected)
        return {**values, **expected}

    def check_creation(self, supplied: Mapping[str, Any], columns: Mapping[str, Any]) -> None:
        """Check supplied derived values and diagnose an incomplete business key."""
        if self.field not in columns:
            self._canonical_values(columns)
        requested = tuple(
            field for field in self._derived_fields if supplied.get(field.name) is not None
        )
        if requested:
            self._check_expected(columns, self._expected_values(columns, requested))

    def _check_expected(self, values: Mapping[str, Any], expected: Mapping[str, str]) -> None:
        for derived in self._derived_fields:
            if derived.name in expected:
                supplied = values.get(derived.name)
                if (
                    supplied is not None
                    and supplied is not msgspec.UNSET
                    and str(supplied) != expected[derived.name]
                ):
                    self._refuse_mismatch(derived)

    def _expected_values(self, row: object, wanted: Iterable[DerivedField]) -> dict[str, str]:
        """What *row* should hold in each *wanted* derived field, the id through :meth:`id_for`."""
        if not self.companions:
            return {self.field: self.id_for(row)}
        names = {derived.name for derived in wanted}
        expected = {self.field: self.id_for(row)} if self.field in names else {}
        companions = [derived for derived in self.companions if derived.name in names]
        if companions:
            canonical = self._canonical_values(row)
            expected.update(
                (derived.name, derived.key_hash.digest(canonical)) for derived in companions
            )
        return expected

    def _refuse_mismatch(self, derived: DerivedField) -> None:
        given = "id" if derived.name == self.field else "value"
        fields = ", ".join(self.business_key.fields)
        raise BoundaryValidationError(
            f"{self.model}.{derived.name} is derived from ({fields}) with "
            f"{derived.key_hash.label}; the {given} given does not match the derived one",
            ((derived.name, f"does not match the derived {given}"),),
        )

    def _with_normalized_text(self, values: dict[str, Any]) -> dict[str, Any]:
        normalized = {
            name: _nfc(values[name])
            for name in self.business_key.fields
            if isinstance(values.get(name), str)
        }
        return {**values, **normalized}

    def refuse_change(self, written: Collection[str]) -> None:
        """Refuse patches that write a business-key field or a derived companion."""
        if not self.fixed_fields.isdisjoint(written):
            name = min(self.fixed_fields.intersection(written))
            raise InvalidUse(f"{self.model}.{name}: cannot change derived key")

    def verify(self, rows: Iterable[Mapping[str, Any]]) -> tuple[KeyMismatch, ...]:
        """Report each derived field of *rows* that does not hold what its business key derives."""
        mismatches = []
        for row in rows:
            expected = self._expected_values(row, self._derived_fields)
            for derived in self._derived_fields:
                if str(row.get(derived.name)) != expected[derived.name]:
                    mismatches.append(KeyMismatch(row, expected[derived.name], derived.name))
        return tuple(mismatches)

    def _read(self, row: object) -> tuple[Any, ...]:
        reader = self._from_items if isinstance(row, Mapping) else self._from_attributes
        try:
            return reader(row)
        except (KeyError, AttributeError):
            missing = next(name for name in self.business_key.fields if not _has(row, name))
            raise BoundaryValidationError(
                f"{self.model}: the business key field {missing!r} is missing",
                ((missing, "is required"),),
            ) from None

    def _canonical_values(self, row: object) -> list[str]:
        values = self._read(row)
        return [
            self._canonical(name, value)
            for name, value in zip(self.business_key.fields, values, strict=True)
        ]

    @staticmethod
    def _has_no_value(value: object) -> bool:
        """Whether a business-key *value* has no value: ``None``, ``UNSET`` or empty text.

        Empty text is ``""``, or an ``Enum`` whose value is ``""`` at any depth:
        its canonical form is empty, so rows that left the part empty would
        share one id. Whitespace is text.
        """
        if type(value) is str:
            return value == ""
        if value is None or value is msgspec.UNSET:
            return True
        while isinstance(value, Enum):
            value = value.value
        return isinstance(value, str) and value == ""

    def _canonical(self, name: str, value: object) -> str:
        if self._has_no_value(value):
            raise BoundaryValidationError(
                f"{self.model}: the business key field {name!r} has no value",
                ((name, "is required"),),
            )
        try:
            return canonical_form(value)
        except (TypeError, ValueError) as exc:
            raise BoundaryValidationError(
                f"{self.model}: the business key field {name!r}: {exc}", ((name, str(exc)),)
            ) from exc


def _has(row: object, name: str) -> bool:
    return name in row if isinstance(row, Mapping) else hasattr(row, name)
