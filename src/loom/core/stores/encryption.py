"""Encrypted field values, sealed with AES-256-GCM under the keys of ``stores.settings.encryption``.

:class:`FieldCipher` seals one text value for one table and column and opens
it again. A sealed value is a byte token::

    version (1) || len(key_id) (1) || key_id || nonce (12) || ciphertext || tag (16)

The associated data is ``b"loom.field"``, the version byte, the key id, the table
and the column, each preceded by its length as 4 bytes big-endian and encoded in
UTF-8. Opening a token refuses every mismatch with
:class:`~loom.core.errors.InternalError`, whose message names the table, the
column and the key id when it is valid, never the value.

``cryptography`` is the ``encryption`` extra and is imported when a cipher is built.
"""

from __future__ import annotations

import base64
import os
import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Final

from loom.core.config.errors import ConfigError
from loom.core.config.keys import ConfigSection
from loom.core.errors import InternalError, SecretNotGranted
from loom.core.model.redaction import Secret
from loom.core.model.struct import LoomFrozenStruct
from loom.core.plugins.optional import import_optional

if TYPE_CHECKING:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM

ENCRYPTION_SECTION: Final = f"{ConfigSection.STORES_SETTINGS}.encryption"
"""Dotted path of the encryption section."""

_VERSION: Final = 1
_KEY_BYTES: Final = 32
_NONCE_BYTES: Final = 12
_TAG_BYTES: Final = 16
_HEADER_BYTES: Final = 2
_CONTEXT: Final = b"loom.field"
_KEY_ID: Final = re.compile(r"[A-Za-z0-9._-]{1,64}")
_EXTRA: Final = "encryption"
_AEAD_MODULE: Final = "cryptography.hazmat.primitives.ciphers.aead"
_EXCEPTIONS_MODULE: Final = "cryptography.exceptions"


class EncryptionConfig(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """The ``stores.settings.encryption`` section.

    Args:
        current_key_id: Key that seals new values; it must be in ``keys``.
        keys: Every key that opens encrypted fields, by key id, each a secret
            read by its name and holding standard base64 (surrounding whitespace
            ignored) of exactly 32 bytes: ``openssl rand -base64 32`` makes one.
            Older ids stay here for as long as values sealed under them exist.
            ``stores.settings`` gives no service a secret, so every service that
            opens a store lists the secrets of these keys under
            ``services.<service>.secrets``.

    Example YAML::

        secrets:
          field_key_2027: {ssm: /shop/production/field-key-2027}
          field_key_2026: {file: /run/secrets/field-key-2026}
        stores:
          settings:
            encryption:
              current_key_id: "2027"
              keys:
                "2027": ${secrets:field_key_2027}
                "2026": ${secrets:field_key_2026}
    """

    current_key_id: str
    keys: dict[str, Secret[str]]


class FieldCipher:
    """Seals and opens encrypted field values with a keyring of AES-256-GCM keys.

    Build it once at startup, from configuration with :meth:`from_config`. It
    keeps the keys as cipher objects, and its ``repr`` shows none of them.

    Args:
        keys: Keys by key id, each exactly 32 bytes. Two ids cannot hold the same key.
        current_key_id: Key id that seals new values; it must be in ``keys``.

    Raises:
        ConfigError: When there is no key, a key id is outside
            ``[A-Za-z0-9._-]{1,64}``, a key is not 32 bytes, two ids hold the
            same key, or ``current_key_id`` is not one of the keys. The message
            names the section and the key id, never a key.

    Example::

        cipher = FieldCipher.from_config(config)
        token = cipher.encrypt("ES9121000418450200051332", table="invoices", column="iban")
        iban = cipher.decrypt(token, table="invoices", column="iban")
    """

    __slots__ = ("_ciphers", "_current", "_invalid_tag")

    def __init__(self, *, keys: Mapping[str, bytes], current_key_id: str) -> None:
        if not keys:
            raise ConfigError(f"{ENCRYPTION_SECTION}.keys needs at least one key")
        aead = import_optional(_AEAD_MODULE, extra=_EXTRA)
        exceptions = import_optional(_EXCEPTIONS_MODULE, extra=_EXTRA)
        owners: dict[bytes, str] = {}
        ciphers: dict[str, AESGCM] = {}
        for key_id, key in keys.items():
            if _KEY_ID.fullmatch(key_id) is None:
                raise ConfigError(
                    f"{ENCRYPTION_SECTION}.keys: key id {key_id!r} "
                    "must match [A-Za-z0-9._-]{1,64}"
                )
            if len(key) != _KEY_BYTES:
                raise ConfigError(f"{ENCRYPTION_SECTION}.keys.{key_id} must be {_KEY_BYTES} bytes")
            owner = owners.setdefault(key, key_id)
            if owner != key_id:
                raise ConfigError(
                    f"{ENCRYPTION_SECTION}.keys.{key_id} repeats the key of {owner!r}"
                )
            ciphers[key_id] = aead.AESGCM(key)
        if current_key_id not in ciphers:
            raise ConfigError(
                f"{ENCRYPTION_SECTION}.current_key_id {current_key_id!r} is not one of the keys"
            )
        self._ciphers = ciphers
        self._current = current_key_id
        self._invalid_tag: type[Exception] = exceptions.InvalidTag

    @classmethod
    def from_config(cls, config: EncryptionConfig) -> FieldCipher:
        """Build the cipher of a ``stores.settings.encryption`` section, reading its keys.

        Args:
            config: The section; each key is read as standard base64.

        Returns:
            The cipher holding every configured key.

        Raises:
            ConfigError: When a key is not standard base64, or the keyring is
                invalid as in the class. Messages never carry key material.
            SecretNotGranted: When the service does not open the secret of a
                key, naming the key and the secret.
        """
        keys = {key_id: cls._decoded(key_id, key) for key_id, key in config.keys.items()}
        return cls(keys=keys, current_key_id=config.current_key_id)

    @staticmethod
    def _decoded(key_id: str, key: Secret[str]) -> bytes:
        """The bytes of encryption key *key_id*, from its standard base64 text."""
        try:
            text = key.reveal()
        except SecretNotGranted as exc:
            raise exc.under(f"{ENCRYPTION_SECTION}.keys.{key_id}") from None
        try:
            return base64.b64decode(text.strip(), validate=True)
        except ValueError:
            raise ConfigError(
                f"{ENCRYPTION_SECTION}.keys.{key_id} is not standard base64"
            ) from None

    def encrypt(self, value: str, *, table: str, column: str) -> bytes:
        """Seal ``value`` for ``table`` and ``column`` under the current key.

        Args:
            value: The text to seal.
            table: Table the value is stored in; bound into the token.
            column: Column the value is stored in; bound into the token.

        Returns:
            The sealed token. Each call draws a new nonce, so one value sealed
            twice gives two different tokens.
        """
        key_id = self._current.encode()
        nonce = os.urandom(_NONCE_BYTES)
        context = self._context(self._current, table, column)
        sealed = self._ciphers[self._current].encrypt(nonce, value.encode(), context)
        return bytes((_VERSION, len(key_id))) + key_id + nonce + sealed

    def decrypt(self, token: bytes, *, table: str, column: str) -> str:
        """Open a token sealed for ``table`` and ``column``.

        Args:
            token: The bytes :meth:`encrypt` returned, as stored.
            table: Table the token is read from.
            column: Column the token is read from.

        Returns:
            The text that was sealed.

        Raises:
            InternalError: When the bytes are not a sealed value of this format,
                name a key this cipher does not hold or fail authentication for
                ``table`` and ``column``. The message names the table and the
                column, never the value.
        """
        if len(token) < _HEADER_BYTES or token[0] != _VERSION:
            raise self._refusal(table, column, "the stored bytes are not a sealed value")
        id_end = _HEADER_BYTES + token[1]
        nonce_end = id_end + _NONCE_BYTES
        if len(token) < nonce_end + _TAG_BYTES:
            raise self._refusal(table, column, "the stored bytes are not a sealed value")
        key_id = token[_HEADER_BYTES:id_end].decode("ascii", "replace")
        cipher = self._ciphers.get(key_id)
        if cipher is None:
            raise self._refusal(table, column, "its key is not configured", key_id)
        context = self._context(key_id, table, column)
        try:
            return cipher.decrypt(token[id_end:nonce_end], token[nonce_end:], context).decode()
        except self._invalid_tag:
            raise self._refusal(table, column, "authentication failed", key_id) from None

    def __repr__(self) -> str:
        return f"FieldCipher(current_key_id={self._current!r})"

    @staticmethod
    def _context(key_id: str, table: str, column: str) -> bytes:
        parts = (_CONTEXT, bytes((_VERSION,)), key_id.encode(), table.encode(), column.encode())
        return b"".join(len(part).to_bytes(4, "big") + part for part in parts)

    @staticmethod
    def _refusal(table: str, column: str, reason: str, key_id: str | None = None) -> InternalError:
        suffix = f" (key id {key_id!r})" if key_id and _KEY_ID.fullmatch(key_id) else ""
        return InternalError(f"cannot open {table}.{column}: {reason}{suffix}")
