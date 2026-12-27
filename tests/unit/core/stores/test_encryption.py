"""Encrypted field values and the ``stores.settings.encryption`` section."""

from __future__ import annotations

import subprocess
import sys
import traceback
from pathlib import Path

import pytest
from hypothesis import given
from hypothesis import strategies as st

from loom.core.config import ConfigContext, ConfigError
from loom.core.errors import InternalError, SecretNotGranted
from loom.core.model.redaction import Secret, SecretRef
from loom.core.stores.encryption import ENCRYPTION_SECTION, EncryptionConfig, FieldCipher
from loom.testing import make

_IBAN = "ES9121000418450200051332"
_GOLDEN = bytes.fromhex(
    "0104323032376465666768696a6b6c6d6e6f0d48e7574bd866ae0e566ed0ee505acf72f2"
    "363fba5fc040def0ecce9bf8f197843d1417e31759df"
)
_KEY = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8="
_NOT_SEALED = "cannot open invoices.iban: the stored bytes are not a sealed value"
_UNAUTHENTIC = "cannot open invoices.iban: authentication failed (key id '2027')"


class TestSealedValues:
    def test_a_token_of_the_stored_format_opens(self, cipher: FieldCipher) -> None:
        assert cipher.decrypt(_GOLDEN, table="invoices", column="iban") == _IBAN

    @given(value=st.text())
    def test_a_sealed_value_opens_to_the_value(self, cipher: FieldCipher, value: str) -> None:
        token = cipher.encrypt(value, table="invoices", column="iban")

        assert cipher.decrypt(token, table="invoices", column="iban") == value

    def test_one_value_sealed_twice_gives_two_tokens(self, cipher: FieldCipher) -> None:
        first = cipher.encrypt(_IBAN, table="invoices", column="iban")

        assert cipher.encrypt(_IBAN, table="invoices", column="iban") != first

    def test_a_value_of_an_old_key_still_opens(
        self, cipher: FieldCipher, old_cipher: FieldCipher
    ) -> None:
        token = old_cipher.encrypt(_IBAN, table="invoices", column="iban")

        assert cipher.decrypt(token, table="invoices", column="iban") == _IBAN

    @pytest.mark.parametrize(
        ("token", "table", "column", "message"),
        [
            (
                _GOLDEN,
                "orders",
                "iban",
                "cannot open orders.iban: authentication failed (key id '2027')",
            ),
            (
                _GOLDEN,
                "invoices",
                "number",
                "cannot open invoices.number: authentication failed (key id '2027')",
            ),
            (_GOLDEN[:-1] + b"\x00", "invoices", "iban", _UNAUTHENTIC),
            (_GOLDEN[:-1], "invoices", "iban", _UNAUTHENTIC),
            (_GOLDEN[:33], "invoices", "iban", _NOT_SEALED),
            (b"", "invoices", "iban", _NOT_SEALED),
            (b"\x02" + _GOLDEN[1:], "invoices", "iban", _NOT_SEALED),
            (
                _GOLDEN[:2] + b"2025" + _GOLDEN[6:],
                "invoices",
                "iban",
                "cannot open invoices.iban: its key is not configured (key id '2025')",
            ),
            (
                _GOLDEN[:2] + b"\x00\x00\x00\x00" + _GOLDEN[6:],
                "invoices",
                "iban",
                "cannot open invoices.iban: its key is not configured",
            ),
            (
                _GOLDEN[:2] + b"2026" + _GOLDEN[6:],
                "invoices",
                "iban",
                "cannot open invoices.iban: authentication failed (key id '2026')",
            ),
        ],
        ids=[
            "other-table",
            "other-column",
            "altered-byte",
            "cut-tag",
            "below-minimum",
            "empty",
            "unknown-version",
            "unknown-key-id",
            "unreadable-key-id",
            "other-key-id",
        ],
    )
    def test_a_token_that_does_not_open_is_refused(
        self, cipher: FieldCipher, token: bytes, table: str, column: str, message: str
    ) -> None:
        with pytest.raises(InternalError) as error:
            cipher.decrypt(token, table=table, column=column)

        shown = "".join(traceback.format_exception(error.value))
        assert (str(error.value), "another exception occurred" in shown) == (message, False)

    def test_the_repr_shows_no_key(self, cipher: FieldCipher) -> None:
        assert repr(cipher) == "FieldCipher(current_key_id='2027')"

    def test_importing_the_module_does_not_import_cryptography(self) -> None:
        code = "import loom.core.stores.encryption, sys; print('cryptography' in sys.modules)"

        result = subprocess.run(
            [sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True
        )

        assert result.stdout == "False\n"


class TestEncryptionSection:
    @pytest.mark.parametrize(
        ("current_key_id", "keys", "message"),
        [
            (
                "k 1",
                {"k 1": _KEY},
                "stores.settings.encryption.keys: key id 'k 1' must match [A-Za-z0-9._-]{1,64}",
            ),
            (
                "2027",
                {"2027": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHg=="},
                "stores.settings.encryption.keys.2027 must be 32 bytes",
            ),
            (
                "2027",
                {"2027": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8g"},
                "stores.settings.encryption.keys.2027 must be 32 bytes",
            ),
            (
                "2027",
                {"2027": "a passphrase is not a key"},
                "stores.settings.encryption.keys.2027 is not standard base64",
            ),
            (
                "2027",
                {"2027": _KEY, "2026": _KEY},
                "stores.settings.encryption.keys.2026 repeats the key of '2027'",
            ),
            ("2027", {}, "stores.settings.encryption.keys needs at least one key"),
            (
                "2028",
                {"2027": _KEY},
                "stores.settings.encryption.current_key_id '2028' is not one of the keys",
            ),
        ],
        ids=[
            "bad-id",
            "short-key",
            "long-key",
            "bad-base64",
            "repeated-key",
            "no-keys",
            "unknown-current",
        ],
    )
    def test_an_invalid_keyring_is_refused(
        self, current_key_id: str, keys: dict[str, str], message: str
    ) -> None:
        config = make(
            EncryptionConfig,
            current_key_id=current_key_id,
            keys={key_id: Secret(text) for key_id, text in keys.items()},
        )

        with pytest.raises(ConfigError) as error:
            FieldCipher.from_config(config)

        assert str(error.value) == message

    def test_a_key_the_service_does_not_open_names_the_key_and_its_secret(self) -> None:
        config = make(
            EncryptionConfig, current_key_id="2027", keys={"2027": SecretRef("field_key_2027")}
        )

        expected = r"stores\.settings\.encryption\.keys\.2027 holds secret 'field_key_2027'"
        with pytest.raises(SecretNotGranted, match=expected):
            FieldCipher.from_config(config)

    def test_the_section_is_read_from_yaml_with_its_keys_as_secrets(self, tmp_path: Path) -> None:
        written = tmp_path / "app.yaml"
        written.write_text(
            f"""
secrets:
  field_key_2027: {{value: "{_KEY}\\n"}}
stores:
  settings:
    encryption:
      current_key_id: "2027"
      keys:
        "2027": ${{secrets:field_key_2027}}
""",
            encoding="utf-8",
        )
        ctx = ConfigContext.from_yaml(str(written))

        config = ctx.section(ENCRYPTION_SECTION, EncryptionConfig)

        assert (
            FieldCipher.from_config(config).decrypt(_GOLDEN, table="invoices", column="iban")
            == _IBAN
        )
