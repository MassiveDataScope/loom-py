"""A secret kept in a file: ``secrets.<name>: {file: <path>}``, read with ``read_file``."""

from __future__ import annotations

from pathlib import Path

import fsspec
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ed25519

from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.config.file import read_file
from loom.core.errors import SecretNotGranted
from loom.core.model import LoomFrozenStruct
from loom.core.model.redaction import Secret
from loom.http.auth.config import JwtIssuerConfig
from tests.unit.core.config.doubles import RecordingFileSystem, YamlTree

pytestmark = pytest.mark.usefixtures("clear_builtin_resolvers")

_ORDERS_WITHOUT_KEY = {
    "app": {"name": "shop", "entry": "orders"},
    "services": {"storefront": {"secrets": ["signing_key"]}, "orders": {}},
}


class SigningConfig(LoomFrozenStruct, frozen=True, kw_only=True):
    key: Secret[str]


class TestReadFile:
    def test_a_local_file_is_read_as_stored(self, tmp_path: Path) -> None:
        key = tmp_path / "key.pem"
        key.write_text("material\n", encoding="utf-8")

        assert read_file(str(key), setting="a key") == "material\n"

    def test_a_cloud_object_is_read_with_the_config_reader(self) -> None:
        with fsspec.open("memory://loom-file-secret/key", "w") as handle:
            handle.write("from-object-storage")

        assert read_file("memory://loom-file-secret/key", setting="a key") == "from-object-storage"

    def test_a_missing_file_names_no_path_and_chains_nothing(self, tmp_path: Path) -> None:
        missing = str(tmp_path / "absent.pem")

        with pytest.raises(ConfigError, match="Could not read a key: FileNotFoundError") as refused:
            read_file(missing, setting="a key")

        assert missing not in str(refused.value)
        assert refused.value.__cause__ is refused.value.__context__ is None

    def test_an_undecodable_file_never_carries_its_bytes(self, tmp_path: Path) -> None:
        key = tmp_path / "binary.der"
        key.write_bytes(b"\x30\x82\x01\x22\xff\xfe-binary-secret")

        with pytest.raises(ConfigError, match="UnicodeDecodeError") as refused:
            read_file(str(key), setting="a key")

        assert "binary-secret" not in str(refused.value)
        assert refused.value.__cause__ is refused.value.__context__ is None


class TestFileSecret:
    def test_a_granted_file_secret_reads_the_text_of_the_file(
        self, yaml_tree: YamlTree, tmp_path: Path
    ) -> None:
        key = tmp_path / "signing.pem"
        key.write_text("material\n", encoding="utf-8")
        document = {
            "secrets": {"signing_key": {"file": str(key)}},
            "signing": {"key": "${secrets:signing_key}"},
        }

        config = ConfigContext.from_yaml(yaml_tree.document(document))

        assert config.section("signing", SigningConfig).key.reveal() == "material\n"

    def test_a_file_secret_expands_a_variable_in_its_path(
        self, yaml_tree: YamlTree, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        (tmp_path / "staging.pem").write_text("staging-key", encoding="utf-8")
        monkeypatch.setenv("KEY_STAGE", "staging")
        document = {
            "secrets": {"signing_key": {"file": f"{tmp_path}/%KEY_STAGE%.pem"}},
            "signing": {"key": "${secrets:signing_key}"},
        }

        config = ConfigContext.from_yaml(yaml_tree.document(document))

        assert config.section("signing", SigningConfig).key.reveal() == "staging-key"

    def test_a_file_secret_reads_a_cloud_object(
        self, yaml_tree: YamlTree, recording_files: RecordingFileSystem
    ) -> None:
        recording_files.pipe("/keys/signing.pem", b"object-key")
        document = {
            "secrets": {"signing_key": {"file": "memory:///keys/signing.pem"}},
            "signing": {"key": "${secrets:signing_key}"},
        }

        config = ConfigContext.from_yaml(yaml_tree.document(document))

        assert config.section("signing", SigningConfig).key.reveal() == "object-key"
        assert recording_files.opened == ["/keys/signing.pem"]

    def test_reading_a_section_opens_no_file(
        self, yaml_tree: YamlTree, recording_files: RecordingFileSystem
    ) -> None:
        recording_files.pipe("/keys/signing.pem", b"object-key")
        document = {
            "secrets": {"signing_key": {"file": "memory:///keys/signing.pem"}},
            "signing": {"key": "${secrets:signing_key}"},
        }
        config = ConfigContext.from_yaml(yaml_tree.document(document))

        config.section("signing", SigningConfig)

        assert recording_files.opened == []

    def test_a_file_secret_is_read_once_for_every_reveal(
        self, yaml_tree: YamlTree, recording_files: RecordingFileSystem
    ) -> None:
        recording_files.pipe("/keys/signing.pem", b"object-key")
        document = {
            "secrets": {"signing_key": {"file": "memory:///keys/signing.pem"}},
            "signing": {"key": "${secrets:signing_key}"},
        }
        config = ConfigContext.from_yaml(yaml_tree.document(document))

        config.section("signing", SigningConfig).key.reveal()
        config.serving(None).section("signing", SigningConfig).key.reveal()

        assert recording_files.opened == ["/keys/signing.pem"]

    def test_a_file_secret_the_service_does_not_open_is_never_read(
        self, yaml_tree: YamlTree, recording_files: RecordingFileSystem
    ) -> None:
        recording_files.pipe("/keys/signing.pem", b"object-key")
        document = {
            **_ORDERS_WITHOUT_KEY,
            "secrets": {"signing_key": {"file": "memory:///keys/signing.pem"}},
            "signing": {"key": "${secrets:signing_key}"},
        }
        config = ConfigContext.from_yaml(yaml_tree.document(document))

        signing = config.section("signing", SigningConfig)

        with pytest.raises(SecretNotGranted, match="'signing_key'"):
            signing.key.reveal()
        assert recording_files.opened == []

    def test_a_key_file_reaches_the_issuer_as_a_secret(
        self, yaml_tree: YamlTree, tmp_path: Path
    ) -> None:
        private = (
            ed25519.Ed25519PrivateKey.generate()
            .private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            )
            .decode()
        )
        key = tmp_path / "jwt-signing.pem"
        key.write_text(private, encoding="utf-8")
        document = {
            "secrets": {"jwt_signing_key": {"file": str(key)}},
            "jwt_issuer": {
                "signing_key": "${secrets:jwt_signing_key}",
                "algorithm": "EdDSA",
                "audience": "api",
                "issuer": "gateway",
                "roles_claim": "roles",
            },
        }

        config = ConfigContext.from_yaml(yaml_tree.document(document))
        issuer = config.section("jwt_issuer", JwtIssuerConfig)

        assert issuer.signing_key.reveal() == private
        assert "PRIVATE KEY" not in repr(issuer)
