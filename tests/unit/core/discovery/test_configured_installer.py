"""A ``ConfiguredInstaller`` reads its own section alike at start-up and in ``loom check``."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from pathlib import Path

import msgspec
import pytest

from loom.celery.runtime import CeleryRuntime
from loom.composition.project import Project
from loom.core.config import ConfigContext, ConfigError, ConfigResolver
from loom.core.di.installer import ConfiguredInstaller
from tests.helpers.acme_stores_settings import (
    AcmeBucket,
    AcmeSessions,
    AcmeStoresSettings,
)
from tests.helpers.package_writer import PackageWriter

_PLAIN = """\
from loom.core.di.installer import Installer
from tests.helpers.acme_stores_settings import AcmeBucket


class AcmePlainInstaller(Installer):
    def install(self, container):
        container.register_instance(AcmeBucket, AcmeBucket("plain", "memory"))
"""
_CONFIGURED = """\
from loom.core.di.installer import ConfiguredInstaller
from tests.helpers.acme_stores_settings import AcmeBucket, AcmeStoresSettings


class AcmeStoresInstaller(ConfiguredInstaller[AcmeStoresSettings]):
    section = "acme.stores"
    settings_type = AcmeStoresSettings

    def install(self, container):
        container.register_instance(
            AcmeBucket, AcmeBucket(self.settings.bucket, self.settings.backend)
        )
"""
_SESSIONS = """\
from loom.core.di.installer import ConfiguredInstaller
from tests.helpers.acme_stores_settings import AcmeSessions, AcmeSessionsSettings


class AcmeSessionsInstaller(ConfiguredInstaller[AcmeSessionsSettings]):
    section = "acme.sessions"
    settings_type = AcmeSessionsSettings

    def install(self, container):
        dynamodb = self.settings.dynamodb
        container.register_instance(
            AcmeSessions, AcmeSessions(self.settings.table, dynamodb.region, dynamodb.url)
        )
"""
_DEFAULTED = """\
from loom.core.di.installer import ConfiguredInstaller
from tests.helpers.acme_stores_settings import AcmeBucket, AcmeDefaultedStoresSettings


class AcmeDefaultedStoresInstaller(ConfiguredInstaller[AcmeDefaultedStoresSettings]):
    section = "acme.stores"
    settings_type = AcmeDefaultedStoresSettings

    def install(self, container):
        container.register_instance(
            AcmeBucket, AcmeBucket(self.settings.bucket, self.settings.backend)
        )
"""
_APP = "app:\n  name: acme\n  job_service: inline\n  packages: [acme_installers_pkg]\n"
_RUNTIME = (
    "stores:\n  default:\n    backend: sqlalchemy\n    url: sqlite+aiosqlite:///\n"
    "celery:\n  broker_url: memory://\n  result_backend: cache+memory://\n"
)
_STORES_SECTION = "acme:\n  stores:\n    bucket: acme-data\n    backend: gcs\n"
_BROKEN_SECTIONS = {
    "missing-section": "",
    "mistyped-value": "acme:\n  stores:\n    bucket: [acme-data]\n",
    "missing-field": "acme:\n  stores:\n    backend: gcs\n",
}


@pytest.fixture(autouse=True)
def decoded() -> Iterator[list[str]]:
    AcmeStoresSettings.decoded.clear()
    yield AcmeStoresSettings.decoded
    AcmeStoresSettings.decoded.clear()


@pytest.fixture
def project_config(write_package: PackageWriter, tmp_path: Path) -> Callable[[str, str], str]:
    """Write a package holding *source* and a config with *sections*; return the config path."""

    def write(source: str, sections: str) -> str:
        write_package("acme_installers_pkg", {"installers.py": source})
        config = tmp_path / "app.yaml"
        config.write_text(f"{_APP}{_RUNTIME}{sections}")
        return str(config)

    return write


def _bucket(config: str) -> AcmeBucket:
    application = Project.load(config, environment="test").compose(CeleryRuntime())
    return application.kernel.container.resolve(AcmeBucket)


class TestInstallerFromConfig:
    def test_a_plain_installer_is_built_without_configuration(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(_PLAIN, "")

        assert _bucket(config) == AcmeBucket("plain", "memory")

    def test_a_configured_installer_receives_its_decoded_section(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(_CONFIGURED, _STORES_SECTION)

        assert _bucket(config) == AcmeBucket("acme-data", "gcs")

    def test_the_section_is_decoded_once_per_composition(
        self, project_config: Callable[[str, str], str], decoded: list[str]
    ) -> None:
        config = project_config(_CONFIGURED, _STORES_SECTION)

        _bucket(config)

        assert decoded == ["acme-data"]


class TestInstallerSectionValidation:
    @pytest.mark.parametrize("sections", _BROKEN_SECTIONS.values(), ids=_BROKEN_SECTIONS)
    def test_startup_and_check_refuse_a_broken_section_with_the_same_error(
        self, project_config: Callable[[str, str], str], sections: str
    ) -> None:
        config = project_config(_CONFIGURED, sections)

        with pytest.raises(ConfigError) as at_startup:
            _bucket(config)
        project = Project.as_written(config, environment="test")

        with pytest.raises(ConfigError) as in_check:
            project.check(excluded=("app.rest",))

        assert str(in_check.value) == str(at_startup.value)
        assert "AcmeStoresInstaller" in str(in_check.value)
        assert "'acme.stores'" in str(in_check.value)

    def test_check_accepts_a_valid_section_and_decodes_it_once(
        self, project_config: Callable[[str, str], str], decoded: list[str]
    ) -> None:
        config = project_config(_CONFIGURED, _STORES_SECTION)

        Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert decoded == ["acme-data"]

    def test_check_accepts_a_plain_installer_with_no_section(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(_PLAIN, "")

        report = Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert not report.errors


class _Settings(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    bucket: str
    region: str
    backend: str = "s3"


class _Pool(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    size: int
    host: str


class _PooledSettings(msgspec.Struct, kw_only=True, forbid_unknown_fields=True):
    bucket: str
    retries: int = 3
    pool: _Pool


class _PooledInstaller(ConfiguredInstaller[_PooledSettings]):
    section = "acme.vault"
    settings_type = _PooledSettings

    def install(self, container: object) -> None:
        del container


class _VaultInstaller(ConfiguredInstaller[_Settings]):
    section = "acme.vault"
    settings_type = _Settings

    def install(self, container: object) -> None:
        del container


class _ExplodingResolver:
    name = "vault"

    def resolve(self, key: str) -> object:
        raise AssertionError(f"check resolved {key}")


class _VaultResolver:
    name = "vault"

    def resolve(self, key: str) -> object:
        return f"resolved-{key}"


def _context(tmp_path: Path, section: str, resolver: ConfigResolver) -> ConfigContext:
    path = tmp_path / "vault.yaml"
    path.write_text(f"acme:\n  vault:\n{section}")
    return ConfigContext.from_yaml(str(path), resolvers=[resolver])


class TestInstallerAbsentSection:
    _ABSENT = {"left-out": "", "null": "acme:\n  stores: ~\n"}

    @pytest.mark.parametrize("sections", _ABSENT.values(), ids=_ABSENT)
    def test_an_absent_section_decodes_to_the_settings_defaults(
        self, project_config: Callable[[str, str], str], sections: str
    ) -> None:
        config = project_config(_DEFAULTED, sections)

        report = Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert not report.errors
        assert _bucket(config) == AcmeBucket("acme-default", "s3")

    def test_an_absent_section_with_a_required_field_names_the_field(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(_CONFIGURED, "")

        with pytest.raises(ConfigError, match=r"AcmeStoresInstaller.*bucket"):
            _bucket(config)


class TestInstallerSectionWithPlaceholders:
    def test_check_judges_a_placeholder_as_written_and_resolves_nothing(
        self, tmp_path: Path
    ) -> None:
        config = _context(
            tmp_path, "    bucket: ${vault:bucket}\n    region: eu-west-1\n", _ExplodingResolver()
        )

        _VaultInstaller.check_config(config)

    def test_check_refuses_an_unknown_key_beside_a_placeholder(self, tmp_path: Path) -> None:
        config = _context(
            tmp_path,
            "    bucket: ${vault:bucket}\n    region: x\n    bukcet: typo\n",
            _ExplodingResolver(),
        )

        with pytest.raises(ConfigError, match=r"_VaultInstaller reads the 'acme.vault'.*bukcet"):
            _VaultInstaller.check_config(config)

    def test_check_refuses_a_missing_required_field_beside_a_placeholder(
        self, tmp_path: Path
    ) -> None:
        config = _context(tmp_path, "    bucket: ${vault:bucket}\n", _ExplodingResolver())

        with pytest.raises(ConfigError, match=r"_VaultInstaller reads the 'acme.vault'.*region"):
            _VaultInstaller.check_config(config)

    def test_check_does_not_type_check_a_placeholder_value(self, tmp_path: Path) -> None:
        config = _context(
            tmp_path, "    bucket: ${vault:bucket}\n    region: ${vault:region}\n", _VaultResolver()
        )

        _VaultInstaller.check_config(config)

    def test_check_refuses_a_literal_of_the_wrong_type_beside_a_placeholder(
        self, tmp_path: Path
    ) -> None:
        config = _context(
            tmp_path,
            "    bucket: ${vault:bucket}\n    retries: many\n    pool:\n      size: 2\n"
            "      host: db\n",
            _ExplodingResolver(),
        )

        with pytest.raises(ConfigError, match=r"_PooledInstaller reads the 'acme.vault'.*retries"):
            _PooledInstaller.check_config(config)

    def test_check_refuses_a_literal_of_the_wrong_type_in_a_nested_struct_with_a_placeholder(
        self, tmp_path: Path
    ) -> None:
        config = _context(
            tmp_path,
            "    bucket: ok\n    pool:\n      size: large\n      host: ${vault:host}\n",
            _ExplodingResolver(),
        )

        with pytest.raises(ConfigError, match=r"_PooledInstaller.*'acme.vault.pool.size'"):
            _PooledInstaller.check_config(config)

    def test_check_refuses_an_unknown_key_in_a_nested_struct_with_a_placeholder(
        self, tmp_path: Path
    ) -> None:
        config = _context(
            tmp_path,
            "    bucket: ok\n    pool:\n      size: 2\n      host: ${vault:host}\n"
            "      hots: typo\n",
            _ExplodingResolver(),
        )

        with pytest.raises(
            ConfigError, match=r"_PooledInstaller.*acme.vault.pool: unknown keys \['hots'\]"
        ):
            _PooledInstaller.check_config(config)

    def test_check_accepts_valid_literals_beside_nested_placeholders(self, tmp_path: Path) -> None:
        config = _context(
            tmp_path,
            "    bucket: ${vault:bucket}\n    retries: '5'\n    pool:\n      size: ${vault:size}\n"
            "      host: db\n",
            _ExplodingResolver(),
        )

        _PooledInstaller.check_config(config)

    def test_startup_decodes_the_resolved_section(self, tmp_path: Path) -> None:
        config = _context(
            tmp_path, "    bucket: ${vault:bucket}\n    region: eu-west-1\n", _VaultResolver()
        )

        installer = _VaultInstaller.from_config(config)

        assert installer.settings == _Settings(bucket="resolved-bucket", region="eu-west-1")

    def test_project_check_resolves_no_placeholder_of_the_section(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(
            _CONFIGURED, "acme:\n  stores:\n    bucket: ${oc.env:ACME_BUCKET_NOBODY_SETS}\n"
        )

        report = Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert not report.errors


class TestJobShutdownCheck:
    @pytest.mark.parametrize(
        "shutdown",
        [
            "mode: linger",
            "mode: cancel\n    timeout_s: 5",
            "mode: wait\n    timeout_s: -1",
        ],
        ids=["unknown mode", "timeout with cancel", "negative timeout"],
    )
    def test_check_refuses_an_invalid_shutdown_section(
        self, project_config: Callable[[str, str], str], shutdown: str
    ) -> None:
        config = project_config(_PLAIN, f"jobs:\n  shutdown:\n    {shutdown}\n")
        project = Project.as_written(config, environment="test")

        with pytest.raises(ConfigError, match="jobs.shutdown"):
            project.check(excluded=("app.rest",))

    def test_check_leaves_a_placeholder_to_start_up(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(
            _PLAIN,
            "jobs:\n  shutdown:\n    mode: wait\n    timeout_s: ${oc.env:JOBS_TIMEOUT}\n",
        )

        report = Project.as_written(config, environment="test").check(excluded=("app.rest",))

        assert not report.errors


class TestInstallerInheritsAwsSection:
    _SECTIONS = "acme:\n  sessions:\n    table: sessions\n    dynamodb:\n      region: us-east-2\n"

    def test_a_dynamodb_field_inherits_the_aws_section_at_startup(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(
            _SESSIONS,
            "aws:\n  region: eu-west-1\n  url: http://localstack:4566\n"
            "acme:\n  sessions:\n    table: sessions\n    dynamodb: {}\n",
        )

        application = Project.load(config, environment="test").compose(CeleryRuntime())

        assert application.kernel.container.resolve(AcmeSessions) == AcmeSessions(
            "sessions", "eu-west-1", "http://localstack:4566"
        )

    def test_the_field_own_region_wins_over_the_aws_section(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(_SESSIONS, f"aws:\n  region: eu-west-1\n{self._SECTIONS}")

        application = Project.load(config, environment="test").compose(CeleryRuntime())

        assert application.kernel.container.resolve(AcmeSessions).region == "us-east-2"

    def test_check_refuses_what_the_field_inherits_when_it_is_invalid(
        self, project_config: Callable[[str, str], str]
    ) -> None:
        config = project_config(
            _SESSIONS,
            "aws:\n  max_attempts: 0\nacme:\n  sessions:\n    table: sessions\n    dynamodb: {}\n",
        )
        project = Project.as_written(config, environment="test")

        with pytest.raises(ConfigError, match=r"AcmeSessionsInstaller.*max_attempts"):
            project.check(excluded=("app.rest",))
