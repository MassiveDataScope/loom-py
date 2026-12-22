"""Store plugin resolution by name from the installed entry points, and the ``none`` plugin."""

from __future__ import annotations

import os
import subprocess
import sys
from importlib.metadata import EntryPoint
from pathlib import Path
from typing import Any, cast

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.di.container import LoomContainer
from loom.core.errors import InvalidValue
from loom.core.plugins.entrypoints import (
    DuplicateEntryPointError,
    InstalledEntryPoints,
    MissingDependency,
)
from loom.core.stores import NullStorePlugin, StorePlugin, StoreWiring
from loom.core.stores.catalog import DEFAULT_STORE, StoreCatalog, StoreKey
from loom.core.stores.profile import SERVER_PROFILE
from tests.helpers.persistence import build_backend, catalog_of
from tests.helpers.store_plugins import (
    ALPHA,
    AUDIT_WITHOUT_A_LOOM_MODULE,
    AUDIT_WITHOUT_ITS_DRIVER,
    FAKE,
    NO_PLUGIN,
    ZETA,
    FakePlugin,
)

_GROUP = "loom.stores.plugins"
_SRC = Path(__file__).resolve().parents[4] / "src"
_NO_STORE = ConfigContext.from_dict({})
_AUDIT_STORE = ConfigContext.from_dict({"stores": {"audit": {"backend": "audit"}}})
_FAKE_AUDIT_STORE = ConfigContext.from_dict({"stores": {"audit": {"backend": "fake"}}})


class TestResolvePlugin:
    def test_unknown_name_raises_config_error_listing_registered_names(self) -> None:
        catalog = catalog_of(_NO_STORE, ZETA, ALPHA)

        with pytest.raises(ConfigError) as excinfo:
            catalog.resolve_plugin(DEFAULT_STORE, default="missing")

        message = str(excinfo.value)
        assert "'missing'" in message
        assert "alpha, zeta" in message

    def test_unknown_name_with_empty_group_reports_no_backends_registered(self) -> None:
        catalog = StoreCatalog.from_config(_NO_STORE, installed=NO_PLUGIN)

        with pytest.raises(ConfigError, match="No store plugins are registered"):
            catalog.resolve_plugin(DEFAULT_STORE, default="missing")

    def test_a_declared_plugin_of_an_empty_set_reports_no_backends_registered(self) -> None:
        with pytest.raises(ConfigError) as excinfo:
            StoreCatalog.from_config(_AUDIT_STORE, installed=NO_PLUGIN)

        assert str(excinfo.value) == (
            "stores.audit.backend: Unknown store plugin 'audit'. "
            "No store plugins are registered. Connection-only stores: clickhouse, s3."
        )

    def test_a_catalog_refuses_a_spec_resolving_from_other_entry_points(self) -> None:
        specs = catalog_of(_FAKE_AUDIT_STORE, FAKE).specs

        with pytest.raises(InvalidValue, match="store 'audit' resolves its plugin from other"):
            StoreCatalog(specs=specs, installed=NO_PLUGIN)

    def test_a_catalog_keeps_its_specs_when_the_given_mapping_changes(self) -> None:
        source = catalog_of(_FAKE_AUDIT_STORE, FAKE)
        specs = dict(source.specs)
        catalog = StoreCatalog(specs=specs, installed=source.installed)

        specs.clear()

        assert list(catalog.specs) == list(source.specs)

    def test_injected_entry_point_resolves_to_an_instance_of_its_class(self) -> None:
        catalog = catalog_of(_FAKE_AUDIT_STORE, FAKE)

        backend = catalog.resolve_plugin(DEFAULT_STORE, default="fake")

        assert isinstance(backend, FakePlugin)
        assert backend.name == "fake"

    def test_duplicate_names_fail_closed(self) -> None:
        catalog = catalog_of(_NO_STORE, FAKE, FAKE)

        with pytest.raises(DuplicateEntryPointError):
            catalog.resolve_plugin(DEFAULT_STORE, default="fake")

    def test_none_backend_is_registered_by_loom(self) -> None:
        catalog = catalog_of(_NO_STORE)

        backend = catalog.resolve_plugin(DEFAULT_STORE, default="none")

        assert isinstance(backend, NullStorePlugin)


class TestValuesCopiedFromAStore:
    @staticmethod
    def _config(url: str, **sections: Any) -> ConfigContext:
        return ConfigContext.from_dict(
            {
                "stores": {
                    "audit": {"backend": "fake", "host": "db", "url": "x"},
                    "reports": {"backend": "fake", "url": url},
                    "settings": {"rollback_timeout": 5},
                },
                **sections,
            }
        )

    @pytest.mark.parametrize(
        "url",
        [
            "${stores.audit.url}",
            "${..audit.url}",
            "${oc.select:stores.audit.url}",
            "${oc.deprecated:stores.audit.url}",
        ],
    )
    def test_a_store_copying_another_is_refused(self, url: str) -> None:
        config = self._config(url)

        with pytest.raises(ConfigError, match=r"stores\.reports\.url copies stores\.audit\.url"):
            catalog_of(config, FAKE)

    @pytest.mark.parametrize("url", ["${oc.select:${selector}}", "${${section}.audit.url}"])
    def test_a_copied_section_named_by_a_placeholder_is_refused(self, url: str) -> None:
        config = self._config(url, selector="stores.audit.url", section="stores")

        with pytest.raises(ConfigError, match=r"stores\.reports\.url names the section"):
            catalog_of(config, FAKE)

    def test_a_copied_backend_is_refused_before_it_is_read(self) -> None:
        stores = {
            "audit": {"backend": "fake", "url": "${oc.env:AUDIT_URL_NOBODY_SETS}"},
            "reports": {"backend": "${stores.audit.url}"},
        }

        with pytest.raises(ConfigError, match=r"stores\.reports\.backend copies"):
            catalog_of(ConfigContext.from_dict({"stores": stores}), FAKE)

    def test_a_section_copying_a_store_is_refused(self) -> None:
        config = self._config("x", cache={"url": "${stores.audit.url}"})

        with pytest.raises(ConfigError, match=r"cache\.url copies stores\.audit\.url"):
            catalog_of(config, FAKE)

    @pytest.mark.parametrize(
        "url",
        [
            "${.backend}://db",
            "${stores.settings.rollback_timeout}",
            "${shared.url}",
            "${oc.dict.keys:stores.audit}",
        ],
    )
    def test_its_own_section_the_shared_settings_and_other_sections_are_read(
        self, url: str
    ) -> None:
        assert "reports" in catalog_of(self._config(url, shared={"url": "x"}), FAKE).specs


class _UntouchedContainer:
    """A container that fails the test as soon as anything reads or calls it."""

    def __getattr__(self, name: str) -> Any:
        raise AssertionError(f"the registration module touched container.{name}")


class TestNullStorePlugin:
    def _wiring(self) -> StoreWiring:
        backend: StorePlugin = NullStorePlugin()
        return build_backend(backend, ConfigContext.from_dict({}), (), SERVER_PROFILE)

    def test_build_has_no_unit_of_work_and_no_default_repository_type(self) -> None:
        wiring = self._wiring()

        assert wiring.uow_factory is None
        assert NullStorePlugin.repository_type is None
        assert wiring.readiness is None

    def test_registration_module_registers_nothing(self) -> None:
        self._wiring().repo_registration_module(cast(LoomContainer, _UntouchedContainer()))


class TestPersistencePackageImport:
    def test_persistence_package_imports_without_sqlalchemy_or_boto3(self) -> None:
        script = (
            "import sys\n"
            "sys.modules['sqlalchemy'] = None\n"
            "sys.modules['boto3'] = None\n"
            "import loom.core.stores\n"
            "adapters = ('loom.stores',)\n"
            "leaked = sorted(m for m in sys.modules if m.startswith(adapters))\n"
            "assert not leaked, leaked\n"
        )
        env = {**os.environ, "PYTHONPATH": str(_SRC)}
        result = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env
        )

        assert result.returncode == 0, result.stderr


class TestBrokenPluginImport:
    def test_a_missing_third_party_module_names_the_path_the_module_and_the_extras(
        self, audit_of_the_kernel: EntryPoint
    ) -> None:
        catalog = catalog_of(_AUDIT_STORE, audit_of_the_kernel)

        with pytest.raises(ConfigError) as excinfo:
            catalog.resolve_plugin(StoreKey("audit"), default="none")

        assert str(excinfo.value) == (
            "stores.audit.backend: store plugin 'audit' needs 'acme_driver', "
            "which is not installed: install loom-kernel[audit]"
        )
        assert isinstance(excinfo.value.__cause__, ModuleNotFoundError)

    def test_a_module_no_extra_provides_names_only_the_module(self) -> None:
        catalog = catalog_of(_AUDIT_STORE, AUDIT_WITHOUT_ITS_DRIVER)

        with pytest.raises(ConfigError) as excinfo:
            catalog.require_installed()

        assert str(excinfo.value) == (
            "stores.audit.backend: store plugin 'audit' needs 'acme_driver', which is not installed"
        )

    def test_the_default_plugin_of_an_undeclared_store_names_no_path(self) -> None:
        catalog = catalog_of(_NO_STORE, AUDIT_WITHOUT_ITS_DRIVER)

        with pytest.raises(ConfigError) as excinfo:
            catalog.resolve_plugin(DEFAULT_STORE, default="audit")

        assert str(excinfo.value) == (
            "store plugin 'audit' needs 'acme_driver', which is not installed"
        )

    def test_a_missing_loom_module_propagates_unchanged(self) -> None:
        catalog = catalog_of(_AUDIT_STORE, AUDIT_WITHOUT_A_LOOM_MODULE)

        with pytest.raises(ModuleNotFoundError) as excinfo:
            catalog.require_installed()

        assert excinfo.value.name == "loom.x"


class TestShippedBackendExtras:
    @pytest.mark.parametrize(
        ("backend", "module", "extra"),
        [("mongo", "pymongo", "mongo"), ("dynamodb", "boto3", "aws")],
    )
    def test_the_distribution_metadata_names_the_extra_of_a_builtin_backend(
        self, backend: str, module: str, extra: str, installed: InstalledEntryPoints
    ) -> None:
        entry = installed.select(_GROUP, backend, on_duplicate="error")
        assert entry is not None

        missing = MissingDependency(module=module, entry=entry)

        assert extra in missing.extras
        assert f"loom-kernel[{extra}]" in missing.describe()
