"""Tests for ETL runner config loader."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from loom.core.config.errors import ConfigError
from loom.etl.lineage._config import ETLObservabilityConfig
from loom.etl.runner.config_loader import ETLConfig, config_dir
from loom.etl.storage._config import StorageConfig
from loom.testing import make
from tests.unit._resolver_stubs import MappingResolver


class ConfigFiles:
    def __init__(self, root: Path) -> None:
        self.root = root

    def write(self, text: str, name: str = "loom.yaml") -> None:
        target = self.root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def load(self, **options: Any) -> tuple[StorageConfig, ETLObservabilityConfig]:
        return ETLConfig.from_yaml(str(self.root / "loom.yaml"), **options).parse_sections()


class TestLoadYamlFile:
    @staticmethod
    def _assert_table_path(storage: StorageConfig, uri: str) -> None:
        assert isinstance(storage, StorageConfig)
        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == uri

    def test_load_yaml_reads_storage_and_observability_sections(self, files: ConfigFiles) -> None:
        files.write(
            """
    storage:
      defaults:
        table_path:
          uri: /var/lib/loom/lake
    observability:
      log:
        enabled: false
      lineage:
        enabled: true
        root: s3://bucket/runs
    """,
        )

        storage, obs = files.load()

        self._assert_table_path(storage, "/var/lib/loom/lake")
        assert isinstance(obs, ETLObservabilityConfig)
        assert obs.log.enabled is False
        assert obs.lineage.enabled is True
        assert obs.lineage.root == "s3://bucket/runs"

    def test_load_yaml_uses_default_observability_when_missing(self, files: ConfigFiles) -> None:
        files.write(
            "storage:\n  defaults:\n    table_path:\n      uri: /var/lib/loom/lake\n",
        )

        storage, obs = files.load()

        self._assert_table_path(storage, "/var/lib/loom/lake")
        assert obs == make(ETLObservabilityConfig)

    def test_load_yaml_raises_when_storage_key_missing(self, files: ConfigFiles) -> None:
        files.write("observability:\n  log:\n    enabled: true\n")

        with pytest.raises(ConfigError, match="storage"):
            files.load()

    def test_load_yaml_from_cloud_uri(self, memfs: Any) -> None:
        yaml_content = (
            "storage:\n"
            "  defaults:\n"
            "    table_path:\n"
            "      uri: s3://my-lake/delta\n"
            "observability:\n"
            "  log:\n"
            "    enabled: true\n"
            "  lineage:\n"
            "    enabled: false\n"
        )
        memfs.pipe("my-bucket/config/prod.yaml", yaml_content.encode())

        storage, obs = ETLConfig.from_yaml("memory://my-bucket/config/prod.yaml").parse_sections()

        self._assert_table_path(storage, "s3://my-lake/delta")
        assert obs.log.enabled is True


class TestLoadYamlMappingForm:
    def test_load_yaml_mapping_form_binds_to_table_routes(self, files: ConfigFiles) -> None:
        files.write(
            "storage:\n"
            "  tables:\n"
            "    sales.orders: {path: {uri: /lake/orders}}\n"
            "  files:\n"
            "    exports.daily: {path: {uri: /out/daily.csv}}\n",
        )

        storage, _ = files.load()

        assert [route.name for route in storage.tables] == ["sales.orders"]
        assert storage.tables[0].path is not None
        assert storage.tables[0].path.uri == "/lake/orders"
        assert [route.name for route in storage.files] == ["exports.daily"]

    def test_load_yaml_mapping_form_across_includes_merges_by_key(self, files: ConfigFiles) -> None:
        files.write(
            "storage:\n  tables:\n    sales.orders: {ref: main.sales.orders}\n", "tables/sales.yaml"
        )
        files.write(
            "storage:\n  tables:\n    billing.invoices: {ref: main.billing.invoices}\n",
            "tables/billing.yaml",
        )
        files.write("includes:\n  - tables/*.yaml\nstorage:\n  engine: polars\n")

        storage, _ = files.load()

        assert sorted(route.name for route in storage.tables) == [
            "billing.invoices",
            "sales.orders",
        ]

    def test_load_yaml_duplicate_key_across_includes_names_key_and_files(
        self, files: ConfigFiles
    ) -> None:
        files.write("storage:\n  tables:\n    sales.orders: {ref: main.a.orders}\n", "a.yaml")
        files.write("storage:\n  tables:\n    sales.orders: {ref: main.b.orders}\n", "b.yaml")
        files.write("includes:\n  - a.yaml\n  - b.yaml\n")

        with pytest.raises(ConfigError) as exc_info:
            files.load()

        message = str(exc_info.value)
        assert "storage.tables['sales.orders']" in message
        assert "a.yaml" in message
        assert "b.yaml" in message

    def test_load_yaml_list_form_in_include_and_declaring_file_later_replaces(
        self, files: ConfigFiles
    ) -> None:
        files.write(
            "storage:\n  tables:\n    - {name: base.table, ref: main.base.table}\n", "base.yaml"
        )
        files.write(
            "includes:\n  - base.yaml\n"
            "storage:\n  tables:\n    - {name: own.table, ref: main.own.table}\n",
        )

        storage, _ = files.load()

        assert [route.name for route in storage.tables] == ["own.table"]

    def test_load_yaml_same_table_key_twice_in_one_file_raises(self, files: ConfigFiles) -> None:
        files.write(
            "storage:\n"
            "  tables:\n"
            "    sales.orders: {ref: main.a.orders}\n"
            "    sales.orders: {ref: main.b.orders}\n",
        )

        with pytest.raises(ConfigError, match="loom.yaml"):
            files.load()

    def test_load_yaml_conflicting_inner_name_raises_config_error(self, files: ConfigFiles) -> None:
        files.write("storage:\n  tables:\n    sales.orders: {name: other, ref: main.a.b}\n")

        with pytest.raises(ConfigError, match=r"storage\.tables entries must not declare a name"):
            files.load()

    def test_load_yaml_target_file_size_from_env_interpolation(
        self, files: ConfigFiles, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TFS", "1024")
        files.write(
            "storage:\n"
            "  tables:\n"
            "    sales.orders:\n"
            "      path:\n"
            "        uri: /lake/orders\n"
            "        target_file_size: ${oc.env:TFS}\n",
        )

        storage, _ = files.load()

        assert storage.tables[0].path is not None
        assert storage.tables[0].path.target_file_size == 1024

    @pytest.mark.parametrize(
        "storage_yaml",
        [
            "storage:\n  defaults:\n    table_path:\n      uri: 123\n",
            "storage:\n  tables: x\n",
            "storage:\n  defaults: 3\n",
            "storage:\n  tables:\n    t: 3\n",
        ],
        ids=str,
    )
    def test_load_yaml_invalid_shape_raises_config_error(
        self, files: ConfigFiles, storage_yaml: str
    ) -> None:
        files.write(storage_yaml)

        with pytest.raises(ConfigError, match="StorageConfig"):
            files.load()

    def test_a_given_resolver_resolves_its_placeholder(self, files: ConfigFiles) -> None:
        files.write("storage:\n  defaults:\n    table_path:\n      uri: ${stub:lake}\n")

        storage, _ = files.load(resolvers=[MappingResolver("stub", {"lake": "/lake"})])

        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == "/lake"

    def test_a_table_collection_in_two_forms_across_the_base_and_its_overlay_is_refused(
        self, files: ConfigFiles, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        files.write(
            "storage:\n  tables:\n    sales.orders: {ref: main.sales.orders}\n", "base.yaml"
        )
        files.write(
            "storage:\n  tables:\n    - {name: billing.invoices, ref: main.b.invoices}\n",
            "development.yaml",
        )
        monkeypatch.setenv("LOOM_ENV", "development")

        with pytest.raises(ConfigError, match="development.yaml"):
            ETLConfig.from_yaml(str(files.root)).parse_sections()


class TestConfigDir:
    def test_a_local_config_anchors_relative_paths_to_its_own_directory(
        self, tmp_path: Path
    ) -> None:
        assert config_dir(str(tmp_path / "conf" / "loom.yaml")) == tmp_path / "conf"

    def test_a_relative_config_path_is_made_absolute(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)

        assert config_dir("conf/loom.yaml") == tmp_path.resolve() / "conf"

    def test_a_remote_config_anchors_relative_paths_to_the_working_directory(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)

        assert config_dir("s3://bucket/conf/loom.yaml") == tmp_path.resolve()
