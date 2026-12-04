"""Tests for ETL runner config loader."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from loom.core.config.errors import ConfigError
from loom.etl.lineage._config import ETLObservabilityConfig
from loom.etl.runner.config_loader import _load_yaml, config_dir
from loom.etl.storage._config import StorageConfig
from tests.unit._resolver_stubs import MappingResolver


class TestLoadYamlFile:
    def test_load_yaml_reads_storage_and_observability_sections(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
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
            encoding="utf-8",
        )

        storage, obs = _load_yaml(str(path))

        assert isinstance(storage, StorageConfig)
        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == "/var/lib/loom/lake"
        assert isinstance(obs, ETLObservabilityConfig)
        assert obs.log.enabled is False
        assert obs.lineage.enabled is True
        assert obs.lineage.root == "s3://bucket/runs"

    def test_load_yaml_uses_default_observability_when_missing(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text(
            "storage:\n  defaults:\n    table_path:\n      uri: /var/lib/loom/lake\n",
            encoding="utf-8",
        )

        storage, obs = _load_yaml(str(path))

        assert isinstance(storage, StorageConfig)
        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == "/var/lib/loom/lake"
        assert obs == ETLObservabilityConfig()

    def test_load_yaml_raises_when_storage_key_missing(self, tmp_path: Path) -> None:
        path = tmp_path / "loom.yaml"
        path.write_text("observability:\n  log:\n    enabled: true\n", encoding="utf-8")

        with pytest.raises(ConfigError, match="storage"):
            _load_yaml(str(path))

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

        storage, obs = _load_yaml("memory://my-bucket/config/prod.yaml")

        assert isinstance(storage, StorageConfig)
        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == "s3://my-lake/delta"
        assert obs.log.enabled is True


# ---------------------------------------------------------------------------
# Mapping form, keyed collections and lenient conversion
# ---------------------------------------------------------------------------


def _write_tree(root: Path, files: dict[str, str]) -> None:
    for name, content in files.items():
        target = root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content, encoding="utf-8")


class TestLoadYamlMappingForm:
    def test_load_yaml_mapping_form_binds_to_table_routes(self, tmp_path: Path) -> None:
        _write_tree(
            tmp_path,
            {
                "loom.yaml": (
                    "storage:\n"
                    "  tables:\n"
                    "    sales.orders: {path: {uri: /lake/orders}}\n"
                    "  files:\n"
                    "    exports.daily: {path: {uri: /out/daily.csv}}\n"
                )
            },
        )

        storage, _ = _load_yaml(str(tmp_path / "loom.yaml"))

        assert [route.name for route in storage.tables] == ["sales.orders"]
        assert storage.tables[0].path is not None
        assert storage.tables[0].path.uri == "/lake/orders"
        assert [route.name for route in storage.files] == ["exports.daily"]

    def test_load_yaml_mapping_form_across_includes_merges_by_key(self, tmp_path: Path) -> None:
        _write_tree(
            tmp_path,
            {
                "tables/sales.yaml": (
                    "storage:\n  tables:\n    sales.orders: {ref: main.sales.orders}\n"
                ),
                "tables/billing.yaml": (
                    "storage:\n  tables:\n    billing.invoices: {ref: main.billing.invoices}\n"
                ),
                "loom.yaml": "includes:\n  - tables/*.yaml\nstorage:\n  engine: polars\n",
            },
        )

        storage, _ = _load_yaml(str(tmp_path / "loom.yaml"))

        assert sorted(route.name for route in storage.tables) == [
            "billing.invoices",
            "sales.orders",
        ]

    def test_load_yaml_duplicate_key_across_includes_names_key_and_files(
        self, tmp_path: Path
    ) -> None:
        _write_tree(
            tmp_path,
            {
                "a.yaml": "storage:\n  tables:\n    sales.orders: {ref: main.a.orders}\n",
                "b.yaml": "storage:\n  tables:\n    sales.orders: {ref: main.b.orders}\n",
                "loom.yaml": "includes:\n  - a.yaml\n  - b.yaml\n",
            },
        )

        with pytest.raises(ConfigError) as exc_info:
            _load_yaml(str(tmp_path / "loom.yaml"))

        message = str(exc_info.value)
        assert "storage.tables['sales.orders']" in message
        assert "a.yaml" in message
        assert "b.yaml" in message

    def test_load_yaml_list_form_in_include_and_declaring_file_later_replaces(
        self, tmp_path: Path
    ) -> None:
        _write_tree(
            tmp_path,
            {
                "base.yaml": (
                    "storage:\n  tables:\n    - {name: base.table, ref: main.base.table}\n"
                ),
                "loom.yaml": (
                    "includes:\n  - base.yaml\n"
                    "storage:\n  tables:\n    - {name: own.table, ref: main.own.table}\n"
                ),
            },
        )

        storage, _ = _load_yaml(str(tmp_path / "loom.yaml"))

        assert [route.name for route in storage.tables] == ["own.table"]

    def test_load_yaml_same_table_key_twice_in_one_file_raises(self, tmp_path: Path) -> None:
        _write_tree(
            tmp_path,
            {
                "loom.yaml": (
                    "storage:\n"
                    "  tables:\n"
                    "    sales.orders: {ref: main.a.orders}\n"
                    "    sales.orders: {ref: main.b.orders}\n"
                )
            },
        )

        with pytest.raises(ConfigError, match="loom.yaml"):
            _load_yaml(str(tmp_path / "loom.yaml"))

    def test_load_yaml_conflicting_inner_name_raises_config_error(self, tmp_path: Path) -> None:
        _write_tree(
            tmp_path,
            {"loom.yaml": "storage:\n  tables:\n    sales.orders: {name: other, ref: main.a.b}\n"},
        )

        with pytest.raises(ConfigError, match=r"storage\.tables entries must not declare a name"):
            _load_yaml(str(tmp_path / "loom.yaml"))

    def test_load_yaml_target_file_size_from_env_interpolation(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TFS", "1024")
        _write_tree(
            tmp_path,
            {
                "loom.yaml": (
                    "storage:\n"
                    "  tables:\n"
                    "    sales.orders:\n"
                    "      path:\n"
                    "        uri: /lake/orders\n"
                    "        target_file_size: ${oc.env:TFS}\n"
                )
            },
        )

        storage, _ = _load_yaml(str(tmp_path / "loom.yaml"))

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
    )
    def test_load_yaml_invalid_shape_raises_config_error(
        self, tmp_path: Path, storage_yaml: str
    ) -> None:
        _write_tree(tmp_path, {"loom.yaml": storage_yaml})

        with pytest.raises(ConfigError, match="StorageConfig"):
            _load_yaml(str(tmp_path / "loom.yaml"))

    def test_a_given_resolver_resolves_its_placeholder(self, tmp_path: Path) -> None:
        _write_tree(
            tmp_path,
            {"loom.yaml": "storage:\n  defaults:\n    table_path:\n      uri: ${stub:lake}\n"},
        )

        storage, _ = _load_yaml(
            str(tmp_path / "loom.yaml"), resolvers=[MappingResolver("stub", {"lake": "/lake"})]
        )

        assert storage.defaults.table_path is not None
        assert storage.defaults.table_path.uri == "/lake"

    def test_a_table_collection_in_two_forms_across_the_base_and_its_overlay_is_refused(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        _write_tree(
            tmp_path,
            {
                "base.yaml": "storage:\n  tables:\n    sales.orders: {ref: main.sales.orders}\n",
                "development.yaml": (
                    "storage:\n  tables:\n    - {name: billing.invoices, ref: main.b.invoices}\n"
                ),
            },
        )
        monkeypatch.setenv("LOOM_ENV", "development")

        with pytest.raises(ConfigError, match="development.yaml"):
            _load_yaml(str(tmp_path))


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
