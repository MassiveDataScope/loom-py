"""Tests for ``storage.profiles`` and the YAML-only ``profile:`` key."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.config.loader import load_config
from loom.core.model.redaction import RedactedMap
from loom.etl.runner import ETLRunner
from loom.etl.storage import (
    STORAGE_KEYED_COLLECTIONS,
    DeltaWriteOptions,
    StorageConfig,
    StorageProfile,
    normalise_storage_section,
)
from loom.etl.storage._config import convert_storage_config
from tests.unit.etl.storage.doubles import captured_storage_config

_LARGE: dict[str, Any] = {
    "storage_options": {"AWS_REGION": "eu-west-1"},
    "writer": {"compression": "ZSTD"},
    "target_file_size": 512,
    "delta_config": {"delta.appendOnly": "true"},
    "commit": {"custom_metadata": {"team": "billing"}},
}


def _large_profile() -> StorageProfile:
    fields = dict(_LARGE)
    fields["storage_options"] = RedactedMap(fields["storage_options"])
    return StorageProfile(**fields)


def _resolve(raw: dict[str, Any]) -> StorageConfig:
    config = convert_storage_config(normalise_storage_section(raw), environment=None)
    config.validate()
    return config


def _with_profiles(**section: Any) -> dict[str, Any]:
    return {"profiles": {"large": dict(_LARGE)}, **section}


def _storage_section(cfg: Any) -> Any:
    from omegaconf import OmegaConf

    container = OmegaConf.to_container(cfg, resolve=True)
    assert isinstance(container, dict)
    return container["storage"]


class TestProfileFillsMissingFields:
    # ---------------------------------------------------------------------------
    # US3 scenario 1 — the profile fills every field the route did not set
    # ---------------------------------------------------------------------------

    def test_profile_fills_every_field_the_table_did_not_set(self) -> None:
        raw = _with_profiles(
            tables={"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}}
        )

        config = _resolve(raw)

        location = config.tables[0].path
        assert location is not None
        assert location.uri == "/lake/orders"
        assert location.storage_options == _LARGE["storage_options"]
        assert location.writer == _LARGE["writer"]
        assert location.target_file_size == _LARGE["target_file_size"]
        assert location.delta_config == _LARGE["delta_config"]
        assert location.commit == _LARGE["commit"]

    def test_profiles_bind_to_storage_config(self) -> None:
        config = _resolve(_with_profiles())

        assert config.profiles == {"large": _large_profile()}

    def test_profile_never_reaches_the_structs(self) -> None:
        raw = _with_profiles(
            tables={"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}}
        )

        normalised = normalise_storage_section(raw)

        assert "profile" not in normalised["tables"][0]["path"]


class TestRouteFieldOverridesProfile:
    # ---------------------------------------------------------------------------
    # US3 scenario 2 — the route's own field wins over the profile, field-level
    # ---------------------------------------------------------------------------

    def test_route_field_replaces_the_profile_field_entirely(self) -> None:
        raw = {
            "profiles": {"large": {"writer": {"b": 2}, "target_file_size": 512}},
            "tables": {
                "orders": {"path": {"uri": "/lake/orders", "profile": "large", "writer": {"a": 1}}}
            },
        }

        normalised = normalise_storage_section(raw)

        assert normalised["tables"][0]["path"] == {
            "uri": "/lake/orders",
            "writer": {"a": 1},
            "target_file_size": 512,
        }


class TestUnknownProfileNames:
    # ---------------------------------------------------------------------------
    # US3 scenario 3 — unknown profile names the route and the profile
    # ---------------------------------------------------------------------------

    def test_unknown_profile_on_a_table_names_route_and_profile(self) -> None:
        raw = _with_profiles(
            tables={"orders": {"path": {"uri": "/lake/orders", "profile": "missing"}}}
        )

        with pytest.raises(
            ConfigError, match=r"storage\.tables\['orders'\]\.path\.profile is not defined"
        ):
            normalise_storage_section(raw)

    def test_unknown_profile_on_a_file_names_route_and_profile(self) -> None:
        raw = _with_profiles(
            files={"daily": {"path": {"uri": "/out/{date}.csv", "profile": "missing"}}}
        )

        with pytest.raises(
            ConfigError, match=r"storage\.files\['daily'\]\.path\.profile is not defined"
        ):
            normalise_storage_section(raw)

    def test_profile_on_a_route_without_profiles_section_is_unknown(self) -> None:
        raw = {"tables": {"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}}}

        with pytest.raises(ConfigError, match="is not defined in storage.profiles"):
            normalise_storage_section(raw)

    def test_unknown_profile_on_a_list_form_table_names_route_and_profile(self) -> None:
        raw = _with_profiles(
            tables=[{"name": "orders", "path": {"uri": "/x", "profile": "missing"}}]
        )

        with pytest.raises(
            ConfigError, match=r"storage\.tables\['orders'\]\.path\.profile is not defined"
        ):
            normalise_storage_section(raw)


class TestDefaultsTablePathProfile:
    # ---------------------------------------------------------------------------
    # US3 scenario 4 — defaults.table_path takes a profile like a table does
    # ---------------------------------------------------------------------------

    def test_defaults_table_path_takes_the_profile(self) -> None:
        raw = _with_profiles(defaults={"table_path": {"uri": "/lake", "profile": "large"}})

        config = _resolve(raw)

        location = config.defaults.table_path
        assert location is not None
        assert location.to_location().write_options == DeltaWriteOptions(
            writer=_LARGE["writer"],
            commit=_LARGE["commit"],
            table_properties=_LARGE["delta_config"],
            target_file_size=_LARGE["target_file_size"],
        )

    def test_unknown_profile_on_defaults_names_the_defaults_path(self) -> None:
        raw = _with_profiles(defaults={"table_path": {"uri": "/lake", "profile": "missing"}})

        with pytest.raises(
            ConfigError, match=r"storage\.defaults\.table_path\.profile is not defined"
        ):
            normalise_storage_section(raw)


class TestFileRouteProfile:
    # ---------------------------------------------------------------------------
    # US3 scenario 5 — file routes take storage_options only
    # ---------------------------------------------------------------------------

    def test_file_route_takes_only_storage_options_from_the_profile(self) -> None:
        raw = _with_profiles(
            files={"daily": {"path": {"uri": "/out/{date}.csv", "profile": "large"}}}
        )

        config = _resolve(raw)

        assert config.files[0].path.uri == "/out/{date}.csv"
        assert config.files[0].path.storage_options == _LARGE["storage_options"]
        locator = config.to_file_locator()
        assert locator is not None

    def test_file_route_ignores_profile_fields_without_a_file_equivalent(self) -> None:
        raw = _with_profiles(
            files={"daily": {"path": {"uri": "/out/{date}.csv", "profile": "large"}}}
        )

        normalised = normalise_storage_section(raw)

        assert normalised["files"][0]["path"] == {
            "uri": "/out/{date}.csv",
            "storage_options": _LARGE["storage_options"],
        }


class TestProfileAcrossIncludes:
    # ---------------------------------------------------------------------------
    # US3 scenario 6 — profile declared in one included file, used in another
    # ---------------------------------------------------------------------------

    def test_profile_declared_in_common_resolves_from_sales(self, tmp_path: Path) -> None:
        (tmp_path / "common.yaml").write_text(
            "storage:\n  profiles:\n    large:\n      target_file_size: 512\n      writer:\n"
            "        compression: ZSTD\n",
            encoding="utf-8",
        )
        (tmp_path / "sales.yaml").write_text(
            "storage:\n  tables:\n    sales.orders:\n      path:\n"
            f"        uri: {tmp_path}/orders\n        profile: large\n",
            encoding="utf-8",
        )
        storage = tmp_path / "storage.yaml"
        storage.write_text("includes:\n  - common.yaml\n  - sales.yaml\n", encoding="utf-8")

        cfg = load_config(str(storage), keyed_collections=STORAGE_KEYED_COLLECTIONS)
        config = convert_storage_config(
            normalise_storage_section(_storage_section(cfg)), environment=None
        )
        config.validate()

        assert config.tables[0].name == "sales.orders"
        assert config.tables[0].path is not None
        options = config.tables[0].path.to_location().write_options
        assert options.target_file_size == 512
        assert options.writer == {"compression": "ZSTD"}


class TestProfileValidation:
    # ---------------------------------------------------------------------------
    # Profile validation — unknown fields and uri
    # ---------------------------------------------------------------------------

    def test_profile_with_unknown_field_is_rejected_naming_the_field(self) -> None:
        raw = {
            "profiles": {"large": {"writter": {"a": 1}}},
            "tables": {"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}},
        }

        normalised = normalise_storage_section(raw)

        with pytest.raises(msgspec.ValidationError, match="writter"):
            convert_storage_config(normalised, environment=None)

    def test_profile_with_uri_is_rejected(self) -> None:
        raw = {
            "profiles": {"large": {"uri": "/lake"}},
            "tables": {"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}},
        }

        with pytest.raises(ConfigError, match="uri"):
            normalise_storage_section(raw)

    def test_unknown_profile_on_a_nameless_list_route_names_the_index(self) -> None:
        raw = _with_profiles(
            tables=[{"path": {"uri": "/x"}}, {"path": {"uri": "/y", "profile": "m"}}]
        )

        with pytest.raises(
            ConfigError, match=r"storage\.tables\[1\]\.path\.profile is not defined"
        ):
            normalise_storage_section(raw)

    def test_storage_profile_struct_forbids_unknown_fields(self) -> None:
        with pytest.raises(msgspec.ValidationError, match="writter"):
            msgspec.convert({"writter": {}}, StorageProfile)

    def test_route_without_profile_is_left_unchanged(self) -> None:
        raw = _with_profiles(tables={"orders": {"path": {"uri": "/lake/orders"}}})

        normalised = normalise_storage_section(raw)

        assert normalised["tables"][0]["path"] == {"uri": "/lake/orders"}

    def test_non_mapping_path_passes_through_untouched(self) -> None:
        raw = _with_profiles(tables={"orders": {"path": "not-a-mapping"}}, defaults=3)

        normalised = normalise_storage_section(raw)

        assert normalised["tables"][0]["path"] == "not-a-mapping"
        assert normalised["defaults"] == 3

    def test_normalise_does_not_mutate_its_input(self) -> None:
        tables = {"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}}
        raw = _with_profiles(tables=tables)

        normalise_storage_section(raw)

        assert raw == {"profiles": {"large": _LARGE}, "tables": tables}
        assert "profile" in tables["orders"]["path"]


# ---------------------------------------------------------------------------
# Entry points — strictness stays per entry point
# ---------------------------------------------------------------------------


def _captured_config(build: Any) -> StorageConfig:
    config = captured_storage_config(build)
    assert isinstance(config, StorageConfig)
    return config


class TestProfileEntryPoints:
    def test_from_dict_applies_the_profile(self) -> None:
        raw = _with_profiles(
            tables={"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}}
        )

        config = _captured_config(lambda: ETLRunner.from_dict(raw))

        assert config.tables[0].path is not None
        assert config.tables[0].path.writer == _LARGE["writer"]
        assert config.profiles == {"large": _large_profile()}

    def test_from_yaml_coerces_a_profile_target_file_size_from_env(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("TFS", "512")
        path = tmp_path / "loom.yaml"
        path.write_text(
            "storage:\n  profiles:\n    large:\n      target_file_size: ${oc.env:TFS}\n"
            "  tables:\n    orders:\n      path:\n"
            "        uri: /lake/orders\n        profile: large\n",
            encoding="utf-8",
        )

        config = _captured_config(lambda: ETLRunner.from_yaml(str(path)))

        assert config.tables[0].path is not None
        assert config.tables[0].path.target_file_size == 512
        assert config.profiles["large"].target_file_size == 512

    def test_from_dict_rejects_a_string_profile_target_file_size(self) -> None:
        raw = {
            "profiles": {"large": {"target_file_size": "512"}},
            "tables": {"orders": {"path": {"uri": "/lake/orders", "profile": "large"}}},
        }

        with pytest.raises(msgspec.ValidationError):
            ETLRunner.from_dict(raw)


class TestMessagesOmitTheReceivedValue:
    def test_unknown_profile_error_does_not_echo_the_profile_name(self) -> None:
        raw = _with_profiles(
            tables={"orders": {"path": {"uri": "/lake/orders", "profile": "secret_name"}}}
        )

        with pytest.raises(ConfigError, match="is not defined in storage.profiles") as excinfo:
            normalise_storage_section(raw)

        assert "secret_name" not in str(excinfo.value)
