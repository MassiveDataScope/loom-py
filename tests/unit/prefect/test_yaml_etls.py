"""Tests for ``loom.prefect.deploy._yaml_etls`` (ETL declarations read from YAML)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path

import pytest

from loom.core.config import ConfigError
from loom.prefect._flow_yaml import read_yaml
from loom.prefect._meta import DEFAULT_STORAGE_CONFIG_PATH, FlowIdentity
from loom.prefect.deploy._yaml_etls import (
    EtlDeclaration,
    load_declaration,
    read_declarations,
)
from loom.prefect.flow._assemble import load_flow_settings
from tests.fixtures.prefect.pipelines import (
    OrdersChildPipeline,
    OrdersParams,
    OrdersPipeline,
)

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures" / "prefect" / "etls"
PIPELINES = "tests.fixtures.prefect.pipelines"


def _single(write_yaml: Callable[[str, str], Path], name: str, **keys: str) -> Path:
    lines = [f"etl: {name}", f"pipeline: {PIPELINES}.OrdersPipeline"]
    lines.extend(f"{key}: {value}" for key, value in keys.items())
    return write_yaml(f"{name}.yaml", "\n".join(lines) + "\n")


def _by_name(declarations: tuple[EtlDeclaration, ...]) -> dict[str, EtlDeclaration]:
    return {declaration.identity.label: declaration for declaration in declarations}


def _write_valid_and_broken_siblings(write_yaml: Callable[[str, str], Path]) -> Path:
    return write_yaml(
        "etls.yaml",
        f"""\
        etls:
          good:
            pipeline: {PIPELINES}.OrdersPipeline
          broken:
            pipeline: no.such.module.Cls
        """,
    )


class TestReadDeclarations:
    # --- US5 scenario 1: single document ------------------------------------------

    def test_single_document_yields_one_declaration_with_etl_flow_settings(self) -> None:
        path = FIXTURES / "daily_orders.yaml"
        (declaration,) = read_declarations(str(path))
        assert declaration.identity == FlowIdentity.named("daily-orders")
        assert declaration.attribute == "daily_orders"
        assert declaration.config_uri == str(path)
        assert declaration.pipeline is OrdersPipeline
        assert declaration.params_type is OrdersParams
        assert declaration.storage_config_path == "/srv/orders/config.yaml"
        assert declaration.settings == load_flow_settings(str(path))

    def test_single_document_without_etl_key_uses_file_stem(self) -> None:
        (declaration,) = read_declarations(str(FIXTURES / "orders_reconcile.yaml"))
        assert declaration.identity == FlowIdentity.named("orders_reconcile")
        assert declaration.storage_config_path == DEFAULT_STORAGE_CONFIG_PATH

    # --- US5 scenario 2: etls mapping ---------------------------------------------

    def test_etls_mapping_yields_one_declaration_per_key(self) -> None:
        path = FIXTURES / "billing.yaml"
        declarations = _by_name(read_declarations(str(path)))
        assert set(declarations) == {"monthly_close", "invoice_sync"}
        assert declarations["monthly_close"].settings.schedule == {"cron": "0 3 1 * *"}
        assert declarations["monthly_close"].settings.tags == ("billing",)
        assert declarations["invoice_sync"].pipeline is OrdersChildPipeline
        assert all(d.config_uri == str(path) for d in declarations.values())

    # --- US5 scenario 3: glob -----------------------------------------------------

    def test_glob_processes_every_matching_file(self) -> None:
        declarations = _by_name(read_declarations(str(FIXTURES / "*.yaml")))
        assert set(declarations) == {
            "daily-orders",
            "monthly_close",
            "invoice_sync",
            "orders_reconcile",
        }

    def test_glob_matching_a_file_without_etls_or_pipeline_names_it(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        _single(write_yaml, "daily_orders")
        stray = write_yaml("storage.yaml", "storage:\n  tables: {}\n")
        with pytest.raises(ConfigError, match=str(stray)):
            read_declarations(str(tmp_path / "*.yaml"))

    # --- US5 scenario 4: dotted paths ---------------------------------------------

    @pytest.mark.parametrize(
        "dotted",
        [f"{PIPELINES}.NotAPipeline", f"{PIPELINES}.Missing", "no.such.module.Cls", "bare"],
    )
    def test_invalid_pipeline_path_names_etl_and_path(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path, dotted: str
    ) -> None:
        path = write_yaml("orders.yaml", f"etl: orders\npipeline: {dotted}\n")
        with pytest.raises(ConfigError) as excinfo:
            read_declarations(str(path))
        assert "'orders'" in str(excinfo.value)
        assert dotted in str(excinfo.value)

    def test_module_raising_at_import_is_a_config_error_naming_etl_and_path(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        dotted = "tests.fixtures.prefect.raising.Pipeline"
        path = write_yaml("orders.yaml", f"etl: orders\npipeline: {dotted}\n")
        with pytest.raises(ConfigError) as excinfo:
            read_declarations(str(path))
        assert "'orders'" in str(excinfo.value)
        assert dotted in str(excinfo.value)
        assert "boom at import" in str(excinfo.value)

    def test_missing_pipeline_in_etls_entry_names_etl(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = write_yaml("etls.yaml", "etls:\n  orders:\n    params: {}\n")
        with pytest.raises(ConfigError, match="'orders'.*pipeline"):
            read_declarations(str(path))

    def test_params_type_not_a_struct_names_etl_and_path(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        dotted = f"{PIPELINES}.NotAStruct"
        path = _single(write_yaml, "orders", params_type=dotted)
        with pytest.raises(ConfigError) as excinfo:
            read_declarations(str(path))
        assert "'orders'" in str(excinfo.value)
        assert dotted in str(excinfo.value)

    # --- R7: params_type inference ------------------------------------------------

    def test_params_type_inferred_from_generic_binding(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        (declaration,) = read_declarations(str(_single(write_yaml, "orders")))
        assert declaration.params_type is OrdersParams

    def test_params_type_inferred_through_inheritance(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = write_yaml("orders.yaml", f"pipeline: {PIPELINES}.OrdersChildPipeline\n")
        (declaration,) = read_declarations(str(path))
        assert declaration.params_type is OrdersParams

    def test_explicit_params_type_wins_over_inference(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = write_yaml(
            "orders.yaml",
            f"pipeline: {PIPELINES}.OrdersPipeline\nparams_type: {PIPELINES}.OtherParams\n",
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.params_type is not OrdersParams
        assert declaration.params_type.__name__ == "OtherParams"

    def test_unbound_pipeline_without_params_type_names_etl(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = write_yaml("orders.yaml", f"pipeline: {PIPELINES}.UnboundPipeline\n")
        with pytest.raises(ConfigError, match="'orders'.*params_type"):
            read_declarations(str(path))

    # --- FR-046: names and attributes ---------------------------------------------

    @pytest.mark.parametrize("name", ["sales.daily", "2024_close"])
    def test_non_identifier_attribute_is_rejected_naming_the_etl(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path, name: str
    ) -> None:
        path = write_yaml("etl.yaml", f"etl: {name}\npipeline: {PIPELINES}.OrdersPipeline\n")
        with pytest.raises(ConfigError, match=f"'{name}'"):
            read_declarations(str(path))

    def test_two_names_collapsing_to_one_attribute_are_rejected(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        _single(write_yaml, "daily-orders")
        _single(write_yaml, "daily_orders")
        with pytest.raises(
            ConfigError, match="daily-orders.*daily_orders|daily_orders.*daily-orders"
        ):
            read_declarations(str(tmp_path / "*.yaml"))

    def test_same_name_in_two_files_is_rejected(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        first = write_yaml("a.yaml", f"etl: orders\npipeline: {PIPELINES}.OrdersPipeline\n")
        second = write_yaml("b.yaml", f"etl: orders\npipeline: {PIPELINES}.OrdersPipeline\n")
        with pytest.raises(ConfigError) as excinfo:
            read_declarations(str(tmp_path / "*.yaml"))
        assert str(first) in str(excinfo.value)
        assert str(second) in str(excinfo.value)


class TestLoadDeclaration:
    # --- load_declaration ---------------------------------------------------------

    def test_finds_by_attribute(self) -> None:
        path = str(FIXTURES / "daily_orders.yaml")
        declaration = load_declaration(path, "daily_orders")
        assert declaration.identity == FlowIdentity.named("daily-orders")
        assert declaration.config_uri == path

    @pytest.mark.parametrize(
        ("name", "match", "config"),
        [
            pytest.param(
                "nope",
                "invoice_sync.*monthly_close",
                "billing.yaml",
                id="load_declaration_unknown_attribute_lists_known_ones",
            ),
            pytest.param("daily_orders", "glob", "*.yaml", id="load_declaration_rejects_a_glob"),
        ],
    )
    def test_rejects_an_unknown_name(self, name: str, match: str, config: str) -> None:
        with pytest.raises(ConfigError, match=match):
            load_declaration(str(FIXTURES / config), name)

    def test_validates_only_the_requested_attribute(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = _write_valid_and_broken_siblings(write_yaml)
        declaration = load_declaration(str(path), "good")
        assert declaration.pipeline is OrdersPipeline

    def test_read_declarations_still_rejects_the_broken_sibling(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = _write_valid_and_broken_siblings(write_yaml)
        with pytest.raises(ConfigError, match="'broken'.*no.such.module.Cls"):
            read_declarations(str(path))


class TestDeclarationJobVariables:
    # --- job_variables.env must be a mapping --------------------------------------

    def test_job_variables_env_as_a_list_is_rejected_naming_etl_and_environment(
        self,
        write_yaml: Callable[[str, str], Path],
        tmp_path: Path,
    ) -> None:
        path = write_yaml(
            "orders.yaml",
            f"""\
            etl: orders
            pipeline: {PIPELINES}.OrdersPipeline
            environments:
              production:
                job_variables:
                  env: [FOO=bar]
            """,
        )
        with pytest.raises(ConfigError, match="'orders'.*prod.*job_variables.env"):
            read_declarations(str(path))

    def test_job_variables_as_a_list_is_rejected_naming_etl_and_environment(
        self,
        write_yaml: Callable[[str, str], Path],
        tmp_path: Path,
    ) -> None:
        path = write_yaml(
            "orders.yaml",
            f"""\
            etl: orders
            pipeline: {PIPELINES}.OrdersPipeline
            environments:
              production:
                job_variables: [cpu, 512]
            """,
        )
        with pytest.raises(ConfigError, match="'orders'.*prod.*job_variables must be a mapping"):
            read_declarations(str(path))


class TestDeclarationYamlAndTrigger:
    # --- read_yaml keyed etls -----------------------------------------------------

    def test_read_yaml_rejects_duplicate_etl_key_across_includes(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        first = write_yaml("a.yaml", "etls:\n  orders: {pipeline: x}\n")
        second = write_yaml("b.yaml", "etls:\n  orders: {pipeline: y}\n")
        root = write_yaml("root.yaml", "includes: [a.yaml, b.yaml]\n")
        with pytest.raises(ConfigError) as excinfo:
            read_yaml(str(root))
        assert str(first) in str(excinfo.value)
        assert str(second) in str(excinfo.value)

    def test_trigger_inheriting_an_undeclared_parameter_is_a_config_error(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = _single(write_yaml, "orders", trigger="{after: upstream, inherit_params: [run_day]}")
        with pytest.raises(ConfigError, match=rf"{path}.*'run_day'.*OrdersParams"):
            read_declarations(str(path))

    def test_a_negative_retry_delay_is_a_config_error_naming_the_file(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = _single(write_yaml, "orders", retry="{delay_seconds: -1}")
        with pytest.raises(ConfigError, match=rf"{path}.*'orders'.*at `\$\.delay_seconds`"):
            read_declarations(str(path))

    def test_trigger_inheriting_a_declared_parameter_is_accepted(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = _single(
            write_yaml, "orders", trigger="{after: upstream, inherit_params: [run_date]}"
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.settings.trigger is not None
        assert declaration.settings.trigger.inherit_params == ("run_date",)

    def test_an_invalid_trigger_block_is_a_config_error(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        path = _single(write_yaml, "orders", trigger="{after: upstream, on: Failed}")
        with pytest.raises(ConfigError, match=rf"{path}: ETL 'orders': trigger:.*unknown field"):
            read_declarations(str(path))


class TestFlowAndDeploymentKeys:
    # --- several deployments grouped under one flow -------------------------------

    def test_a_document_names_its_flow_and_deployment(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "orders_ledger_daily.yaml",
            f"flow: orders-ledger\ndeployment: daily\npipeline: {PIPELINES}.OrdersPipeline\n",
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.identity == FlowIdentity.named("orders-ledger", "daily")
        assert declaration.attribute == "orders_ledger__daily"

    def test_flow_alone_names_both_like_etl(self, write_yaml: Callable[[str, str], Path]) -> None:
        path = write_yaml(
            "daily-orders.yaml", f"flow: daily-orders\npipeline: {PIPELINES}.OrdersPipeline\n"
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.identity == FlowIdentity.named("daily-orders")
        assert declaration.attribute == "daily_orders"

    def test_etls_entries_group_deployments_under_one_flow(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "orders_ledger.yaml",
            f"""\
            etls:
              daily:
                flow: orders-ledger
                deployment: daily
                pipeline: {PIPELINES}.OrdersPipeline
              orders-ledger/replay-model-by-day:
                flow: orders-ledger
                deployment: replay-model-by-day
                pipeline: {PIPELINES}.OrdersChildPipeline
            """,
        )
        declarations = _by_name(read_declarations(str(path)))
        assert set(declarations) == {"orders-ledger/daily", "orders-ledger/replay-model-by-day"}
        replay = load_declaration(str(path), "orders_ledger__replay_model_by_day")
        assert replay.pipeline is OrdersChildPipeline

    @pytest.mark.parametrize(
        ("keys", "match"),
        [
            pytest.param(
                "etl: orders-ledger\nflow: orders-ledger\n", "'etl' names both", id="etl_and_flow"
            ),
            pytest.param(
                "etl: orders-ledger\ndeployment: daily\n",
                "'etl' names both",
                id="etl_and_deployment",
            ),
            pytest.param(
                "deployment: daily\n", "'deployment' requires 'flow'", id="deployment_alone"
            ),
            pytest.param("flow: 2024\n", "'flow' must be a non-empty string", id="non_string_flow"),
            pytest.param(
                "flow: orders-ledger\ndeployment: daily/replay\n",
                "free of '/'",
                id="slash_in_deployment",
            ),
        ],
    )
    def test_conflicting_or_malformed_names_are_config_errors_naming_the_file(
        self, write_yaml: Callable[[str, str], Path], keys: str, match: str
    ) -> None:
        path = write_yaml("ads.yaml", f"{keys}pipeline: {PIPELINES}.OrdersPipeline\n")
        with pytest.raises(ConfigError, match=rf"{path}.*{match}"):
            read_declarations(str(path))

    def test_the_same_flow_and_deployment_in_two_files_is_rejected(
        self, write_yaml: Callable[[str, str], Path], tmp_path: Path
    ) -> None:
        body = f"flow: orders-ledger\ndeployment: daily\npipeline: {PIPELINES}.OrdersPipeline\n"
        first = write_yaml("a.yaml", body)
        second = write_yaml("b.yaml", body)
        with pytest.raises(ConfigError, match="'orders-ledger/daily'") as excinfo:
            read_declarations(str(tmp_path / "*.yaml"))
        assert str(first) in str(excinfo.value)
        assert str(second) in str(excinfo.value)

    @pytest.mark.parametrize(
        ("flow", "deployment"),
        [("market ads", "daily"), ("market.ads", "daily"), ("orders-ledger", "back fill")],
    )
    def test_malformed_grouped_names_are_config_errors(
        self, write_yaml: Callable[[str, str], Path], flow: str, deployment: str
    ) -> None:
        path = write_yaml(
            "ads.yaml",
            f"flow: {flow}\ndeployment: {deployment}\npipeline: {PIPELINES}.OrdersPipeline\n",
        )
        with pytest.raises(ConfigError, match=rf"{path}.*joined by single hyphens"):
            read_declarations(str(path))

    def test_an_etls_entry_renamed_by_flow_alone_must_name_its_deployment(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "ads.yaml",
            f"""\
            etls:
              orders-ledger-daily:
                flow: orders-ledger
                pipeline: {PIPELINES}.OrdersPipeline
            """,
        )
        with pytest.raises(
            ConfigError, match=r"'orders-ledger-daily' names flow.*set 'deployment:'"
        ):
            read_declarations(str(path))

    def test_an_etls_entry_keyed_by_its_flow_may_omit_deployment(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "ads.yaml",
            f"""\
            etls:
              orders-ledger:
                flow: orders-ledger
                pipeline: {PIPELINES}.OrdersPipeline
            """,
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.identity == FlowIdentity.named("orders-ledger")

    def test_a_document_whose_flow_alone_differs_from_its_file_name_must_name_its_deployment(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "orders.yaml", f"flow: daily-orders\npipeline: {PIPELINES}.OrdersPipeline\n"
        )
        with pytest.raises(ConfigError, match=r"'orders' names flow and deployment.*file name"):
            read_declarations(str(path))

    def test_an_etls_key_that_names_neither_the_deployment_nor_flow_slash_deployment_is_refused(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "ads.yaml",
            f"""\
            etls:
              orders-ledger-daily:
                flow: orders-ledger
                deployment: daily
                pipeline: {PIPELINES}.OrdersPipeline
            """,
        )
        with pytest.raises(ConfigError, match=r"'orders-ledger-daily'.*key it 'daily'"):
            read_declarations(str(path))

    def test_a_null_etl_key_next_to_flow_falls_back_to_the_file_name(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "orders-ledger.yaml",
            f"etl: null\nflow: orders-ledger\npipeline: {PIPELINES}.OrdersPipeline\n",
        )
        (declaration,) = read_declarations(str(path))
        assert declaration.identity == FlowIdentity.named("orders-ledger")

    def test_an_etls_key_lost_behind_a_shared_flow_and_deployment_is_refused(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "ads.yaml",
            f"""\
            etls:
              foo:
                flow: bar
                deployment: bar
                pipeline: {PIPELINES}.OrdersPipeline
            """,
        )
        with pytest.raises(ConfigError, match=r"'foo' names flow and deployment 'bar'.*'etls' key"):
            read_declarations(str(path))

    def test_a_file_name_lost_behind_a_shared_flow_and_deployment_is_refused(
        self, write_yaml: Callable[[str, str], Path]
    ) -> None:
        path = write_yaml(
            "foo.yaml", f"flow: bar\ndeployment: bar\npipeline: {PIPELINES}.OrdersPipeline\n"
        )
        with pytest.raises(ConfigError, match=r"'foo' names flow and deployment 'bar'.*file name"):
            read_declarations(str(path))

    @pytest.mark.parametrize("etl", ["2024", "''", "[a, b]"])
    def test_an_etl_key_that_is_not_a_non_empty_string_is_refused(
        self, write_yaml: Callable[[str, str], Path], etl: str
    ) -> None:
        path = write_yaml("orders.yaml", f"etl: {etl}\npipeline: {PIPELINES}.OrdersPipeline\n")
        with pytest.raises(ConfigError, match=r"'etl' must be a non-empty string"):
            read_declarations(str(path))
