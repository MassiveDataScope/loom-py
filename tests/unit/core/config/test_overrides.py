"""``LOOM__SECTION__KEY`` variables override the loaded configuration.

They merge last, over ``base.yaml`` and the environment overlay. A double
underscore separates the levels, each matched case-insensitively against the
keys the configuration declares; a section neither declared nor known to loom
is a startup error naming the variable. Values parse like an OmegaConf
dotlist. One line names the overridden keys, never their values.
"""

from __future__ import annotations

import logging
import re
import traceback
from pathlib import Path
from typing import Any

import pytest
import yaml
from omegaconf import OmegaConf

from loom.core.config import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.environment import Environment
from tests.helpers.loggers import CapturedLog
from tests.unit.core.config.doubles import DEPLOYED_DOCUMENT, YamlTree

_LOGGER = "loom.core.config.overrides"


class TestConfigVariableOverrides:
    def test_without_variables_the_files_load_unchanged(self, config_file: str) -> None:
        assert ConfigContext.for_application(config_file).section("app.name", object) == "base"

    def test_a_variable_overrides_the_files(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__NAME", "from-variable")

        assert (
            ConfigContext.for_application(config_file).section("app.name", object)
            == "from-variable"
        )

    def test_the_variable_wins_over_the_environment_overlay(
        self, tmp_path: Path, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        overlay = tmp_path / "production.yaml"
        overlay.write_text(yaml.safe_dump({"app": {"name": "overlay"}}), encoding="utf-8")
        monkeypatch.setenv("LOOM__APP__NAME", "from-variable")

        context = ConfigContext.for_application(config_file, str(overlay))

        assert context.section("app.name", object) == "from-variable"

    def test_a_level_matches_the_declared_key_whatever_its_case(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__RESTTITLE", "Live")

        context = ConfigContext.for_application(config_file)

        assert context.section("app.restTitle", object) == "Live"
        assert context.raw("app.resttitle") is None

    def test_an_undeclared_key_of_a_known_section_is_added_in_lower_case(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__OBSERVABILITY__LOG__LEVEL", "DEBUG")

        assert (
            ConfigContext.for_application(config_file).section("observability.log.level", object)
            == "DEBUG"
        )

    @pytest.mark.parametrize(
        ("raw", "parsed"),
        [
            ("5", 5),
            ("false", False),
            ("[https://a.example, https://b.example]", ["https://a.example", "https://b.example"]),
            ("[1, 2]", [1, 2]),
        ],
    )
    def test_values_parse_like_an_omegaconf_dotlist(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, raw: str, parsed: Any
    ) -> None:
        monkeypatch.setenv("LOOM__APP__WORKERS", raw)

        assert ConfigContext.for_application(config_file).section("app.workers", object) == parsed


class TestConfigVariableRefusals:
    def test_a_section_neither_declared_nor_known_is_an_error_naming_the_variable(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APPP__NAME", "typo")

        with pytest.raises(ConfigError, match="LOOM__APPP__NAME"):
            ConfigContext.for_application(config_file)

    def test_an_empty_level_is_an_error_naming_the_variable(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP____NAME", "x")

        with pytest.raises(ConfigError, match="LOOM__APP____NAME"):
            ConfigContext.for_application(config_file)


class TestConfigOverrideLogging:
    def test_one_line_names_the_overridden_keys_and_never_their_values(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        monkeypatch.setenv("LOOM__APP__NAME", "value-one")
        monkeypatch.setenv("LOOM__APP__WORKERS", "77")

        with caplog.at_level(logging.INFO, logger=_LOGGER):
            ConfigContext.for_application(config_file)

        (message,) = CapturedLog(caplog, _LOGGER).rendered()
        assert "app.name" in message
        assert "app.workers" in message
        assert "value-one" not in message
        assert "77" not in message

    def test_no_line_without_overrides(
        self, config_file: str, caplog: pytest.LogCaptureFixture
    ) -> None:
        with caplog.at_level(logging.INFO, logger=_LOGGER):
            ConfigContext.for_application(config_file)

        assert [r for r in caplog.records if r.name == _LOGGER] == []


class TestUnparseableOverrideValue:
    def test_a_value_that_does_not_parse_is_an_error_naming_the_variable_not_the_value(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__WORKERS", "[unclosed-secret")

        with pytest.raises(ConfigError) as caught:
            ConfigContext.for_application(config_file)

        assert "LOOM__APP__WORKERS" in str(caught.value)
        assert "unclosed-secret" not in "".join(traceback.format_exception(caught.value))


class TestDeployedOperationalOverrides:
    @pytest.mark.parametrize(
        ("variable", "value", "key"),
        [
            ("LOOM__OBSERVABILITY__LOG__LEVEL", "DEBUG", "observability.log.level"),
            (
                "LOOM__OBSERVABILITY__LOG__NAMED_LEVELS__ASYNCIO",
                "WARNING",
                "observability.log.named_levels.asyncio",
            ),
            ("LOOM__CELERY__WORKER_CONCURRENCY", "8", "celery.worker_concurrency"),
            (
                "LOOM__SQL__CONNECTIONS__ANALYTICS__CONNECT_TIMEOUT",
                "5",
                "sql.connections.analytics.connect_timeout",
            ),
            ("LOOM__STORES__DEFAULT__POOL__SIZE", "1", "stores.default.pool.size"),
            ("LOOM__STORES__DEFAULT__POOL__MAX_OVERFLOW", "0", "stores.default.pool.max_overflow"),
            ("LOOM__STORES__DEFAULT__POOL__TIMEOUT", "5", "stores.default.pool.timeout"),
            ("LOOM__STORES__DEFAULT__POOL__RECYCLE", "300", "stores.default.pool.recycle"),
            ("LOOM__STORES__DEFAULT__CONNECT_TIMEOUT", "5", "stores.default.connect_timeout"),
            ("LOOM__STORES__DEFAULT__READ_TIMEOUT", "30", "stores.default.read_timeout"),
            ("LOOM__STORES__WAREHOUSE__POOL__SIZE", "1", "stores.warehouse.pool.size"),
            ("LOOM__STORES__SESSIONS__READ_TIMEOUT", "2", "stores.sessions.read_timeout"),
            ("LOOM__STORES__SESSIONS__CONNECT_TIMEOUT", "1", "stores.sessions.connect_timeout"),
            ("LOOM__STORES__SESSIONS__MAX_ATTEMPTS", "2", "stores.sessions.max_attempts"),
            ("LOOM__STORES__SESSIONS__POOL__SIZE", "8", "stores.sessions.pool.size"),
            ("LOOM__STORAGE__DYNAMODB__READ_TIMEOUT", "9", "storage.dynamodb.read_timeout"),
            ("LOOM__STORAGE__DYNAMODB__CONNECT_TIMEOUT", "1", "storage.dynamodb.connect_timeout"),
            ("LOOM__STORAGE__DYNAMODB__MAX_ATTEMPTS", "2", "storage.dynamodb.max_attempts"),
            (
                "LOOM__STORAGE__DYNAMODB__POOL__SIZE",
                "8",
                "storage.dynamodb.pool.size",
            ),
        ],
    )
    def test_a_deployed_environment_takes_overrides_of_loom_operational_keys(
        self,
        deployed_file: str,
        monkeypatch: pytest.MonkeyPatch,
        variable: str,
        value: str,
        key: str,
    ) -> None:
        monkeypatch.setenv(variable, value)

        assert (
            str(
                ConfigContext.for_application(
                    deployed_file, environment=Environment.PRODUCTION
                ).section(key, object)
            )
            == value
        )

    @pytest.mark.parametrize(
        ("variable", "value"),
        [
            ("LOOM__SHARED__AUDIENCE", "other"),
            ("LOOM__OBSERVABILITY__PROMETHEUS__ENABLED", "false"),
            ("LOOM__APP__REST__INTERFACES__ORDERS__PREFIX", "/admin"),
            ("LOOM__APP__CODE_PATH", "/tmp/elsewhere"),
            ("LOOM__APP__REST__AUTH__JWT__AUDIENCE", "other"),
            ("LOOM__CHECKS__SILENCED", "[loom.rest.E001]"),
            ("LOOM__APP__REST__DOCS_URL", "/docs"),
            ("LOOM__OBSERVABILITY__LOG__LEVELS", "DEBUG"),
            ("LOOM__SQL__CONNECTIONS__ANALYTICS__MAX_EXECUTION_TIME", "0"),
            ("LOOM__APP__REST__INTERFACES__ORDERS__FILTERABLE", "all"),
            ("LOOM__APP__REST__INTERFACES__ORDERS__SORTABLE", "[total]"),
            ("LOOM__STORES__SETTINGS__CURSORS__SIGNING", "unsigned"),
            ("LOOM__STORES__DEFAULT__URL", "postgresql+asyncpg://evil@db/app"),
            ("LOOM__STORES__DEFAULT__POOL__PRE_PING", "false"),
            ("LOOM__STORES__DEFAULT__BACKEND", "none"),
        ],
        ids=[
            "a key a reviewed key references, off the allowlist",
            "prometheus enabled",
            "interfaces",
            "code_path",
            "auth",
            "checks",
            "a documentation path",
            "a key one character off an allowlisted one",
            "the query time limit",
            "the columns a list route filters on",
            "the columns a list route sorts by",
            "cursor signing",
            "the database url",
            "the pre-ping safety check",
            "the backend of a store",
        ],
    )
    def test_a_deployed_environment_refuses_every_key_off_the_allowlist(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
    ) -> None:
        monkeypatch.setenv(variable, value)

        with pytest.raises(ConfigError, match=f"{variable}.*not overridable in 'production'"):
            ConfigContext.for_application(deployed_file, environment=Environment.PRODUCTION)

    def test_a_store_key_under_the_shared_settings_is_refused_naming_them(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__STORES__SETTINGS__POOL__SIZE", "1")

        with pytest.raises(
            ConfigError, match=r"LOOM__STORES__SETTINGS__POOL__SIZE.*stores\.settings"
        ):
            ConfigContext.for_application(deployed_file, environment=Environment.PRODUCTION)

    def test_an_entry_spelling_the_shared_settings_opens_one_of_their_keys(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        document = {
            **DEPLOYED_DOCUMENT,
            "config": {"overridable": ["stores.settings.rollback_timeout"]},
        }
        monkeypatch.setenv("LOOM__STORES__SETTINGS__ROLLBACK_TIMEOUT", "7")

        context = ConfigContext.for_application(
            yaml_tree.document(document), environment=Environment.PRODUCTION
        )

        assert context.section("stores.settings.rollback_timeout", object) == 7

    def test_the_files_extend_the_allowlist_under_config_overridable(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": ["app.rest.title"]}}
        monkeypatch.setenv("LOOM__APP__REST__TITLE", "Live")

        context = ConfigContext.for_application(
            yaml_tree.document(document), environment=Environment.PRODUCTION
        )

        assert context.section("app.rest.title", object) == "Live"


class TestDeployedJobService:
    @pytest.mark.parametrize("value", ["inline", "celery"])
    def test_a_deployed_environment_takes_a_built_in_job_service(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv("LOOM__APP__JOB_SERVICE", value)

        assert (
            ConfigContext.for_application(
                deployed_file, environment=Environment.PRODUCTION
            ).section("app.job_service", object)
            == value
        )

    @pytest.mark.parametrize("overridable", [[], ["app.job_service"]], ids=["loom", "the files"])
    @pytest.mark.parametrize(
        "value",
        ["evil.module:Backend", r'"evil.module\x3aBackend"', r'"evil.module\U0000003aBackend"'],
        ids=["plain", "hex escape", "unicode escape"],
    )
    def test_a_deployed_environment_refuses_a_job_service_class_reference(
        self,
        yaml_tree: YamlTree,
        monkeypatch: pytest.MonkeyPatch,
        overridable: list[str],
        value: str,
    ) -> None:
        path = yaml_tree.document({**DEPLOYED_DOCUMENT, "config": {"overridable": overridable}})
        monkeypatch.setenv("LOOM__APP__JOB_SERVICE", value)

        with pytest.raises(
            ConfigError, match="LOOM__APP__JOB_SERVICE sets 'app.job_service'"
        ) as info:
            ConfigContext.for_application(path, environment=Environment.PRODUCTION)

        assert "evil" not in str(info.value)

    def test_a_local_environment_takes_a_job_service_class_reference(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__JOB_SERVICE", "app.jobs:Backend")

        context = ConfigContext.for_application(config_file, environment=Environment.LOCAL)

        assert context.section("app.job_service", object) == "app.jobs:Backend"


class TestConfigOverridableAllowlist:
    def test_an_allowlist_entry_covers_one_key_and_not_its_siblings(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": ["app.rest.title"]}}
        monkeypatch.setenv("LOOM__APP__REST__TITLES", "Live")

        with pytest.raises(ConfigError, match="LOOM__APP__REST__TITLES"):
            ConfigContext.for_application(
                yaml_tree.document(document), environment=Environment.PRODUCTION
            )

    @pytest.mark.parametrize(
        "overridable",
        [["${oc.env:KEYS}"], "app.rest.title", ["app.rest.ti-tle"], ["app..title"]],
    )
    def test_config_overridable_must_be_a_literal_list_of_dotted_keys_in_any_environment(
        self, yaml_tree: YamlTree, overridable: object
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": overridable}}
        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match="config.overridable must be a literal list"):
            ConfigContext.for_application(path, environment=Environment.LOCAL)

    @pytest.mark.parametrize(
        "entry",
        [
            "*.level",
            "checks",
            "checks.silenced",
            "CHECKS.modules",
            "config.overridable",
            "config.*",
            "stores.settings.cursors.signing",
            "Stores.Settings.Cursors.current_key_id",
            "stores.settings.*.signing",
            "stores.*.cursors.signing",
            "stores.settings.cursors.keys.*.env",
            "stores.settings.encryption.current_key_id",
            "aws.url",
            "aws.*",
            "sqs.queues.default",
            "sqs.*.default",
            "services.*.trigger",
            "services.worker.trigger.job",
            "Services.worker.Trigger.identity.subject",
            "services.worker.trigger.identity.roles",
            "services.*.*.queue",
            "services.worker.stores",
            "services.*.stores",
            "Services.worker.Stores",
            "services.worker.secrets",
            "services.*.secrets",
            "secrets",
            "secrets.payment_api_key.ssm",
            "services.*.trigger.queue",
            "services.defaults.lambda.handler",
            "services.*.lambda.handler",
            "services.defaults.*.handler",
            "app.packages",
            "app.entry_points",
            "app.agents",
            "app.*",
        ],
    )
    def test_config_overridable_refuses_an_entry_that_opens_a_protected_key(
        self, yaml_tree: YamlTree, entry: str
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": ["app.rest.title", entry]}}
        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match=f"config.overridable entry {re.escape(repr(entry))}"):
            ConfigContext.for_application(path, environment=Environment.LOCAL)

    @pytest.mark.parametrize(
        "entry", ["app.code_path", "app.rest.auth.custom", "stores.default.backend"]
    )
    def test_config_overridable_accepts_other_keys_since_a_deploy_check_judges_the_merged_value(
        self, yaml_tree: YamlTree, entry: str
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": [entry]}}

        context = ConfigContext.for_application(
            yaml_tree.document(document), environment=Environment.PRODUCTION
        )

        assert context.raw("config.overridable") == [entry]

    @pytest.mark.parametrize("environment", list(Environment))
    def test_config_overridable_itself_can_never_be_overridden(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch, environment: Environment
    ) -> None:
        document = {**DEPLOYED_DOCUMENT, "config": {"overridable": ["app.rest.title"]}}
        path = yaml_tree.document(document)
        monkeypatch.setenv("LOOM__CONFIG__OVERRIDABLE", "[app.code_path]")

        with pytest.raises(
            ConfigError,
            match="LOOM__CONFIG__OVERRIDABLE overrides 'config.overridable'; config.overridable "
            "is declared only in the configuration files",
        ):
            ConfigContext.for_application(path, environment=environment)


class TestDeployedOverrideShapes:
    def test_a_local_environment_takes_any_leaf(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("LOOM__APP__CODE_PATH", "elsewhere")

        context = ConfigContext.for_application(deployed_file, environment=Environment.LOCAL)

        assert context.section("app.code_path", object) == "elsewhere"

    @pytest.mark.parametrize(
        ("variable", "value"),
        [("LOOM__APP__EXTRA", "{admin: true}"), ("LOOM__APP__EXTRA", "[1, {admin: true}]")],
    )
    def test_a_value_that_is_or_holds_a_mapping_is_refused(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
    ) -> None:
        monkeypatch.setenv(variable, value)

        with pytest.raises(ConfigError, match=f"{variable} is or holds a mapping"):
            ConfigContext.for_application(deployed_file, environment=Environment.LOCAL)

    @pytest.mark.parametrize(
        ("variable", "value"),
        [
            ("LOOM__APP__REST", ""),
            ("LOOM__APP", "null"),
            ("LOOM__APP__REST__DISABLE_ROUTES", "[]"),
            ("LOOM__APP__MATRIX", "[]"),
        ],
    )
    def test_a_structure_the_files_declare_cannot_be_replaced(
        self, deployed_file: str, monkeypatch: pytest.MonkeyPatch, variable: str, value: str
    ) -> None:
        monkeypatch.setenv(variable, value)

        with pytest.raises(ConfigError, match=f"{variable} targets"):
            ConfigContext.for_application(deployed_file, environment=Environment.LOCAL)

    @pytest.mark.parametrize(
        "value", ["!!int s3cr3t-value", "!!float s3cr3t-value", "!!timestamp 2024-02-30"]
    )
    def test_a_tagged_value_that_fails_to_construct_never_echoes_the_value(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv("LOOM__APP__NAME", value)

        with pytest.raises(ConfigError) as caught:
            ConfigContext.for_application(config_file)

        secret = value.split(" ", 1)[1]
        assert secret not in "".join(traceback.format_exception(caught.value))

    @pytest.mark.parametrize(
        "value",
        [
            "${oc.env:HOME}",
            "pre-${x}-post",
            '"${oc.env:DATABASE_URL}"',
            '"\\x24{oc.env:DATABASE_URL}"',
            "[a, '${oc.env:HOME}']",
        ],
    )
    def test_an_interpolation_in_a_value_is_refused_however_it_is_written(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, value: str
    ) -> None:
        monkeypatch.setenv("LOOM__APP__NAME", value)

        with pytest.raises(ConfigError, match="LOOM__APP__NAME"):
            ConfigContext.for_application(config_file)


class TestOverrideVariableGrammar:
    @pytest.mark.parametrize("section", ["LOGGER", "METRICS", "PARAMS"])
    def test_sections_no_application_loader_reads_are_unknown(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, section: str
    ) -> None:
        monkeypatch.setenv(f"LOOM__{section}__LEVEL", "DEBUG")

        with pytest.raises(ConfigError, match=f"LOOM__{section}__LEVEL"):
            ConfigContext.for_application(config_file)

    @pytest.mark.parametrize(
        "variable",
        ["LOOM__APP__NA.ME", "LOOM__APP__NAME[0]", "LOOM__APP__NA-ME", "LOOM__APP__NAMÉ"],
    )
    def test_a_level_outside_letters_digits_and_underscore_is_refused(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, variable: str
    ) -> None:
        monkeypatch.setenv(variable, "x")

        with pytest.raises(ConfigError, match=re.escape(variable)):
            ConfigContext.for_application(config_file)

    @pytest.mark.parametrize(
        "variables",
        [
            {"LOOM__APP__NAME": "a", "LOOM__app__name": "b"},
            {"LOOM__APP__EXTRA": "a", "LOOM__APP__EXTRA__INNER": "b"},
        ],
    )
    def test_two_variables_for_one_key_or_a_key_and_its_parent_are_refused(
        self, config_file: str, monkeypatch: pytest.MonkeyPatch, variables: dict[str, str]
    ) -> None:
        for name, value in variables.items():
            monkeypatch.setenv(name, value)

        with pytest.raises(ConfigError) as caught:
            ConfigContext.for_application(config_file)

        assert all(name in str(caught.value) for name in variables)

    def test_reaching_inside_an_interpolated_key_is_refused_without_resolving_it(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        calls: list[str] = []
        OmegaConf.register_new_resolver("overrides_probe", lambda key: calls.append(key) or {})
        path = tmp_path / "base.yaml"
        path.write_text("stores: ${overrides_probe:db}\napp: {name: x}\n", encoding="utf-8")
        monkeypatch.setenv("LOOM__STORES__POOL_PRE_PING", "false")
        try:
            with pytest.raises(ConfigError, match="LOOM__STORES__POOL_PRE_PING"):
                ConfigContext.for_application(str(path))
        finally:
            OmegaConf.clear_resolver("overrides_probe")

        assert calls == []


class TestRetiredKeysCannotReturn:
    def test_loading_an_application_file_refuses_a_retired_database_section(
        self, yaml_tree: YamlTree
    ) -> None:
        path = yaml_tree.document({"app": {"name": "x"}, "database": {"url": "sqlite://"}})

        with pytest.raises(ConfigError, match=r"database was removed.*stores\.default"):
            ConfigContext.for_application(path, environment=Environment.LOCAL)

    def test_loading_an_application_file_refuses_the_retired_lambda_section(
        self, yaml_tree: YamlTree
    ) -> None:
        path = yaml_tree.document({"app": {"name": "x"}, "lambda": {"functions": {}}})

        with pytest.raises(ConfigError) as error:
            ConfigContext.for_application(path, environment=Environment.LOCAL)

        assert str(error.value) == (
            "lambda was removed; declare each function as services.<name>, its settings under "
            "runtime with kind: lambda, and move lambda.defaults and lambda.handler to "
            "services.defaults.lambda"
        )

    def test_every_retired_section_is_named_at_once(self, yaml_tree: YamlTree) -> None:
        document = {"app": {"name": "x"}, "database": {"url": "sqlite://"}, "lambda": {"a": 1}}
        path = yaml_tree.document(document)

        with pytest.raises(ConfigError, match=r"database was removed.*; lambda was removed"):
            ConfigContext.for_application(path, environment=Environment.LOCAL)

    def test_an_override_cannot_bring_a_retired_key_back(
        self, yaml_tree: YamlTree, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        path = yaml_tree.document({"app": {"name": "x"}, "persistence": {"cursors": {}}})
        monkeypatch.setenv("LOOM__PERSISTENCE__BACKEND", "mongo")

        with pytest.raises(ConfigError, match=r"persistence\.backend was removed"):
            ConfigContext.for_application(path, environment=Environment.LOCAL)


class TestOverrideErrorPrecedence:
    @pytest.mark.parametrize(
        ("first", "second", "error"),
        [
            ("LOOM__APP__NAME", "LOOM__app__name", (ConfigError, "set the same key")),
            ("LOOM__APP__ENTRY", "LOOM__CONFIG__EXTRA", (ConfigError, "where it is reviewed")),
            ("LOOM__APP__JOB_SERVICE", "LOOM__APP__ENTRY", (TypeError, "incompatible container")),
        ],
        ids=["collision-before-allowlist", "allowlist-before-parse", "merge-in-key-order"],
    )
    def test_first_error(
        self,
        yaml_tree: YamlTree,
        monkeypatch: pytest.MonkeyPatch,
        first: str,
        second: str,
        error: tuple[type[Exception], str],
    ) -> None:
        yaml_tree({"base.yaml": "config: {}\napp: [sample]\n"})
        monkeypatch.setenv(first, "[")
        monkeypatch.setenv(second, "jobs")
        kind, message = error
        path = yaml_tree.path("base.yaml")

        with pytest.raises(kind, match=message):
            ConfigContext.for_application(path, environment=Environment.PRODUCTION)
