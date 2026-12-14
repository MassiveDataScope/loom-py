"""Written authentication in Lambda declarations and HTTP functions."""

from __future__ import annotations

from collections.abc import Callable
from typing import cast

import msgspec
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.convert import dump_config
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.redaction import RedactedMap
from loom.serverless.aws.lambda_.functions import HttpTrigger, LambdaConfig
from loom.serverless.aws.lambda_.interfaces import HttpFunction


class TestWrittenLambdaAuth:
    @pytest.mark.parametrize("display", [repr, str, dump_config], ids=["repr", "str", "dump"])
    def test_lambda_config_displays_masked_keys(
        self,
        written_lambda_auth: ConfigContext,
        auth_canary: str,
        display: Callable[[object], object],
    ) -> None:
        config = LambdaConfig.declared_in(written_lambda_auth)

        rendered = str(display(config))

        assert auth_canary not in rendered
        assert "***" in rendered

    @pytest.mark.parametrize(
        "encode", [msgspec.json.encode, msgspec.to_builtins], ids=["json", "builtins"]
    )
    def test_native_serialization_refuses_written_auth(
        self,
        written_lambda_auth: ConfigContext,
        auth_canary: str,
        encode: Callable[[object], object],
    ) -> None:
        config = LambdaConfig.declared_in(written_lambda_auth)

        with pytest.raises(TypeError, match="RedactedMap") as error:
            encode(config)

        assert auth_canary not in str(error.value)

    def test_config_decode_refuses_a_blank_trigger_key(
        self, written_lambda_auth: ConfigContext, auth_canary: str
    ) -> None:
        functions = written_lambda_auth.raw("lambda.functions")
        functions["admin"]["trigger"]["auth"] = {"jwt": {"secret": "", "secret_path": auth_canary}}

        with pytest.raises(
            ConfigError, match=r"a secret entry must not be empty.*trigger\.auth"
        ) as error:
            LambdaConfig.declared_in(ConfigContext.from_dict({"lambda": {"functions": functions}}))

        assert auth_canary not in str(error.value)


class TestHttpTrigger:
    def test_direct_construction_refuses_an_unwrapped_auth_mapping(self, auth_canary: str) -> None:
        raw_auth = {"jwt": {"secret": auth_canary}}

        with pytest.raises(InvalidType, match="auth must be RedactedMap") as error:
            HttpTrigger(interfaces=("OrdersInterface",), auth=cast(RedactedMap, raw_auth))

        assert auth_canary not in str(error.value)


class TestHttpFunction:
    def test_direct_construction_refuses_an_unwrapped_auth_mapping(self, auth_canary: str) -> None:
        raw_auth = {"jwt": {"secret": auth_canary}}

        with pytest.raises(InvalidType, match="auth must be RedactedMap") as error:
            HttpFunction(name="admin", auth=cast(RedactedMap, raw_auth))

        assert auth_canary not in str(error.value)

    def test_constructor_requires_keyword_arguments(self) -> None:
        with pytest.raises(TypeError):
            HttpFunction("admin")  # type: ignore[misc]

    def test_constructor_requires_a_function_name_for_an_override(self) -> None:
        with pytest.raises(InvalidValue, match="auth override requires a function name"):
            HttpFunction(auth=RedactedMap.empty())

    @pytest.mark.parametrize(
        ("name", "section"),
        [("admin", "lambda.functions.admin.trigger.auth"), ("public", None)],
        ids=["override", "inherited"],
    )
    def test_auth_section_of_a_declared_function(
        self, written_lambda_auth: ConfigContext, name: str, section: str | None
    ) -> None:
        assert HttpFunction.from_config(written_lambda_auth, name).auth_section == section
