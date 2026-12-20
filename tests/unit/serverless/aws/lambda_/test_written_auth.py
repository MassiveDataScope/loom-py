"""Written authentication in service declarations and HTTP services."""

from __future__ import annotations

from collections.abc import Callable
from typing import cast

import msgspec
import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.convert import dump_config
from loom.core.errors import InvalidType, InvalidValue
from loom.core.model.redaction import RedactedMap
from loom.serverless.aws.lambda_.interfaces import HttpService
from loom.serverless.aws.lambda_.services import HttpTrigger, ServicesConfig


class TestWrittenServiceAuth:
    @pytest.mark.parametrize("display", [repr, str, dump_config], ids=["repr", "str", "dump"])
    def test_lambda_config_displays_masked_keys(
        self,
        written_lambda_auth: ConfigContext,
        auth_canary: str,
        display: Callable[[object], object],
    ) -> None:
        config = ServicesConfig.declared_in(written_lambda_auth)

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
        config = ServicesConfig.declared_in(written_lambda_auth)

        with pytest.raises(TypeError, match="RedactedMap") as error:
            encode(config)

        assert auth_canary not in str(error.value)

    def test_config_decode_refuses_a_blank_trigger_key(
        self, written_lambda_auth: ConfigContext, auth_canary: str
    ) -> None:
        services = written_lambda_auth.raw("services")
        services["admin"]["trigger"]["auth"] = {"jwt": {"secret": "", "secret_path": auth_canary}}

        with pytest.raises(
            ConfigError, match=r"a secret entry must not be empty.*trigger\.auth"
        ) as error:
            ServicesConfig.declared_in(ConfigContext.from_dict({"services": services}))

        assert auth_canary not in str(error.value)


class TestHttpTrigger:
    def test_direct_construction_refuses_an_unwrapped_auth_mapping(self, auth_canary: str) -> None:
        raw_auth = {"jwt": {"secret": auth_canary}}

        with pytest.raises(InvalidType, match="auth must be RedactedMap") as error:
            HttpTrigger(interfaces=("OrdersInterface",), auth=cast(RedactedMap, raw_auth))

        assert auth_canary not in str(error.value)


class TestHttpService:
    def test_direct_construction_refuses_an_unwrapped_auth_mapping(self, auth_canary: str) -> None:
        raw_auth = {"jwt": {"secret": auth_canary}}

        with pytest.raises(InvalidType, match="auth must be RedactedMap") as error:
            HttpService(name="admin", auth=cast(RedactedMap, raw_auth))

        assert auth_canary not in str(error.value)

    def test_constructor_requires_keyword_arguments(self) -> None:
        with pytest.raises(TypeError):
            HttpService("admin")  # type: ignore[misc]

    def test_constructor_requires_a_service_name_for_an_override(self) -> None:
        with pytest.raises(InvalidValue, match="auth override requires a service name"):
            HttpService(auth=RedactedMap.empty())

    @pytest.mark.parametrize(
        ("name", "section"),
        [("admin", "services.admin.trigger.auth"), ("public", None)],
        ids=["override", "inherited"],
    )
    def test_auth_section_of_a_declared_service(
        self, written_lambda_auth: ConfigContext, name: str, section: str | None
    ) -> None:
        assert HttpService.from_config(written_lambda_auth, name).auth_section == section
