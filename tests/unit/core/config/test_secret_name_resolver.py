"""``${secrets:<name>}``: loom's own resolver, a reference to the secret and never its value."""

from __future__ import annotations

import subprocess
import sys

import pytest

from loom.core.config import ConfigContext, ConfigError
from loom.core.config.loader import load_config
from loom.core.model.redaction import Secret, SecretRef
from tests.helpers.aws_island import FakeAwsIsland


class StubResolver:
    def __init__(self, name: str, prefix: str) -> None:
        self._name = name
        self._prefix = prefix

    @property
    def name(self) -> str:
        return self._name

    def resolve(self, key: str) -> object:
        return f"{self._prefix}:{key}"


class TestSecretNameResolver:
    def test_every_load_resolves_a_secret_to_an_unbound_reference(
        self, secrets_yaml: str, island: FakeAwsIsland
    ) -> None:
        config = load_config(secrets_yaml)

        assert config.token == SecretRef("k")
        assert island.sessions == []

    def test_a_context_built_from_a_mapping_resolves_a_secret_to_a_reference(self) -> None:
        config = ConfigContext.from_dict({"secrets": {"k": {"value": "v"}}, "t": "${secrets:k}"})

        assert config.section("t", Secret[str]).reveal() == "v"

    def test_a_resolver_named_secrets_is_refused(self, secrets_yaml: str) -> None:
        resolver = StubResolver("secrets", "vault")

        with pytest.raises(ConfigError, match="a resolver may not be named 'secrets'"):
            load_config(secrets_yaml, resolvers=[resolver])

    def test_a_resolver_of_another_name_is_registered(self, plain_yaml: str) -> None:
        config = load_config(plain_yaml, resolvers=[StubResolver("vault", "v")])

        assert ConfigContext(config).section("app.name", str) == "demo"

    def test_importing_config_package_does_not_import_omegaconf(self) -> None:
        script = "import sys; import loom.core.config; print('omegaconf' in sys.modules)"

        result = subprocess.run(
            [sys.executable, "-c", script], capture_output=True, text=True, check=True
        )

        assert result.stdout.strip() == "False"
