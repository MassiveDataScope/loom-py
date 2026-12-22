"""Tests for ``resolvers=`` and the built-in resolver defaults in ``create_app``."""

from __future__ import annotations

from pathlib import Path

import pytest

from loom.core.config import ConfigError
from loom.http.fastapi.app import create_app
from tests.helpers.aws_island import FakeAwsIsland
from tests.helpers.composition import write_project
from tests.unit._resolver_stubs import MappingResolver

pytestmark = pytest.mark.usefixtures("clear_builtin_resolvers")


class TestUserResolver:
    def test_user_resolver_reaches_the_app(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path, rest={"title": "${stub:title}"})

        app = create_app(
            config_path, resolvers=[MappingResolver("stub", {"title": "Resolved API"})]
        )

        assert app.title == "Resolved API"

    def test_a_user_resolver_named_secrets_is_refused(self, tmp_path: Path) -> None:
        config_path = write_project(tmp_path)

        resolvers = [MappingResolver("secrets", {"title": "vault"})]

        with pytest.raises(ConfigError, match="a resolver may not be named 'secrets'"):
            create_app(config_path, resolvers=resolvers)


class TestSecretsPlaceholder:
    def test_a_secret_read_into_the_title_is_refused_without_fetching_it(
        self, tmp_path: Path, island: FakeAwsIsland
    ) -> None:
        config_path = write_project(
            tmp_path,
            rest={"title": "${secrets:title}"},
            sections={"secrets": {"title": {"secretsmanager": "/api/title"}}},
        )

        with pytest.raises(ConfigError, match=r"app\.rest\.title reads secret 'title'"):
            create_app(config_path)
        assert island.sessions == []

    def test_no_aws_client_without_placeholders(
        self, tmp_path: Path, island: FakeAwsIsland
    ) -> None:
        config_path = write_project(tmp_path)

        assert create_app(config_path) is not None
        assert island.sessions == []
