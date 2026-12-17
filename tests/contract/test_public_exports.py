"""Export contracts for the public API reference."""

from importlib import import_module

import pytest

from loom.core import environment


class TestPublicExports:
    @pytest.mark.parametrize(
        ("package", "name"),
        [
            ("config", "default_resolvers"),
            ("config", "expand_config_glob"),
            ("config", "is_cloud_uri"),
            ("config", "merge_resolvers"),
            ("config", "parse_failure_detail"),
            ("config", "with_default_resolvers"),
            ("logger", "current_log_fields"),
            ("stores.repository", "get_repository_registration"),
            ("stores.repository", "require_cursor_sort"),
        ],
        ids=str,
    )
    def test_internal_names_are_absent(self, package: str, name: str) -> None:
        assert not hasattr(import_module(f"loom.core.{package}"), name)

    def test_environment_exports_only_the_selector(self) -> None:
        assert environment.__all__ == ["Environment"]
