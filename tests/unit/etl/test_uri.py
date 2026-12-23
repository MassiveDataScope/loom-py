"""is_cloud_path tells a cloud URI from a local path; join_uri joins one."""

from __future__ import annotations

import pytest

from loom.etl._uri import is_cloud_path, join_uri


class TestCloudPath:
    @pytest.mark.parametrize(
        "path", ["s3://bucket/key", "GS://bucket", "abfss://container@account/path", "r2://b/k"]
    )
    def test_a_supported_scheme_is_a_cloud_path(self, path: str) -> None:
        assert is_cloud_path(path)

    @pytest.mark.parametrize(
        "path", ["/srv/etl/config.yaml", "config.yaml", "file:///tmp/x", "ftp://h/x"]
    )
    def test_a_local_path_or_another_scheme_is_not(self, path: str) -> None:
        assert not is_cloud_path(path)


class TestJoinUri:
    @pytest.mark.parametrize(
        ("base", "parts", "joined"),
        [
            pytest.param("s3://lake/", ("raw", "orders"), "s3://lake/raw/orders", id="cloud"),
            pytest.param("/lake", ("/raw/", "orders"), "/lake/raw/orders", id="padded_parts"),
            pytest.param("", ("raw",), "/raw", id="empty_base_joins_from_root"),
            pytest.param("", (), "/", id="empty_base_and_parts"),
        ],
    )
    def test_parts_are_joined_by_single_slashes(
        self, base: str, parts: tuple[str, ...], joined: str
    ) -> None:
        assert join_uri(base, *parts) == joined
