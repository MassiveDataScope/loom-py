"""Unit tests for Polars checkpoint append schema alignment."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import fsspec.core as fsspec_core
import polars as pl
import pytest

from loom.core.model.redaction import Dsn, RedactedMap
from loom.etl.engines.polars._checkpoint import PolarsCheckpointIO
from loom.etl.engines.polars.engine import PolarsEtlEngine
from loom.etl.storage._config import StorageConfig, TempConfig
from loom.testing import make


class TestCheckpointPolarsWriter:
    def test_each_writer_keeps_one_file_named_after_it(self, tmp_path: Path) -> None:
        backend = PolarsCheckpointIO(storage_options={})

        for writer in ("StoreStep", "WebStep", "WebStep"):
            backend.write("orders", str(tmp_path), pl.LazyFrame({"id": [1]}), writer=writer)

        assert [p.name for p in tmp_path.iterdir()] == ["orders"]
        assert sorted(p.name for p in (tmp_path / "orders").iterdir()) == [
            "StoreStep.arrow",
            "WebStep.arrow",
        ]

    @pytest.mark.parametrize("codes", [[None, "x"], ["x", None]], ids=["first", "last"])
    def test_a_column_without_values_takes_the_type_of_the_other_writer(
        self, codes: list[str | None]
    ) -> None:
        parts = [pl.LazyFrame({"code": [code]}) for code in codes]

        rows = PolarsCheckpointIO({}).union("orders", parts).collect()

        assert rows["code"].to_list() == codes

    def test_a_single_write_is_one_file_named_after_the_intermediate(self, tmp_path: Path) -> None:
        backend = PolarsCheckpointIO(storage_options={})

        backend.write("orders", str(tmp_path), pl.LazyFrame({"id": [1]}), writer=None)

        assert [p.name for p in tmp_path.iterdir()] == ["orders.arrow"]
        assert backend.probe("orders", str(tmp_path), writer=None).collect().to_dicts() == [
            {"id": 1}
        ]

    def test_an_overwrite_keeps_its_own_columns(self, tmp_path: Path) -> None:
        backend = PolarsCheckpointIO(storage_options={})
        backend.write("orders", str(tmp_path), pl.LazyFrame({"id": [1]}), writer=None)

        backend.write("orders", str(tmp_path), pl.LazyFrame({"code": ["a"]}), writer=None)

        assert backend.probe("orders", str(tmp_path), writer=None).collect().to_dicts() == [
            {"code": "a"}
        ]

    def test_write_passes_encryption_to_sink_and_rename(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Both halves of the atomic write must carry the declared SSE options.

        ``sink_ipc`` writes the temp object through object_store and the rename is a
        server-side copy through fsspec; if either misses the CMK the surviving
        object ends up under the bucket default key.
        """
        seen_fsspec: dict[str, object] = {}
        mock_fs = MagicMock()

        def _url_to_fs(_path: str, **kwargs: object) -> tuple[object, str]:
            seen_fsspec.update(kwargs)
            return mock_fs, "/bucket/tmp/orders.arrow.writing"

        monkeypatch.setattr(fsspec_core, "url_to_fs", _url_to_fs)

        frame = MagicMock(spec=pl.LazyFrame)
        declared = {
            "aws_server_side_encryption": "aws:kms",
            "aws_sse_kms_key_id": "alias/loom-temp",
            "aws_sse_bucket_key_enabled": "true",
        }
        config = make(
            StorageConfig,
            temp=make(
                TempConfig, root=Dsn("s3://bucket/tmp"), storage_options=RedactedMap(declared)
            ),
        )
        backend = PolarsEtlEngine().for_run(config).checkpoint_io()
        backend.write("orders", "s3://bucket/tmp", frame, writer=None)

        frame.sink_ipc.assert_called_once()
        assert frame.sink_ipc.call_args.kwargs["storage_options"] == declared
        assert seen_fsspec == {
            "use_listings_cache": False,
            "s3_additional_kwargs": {
                "ServerSideEncryption": "aws:kms",
                "SSEKMSKeyId": "alias/loom-temp",
                "BucketKeyEnabled": True,
            },
        }
        mock_fs.rename.assert_called_once()

    @pytest.mark.parametrize(
        ("base", "memory_map"),
        [
            ("s3://bucket/tmp", False),
            ("r2://bucket/tmp", False),
            ("S3://bucket/tmp", False),
            ("abfss://container@account/tmp", False),
            ("/local/tmp", True),
        ],
    )
    def test_probe_memory_maps_a_local_file_and_never_declares_encryption(
        self, monkeypatch: pytest.MonkeyPatch, base: str, memory_map: bool
    ) -> None:
        mock_fs = MagicMock()
        mock_fs.exists.return_value = True
        monkeypatch.setattr(fsspec_core, "url_to_fs", lambda *_a, **_k: (mock_fs, "/bucket/tmp"))
        scans: list[tuple[str, dict[str, object]]] = []
        monkeypatch.setattr(pl, "scan_ipc", lambda path, **kwargs: scans.append((path, kwargs)))

        PolarsCheckpointIO({"aws_server_side_encryption": "aws:kms"}).probe(
            "orders", base, writer=None
        )

        assert scans == [(f"{base}/orders.arrow", {"memory_map": memory_map})]
