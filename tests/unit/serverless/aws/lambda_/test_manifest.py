"""Decode manifests emitted by the deployment CLI."""

from pathlib import Path

import msgspec
import pytest

from loom.serverless.aws.lambda_.manifest import DeployManifest

_PAYLOADS = Path(__file__).with_name("payloads")


class TestManifestPayloads:
    @pytest.mark.parametrize(
        ("name", "message"),
        [
            ("v4-before-782", "memory_mb"),
            ("v4-after-782", "Invalid enum value 4"),
        ],
        ids=["v4-before-782", "v4-after-782"],
    )
    def test_an_older_payload_is_refused(self, name: str, message: str) -> None:
        payload = (_PAYLOADS / f"{name}.json").read_bytes()

        with pytest.raises(msgspec.ValidationError, match=message):
            msgspec.json.decode(payload, type=DeployManifest)

    def test_a_v5_payload_round_trips(self) -> None:
        payload = (_PAYLOADS / "v5.json").read_bytes()

        manifest = msgspec.json.decode(payload, type=DeployManifest)

        assert (
            msgspec.json.format(msgspec.json.encode(manifest, order="sorted"), indent=2) + b"\n"
            == payload
        )
