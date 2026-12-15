"""Decode the versioned deployment manifest."""

import msgspec
import pytest

from loom.serverless.aws.lambda_.manifest import DeployManifest
from loom.testing import make


class TestDeployManifest:
    @pytest.mark.parametrize(
        ("version", "message"),
        [
            ({"manifest_version": 2}, r"Invalid enum value 2 - at `\$\.manifest_version`"),
            ({}, "missing required field `manifest_version`"),
        ],
        ids=["version-2", "missing-version"],
    )
    def test_requires_the_current_manifest_version(
        self, version: dict[str, int], message: str
    ) -> None:
        payload = msgspec.json.encode(
            {
                **version,
                "environment": "prod",
                "handler": "orders.handler",
                "code_path": "src",
                "queues": {},
                "functions": {},
            }
        )

        with pytest.raises(msgspec.ValidationError, match=message):
            msgspec.json.decode(payload, type=DeployManifest)

    def test_a_version_3_manifest_round_trips(self) -> None:
        manifest = make(DeployManifest, manifest_version=3)

        decoded = msgspec.json.decode(msgspec.json.encode(manifest), type=DeployManifest)

        assert decoded == manifest
