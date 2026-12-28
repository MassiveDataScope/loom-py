"""Decode the versioned deployment manifest."""

import msgspec
import pytest

from loom.serverless.aws.lambda_.manifest import DeployManifest
from loom.testing import make


class TestDeployManifest:
    @pytest.mark.parametrize(
        ("version", "message"),
        [
            ({"manifest_version": 3}, r"Invalid enum value 3 - at `\$\.manifest_version`"),
            ({"manifest_version": 4}, r"Invalid enum value 4 - at `\$\.manifest_version`"),
            ({"manifest_version": 5}, r"Invalid enum value 5 - at `\$\.manifest_version`"),
            ({}, "missing required field `manifest_version`"),
        ],
        ids=["version-3", "version-4", "version-5", "missing-version"],
    )
    def test_requires_the_current_manifest_version(
        self, version: dict[str, int], message: str
    ) -> None:
        payload = msgspec.json.encode(
            {
                **version,
                "environment": "prod",
                "code_path": "src",
                "queues": {},
                "services": {},
            }
        )

        with pytest.raises(msgspec.ValidationError, match=message):
            msgspec.json.decode(payload, type=DeployManifest)

    def test_a_version_6_manifest_round_trips(self) -> None:
        manifest = make(DeployManifest, manifest_version=6)

        decoded = msgspec.json.decode(msgspec.json.encode(manifest), type=DeployManifest)

        assert decoded == manifest
