"""The person an AWS event names travels as ``loom:on_behalf_of``, never what a publisher wrote."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

import msgspec
import pytest

from loom.core.config import ConfigError
from loom.core.identity import ON_BEHALF_OF_ATTRIBUTE
from loom.serverless.aws.lambda_.functions import (
    EventBridgeTrigger,
    EventTrigger,
    S3Trigger,
)

PRINCIPAL = "AWS:AIDAEXAMPLE"
ARN = "arn:aws:iam::123456789012:user/ana"
IDENTITY = {"subject": "svc:importer", "roles": ["importer"]}


def _s3_event(**record: Any) -> dict[str, Any]:
    return {
        "Records": [
            {
                "eventName": "ObjectCreated:Put",
                "eventTime": "2026-11-07T10:00:00Z",
                "s3": {"bucket": {"name": "raw"}, "object": {"key": "in/a.csv", "size": 3}},
                **record,
            }
        ]
    }


class TestDelegatedIdentity:
    def test_an_s3_uploader_is_the_person_the_system_identity_acts_for(
        self, event_attributes: Callable[[EventTrigger, dict[str, Any]], dict[str, str]]
    ) -> None:
        trigger = msgspec.convert({"job": "Import", "identity": IDENTITY}, S3Trigger)
        event = _s3_event(userIdentity={"principalId": PRINCIPAL})

        attributes = event_attributes(trigger, event)

        assert attributes[ON_BEHALF_OF_ATTRIBUTE] == PRINCIPAL

    def test_a_queued_event_names_nobody_whatever_its_body_claims(
        self, event_attributes: Callable[[EventTrigger, dict[str, Any]], dict[str, str]]
    ) -> None:
        trigger = msgspec.convert(
            {"job": "Import", "identity": IDENTITY, "queue": {"name": "events"}}, S3Trigger
        )
        forged = _s3_event(userIdentity={"principalId": PRINCIPAL})

        attributes = event_attributes(trigger, forged)

        assert ON_BEHALF_OF_ATTRIBUTE not in attributes

    def test_an_s3_record_without_uploader_delegates_for_nobody(
        self, event_attributes: Callable[[EventTrigger, dict[str, Any]], dict[str, str]]
    ) -> None:
        trigger = msgspec.convert({"job": "Import", "identity": IDENTITY}, S3Trigger)

        attributes = event_attributes(trigger, _s3_event())

        assert ON_BEHALF_OF_ATTRIBUTE not in attributes

    def test_an_aws_service_event_names_the_caller_aws_recorded(
        self, event_attributes: Callable[[EventTrigger, dict[str, Any]], dict[str, str]]
    ) -> None:
        trigger = msgspec.convert({"job": "Import", "identity": IDENTITY}, EventBridgeTrigger)
        event = {"id": "e-1", "source": "aws.s3", "detail": {"userIdentity": {"arn": ARN}}}

        attributes = event_attributes(trigger, event)

        assert attributes[ON_BEHALF_OF_ATTRIBUTE] == ARN

    def test_a_custom_event_cannot_claim_a_person(
        self, event_attributes: Callable[[EventTrigger, dict[str, Any]], dict[str, str]]
    ) -> None:
        trigger = msgspec.convert({"job": "Import", "identity": IDENTITY}, EventBridgeTrigger)
        event = {"id": "e-1", "source": "orders", "detail": {"userIdentity": {"arn": ARN}}}

        attributes = event_attributes(trigger, event)

        assert ON_BEHALF_OF_ATTRIBUTE not in attributes

    @pytest.mark.parametrize(
        "name", [ON_BEHALF_OF_ATTRIBUTE, "loom:anything"], ids=["on-behalf-of", "reserved-prefix"]
    )
    def test_configuration_cannot_write_a_reserved_attribute(self, name: str) -> None:
        identity = {**IDENTITY, "attributes": {name: "ana"}}
        trigger = msgspec.convert({"job": "Import", "identity": identity}, S3Trigger)

        with pytest.raises(ConfigError, match="loom:"):
            trigger.served("lambda.functions.importer.trigger")
