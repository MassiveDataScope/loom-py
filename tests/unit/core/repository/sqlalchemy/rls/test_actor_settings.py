"""The provider writes who acts and under which trace into every transaction."""

from __future__ import annotations

import pytest

from loom.core.identity import ON_BEHALF_OF_ATTRIBUTE, Identity
from loom.core.identity.context import IdentityContext
from loom.core.model.scoped import ScopedTables
from loom.core.tracing.context import active_trace_id
from loom.stores.sqlalchemy.rls.provider import (
    ACTOR_MECHANISM,
    ACTOR_ON_BEHALF_OF,
    ACTOR_SUBJECT,
    TRACE_ID,
    DeferredScopedSettings,
)
from loom.testing import make

_ACTOR_KEYS = (ACTOR_SUBJECT, ACTOR_MECHANISM, ACTOR_ON_BEHALF_OF, TRACE_ID)


def _provider(application_settings=None):
    return DeferredScopedSettings({}, path="stores.default").provider(
        ScopedTables(), application_settings
    )


class TestActorSettings:
    def test_an_anonymous_transaction_writes_every_actor_key_empty(self) -> None:
        settings = _provider()()

        assert {key: settings[key] for key in _ACTOR_KEYS} == dict.fromkeys(_ACTOR_KEYS, "")

    def test_the_identity_and_trace_reach_the_transaction(self) -> None:
        with (
            IdentityContext.as_transport_caller(make(Identity, subject="ana", mechanism="jwt")),
            active_trace_id("trace-1"),
        ):
            settings = _provider()()

        assert settings[ACTOR_SUBJECT] == "ana"
        assert settings[ACTOR_MECHANISM] == "jwt"
        assert settings[ACTOR_ON_BEHALF_OF] == ""
        assert settings[TRACE_ID] == "trace-1"

    def test_delegation_comes_only_from_the_reserved_attribute(self) -> None:
        identity = Identity(
            subject="svc:invoices",
            mechanism="lambda:f:s3",
            attributes={ON_BEHALF_OF_ATTRIBUTE: "ana", "on_behalf_of": "mallory"},
        )
        with IdentityContext.as_transport_caller(identity):
            settings = _provider()()

        assert settings[ACTOR_ON_BEHALF_OF] == "ana"

    def test_an_application_key_under_the_loom_namespace_is_refused(self) -> None:
        provider = _provider(lambda: {"loom.actor.subject": "forged"})

        with pytest.raises(
            ValueError, match="application settings may not use the loom. namespace"
        ):
            provider()

    def test_application_keys_outside_the_loom_namespace_are_kept(self) -> None:
        settings = _provider(lambda: {"app.tenant": "t1"})()

        assert settings["app.tenant"] == "t1"
