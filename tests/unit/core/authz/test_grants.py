from __future__ import annotations

import operator
from collections.abc import Callable, Collection
from datetime import UTC, datetime, timedelta, timezone

import pytest

from loom.core.authz import (
    Grant,
    GrantSource,
    InMemoryGrantSource,
    Permission,
    Role,
    RoleCatalog,
    Scope,
    SubjectGrants,
)
from loom.testing import make

ROOT = make(Scope, path=())
TENANT = make(Scope, path=("T",))
ADA_VIEWER = make(Grant, subject="ada", role="viewer", scope=TENANT)
BOB_ADMIN = make(Grant, subject="bob", role="admin", scope=ROOT)


class TestGrant:
    @pytest.mark.parametrize(
        ("subject", "role"),
        [("", "viewer"), ("ada", ""), ("ada", "two words")],
        ids=["empty-subject", "empty-role", "role-with-space"],
    )
    def test_rejects_empty_subject_or_invalid_role(self, subject: str, role: str) -> None:
        scope = ROOT

        with pytest.raises(ValueError):
            Grant(subject, role, scope)

    def test_rejects_a_scope_given_as_text(self) -> None:
        with pytest.raises(TypeError, match="Scope"):
            Grant("ada", "viewer", "/T")  # type: ignore[arg-type]

    def test_rejects_a_naive_expiry(self) -> None:
        scope = ROOT
        naive = datetime(2030, 1, 1)

        with pytest.raises(ValueError, match="timezone-aware"):
            Grant("ada", "viewer", scope, naive)

    def test_rejects_an_expiry_that_is_not_a_datetime(self) -> None:
        scope = ROOT

        with pytest.raises(TypeError, match="datetime"):
            Grant("ada", "viewer", scope, "2030-01-01")  # type: ignore[arg-type]

    def test_expiry_defaults_to_never(self) -> None:
        assert ADA_VIEWER.expires_at is None

    def test_expiry_takes_part_in_equality_and_hashing(self) -> None:
        utc = datetime(2030, 1, 1, 12, tzinfo=UTC)
        madrid = utc.astimezone(timezone(timedelta(hours=2)))
        expiring = make(Grant, subject="ada", role="viewer", scope=TENANT, expires_at=utc)

        local_expiry = make(Grant, subject="ada", role="viewer", scope=TENANT, expires_at=madrid)
        assert expiring == local_expiry
        assert hash(expiring) == hash(local_expiry)
        assert expiring != ADA_VIEWER
        assert len({expiring, ADA_VIEWER}) == 2

    def test_orders_grants_that_differ_only_in_expiry(self) -> None:
        early = make(
            Grant,
            subject="ada",
            role="viewer",
            scope=TENANT,
            expires_at=datetime(2030, 1, 1, tzinfo=UTC),
        )
        late = make(
            Grant,
            subject="ada",
            role="viewer",
            scope=TENANT,
            expires_at=datetime(2031, 1, 1, tzinfo=UTC),
        )

        assert sorted([late, ADA_VIEWER, early]) == [ADA_VIEWER, early, late]
        assert sorted([early, late, ADA_VIEWER]) == [ADA_VIEWER, early, late]
        assert ADA_VIEWER < early <= early < late
        assert late > early >= early > ADA_VIEWER

    def test_orders_by_subject_role_and_scope_before_expiry(self) -> None:
        expiring = make(
            Grant,
            subject="ada",
            role="viewer",
            scope=TENANT,
            expires_at=datetime(2030, 1, 1, tzinfo=UTC),
        )

        assert expiring < BOB_ADMIN
        assert make(Grant, subject="ada", role="admin", scope=make(Scope, path=("Z",))) < expiring
        assert expiring < make(Grant, subject="ada", role="viewer", scope=make(Scope, path=("U",)))

    @pytest.mark.parametrize(
        "compare",
        [operator.lt, operator.le, operator.gt, operator.ge],
        ids=["lt", "le", "gt", "ge"],
    )
    def test_does_not_order_against_other_types(
        self, compare: Callable[[object, object], bool]
    ) -> None:
        with pytest.raises(TypeError):
            compare(ADA_VIEWER, "ada")

    async def test_in_memory_source_filters_by_subject_keeping_order_without_duplicates(
        self,
    ) -> None:
        ada_admin = make(Grant, subject="ada", role="admin", scope=ROOT)
        source = InMemoryGrantSource([ada_admin, BOB_ADMIN, ADA_VIEWER, ada_admin])

        assert await source.grants_for("ada") == (ada_admin, ADA_VIEWER)
        assert await source.grants_for("nobody") == ()

    async def test_source_feeds_subject_grants(self) -> None:
        read = make(Permission, name="catalog.read")
        catalog = RoleCatalog(
            [read],
            [
                make(Role, name="viewer", permissions={read}),
                make(Role, name="admin", permissions={read}),
            ],
        )
        source = InMemoryGrantSource([ADA_VIEWER, BOB_ADMIN])

        subject = SubjectGrants(catalog, await source.grants_for("ada"))

        assert subject.decide(read, make(Scope, path=("T", "x")))
        assert not subject.decide(read, make(Scope, path=("U",)))


class _TableSource:
    async def grants_for(self, subject: str) -> Collection[Grant]:
        return [ADA_VIEWER] if subject == "ada" else []


class _BrokenSource:
    async def grants_for(self, subject: str) -> Collection[Grant]:
        raise ConnectionError("grants store unreachable")


class TestGrantSource:
    async def test_any_class_with_grants_for_is_a_source(self) -> None:
        source: GrantSource = _TableSource()

        assert list(await source.grants_for("ada")) == [ADA_VIEWER]

    async def test_source_errors_propagate(self) -> None:
        source: GrantSource = _BrokenSource()

        with pytest.raises(ConnectionError, match="unreachable"):
            await source.grants_for("ada")

    def test_expiry_is_stored_in_utc(self) -> None:
        tokyo = timezone(timedelta(hours=9))
        grant = make(
            Grant,
            subject="ada",
            role="viewer",
            scope=TENANT,
            expires_at=datetime(2026, 1, 1, 9, tzinfo=tokyo),
        )

        assert grant.expires_at == datetime(2026, 1, 1, tzinfo=UTC)
        assert grant.expires_at is not None
        assert grant.expires_at.tzinfo is UTC
