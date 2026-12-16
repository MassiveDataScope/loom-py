from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime, timedelta, timezone

import pytest

from loom.core.authz import (
    Decision,
    Grant,
    GrantCheck,
    Permission,
    Role,
    RoleCatalog,
    Scope,
    SubjectGrants,
    UnknownPermissionError,
    UnknownRoleError,
)
from loom.testing import make

READ = make(Permission, name="catalog.read")
OPERATE = make(Permission, name="etl.operate")
MANAGE = make(Permission, name="members.manage")
UNDECLARED = make(Permission, name="billing.pay")

CATALOG = RoleCatalog(
    [READ, OPERATE, MANAGE],
    [
        make(Role, name="viewer", permissions={READ}),
        make(Role, name="operator", permissions={READ, OPERATE}),
        make(Role, name="admin", permissions={READ, OPERATE, MANAGE}),
        make(Role, name="member_manager", permissions={READ, MANAGE}),
    ],
)

ROOT = make(Scope, path=())
T = make(Scope, path=("T",))
U = make(Scope, path=("U",))
R = T.child("sales", "orders")
R_SIBLING = T.child("sales", "customers")


NOW = datetime(2030, 6, 1, 12, tzinfo=UTC)
TICK = timedelta(microseconds=1)
NAIVE = datetime(2030, 6, 1, 12)


VIEWER_ON_T = make(Grant, subject="ada", role="viewer", scope=T)
ROOT_VIEWER = make(Grant, role="viewer", scope=ROOT)
ADMIN_ON_T = make(Grant, role="admin", scope=T)
ROOT_ADMIN = make(Grant, role="admin", scope=ROOT)
MEMBER_MANAGER_ON_T = make(Grant, role="member_manager", scope=T)


class TestDecide:
    def test_no_grants_denies(self) -> None:
        assert SubjectGrants(CATALOG, []).decide(READ, T) == make(
            Decision, is_allowed=False, grant=None
        )

    def test_grant_on_the_scope_allows(self) -> None:
        grants = [VIEWER_ON_T]

        assert SubjectGrants(CATALOG, grants).decide(READ, T) == make(
            Decision, is_allowed=True, grant=grants[0]
        )

    def test_grant_covers_everything_below(self) -> None:
        assert SubjectGrants(CATALOG, [VIEWER_ON_T]).decide(READ, R)

    def test_grant_below_does_not_cover_above_or_siblings(self) -> None:
        grants = [make(Grant, role="viewer", scope=R)]
        subject = SubjectGrants(CATALOG, grants)

        assert not subject.decide(READ, T)
        assert not subject.decide(READ, R_SIBLING)

    def test_root_grant_covers_any_scope(self) -> None:
        assert SubjectGrants(CATALOG, [ROOT_VIEWER]).decide(READ, U)

    def test_grant_does_not_cross_to_another_branch(self) -> None:
        assert not SubjectGrants(CATALOG, [VIEWER_ON_T]).decide(READ, U)

    def test_roles_add_up(self) -> None:
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="operator", scope=R),
        ]
        subject = SubjectGrants(CATALOG, grants)

        assert subject.decide(OPERATE, R)
        assert not subject.decide(OPERATE, T)
        assert subject.decide(READ, T)

    def test_decision_names_the_most_specific_grant_whatever_the_order(self) -> None:
        broad = make(Grant, subject="ada", role="admin", scope=ROOT)
        middle = VIEWER_ON_T
        narrow = make(Grant, subject="ada", role="operator", scope=R)

        for order in ([broad, middle, narrow], [narrow, broad, middle], [middle, narrow, broad]):
            assert SubjectGrants(CATALOG, order).decide(READ, R).grant == narrow

    def test_ties_on_depth_resolve_by_role_name(self) -> None:
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="operator", scope=T),
        ]

        assert SubjectGrants(CATALOG, grants).decide(READ, T).grant == make(
            Grant, subject="ada", role="operator", scope=T
        )

    def test_permission_outside_the_role_denies(self) -> None:
        assert not SubjectGrants(CATALOG, [ROOT_VIEWER]).decide(OPERATE, T)

    def test_stale_role_grants_nothing(self) -> None:
        assert not SubjectGrants(CATALOG, [make(Grant, role="retired", scope=ROOT)]).decide(READ, T)

    def test_undeclared_permission_is_a_programming_error(self) -> None:
        grants = [ROOT_ADMIN]

        with pytest.raises(UnknownPermissionError, match="billing.pay"):
            SubjectGrants(CATALOG, grants).decide(UNDECLARED, T)

    def test_accepts_a_one_shot_iterable(self) -> None:
        assert SubjectGrants(CATALOG, iter([VIEWER_ON_T])).decide(READ, R)


class TestDecideWithExpiry:
    def test_alive_until_one_microsecond_before_expiry(self) -> None:
        grants = [make(Grant, role="viewer", scope=T, expires_at=NOW + TICK)]

        assert SubjectGrants(CATALOG, grants, now=NOW).decide(READ, T) == make(
            Decision, is_allowed=True, grant=grants[0]
        )

    def test_expired_at_the_instant_of_expiry(self) -> None:
        assert not SubjectGrants(
            CATALOG, [make(Grant, role="viewer", scope=T, expires_at=NOW)], now=NOW
        ).decide(READ, T)

    def test_expired_after_expiry(self) -> None:
        assert not SubjectGrants(
            CATALOG, [make(Grant, role="admin", scope=ROOT, expires_at=NOW - TICK)], now=NOW
        ).decide(READ, T)

    def test_expired_grant_counts_as_absent_among_live_ones(self) -> None:
        lasting = VIEWER_ON_T
        expired = make(Grant, subject="ada", role="operator", scope=R, expires_at=NOW)

        assert SubjectGrants(CATALOG, [expired, lasting], now=NOW).decide(READ, R).grant == lasting
        assert not SubjectGrants(CATALOG, [expired, lasting], now=NOW).decide(OPERATE, R)

    def test_compares_instants_across_timezones(self) -> None:
        later_elsewhere = (NOW + TICK).astimezone(timezone(timedelta(hours=-5)))

        assert SubjectGrants(
            CATALOG, [make(Grant, role="viewer", scope=T, expires_at=later_elsewhere)], now=NOW
        ).decide(READ, T)

    def test_grants_without_expiry_never_need_now(self) -> None:
        assert SubjectGrants(CATALOG, [VIEWER_ON_T]).decide(READ, T)

    def test_construction_rejects_expiry_without_now(self) -> None:
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="operator", scope=U, expires_at=NOW),
        ]

        with pytest.raises(ValueError, match="now"):
            SubjectGrants(CATALOG, grants)

    def test_naive_now_is_rejected_even_without_expiry(self) -> None:
        grants = [VIEWER_ON_T]

        with pytest.raises(ValueError, match="timezone-aware"):
            SubjectGrants(CATALOG, grants, now=NAIVE).decide(READ, T)

    def test_now_must_be_a_datetime(self) -> None:
        with pytest.raises(TypeError, match="datetime"):
            SubjectGrants(CATALOG, [], now="2030-06-01").decide(READ, T)  # type: ignore[arg-type]

    def test_ties_resolve_to_the_longest_lived_grant_whatever_the_order(self) -> None:
        lasting = VIEWER_ON_T
        short = make(Grant, subject="ada", role="viewer", scope=T, expires_at=NOW + TICK)
        longer = make(Grant, subject="ada", role="viewer", scope=T, expires_at=NOW + 2 * TICK)

        for order in ([lasting, short, longer], [short, longer, lasting], [longer, lasting, short]):
            assert SubjectGrants(CATALOG, order, now=NOW).decide(READ, T).grant == lasting
        for order in ([short, longer], [longer, short]):
            assert SubjectGrants(CATALOG, order, now=NOW).decide(READ, T).grant == longer


class TestScopesWith:
    def test_returns_the_minimal_cover(self) -> None:
        other = U.child("x")
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="operator", scope=R),
            make(Grant, subject="ada", role="viewer", scope=other),
        ]
        subject = SubjectGrants(CATALOG, grants)

        assert subject.scopes_with(READ) == frozenset({T, other})
        assert subject.scopes_with(OPERATE) == frozenset({R})

    def test_root_absorbs_everything(self) -> None:
        grants = [
            make(Grant, subject="ada", role="viewer", scope=ROOT),
            VIEWER_ON_T,
        ]

        assert SubjectGrants(CATALOG, grants).scopes_with(READ) == frozenset({ROOT})

    def test_without_the_permission_is_empty(self) -> None:
        assert SubjectGrants(CATALOG, [VIEWER_ON_T]).scopes_with(MANAGE) == frozenset()

    def test_undeclared_permission_is_a_programming_error(self) -> None:
        with pytest.raises(UnknownPermissionError):
            SubjectGrants(CATALOG, []).scopes_with(UNDECLARED)

    def test_ignores_expired_grants(self) -> None:
        grants = [
            make(Grant, subject="ada", role="viewer", scope=ROOT, expires_at=NOW),
            make(Grant, subject="ada", role="viewer", scope=T, expires_at=NOW + TICK),
            make(Grant, subject="ada", role="viewer", scope=U),
        ]

        assert SubjectGrants(CATALOG, grants, now=NOW).scopes_with(READ) == frozenset({T, U})
        assert SubjectGrants(CATALOG, grants, now=NOW - TICK).scopes_with(READ) == frozenset({ROOT})

    def test_expiry_without_now_fails_closed(self) -> None:
        grants = [make(Grant, role="operator", scope=T, expires_at=NOW)]

        with pytest.raises(ValueError, match="now"):
            SubjectGrants(CATALOG, grants).scopes_with(READ)

    def test_naive_now_is_rejected(self) -> None:
        with pytest.raises(ValueError, match="timezone-aware"):
            SubjectGrants(CATALOG, [], now=NAIVE).scopes_with(READ)


class TestCanGrant:
    def test_may_grant_what_it_holds_on_that_scope(self) -> None:
        check = SubjectGrants(CATALOG, [ADMIN_ON_T]).can_grant("admin", T, delegate=MANAGE)

        assert check == make(GrantCheck, is_allowed=True, missing_permissions=frozenset())

    def test_may_grant_below_its_scope(self) -> None:
        assert SubjectGrants(CATALOG, [ADMIN_ON_T]).can_grant("operator", R, delegate=MANAGE)

    def test_may_not_grant_elsewhere_or_above(self) -> None:
        grants = [ADMIN_ON_T]
        subject = SubjectGrants(CATALOG, grants)

        assert not subject.can_grant("admin", U, delegate=MANAGE)
        assert not subject.can_grant("admin", ROOT, delegate=MANAGE)

    def test_lists_the_missing_permissions(self) -> None:
        check = SubjectGrants(CATALOG, [MEMBER_MANAGER_ON_T]).can_grant("admin", T, delegate=MANAGE)

        assert check == make(GrantCheck, is_allowed=False, missing_permissions=frozenset({OPERATE}))

    def test_holding_the_role_is_not_enough_without_the_delegate_permission(self) -> None:
        check = SubjectGrants(CATALOG, [make(Grant, role="operator", scope=T)]).can_grant(
            "viewer", T, delegate=MANAGE
        )

        assert check == make(GrantCheck, is_allowed=False, missing_permissions=frozenset({MANAGE}))

    def test_root_holder_may_grant_anywhere(self) -> None:
        assert SubjectGrants(CATALOG, [ROOT_ADMIN]).can_grant("admin", U, delegate=MANAGE)

    def test_unknown_role_is_a_programming_error(self) -> None:
        grants = [ROOT_ADMIN]

        with pytest.raises(UnknownRoleError, match="ghost"):
            SubjectGrants(CATALOG, grants).can_grant("ghost", T, delegate=MANAGE)

    def test_expired_delegate_grant_grants_nothing(self) -> None:
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="admin", scope=T, expires_at=NOW),
        ]
        check = SubjectGrants(CATALOG, grants, now=NOW).can_grant("viewer", T, delegate=MANAGE)

        assert check == make(GrantCheck, is_allowed=False, missing_permissions=frozenset({MANAGE}))

    def test_live_delegate_grant_allows(self) -> None:
        grants = [make(Grant, role="admin", scope=T, expires_at=NOW + TICK)]

        assert SubjectGrants(CATALOG, grants, now=NOW).can_grant("operator", R, delegate=MANAGE)

    def test_expiring_delegate_grant_without_now_fails_closed(self) -> None:
        grants = [make(Grant, role="admin", scope=T, expires_at=NOW)]

        with pytest.raises(ValueError, match="now"):
            SubjectGrants(CATALOG, grants).can_grant("viewer", T, delegate=MANAGE)

    def test_naive_now_is_rejected(self) -> None:
        grants = [ADMIN_ON_T]

        with pytest.raises(ValueError, match="timezone-aware"):
            SubjectGrants(CATALOG, grants, now=NAIVE).can_grant("viewer", T, delegate=MANAGE)


class TestCanRevoke:
    def test_may_revoke_what_it_could_grant(self) -> None:
        target = make(Grant, subject="bob", role="operator", scope=R)

        assert SubjectGrants(CATALOG, [ADMIN_ON_T]).can_revoke(target, delegate=MANAGE)

    def test_may_not_revoke_what_it_could_not_grant(self) -> None:
        target = make(Grant, subject="bob", role="operator", scope=T)
        check = SubjectGrants(CATALOG, [MEMBER_MANAGER_ON_T]).can_revoke(target, delegate=MANAGE)

        assert check == make(GrantCheck, is_allowed=False, missing_permissions=frozenset({OPERATE}))

    def test_a_stale_role_needs_only_the_delegate_permission(self) -> None:
        stale = make(Grant, subject="bob", role="retired", scope=T)

        assert SubjectGrants(CATALOG, [MEMBER_MANAGER_ON_T]).can_revoke(stale, delegate=MANAGE)
        assert not SubjectGrants(CATALOG, [VIEWER_ON_T]).can_revoke(stale, delegate=MANAGE)
        assert not SubjectGrants(CATALOG, [make(Grant, role="admin", scope=U)]).can_revoke(
            stale, delegate=MANAGE
        )

    def test_expired_delegate_grant_grants_nothing(self) -> None:
        target = make(Grant, subject="bob", role="viewer", scope=T)
        grants = [
            VIEWER_ON_T,
            make(Grant, subject="ada", role="admin", scope=T, expires_at=NOW),
        ]
        check = SubjectGrants(CATALOG, grants, now=NOW).can_revoke(target, delegate=MANAGE)

        assert check == make(GrantCheck, is_allowed=False, missing_permissions=frozenset({MANAGE}))

    def test_expiry_of_the_target_does_not_matter(self) -> None:
        target = make(Grant, subject="bob", role="operator", scope=R, expires_at=NOW - TICK)
        granter = [ADMIN_ON_T]

        assert SubjectGrants(CATALOG, granter).can_revoke(target, delegate=MANAGE)
        assert SubjectGrants(CATALOG, granter, now=NOW).can_revoke(target, delegate=MANAGE)
        assert not SubjectGrants(CATALOG, [MEMBER_MANAGER_ON_T]).can_revoke(target, delegate=MANAGE)

    def test_expiring_delegate_grant_without_now_fails_closed(self) -> None:
        target = make(Grant, subject="bob", role="viewer", scope=T)

        grants = [make(Grant, role="admin", scope=T, expires_at=NOW)]

        with pytest.raises(ValueError, match="now"):
            SubjectGrants(CATALOG, grants).can_revoke(target, delegate=MANAGE)

    def test_naive_now_is_rejected(self) -> None:
        target = make(Grant, subject="bob", role="viewer", scope=T)

        grants = [ADMIN_ON_T]

        with pytest.raises(ValueError, match="timezone-aware"):
            SubjectGrants(CATALOG, grants, now=NAIVE).can_revoke(target, delegate=MANAGE)


class TestOutcomes:
    @pytest.mark.parametrize(
        "build",
        [
            lambda: Decision(True, None),
            lambda: Decision(False, make(Grant, subject="ada", role="viewer", scope=ROOT)),
            lambda: GrantCheck(True, frozenset({READ})),
            lambda: GrantCheck(False, frozenset()),
        ],
        ids=[
            "allowed-without-grant",
            "denied-with-grant",
            "allowed-with-missing",
            "denied-without-missing",
        ],
    )
    def test_outcomes_cannot_contradict_themselves(self, build: Callable[[], object]) -> None:
        with pytest.raises(ValueError):
            build()
