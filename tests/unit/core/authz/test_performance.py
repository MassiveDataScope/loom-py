from __future__ import annotations

import statistics
import time
from datetime import UTC, datetime, timedelta

import pytest

from loom.core.authz import Grant, Permission, Role, RoleCatalog, Scope, SubjectGrants
from loom.testing import make

READ = make(Permission, name="catalog.read")
CATALOG = RoleCatalog([READ], [make(Role, name="viewer", permissions={READ})])
NOW = datetime(2030, 1, 1, tzinfo=UTC)


class TestAuthorisationPerformance:
    @pytest.mark.slow
    @pytest.mark.parametrize(
        "expires_at", [None, NOW + timedelta(days=1)], ids=["permanent", "expiring"]
    )
    def test_decide_stays_under_a_millisecond_with_a_thousand_grants(
        self,
        expires_at: datetime | None,
    ) -> None:
        paths = [(f"w{i}", "x") for i in range(999)] + [("target",)]
        grants = [
            make(Grant, role="viewer", scope=make(Scope, path=path), expires_at=expires_at)
            for path in paths
        ]
        target = make(Scope, path=("target", "sales", "orders"))
        assert SubjectGrants(CATALOG, grants, now=NOW).decide(READ, target).is_allowed

        samples = []
        for _ in range(200):
            start = time.perf_counter()
            SubjectGrants(CATALOG, grants, now=NOW).decide(READ, target)
            samples.append(time.perf_counter() - start)

        assert statistics.median(samples) < 0.001
