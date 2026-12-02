"""Keep the audit log's partitions covered and its expired months dropped, between deploys.

The deploy's reconciliation of the audited tables is
:meth:`~loom.stores.sqlalchemy.rls.schema_guard.SchemaGuard.reconcile_audited`;
it asks the guard to cover the next :data:`AUDIT_HORIZON_MONTHS` months with
partitions, as :func:`ensure_audit_partitions` does on a schedule. History is
never touched. Every call goes through the guard.
"""

from __future__ import annotations

from typing import Final

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncConnection

from loom.stores.sqlalchemy.scoped_ddl import DEFAULT_LOCK_TIMEOUT, LOCK_TIMEOUT

AUDIT_LOG: Final = "audit_log"
AUDIT_HORIZON_MONTHS: Final = 12
ENSURE_AUDIT_PARTITIONS: Final = "SELECT ensure_audit_partitions(CAST(:months AS int))"
EXPIRED_AUDIT_PARTITIONS: Final = (
    "SELECT c.relname FROM audit_partition p JOIN pg_class c ON c.oid = p.rel "
    "CROSS JOIN config cfg WHERE cfg.retention_months IS NOT NULL "
    "AND p.upper_bound "
    "<= (date_trunc('month', now() AT TIME ZONE 'UTC') "
    "- make_interval(months => cfg.retention_months)) AT TIME ZONE 'UTC' "
    "ORDER BY p.upper_bound"
)
OLDEST_EXPIRED_AUDIT_PARTITION: Final = (
    "SELECT c.relname FROM audit_partition p JOIN pg_class c ON c.oid = p.rel "
    "CROSS JOIN config cfg WHERE cfg.retention_months IS NOT NULL "
    "AND p.upper_bound "
    "<= (date_trunc('month', now() AT TIME ZONE 'UTC') "
    "- make_interval(months => cfg.retention_months)) AT TIME ZONE 'UTC' "
    "ORDER BY p.upper_bound LIMIT 1"
)
DROP_EXPIRED_AUDIT_PARTITION: Final = (
    "SELECT drop_expired_audit_partition(CAST(:partition AS text))"
)
_ENSURE_AUDIT_PARTITIONS: Final = text(ENSURE_AUDIT_PARTITIONS)
_LOCK_TIMEOUT: Final = text(LOCK_TIMEOUT)
_OLDEST_EXPIRED_AUDIT_PARTITION: Final = text(OLDEST_EXPIRED_AUDIT_PARTITION)
_DROP_EXPIRED_AUDIT_PARTITION: Final = text(DROP_EXPIRED_AUDIT_PARTITION)


async def ensure_audit_partitions(connection: AsyncConnection) -> int:
    """Cover the next :data:`AUDIT_HORIZON_MONTHS` months; return how many partitions were made.

    Idempotent and cheap when nothing is missing: the guard takes its own lock
    and touches the log only to create a missing month. Meant for a scheduler
    (EventBridge Scheduler, pg_cron) between deploys.

    Args:
        connection: The migrator's connection with the guard first on its path,
            inside the caller's transaction.
    """
    await connection.execute(_LOCK_TIMEOUT, {"lock": DEFAULT_LOCK_TIMEOUT})
    created = await connection.execute(_ENSURE_AUDIT_PARTITIONS, {"months": AUDIT_HORIZON_MONTHS})
    return int(created.scalar_one())


async def drop_expired_audit_partition(connection: AsyncConnection) -> str | None:
    """Drop the oldest audit partition past the configured retention; return its name.

    One partition per call, so a wrong retention costs at most one month
    before someone notices. ``None`` when nothing is expired or no
    retention is configured. The guard re-checks the retention and refuses a
    partition within it, whatever this query found.

    Args:
        connection: The migrator's connection with the guard first on its path,
            inside the caller's transaction.
    """
    oldest = (await connection.execute(_OLDEST_EXPIRED_AUDIT_PARTITION)).scalar()
    if oldest is None:
        return None
    await connection.execute(_DROP_EXPIRED_AUDIT_PARTITION, {"partition": oldest})
    return str(oldest)
