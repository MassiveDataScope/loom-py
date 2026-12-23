"""Prefect schedule construction from the per-ETL YAML."""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from loom.core.errors import InvalidType


def build_cron_schedule(schedule: dict[str, Any] | None) -> Any | None:
    """Build a Prefect ``DeploymentScheduleCreate`` from the YAML's schedule.

    Args:
        schedule: The ``schedule`` block from the per-ETL YAML, or
            ``None`` when the ETL is ad-hoc.

    Returns:
        A ``DeploymentScheduleCreate`` ready to pass as
        ``schedules=[...]`` to ``deploy(...)``, or ``None`` when the
        block disables scheduling.

    Raises:
        InvalidType: When the block is not a mapping.
        ValueError: When the cron or another value of the block is not valid.
    """
    if schedule is None:
        return None
    if not isinstance(schedule, Mapping):
        raise InvalidType("it must be a mapping with a 'cron' key")
    if not schedule.get("enabled", True):
        return None
    cron = schedule.get("cron")
    if cron is None:
        return None
    from prefect.client.schemas.actions import (  # noqa: PLC0415
        DeploymentScheduleCreate,
    )
    from prefect.client.schemas.schedules import CronSchedule  # noqa: PLC0415

    return DeploymentScheduleCreate(
        schedule=CronSchedule(cron=cron, timezone=schedule.get("timezone")),
        active=True,
        max_scheduled_runs=int(schedule.get("max_scheduled_runs", 1)),
    )


__all__ = ["build_cron_schedule"]
