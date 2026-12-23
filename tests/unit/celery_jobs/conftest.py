"""Fixtures for the Celery task tests."""

from collections.abc import Iterator

import pytest

from tests.helpers.jobs import CeleryWorker


@pytest.fixture
def worker() -> Iterator[CeleryWorker]:
    runner = CeleryWorker()
    yield runner
    runner.close()


@pytest.fixture
def clear_job_observations() -> None:
    from tests.unit.celery_jobs.test_runner import DeliveryJob, Hooks, TraceJob

    for subject in (DeliveryJob, TraceJob, Hooks):
        subject.seen.clear()
