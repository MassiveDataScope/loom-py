"""Real and real[] columns store and return single-precision values on Postgres."""

from __future__ import annotations

import pytest

from loom.stores.sqlalchemy.repository import SQLAlchemyRepository
from loom.testing import make

from ._doubles import CreateMeasurement, Measurement

pytestmark = pytest.mark.integration


class TestRealRoundTrip:
    async def test_a_real_and_a_real_array_read_back_as_written(
        self, measurement_repository: SQLAlchemyRepository[Measurement, int]
    ) -> None:
        created = await measurement_repository.create(
            make(CreateMeasurement, level=0.5, samples=[1.25, -2.0])
        )

        read = await measurement_repository.get_by_id(created.id)

        assert read is not None
        assert (read.level, read.samples) == (0.5, [1.25, -2.0])
