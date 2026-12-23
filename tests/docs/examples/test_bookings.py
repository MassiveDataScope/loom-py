"""Tests of the booking use case, without HTTP or a database."""

from decimal import Decimal

import pytest

from loom.core.errors import RuleViolationsError
from loom.testing import InMemoryRepository, UseCaseTest
from tests.docs.examples.bookings import Booking, CreateBookingUseCase


@pytest.fixture
def bookings() -> InMemoryRepository[Booking]:
    return InMemoryRepository(Booking)


@pytest.fixture
def create_booking(bookings: InMemoryRepository[Booking]) -> UseCaseTest[Booking]:
    return UseCaseTest(CreateBookingUseCase()).with_main_repo(bookings)


class TestCreateBooking:
    async def test_stores_the_booking_with_its_amount(
        self, create_booking: UseCaseTest[Booking], bookings: InMemoryRepository[Booking]
    ) -> None:
        booking = await create_booking.with_input(
            guestName="  Ada   Lovelace ", seats=3, price="12.50"
        ).run()

        assert (booking.guest_name, booking.amount) == ("Ada Lovelace", Decimal("37.50"))
        assert await bookings.get_by_id(booking.id) == booking

    @pytest.mark.parametrize(
        ("name", "children", "message"),
        [
            pytest.param("  ", 0, "must not be blank", id="blank-name"),
            pytest.param("Ada", 2, "a booking needs an adult", id="only-children"),
        ],
    )
    async def test_refuses_an_invalid_booking(
        self, create_booking: UseCaseTest[Booking], name: str, children: int, message: str
    ) -> None:
        request = create_booking.with_input(
            guestName=name, seats=2, children=children, price="12.50"
        )

        with pytest.raises(RuleViolationsError) as refusal:
            await request.run()

        assert [violation.message for violation in refusal.value.violations] == [message]
