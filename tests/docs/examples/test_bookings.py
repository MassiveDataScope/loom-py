"""Tests of the booking use cases, without HTTP or a database."""

from decimal import Decimal

import pytest

from loom.core.errors import Conflict, NotFound, RuleViolationsError
from loom.testing import InMemoryRepository, UseCaseTest, make
from tests.docs.examples.bookings import Booking, ChangeSeatsUseCase, CreateBookingUseCase


@pytest.fixture
def bookings() -> InMemoryRepository[Booking]:
    return InMemoryRepository(Booking)


@pytest.fixture
def create_booking(bookings: InMemoryRepository[Booking]) -> UseCaseTest[Booking]:
    return UseCaseTest(CreateBookingUseCase()).with_main_repo(bookings)


@pytest.fixture
def change_seats(bookings: InMemoryRepository[Booking]) -> UseCaseTest[Booking]:
    """``with_main_repo`` serves the update and ``with_deps`` serves ``LoadById``."""
    bookings.seed(make(Booking, id=1, seats=3, children=1, price=Decimal("12.50")))
    return UseCaseTest(ChangeSeatsUseCase()).with_main_repo(bookings).with_deps(Booking, bookings)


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


class TestChangeSeats:
    async def test_stores_the_seats_and_the_new_amount(
        self, change_seats: UseCaseTest[Booking], bookings: InMemoryRepository[Booking]
    ) -> None:
        changed = await change_seats.with_params(booking_id=1).with_input(seats=2).run()

        assert (changed.seats, changed.amount) == (2, Decimal("25.00"))
        assert await bookings.get_by_id(1) == changed

    @pytest.mark.parametrize(
        ("booking_id", "error"),
        [pytest.param(9, NotFound, id="missing"), pytest.param(1, Conflict, id="only-children")],
    )
    async def test_refuses_the_change(
        self,
        change_seats: UseCaseTest[Booking],
        bookings: InMemoryRepository[Booking],
        booking_id: int,
        error: type[Exception],
    ) -> None:
        with pytest.raises(error):
            await change_seats.with_params(booking_id=booking_id).with_input(seats=1).run()

        stored = await bookings.get_by_id(1)
        assert stored is not None
        assert stored.seats == 3
