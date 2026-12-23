"""Book seats for a session."""

from decimal import Decimal

from loom.core.command import Command, Computed
from loom.core.model import BaseModel, ColumnField, Numeric
from loom.core.stores.repository import Creatable
from loom.core.use_case import Compute, F, Input, Rule, UseCase


class Booking(BaseModel):
    """A stored booking."""

    __tablename__ = "bookings"

    id: int = ColumnField(primary_key=True, autoincrement=True)
    guest_name: str = ColumnField(length=120)
    seats: int = ColumnField()
    children: int = ColumnField()
    price: Decimal = ColumnField(Numeric(precision=10, scale=2))
    amount: Decimal = ColumnField(Numeric(precision=10, scale=2))


class CreateBooking(Command, frozen=True):
    """What the caller sends; ``amount`` is ours, so a payload cannot set it."""

    guest_name: str
    seats: int
    price: Decimal
    children: int = 0
    amount: Computed[Decimal] = None


def _collapse_spaces(name: str) -> str:
    return " ".join(name.split())


def _amount(price: Decimal, seats: int) -> Decimal:
    return price * seats


def _name_error(name: str) -> str | None:
    return None if name else "must not be blank"


def _has_no_adult(children: int, seats: int) -> bool:
    return children >= seats


class CreateBookingUseCase(UseCase[Booking, Booking, Creatable[Booking]]):
    """Computes run first, then rules, then ``execute``."""

    computes = (
        Compute.set(F(CreateBooking).guest_name).from_command(
            F(CreateBooking).guest_name, via=_collapse_spaces
        ),
        Compute.set(F(CreateBooking).amount).from_command(
            F(CreateBooking).price, F(CreateBooking).seats, via=_amount
        ),
    )
    rules = (
        Rule.check(F(CreateBooking).guest_name, via=_name_error),
        Rule.forbid(_has_no_adult, message="a booking needs an adult").from_command(
            F(CreateBooking).children, F(CreateBooking).seats
        ),
    )

    async def execute(self, command: CreateBooking = Input()) -> Booking:
        return await self.main_repo.create(command)
