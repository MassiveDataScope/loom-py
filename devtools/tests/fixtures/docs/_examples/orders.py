from dataclasses import dataclass


@dataclass(frozen=True)
class Order:
    # not a heading: a comment of the example
    reference: str


def open_order(reference: str) -> Order:
    return Order(reference)
