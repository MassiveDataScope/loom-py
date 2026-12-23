"""Public base classes."""


class Base:
    def describe(self) -> str:
        return "base"


def countdown(steps: int) -> int:
    return 0 if steps == 0 else countdown(steps - 1)
