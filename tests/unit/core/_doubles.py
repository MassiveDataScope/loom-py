"""Shared repository registration types for core tests."""

from collections.abc import Callable

from loom.core.model import LoomStruct

RepositoryRegistrationFactory = Callable[[type[LoomStruct], type], type]
