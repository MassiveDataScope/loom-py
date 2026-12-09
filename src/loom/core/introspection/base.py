"""Contracts of the data-driven application self-description.

The registry of contributions is *data*: a pillar is named by a
``"module:callable"`` string and resolved at description time, never at import
time.  That is what keeps ``loom.core`` free of any pillar import while still
letting every pillar contribute its own section to the document.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Protocol, cast

from loom.core.errors import InvalidValue
from loom.core.symbols import import_symbol

INTROSPECTION_STATE_ATTR = "loom_introspection"
"""Attribute an application stores its :class:`AppIntrospection` under."""

_IDENTITY_SECTION = "app"


class IntrospectionError(Exception):
    """Raised when the self-description cannot be produced."""


class DescribeContributor(Protocol):
    """One pillar's contribution to :meth:`AppIntrospection.describe`."""

    def __call__(self, subject: Any, /) -> Any:
        """Project the pillar's compiled state into a JSON-encodable value.

        Args:
            subject: The pillar's compiled state, as declared by its
                :class:`ContributorRef`.

        Returns:
            Builtins only: mappings, sequences, strings, numbers, booleans or
            ``None``.
        """
        ...


@dataclass(frozen=True)
class ContributorRef:
    """Reference to one pillar's contribution, resolved only when described.

    Attributes:
        section: Key the contribution appears under in the document.  Never
            ``"app"``, which is reserved for the application identity.
        contributor: ``"module:callable"`` reference to a
            :class:`DescribeContributor`.
        subject: The pillar's compiled state, handed to that callable.
    """

    section: str
    contributor: str
    subject: object

    def resolve(self) -> DescribeContributor:
        """Import the contributor this reference names.

        Returns:
            The callable the ``module:callable`` reference points at.

        Raises:
            IntrospectionError: If the reference cannot be imported or its
                target is not callable.
        """
        try:
            candidate = import_symbol(self.contributor)
        except (InvalidValue, ImportError, AttributeError) as exc:
            raise IntrospectionError(
                f"contributor {self.contributor!r} of section {self.section!r} "
                f"cannot be resolved: {exc}"
            ) from exc
        if not callable(candidate):
            raise IntrospectionError(
                f"contributor {self.contributor!r} of section {self.section!r} is not callable."
            )
        return cast("DescribeContributor", candidate)


@dataclass(frozen=True)
class AppIntrospection:
    """Everything needed to describe one application.

    Attributes:
        name: Application name.
        version: Published application version.
        contributors: Pillar contributions, described in declaration order.
    """

    name: str
    version: str
    contributors: tuple[ContributorRef, ...] = ()

    def describe(self) -> dict[str, Any]:
        """Describe the application as one JSON-encodable document.

        The identity always appears under ``"app"``; every contributor adds its
        projection under its own section, in declaration order.  References are
        imported when described, by :meth:`ContributorRef.resolve`,
        which is what keeps ``loom.core`` free of pillar imports.

        Returns:
            Mapping of section name to contribution, starting with ``"app"``.

        Raises:
            IntrospectionError: When a reference cannot be resolved (malformed, or
                its module or attribute is missing), its target is not callable, a
                section is declared twice, or a section is the reserved ``"app"``.

        Example::

            AppIntrospection(name="billing", version="1.4.0").describe()
            # {'app': {'name': 'billing', 'version': '1.4.0'}}
        """
        document: dict[str, Any] = {_IDENTITY_SECTION: {"name": self.name, "version": self.version}}
        for ref in self.contributors:
            if ref.section == _IDENTITY_SECTION:
                raise IntrospectionError(
                    f"section {ref.section!r} is reserved for the application identity."
                )
            if ref.section in document:
                raise IntrospectionError(
                    f"section {ref.section!r} is declared by more than one contributor."
                )
            document[ref.section] = ref.resolve()(ref.subject)
        return document
