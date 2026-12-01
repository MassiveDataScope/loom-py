"""Assembly of the application self-description document."""

from __future__ import annotations

from typing import Any

from loom.core.introspection.base import (
    AppIntrospection,
    IntrospectionError,
)

_IDENTITY_SECTION = "app"


def describe_app(introspection: AppIntrospection) -> dict[str, Any]:
    """Describe an application as one JSON-encodable document.

    The identity always appears under ``"app"``; every contributor adds its
    projection under its own section, in declaration order.  References are
    imported when described, by :meth:`ContributorRef.contributor_callable`,
    which is what keeps ``loom.core`` free of pillar imports.

    Args:
        introspection: Application identity plus its contributor references.

    Returns:
        Mapping of section name to contribution, starting with ``"app"``.

    Raises:
        IntrospectionError: When a reference cannot be resolved (malformed, or
            its module or attribute is missing), its target is not callable, a
            section is declared twice, or a section is the reserved ``"app"``.

    Example::

        describe_app(AppIntrospection(name="billing", version="1.4.0"))
        # {'app': {'name': 'billing', 'version': '1.4.0'}}
    """
    document: dict[str, Any] = {
        _IDENTITY_SECTION: {"name": introspection.name, "version": introspection.version}
    }
    for ref in introspection.contributors:
        _reject_reserved_or_duplicate_section(ref.section, document)
        document[ref.section] = ref.contributor_callable()(ref.subject)
    return document


def _reject_reserved_or_duplicate_section(section: str, document: dict[str, Any]) -> None:
    if section == _IDENTITY_SECTION:
        raise IntrospectionError(f"section {section!r} is reserved for the application identity.")
    if section in document:
        raise IntrospectionError(f"section {section!r} is declared by more than one contributor.")
