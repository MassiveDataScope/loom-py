"""Data-driven application self-description, free of any pillar import.

``loom.core`` knows how to assemble one document out of an application
identity plus a set of *references* to pillar contributors; it never knows
which pillars exist.  References resolve by ``importlib`` inside
:meth:`AppIntrospection.describe`, so importing this package pulls in nothing but the
standard library.

Example::

    from loom.core.introspection import AppIntrospection, ContributorRef

    introspection = AppIntrospection(
        name="billing",
        version="1.4.0",
        contributors=(
            ContributorRef(
                section="agents",
                contributor="loom.ai.describe:describe_agents",
                subject=plans,
            ),
        ),
    )
    document = introspection.describe()
"""

from loom.core.introspection.base import (
    INTROSPECTION_STATE_ATTR,
    AppIntrospection,
    ContributorRef,
    DescribeContributor,
    IntrospectionError,
)

__all__ = [
    "INTROSPECTION_STATE_ATTR",
    "AppIntrospection",
    "ContributorRef",
    "DescribeContributor",
    "IntrospectionError",
]
