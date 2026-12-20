"""Cross-package metadata bridging the flow factory and the deployer.

The ``etl_flow()`` factory attaches a frozen ``ETLFlowMeta`` to each
decorated flow at ``__loom_etl_meta__``. The deployer reads it back to
build the matching Prefect Deployment. The type lives here, next to
``loom.prefect._flow_yaml``, so that ``loom.prefect.flow`` imports nothing
from ``loom.prefect.deploy``; the only cross-package edge is deploy → flow.
"""

from __future__ import annotations

from typing import Any, Self

from loom.core.environment import Environment
from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.etl.deployment._identity import DeploymentIdentity

LOOM_ETL_META_ATTR = "__loom_etl_meta__"

DEFAULT_STORAGE_CONFIG_PATH = "/app/config.yaml"


def flow_attribute_name(name: str) -> str:
    """Derive the Python attribute name a flow body carries for *name*.

    Args:
        name: Logical flow name, free-form (hyphens allowed).

    Returns:
        *name* with hyphens replaced by underscores.
    """
    return name.replace("-", "_")


class FlowIdentity(DeploymentIdentity, frozen=True, kw_only=True):
    """A deployment's identity with the names Prefect needs of it.

    A grouped name cannot hold ``--`` or end in a hyphen, so :attr:`attribute`
    maps back to one identity. :meth:`of_upstream` reads another deployment,
    perhaps not loom's, by Prefect's rules only.
    """

    @classmethod
    def named(cls, flow: str, deployment: str | None = None) -> Self:
        """Return the identity of a deployment loom builds; it defaults to the flow's name.

        Raises:
            ValueError: When the names break a rule of
                :meth:`DeploymentIdentity.named`, or the flow name of a grouped
                deployment yields no Python identifier.
        """
        identity = super().named(flow, deployment)
        if not identity.shares_name and not identity.attribute.isidentifier():
            raise InvalidValue(
                f"grouped deployment {identity.label!r} maps to attribute "
                f"{identity.attribute!r}, which is not a Python identifier; start the flow "
                "name with a letter"
            )
        return identity

    @classmethod
    def of_upstream(cls, text: str) -> FlowIdentity:
        """Read another deployment as ``<flow>/<deployment>``, or a name both share.

        Only Prefect's rules apply, since the deployment may not be loom's
        (``dbt_nightly/prod``).

        Raises:
            ValueError: When *text* has surrounding spaces, or a name is
                empty or holds a second ``/``.
        """
        flow, separator, deployment = text.partition("/")
        if flow != flow.strip() or deployment != deployment.strip():
            raise InvalidValue(f"surrounding spaces in {text!r}")
        return cls(flow=flow, deployment=deployment if separator else flow)

    @property
    def attribute(self) -> str:
        """Module attribute the worker imports the flow from: :attr:`key` as an identifier."""
        return flow_attribute_name(self.key)

    @property
    def tags(self) -> tuple[str, ...]:
        """Deployment tags naming it: the flow, plus ``deployment:<label>`` when grouped.

        A bare deployment name such as ``daily`` would be one tag shared by
        the deployments of every flow.
        """
        if self.shares_name:
            return (self.flow,)
        return (self.flow, f"deployment:{self.label}")


class FlowTrigger(LoomFrozenStruct, frozen=True, kw_only=True, forbid_unknown_fields=True):
    """Run a deployment each time another deployment completes a run.

    Args:
        after: The upstream deployment, as ``<flow>/<deployment>`` or, for a
            loom ETL whose flow and deployment share its name, that name.
        inherit_params: Parameters copied from the completed run; every
            other parameter takes this deployment's default.

    Raises:
        ValueError: When ``after`` breaks a rule of
            :meth:`FlowIdentity.of_upstream`, e.g. ``orders-ledger/``, ``a/b/c``
            or `` x``.
    """

    after: str
    inherit_params: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        try:
            FlowIdentity.of_upstream(self.after)
        except ValueError as exc:
            raise InvalidValue(
                f"trigger.after: expected '<flow>/<deployment>' or a deployment name, "
                f"got {self.after!r}: {exc}"
            ) from exc

    @property
    def upstream(self) -> FlowIdentity:
        """The upstream deployment's flow and deployment names."""
        return FlowIdentity.of_upstream(self.after)

    @property
    def upstream_flow(self) -> str:
        """Name of the flow the upstream deployment belongs to."""
        return self.upstream.flow

    @property
    def upstream_deployment(self) -> str:
        """Name of the upstream deployment."""
        return self.upstream.deployment


class ETLFlowMeta(LoomFrozenStruct, frozen=True, kw_only=True):
    """Per-deployment metadata consumed by :func:`discover_and_deploy_etls`.

    Args:
        name: Prefect flow name.
        config_path: Resolved absolute path of the per-ETL YAML, or the cloud
            URI verbatim.
        source_file: Absolute path to the user's flow module (``__file__``).
        correlation_field: Name of the parameter used as correlation
            value, or ``None`` for random suffixes.
        schedule: The ``schedule`` block from the YAML, or ``None``.
        raw_params: Default parameter mapping pre-bound at deploy time.
        pool_config: Per-environment work-pool overrides
            (``Environment → {"work_pool", "job_variables"}``).
        tags: Extra deployment tags from the YAML, appended after the tags
            of :attr:`identity`.
        trigger: The ``trigger`` block from the YAML, or ``None``.
        deployment: Prefect deployment name; equals ``name`` for a classic
            ETL. ``None`` reads as ``name``.
    """

    name: str
    config_path: str
    source_file: str
    correlation_field: str | None
    schedule: dict[str, Any] | None
    raw_params: dict[str, Any]
    pool_config: dict[Environment, dict[str, Any]]
    tags: tuple[str, ...] = ()
    trigger: FlowTrigger | None = None
    deployment: str | None = None

    @property
    def identity(self) -> FlowIdentity:
        """The flow and deployment these metadata describe."""
        return FlowIdentity.named(self.name, self.deployment)


__all__ = [
    "DEFAULT_STORAGE_CONFIG_PATH",
    "LOOM_ETL_META_ATTR",
    "ETLFlowMeta",
    "FlowIdentity",
    "FlowTrigger",
    "flow_attribute_name",
]
