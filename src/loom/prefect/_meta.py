"""Cross-package metadata bridging the flow factory and the deployer.

The ``etl_flow()`` factory attaches a frozen ``ETLFlowMeta`` to each
decorated flow at ``__loom_etl_meta__``. The deployer reads it back to
build the matching Prefect Deployment. The type lives here, next to
``loom.prefect._flow_yaml``, so that ``loom.prefect.flow`` imports nothing
from ``loom.prefect.deploy``; the only cross-package edge is deploy → flow.
"""

from __future__ import annotations

import re
from hashlib import sha256
from typing import Any

from loom.core.environment import Environment
from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct

LOOM_ETL_META_ATTR = "__loom_etl_meta__"

DEFAULT_STORAGE_CONFIG_PATH = "/app/config.yaml"

_KEY_SEPARATOR = "__"
_RUN_KEY_UNSAFE = re.compile(r"[^a-z0-9_-]")
_RUN_KEY_DIGEST = re.compile(r"[0-9a-f]{12}")
_RUN_KEY_DIGEST_LENGTH = 12
_RUN_KEY_MAX_LENGTH = 255
_GROUPED_NAME = re.compile(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*")


def flow_attribute_name(name: str) -> str:
    """Derive the Python attribute name a flow body carries for *name*.

    Args:
        name: Logical flow name, free-form (hyphens allowed).

    Returns:
        *name* with hyphens replaced by underscores.
    """
    return name.replace("-", "_")


class FlowIdentity(LoomFrozenStruct, frozen=True, kw_only=True):
    """The Prefect flow a deployment belongs to, and the deployment's name.

    Several deployments may group under one flow, e.g. ``orders-ledger/daily``
    and ``orders-ledger/replay-model-by-day``. A deployment that shares its
    flow's name is the classic loom ETL, and every name derived from it is
    the flow name alone, as before deployments could differ.

    Building one directly checks only what Prefect needs of any name: not
    empty and free of ``/``; it serves only to read or compare an identity.
    To name a deployment of your own, use :meth:`named`, which adds loom's
    rule for grouped deployments: names are words of letters and digits
    joined by single hyphens. Without ``_`` they
    cannot contain ``__``, the separator of :attr:`key`, and without ``--``
    or a trailing hyphen the attribute maps back to one identity, so no two
    grouped identities share a key or an attribute. Classic names keep the
    looser rules they always had. :meth:`of_upstream` reads another
    deployment, perhaps not loom's, by Prefect's rules only.

    Args:
        flow: Prefect flow name.
        deployment: Prefect deployment name.

    Raises:
        ValueError: When a name is empty or contains ``/``, the separator of
            ``<flow>/<deployment>``.
    """

    flow: str
    deployment: str

    def __post_init__(self) -> None:
        for role, value in (("flow", self.flow), ("deployment", self.deployment)):
            if not value or "/" in value:
                raise InvalidValue(f"{role} name must be non-empty and free of '/', got {value!r}")

    @classmethod
    def named(cls, flow: str, deployment: str | None = None) -> FlowIdentity:
        """Return the identity of a deployment loom builds; it defaults to the flow's name.

        Raises:
            ValueError: When a name is empty or contains ``/``, or, for a
                grouped deployment, a name is not words of letters and digits
                joined by single hyphens, or the flow name yields no Python
                identifier.
        """
        identity = cls(flow=flow, deployment=flow if deployment is None else deployment)
        if identity.shares_name:
            return identity
        for role, value in (("flow", identity.flow), ("deployment", identity.deployment)):
            if not _GROUPED_NAME.fullmatch(value):
                raise InvalidValue(
                    f"{role} name {value!r} of the grouped deployment {identity.label!r} must "
                    "be words of letters and digits joined by single hyphens"
                )
        if not identity.attribute.isidentifier():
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
    def shares_name(self) -> bool:
        """Whether the flow and the deployment have the same name."""
        return self.flow == self.deployment

    @property
    def key(self) -> str:
        """Name of the deployment that :meth:`run_key` starts from.

        The flow name when the deployment shares it, otherwise
        ``<flow>__<deployment>``, so two deployments of one flow never share
        their run progress. A grouped key holds only letters, digits, hyphens and the
        ``__`` separator; a classic key is the flow name as given.

        Trap: a classic name containing ``__`` is not refused, so classic
        ``orders-ledger__daily`` and grouped ``orders-ledger``/``daily`` share this
        key and the attribute, and with them the run progress. YAML declarations
        refuse the pair by attribute; ``flows_package=`` and ``deploy_flow``
        do not. Keep ``_`` out of classic names to rule it out.
        """
        if self.shares_name:
            return self.flow
        return f"{self.flow}{_KEY_SEPARATOR}{self.deployment}"

    def run_key(self, value: str) -> str:
        """The run key of the unit of work *value* of this deployment.

        It is ``<key>-<value>`` when that has only lower-case ASCII letters, digits,
        ``-`` and ``_``, fits the name of a folder, and *value* has no ``-`` and does
        not look like a digest. Any other pair is written in those characters and ends
        in a digest of the original, so ``Sales`` and ``sales``, or
        ``orders``/``eu-north`` and ``orders-eu``/``north``, keep separate keys.

        Args:
            value: What tells this unit of work from the others of the deployment.
        """
        written = f"{self.key}-{value}"
        plain = _RUN_KEY_UNSAFE.sub("_", written.lower())
        ambiguous = "-" in value or _RUN_KEY_DIGEST.fullmatch(value)
        if plain == written and not ambiguous and len(written) <= _RUN_KEY_MAX_LENGTH:
            return written
        digest = sha256(f"{self.key}/{value}".encode()).hexdigest()[:_RUN_KEY_DIGEST_LENGTH]
        return f"{plain[: _RUN_KEY_MAX_LENGTH - len(digest) - 1]}-{digest}"

    @property
    def attribute(self) -> str:
        """Module attribute the worker imports the flow from: :attr:`key` as an identifier."""
        return flow_attribute_name(self.key)

    @property
    def label(self) -> str:
        """Name shown to operators, in the ``<flow>/<deployment>`` form ``trigger.after`` takes."""
        if self.shares_name:
            return self.flow
        return f"{self.flow}/{self.deployment}"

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
