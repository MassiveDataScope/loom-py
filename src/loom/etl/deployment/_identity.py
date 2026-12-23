"""The names of a deployment and the run keys of its units of work."""

from __future__ import annotations

import re
from hashlib import sha256
from typing import Self

from loom.core.errors import InvalidValue
from loom.core.model import LoomFrozenStruct
from loom.etl._run_attempt import _RunKey

_KEY_SEPARATOR = "__"
_RUN_KEY_DIGEST = re.compile(r"[0-9a-f]{12}")
_RUN_KEY_DIGEST_LENGTH = 12
_GROUPED_NAME = re.compile(r"[A-Za-z0-9]+(?:-[A-Za-z0-9]+)*")


class DeploymentIdentity(LoomFrozenStruct, frozen=True, kw_only=True):
    """The flow a deployment belongs to, and the deployment's name.

    Several deployments may group under one flow, e.g. ``orders-ledger/daily``
    and ``orders-ledger/replay-model-by-day``. A deployment that shares its
    flow's name is the classic loom ETL, and every name derived from it is
    the flow name alone.

    Building one directly checks only that a name is not empty and is free of
    ``/``; it serves only to read or compare an identity. To name a deployment
    of your own, use :meth:`named`, which adds loom's rule for grouped
    deployments: names are words of letters and digits joined by single
    hyphens. Without ``_`` they cannot contain ``__``, the separator of
    :attr:`key`, so no two grouped identities share a key.

    Args:
        flow: Flow name.
        deployment: Deployment name.

    Raises:
        ValueError: When a name is empty or contains ``/``, the separator of
            ``<flow>/<deployment>``.

    Example::

        DeploymentIdentity.named("orders-daily").run_key("20261218")
    """

    flow: str
    deployment: str

    def __post_init__(self) -> None:
        for role, value in (("flow", self.flow), ("deployment", self.deployment)):
            if not value or "/" in value:
                raise InvalidValue(f"{role} name must be non-empty and free of '/', got {value!r}")

    @classmethod
    def named(cls, flow: str, deployment: str | None = None) -> Self:
        """Return the identity of a deployment loom builds; it defaults to the flow's name.

        Raises:
            ValueError: When a name is empty or contains ``/``, or, for a
                grouped deployment, a name is not words of letters and digits
                joined by single hyphens.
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
        return identity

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
        key and the attribute. Their run keys still differ (:meth:`run_key`). YAML
        declarations refuse the pair by attribute; ``flows_package=`` and
        ``deploy_flow`` do not. Keep ``_`` out of classic names to rule it out.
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
        So does a classic name containing ``__``, which reads like a grouped key.

        Args:
            value: What tells this unit of work from the others of the deployment.
        """
        written = f"{self.key}-{value}"
        plain = _RunKey.UNSAFE.sub("_", written.lower())
        reads_as_grouped = self.shares_name and _KEY_SEPARATOR in self.flow
        ambiguous = reads_as_grouped or "-" in value or _RUN_KEY_DIGEST.fullmatch(value)
        if plain == written and not ambiguous and len(written) <= _RunKey.MAX_LENGTH:
            return written
        original = f"{'/' if reads_as_grouped else ''}{self.key}/{value}"
        digest = sha256(original.encode()).hexdigest()[:_RUN_KEY_DIGEST_LENGTH]
        return f"{plain[: _RunKey.MAX_LENGTH - len(digest) - 1]}-{digest}"

    @property
    def label(self) -> str:
        """Name shown to operators, in the ``<flow>/<deployment>`` form ``trigger.after`` takes."""
        if self.shares_name:
            return self.flow
        return f"{self.flow}/{self.deployment}"


__all__ = ["DeploymentIdentity"]
