"""Per-flow YAML loading shared by the flow factories and the deployer.

Lives outside both ``loom.prefect.flow`` and ``loom.prefect.deploy`` so that
the flow package imports nothing from the deploy package.
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final

import msgspec

from loom.core.config._includes import is_cloud_uri
from loom.core.config.errors import ConfigError
from loom.core.config.loader import load_config
from loom.core.environment import Environment
from loom.core.errors import InvalidValue
from loom.core.model.redaction import RedactedMap
from loom.prefect._meta import FlowTrigger

_ENV_INTERPOLATION = re.compile(r"\$\{oc\.[^}]*\}")
_NOT_A_MAPPING: Final = "top-level YAML must be a mapping"


@dataclass(frozen=True, slots=True)
class _FlowYaml:
    """One per-flow YAML document.

    Args:
        config_path: Local path or cloud URI of the document.
    """

    config_path: str

    def read(self) -> dict[str, Any]:
        from omegaconf import DictConfig, OmegaConf  # noqa: PLC0415

        self._ensure_mapping_top_level()
        merged = load_config(self.config_path, keyed_collections=("etls",))
        if not isinstance(merged, DictConfig):
            raise ConfigError(_NOT_A_MAPPING)
        container = OmegaConf.to_container(merged, resolve=False)
        if not isinstance(container, dict):
            raise ConfigError(_NOT_A_MAPPING)
        container.pop("includes", None)
        return {str(k): self._resolve_oc_only(v) for k, v in container.items()}

    def _ensure_mapping_top_level(self) -> None:
        """Reject a non-mapping document.

        Unreadable or malformed files are left to ``load_config``.
        """
        import yaml  # noqa: PLC0415
        from omegaconf import DictConfig, OmegaConf  # noqa: PLC0415

        try:
            raw = OmegaConf.load(self.config_path)
        except (OSError, yaml.YAMLError):
            return
        if not isinstance(raw, DictConfig):
            raise ConfigError(_NOT_A_MAPPING)

    @classmethod
    def _resolve_oc_only(cls, value: Any) -> Any:
        if isinstance(value, dict):
            return {str(k): cls._resolve_oc_only(v) for k, v in value.items()}
        if isinstance(value, list):
            return [cls._resolve_oc_only(v) for v in value]
        if isinstance(value, str) and _ENV_INTERPOLATION.search(value):
            return cls._resolve_string(value)
        return value

    @staticmethod
    def _resolve_string(value: str) -> Any:
        from omegaconf import OmegaConf  # noqa: PLC0415
        from omegaconf.errors import OmegaConfBaseException  # noqa: PLC0415

        try:
            node = OmegaConf.create({"_": value})
            resolved = OmegaConf.to_container(node, resolve=True)
        except OmegaConfBaseException:
            return value
        if isinstance(resolved, dict):
            return resolved.get("_", value)
        return value


def read_yaml(config_path: str) -> dict[str, Any]:
    """Load a per-flow YAML via ``loom.core.config.loader.load_config``.

    A per-flow YAML defines a flow, not the process's application
    configuration, so the ``LOOM__*`` overrides do not apply to it.
    ``${oc.*}`` interpolations are resolved against the host env at load
    time; loom placeholders (``${now}``, ``${today-1d}``, …) are kept
    verbatim so :func:`resolve_placeholder` resolves them at flow-run
    time. ``s3://``/``gs://``/… URIs are honoured.

    Raises:
        loom.core.config.errors.ConfigError: When the top level is not a mapping, or on
            underlying load failures.
    """
    return _FlowYaml(config_path).read()


def resolve_config_uri(config_path: str) -> str:
    """Return a cloud URI verbatim and a local path resolved to an absolute one.

    Args:
        config_path: Local path (optionally a glob) or cloud URI.

    Returns:
        The resolved absolute path of a local entry, or the cloud URI verbatim.
    """
    if is_cloud_uri(config_path):
        return config_path
    return str(Path(config_path).resolve())


def extract_pool_config(raw_cfg: Mapping[str, Any]) -> dict[Environment, dict[str, Any]]:
    """Return per-environment work-pool overrides from the per-flow YAML.

    Args:
        raw_cfg: Top-level YAML mapping returned by :func:`read_yaml`.

    Returns:
        Mapping ``Environment → {"work_pool": str | None,
        "job_variables": dict}``. Empty when the YAML has no
        ``environments`` block.

    Raises:
        ConfigError: When ``environments`` is not a mapping, or one of its values is
            neither a mapping nor null, or
            a key of ``environments`` names no
            :class:`~loom.core.environment.Environment`, or two keys name
            the same one, as ``dev`` and ``development`` do.
    """
    environments = raw_cfg.get("environments")
    if environments is None:
        environments = {}
    if not isinstance(environments, Mapping):
        raise ConfigError(
            "environments must be a mapping of environment name to settings, "
            f"got {type(environments).__name__}"
        )
    out: dict[Environment, dict[str, Any]] = {}
    declared: set[Environment] = set()
    for env_name, env_block in environments.items():
        environment = Environment.parse(str(env_name), source="the environments block")
        if environment in declared:
            raise ConfigError(f"the environments block declares {environment.value!r} twice")
        declared.add(environment)
        if env_block is None:
            continue
        if not isinstance(env_block, Mapping):
            raise ConfigError(
                f"the environments block: {environment.value!r} must be a mapping of settings, "
                f"got {type(env_block).__name__}"
            )
        raw_variables = env_block.get("job_variables", {}) or {}
        variables = (
            RedactedMap(raw_variables) if isinstance(raw_variables, Mapping) else raw_variables
        )
        out[environment] = {
            "work_pool": env_block.get("work_pool"),
            "job_variables": variables,
        }
    return out


def extract_trigger(raw_cfg: Mapping[str, Any]) -> FlowTrigger | None:
    """Return the ``trigger`` block of the per-flow YAML, or ``None``.

    Raises:
        ValueError: When the block does not decode into a
            :class:`~loom.prefect._meta.FlowTrigger` (unknown key, wrong
            type) or ``after`` does not name a deployment.
    """
    raw = raw_cfg.get("trigger")
    if raw is None:
        return None
    try:
        return msgspec.convert(raw, type=FlowTrigger)
    except msgspec.ValidationError as exc:
        raise InvalidValue(f"trigger: {exc}") from exc


__all__ = ["extract_pool_config", "extract_trigger", "read_yaml", "resolve_config_uri"]
