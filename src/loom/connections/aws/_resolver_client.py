"""The AWS client a config resolver builds from the ``aws:`` section as written."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, cast

from loom.core.config.context import ConfigContext
from loom.core.config.errors import ConfigError
from loom.core.config.keys import INTERPOLATION, ConfigSection
from loom.core.connections.aws import AwsClientConfig, AwsClientSource
from loom.core.plugins.optional import MissingExtraError


@dataclass(frozen=True, slots=True)
class ResolverClient:
    """The AWS client of one config resolver, built from ``aws:`` as written.

    Args:
        clients: The AWS client source the resolver uses.
        service: The boto3 service name.
        region: An explicit region override, or ``None`` to use the configuration
            or boto3 defaults.
        resolver: The resolver class name used in error messages.
    """

    clients: AwsClientSource
    service: str
    region: str | None
    resolver: str

    def build(self, root: Any) -> Any:
        """Build a boto3 client for the configuration being resolved.

        Args:
            root: The configuration root, or ``None`` outside a configuration.

        Returns:
            The boto3 client supplied by the resolver's client source.

        Raises:
            ConfigError: If boto3 is missing or the AWS settings are invalid.
        """
        written = self._written_section(root)
        overrides: dict[str, Any] = {} if self.region is None else {"region": self.region}
        ctx = ConfigContext.from_dict({ConfigSection.AWS: written})
        config = AwsClientConfig.from_config(ctx, ConfigSection.AWS, **overrides)
        try:
            return self.clients.client(self.service, config)
        except MissingExtraError as exc:
            raise ConfigError(
                f"boto3 is required for {self.resolver}. "
                "Install it with: pip install loom-kernel[aws]"
            ) from exc

    def _written_section(self, root: Any) -> object:
        """Read only the AWS section and reject placeholders before decoding it."""
        if root is None:
            return None

        from omegaconf import OmegaConf

        aws = OmegaConf.to_container(OmegaConf.masked_copy(root, ConfigSection.AWS), resolve=False)
        written = cast("dict[str, object]", aws).get(ConfigSection.AWS)
        if not isinstance(written, dict):
            return written
        for key, value in written.items():
            if isinstance(value, str) and INTERPOLATION in value:
                raise ConfigError(
                    f"{ConfigSection.AWS}.{key} is a placeholder, but {self.resolver} reads "
                    f"{ConfigSection.AWS} as written: write the value, or leave it out for boto3 "
                    "to read its environment (AWS_REGION, AWS_ENDPOINT_URL)"
                )
        return written


__all__ = ["ResolverClient"]
