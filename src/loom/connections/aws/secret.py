"""The reader of the secrets ``secrets`` declares kept in SSM or Secrets Manager.

Example::

    secrets:
      payment_api_key:
        ssm: /shop/production/storefront/payment-api-key

    payments:
      api_key: ${secrets:payment_api_key}
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from loom.connections.aws.secrets import SecretsManagerReader
from loom.connections.aws.ssm import SsmParameterReader
from loom.core.config.secret_reads import SecretOrigin

if TYPE_CHECKING:
    from omegaconf import DictConfig

    from loom.core.config.secrets import SecretSource


class AwsSecretReader:
    """Fetch a secret kept as an SSM parameter or in Secrets Manager, when it is revealed.

    The :class:`~loom.core.config.secrets.SecretReader` of loom's entry points.
    Each origin is fetched by its reader, with its client; ``%VAR%`` in the
    path is expanded. Pass one built with readers of your own to set their
    region or clients::

        ConfigContext.from_yaml(
            "config/production.yaml",
            secret_reader=AwsSecretReader(ssm=SsmParameterReader("eu-west-1")),
        )

    Args:
        ssm: Fetches the secrets kept as SSM parameters; one of its own when omitted.
        secrets_manager: Fetches the secrets kept in Secrets Manager; one of
            its own when omitted.
    """

    def __init__(
        self,
        *,
        ssm: SsmParameterReader | None = None,
        secrets_manager: SecretsManagerReader | None = None,
    ) -> None:
        self._readers: dict[SecretOrigin, SsmParameterReader | SecretsManagerReader] = {
            SecretOrigin.SSM: ssm or SsmParameterReader(),
            SecretOrigin.SECRETS_MANAGER: secrets_manager or SecretsManagerReader(),
        }

    def read(self, source: SecretSource, config: DictConfig) -> object:
        """The value of the secret kept where *source* writes.

        Args:
            source: An ``ssm`` or ``secretsmanager`` entry of ``secrets``.
            config: The configuration that declares it, whose ``aws`` section,
                as written, configures the client.

        Raises:
            ConfigError: When fetching it fails.
        """
        return self._readers[source.origin].read(str(source.path), config)


__all__ = ["AwsSecretReader"]
