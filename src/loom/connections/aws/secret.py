"""The resolver of ``${secret:<name>}``: a secret declared under ``secrets``, read by its name.

Example::

    secrets:
      payment_api_key:
        ssm: /shop/production/storefront/payment-api-key

    payments:
      api_key: ${secret:payment_api_key}
"""

from __future__ import annotations

from typing import Any

from loom.connections.aws.secrets import SecretsManagerResolver
from loom.connections.aws.ssm import SsmResolver
from loom.core.config.errors import ConfigError
from loom.core.config.secrets import SECRET_RESOLVER, SecretOrigin, SecretScope
from loom.core.model.redaction import ClosedSecret


class SecretResolver:
    """Resolve a secret by its name under ``secrets``, when the process opens it.

    A secret the grant of the configuration's
    :class:`~loom.core.config.secrets.SecretScope` admits is fetched, from
    where ``secrets`` writes it is kept, by the SSM or Secrets Manager resolver
    given, with their client and their cache; a ``value`` is returned as
    written. One it does not admit resolves to a
    :class:`~loom.core.model.redaction.ClosedSecret` before anything is read or
    fetched.

    Args:
        ssm: Fetches the secrets kept as SSM parameters.
        secrets_manager: Fetches the secrets kept in Secrets Manager.
    """

    def __init__(self, ssm: SsmResolver, secrets_manager: SecretsManagerResolver) -> None:
        self._fetchers: dict[SecretOrigin, SsmResolver | SecretsManagerResolver] = {
            SecretOrigin.SSM: ssm,
            SecretOrigin.SECRETS_MANAGER: secrets_manager,
        }

    @property
    def name(self) -> str:
        """Resolver name used as the OmegaConf placeholder prefix.

        Returns:
            The string ``"secret"``.
        """
        return SECRET_RESOLVER

    def resolve(self, key: str, _root_: Any = None) -> object:
        """Resolve the secret named *key*.

        Args:
            key: The secret's name under ``secrets``.
            _root_: The configuration being resolved, whose scope declares the
                secret and holds the grant.

        Returns:
            The secret's value, or a closed secret when the process does not open it.

        Raises:
            ConfigError: When there is no configuration, ``secrets`` does not
                declare *key*, its entry is invalid, or fetching it fails.
        """
        if _root_ is None:
            raise ConfigError(f"${{{SECRET_RESOLVER}:{key}}} resolves only inside a configuration")
        scope = SecretScope.of(_root_)
        if not scope.grant.admits(key):
            return ClosedSecret(key)
        source = scope.catalog.source(key)
        fetcher = self._fetchers.get(source.origin)
        if fetcher is None:
            return source.locator
        return fetcher.resolve(source.locator, _root_)


__all__ = ["SecretResolver"]
