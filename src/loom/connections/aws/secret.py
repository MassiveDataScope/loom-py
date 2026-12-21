"""The resolver of ``${secrets:<name>}``: a secret declared under ``secrets``, read by its name.

Example::

    secrets:
      payment_api_key:
        ssm: /shop/production/storefront/payment-api-key

    payments:
      api_key: ${secrets:payment_api_key}
"""

from __future__ import annotations

from typing import Any, cast

from loom.connections.aws.secrets import SecretsManagerResolver
from loom.connections.aws.ssm import SsmResolver
from loom.core.config.errors import ConfigError
from loom.core.config.file import read_file
from loom.core.config.resolution import expand_env_vars
from loom.core.config.secret_reads import SECRETS_RESOLVER, SecretOrigin
from loom.core.config.secrets import SecretScope
from loom.core.model.redaction import ClosedSecret


class SecretResolver:
    """Resolve a secret by its name under ``secrets``, when the process opens it.

    A secret the grant of the configuration's
    :class:`~loom.core.config.secrets.SecretScope` admits is fetched from where
    ``secrets`` writes it is kept, by the SSM or Secrets Manager reader, with
    its client and its cache; a ``file`` is read as stored, with ``%VAR%``
    expanded, once per configuration; a ``value`` is returned as written. One it does
    not admit resolves to a :class:`~loom.core.model.redaction.ClosedSecret`
    before anything is read or fetched.

    Pass one built with readers of your own to set their region or clients::

        ConfigContext.from_yaml(
            "config/production.yaml", resolvers=[SecretResolver(ssm=SsmResolver("eu-west-1"))]
        )

    Args:
        ssm: Fetches the secrets kept as SSM parameters; one of its own when omitted.
        secrets_manager: Fetches the secrets kept in Secrets Manager; one of
            its own when omitted.
    """

    def __init__(
        self,
        *,
        ssm: SsmResolver | None = None,
        secrets_manager: SecretsManagerResolver | None = None,
    ) -> None:
        self._readers: dict[SecretOrigin, SsmResolver | SecretsManagerResolver] = {
            SecretOrigin.SSM: ssm or SsmResolver(),
            SecretOrigin.SECRETS_MANAGER: secrets_manager or SecretsManagerResolver(),
        }

    @property
    def name(self) -> str:
        """Resolver name used as the OmegaConf placeholder prefix.

        Returns:
            The string ``"secrets"``.
        """
        return SECRETS_RESOLVER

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
            raise ConfigError(f"${{{SECRETS_RESOLVER}:{key}}} resolves only inside a configuration")
        scope = SecretScope.of(_root_)
        if not scope.grant.admits(key):
            return ClosedSecret(key)
        source = scope.catalog.source(key)
        if source.value is not None:
            return source.value.reveal()
        if source.file is not None:
            return self._read_file(key, source.file, _root_)
        return self._readers[source.origin].resolve(str(source.path), _root_)

    @staticmethod
    def _read_file(name: str, location: str, root: Any) -> str:
        """The text of the file of secret *name*, read once per configuration, as fetches are."""
        from omegaconf import OmegaConf

        cache = OmegaConf.get_cache(root)[SecretOrigin.FILE]
        if name not in cache:
            cache[name] = read_file(expand_env_vars(location), setting=f"secret {name!r}")
        return cast("str", cache[name])


__all__ = ["SecretResolver"]
