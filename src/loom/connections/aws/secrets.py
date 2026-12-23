"""AWS Secrets Manager reader for loom configuration.

Fetches the secrets that ``secrets`` declares kept in Secrets Manager, for
:class:`~loom.connections.aws.secret.AwsSecretReader`, when a secret is revealed.

Example::

    from loom.connections.aws import AwsSecretReader, SecretsManagerReader
    from loom.core.config import ConfigContext

    config = ConfigContext.from_yaml(
        "config/prod.yaml",
        secret_reader=AwsSecretReader(secrets_manager=SecretsManagerReader("eu-west-1")),
    )
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING, Any

from loom.connections.aws._reader_client import ReaderClient
from loom.connections.aws.clients import AwsClients
from loom.core.config.errors import ConfigError
from loom.core.config.resolution import read_by_path
from loom.core.connections.aws import AwsClientSource, aws_error_code

if TYPE_CHECKING:
    from omegaconf import DictConfig


class SecretsManagerReader:
    """Fetch AWS Secrets Manager secrets for the ``secrets`` section of a configuration.

    :class:`~loom.connections.aws.secret.AwsSecretReader` reads through it the
    secrets kept in Secrets Manager; it is no configuration resolver.

    Fetches secret values from AWS Secrets Manager. Its client source
    keeps the boto3 client per AWS setting; no value is kept here.

    Env-var tokens in the form ``%VAR_NAME%`` (uppercase letters, digits,
    and underscores only) are expanded from ``os.environ`` before the
    request is made.

    Keys are trusted deployment configuration: they come from the
    deployment's own config files, never from request input. The reader
    logs and reports the key as written (with its ``%VAR%`` tokens), never
    the expanded path. Two channels remain for a caller that lets untrusted
    input reach a reader key: a missing variable raises
    ``ConfigError("Env var 'X' not found ...")``, a deterministic existence
    oracle for any attacker-chosen variable name, and the chained cause
    (``__cause__``) of a fetch error may carry the expanded path echoed by
    the AWS client. The client is also called with the expanded path, so
    botocore's DEBUG request logging reproduces it — keep botocore at INFO
    or above in production.

    Args:
        region: AWS region name. Passed directly to ``boto3.client``.
            Defaults to ``None``: ``aws.region`` of the configuration, else
            boto3's own resolution chain (env vars, instance metadata, etc.).
        clients: The AWS clients the reader takes its client from; it owns
            its own when none is given.

    Example::

        reader = SecretsManagerReader("eu-west-1")
        value = reader.read("/myapp/%ENV%/db_password")
    """

    def __init__(
        self, region: str | None = None, *, clients: AwsClientSource | None = None
    ) -> None:
        self._client = ReaderClient(
            clients or AwsClients(), "secretsmanager", region, "SecretsManagerReader"
        )

    def read(self, key: str, config: DictConfig | None = None) -> object:
        """Fetch a Secrets Manager secret by its path, every call.

        Splits the dot-notation tail off *key* as written, expands
        ``%VAR_NAME%`` tokens in the remaining base path from the
        environment, then fetches the secret from AWS Secrets Manager.

        Args:
            key: Secret path, optionally containing ``%VAR_NAME%``
                placeholders that are replaced with environment variable values.
                Supports dot-notation for JSON key navigation: ``/path/secret.key``
                fetches ``/path/secret`` and returns ``secret["key"]``. Dots are read
                from the key as written, so an expanded value containing a dot
                is part of the path and never a navigation separator.
            config: The configuration declaring the secret, whose ``aws:``
                section, as written, configures the client; ``None`` outside one.

        Returns:
            The value. A plain string for secrets without dot-notation;
            a structured value (string, int, dict, etc.) when dot-notation
            navigates into a JSON secret.

        Raises:
            ConfigError: When *key* is empty, an env-var placeholder is
                missing, boto3 is not installed, the secret is binary,
                or the API call fails.
        """
        return read_by_path(
            key,
            name="secretsmanager",
            label="Secrets Manager",
            client=functools.partial(self._client.build, config),
            fetch=self._fetch_secret,
        )

    def _fetch_secret(self, client: Any, name: str, *, label: str) -> str:
        """Fetch a string secret value from AWS Secrets Manager.

        Args:
            client: Boto3 secretsmanager client.
            name: Secret name or short ARN, with ``%VAR%`` tokens already
                expanded. ARN-style names are supported for plain fetches but
                not for dot-notation JSON navigation.
            label: Key as written in the configuration (unexpanded); used only
                in error messages so that they never carry expanded values.

        Returns:
            The secret value as a string.

        Raises:
            ConfigError: When the secret is binary, or on any API error. An API
                error message carries the AWS error code (or the exception type
                name when absent), never the expanded *name*; its chained cause
                may carry the expanded *name*.
        """
        try:
            result = client.get_secret_value(SecretId=name)
        except Exception as exc:
            raise ConfigError(
                f"Failed to fetch Secrets Manager secret {label!r}: {aws_error_code(exc)}"
            ) from exc
        if "SecretString" not in result:
            raise ConfigError(
                f"Secrets Manager secret {label!r} is binary — only string secrets are supported"
            )
        return str(result["SecretString"])


__all__ = ["SecretsManagerReader"]
