"""AWS SSM Parameter Store reader for loom configuration.

Fetches the secrets that ``secrets`` declares kept as SSM parameters, for
:class:`~loom.connections.aws.secret.AwsSecretReader`, when a secret is revealed.

Example::

    from loom.connections.aws import AwsSecretReader, SsmParameterReader
    from loom.core.config import ConfigContext

    config = ConfigContext.from_yaml(
        "config/prod.yaml", secret_reader=AwsSecretReader(ssm=SsmParameterReader("eu-west-1"))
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


class SsmParameterReader:
    """Fetch SSM Parameter Store parameters for the ``secrets`` section of a configuration.

    :class:`~loom.connections.aws.secret.AwsSecretReader` reads through it the
    secrets kept as SSM parameters; it is no configuration resolver.

    Fetches parameter values from AWS Systems Manager Parameter Store.
    Its client source keeps
    the boto3 client per AWS setting; no value is kept here.

    Env-var tokens in the form ``%VAR_NAME%`` (uppercase letters, digits,
    and underscores only) are expanded from ``os.environ`` before the
    SSM request is made.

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
        with_decryption: Whether to decrypt SecureString parameters.
            Defaults to ``True``.
        clients: The AWS clients the reader takes its client from; it owns
            its own when none is given.

    Example::

        reader = SsmParameterReader("eu-west-1")
        value = reader.read("/myapp/%ENV%/db_password")
    """

    def __init__(
        self,
        region: str | None = None,
        *,
        with_decryption: bool = True,
        clients: AwsClientSource | None = None,
    ) -> None:
        self._client = ReaderClient(clients or AwsClients(), "ssm", region, "SsmParameterReader")
        self._with_decryption = with_decryption

    def read(self, key: str, config: DictConfig | None = None) -> object:
        """Fetch an SSM parameter by its path, every call.

        Splits the dot-notation tail off *key* as written, expands
        ``%VAR_NAME%`` tokens in the remaining base path from the
        environment, then fetches the parameter from AWS SSM Parameter Store.

        Args:
            key: SSM parameter path, optionally containing ``%VAR_NAME%``
                placeholders that are replaced with environment variable values.
                Supports dot-notation for JSON key navigation: ``/path/param.key``
                fetches ``/path/param`` and returns ``param["key"]``. Dots are read
                from the key as written, so an expanded value containing a dot
                is part of the path and never a navigation separator.
            config: The configuration declaring the secret, whose ``aws:``
                section, as written, configures the client; ``None`` outside one.

        Returns:
            The value. A plain string for parameters without dot-notation;
            a structured value (string, int, dict, etc.) when dot-notation
            navigates into a JSON parameter.

        Raises:
            ConfigError: When *key* is empty, an env-var placeholder is missing,
                boto3 is not installed, or the SSM API call fails.
        """
        return read_by_path(
            key,
            name="ssm",
            label="SSM",
            client=functools.partial(self._client.build, config),
            fetch=self._fetch_parameter,
        )

    def _fetch_parameter(self, client: Any, name: str, *, label: str) -> str:
        """Fetch a single parameter value from AWS SSM.

        Args:
            client: Boto3 SSM client.
            name: Fully-qualified SSM parameter name, with ``%VAR%`` tokens
                already expanded.
            label: Key as written in the configuration (unexpanded); used only
                in error messages so that they never carry expanded values.

        Returns:
            The parameter value as a string.

        Raises:
            ConfigError: On any SSM API error. The message carries the AWS error
                code (or the exception type name when absent), never the expanded
                *name*. The chained cause may carry the expanded *name*.
        """
        try:
            result = client.get_parameter(Name=name, WithDecryption=self._with_decryption)
        except Exception as exc:
            raise ConfigError(
                f"Failed to fetch SSM parameter {label!r}: {aws_error_code(exc)}"
            ) from exc
        return str(result["Parameter"]["Value"])
