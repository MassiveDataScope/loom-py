"""AWS: the clients of one process, the loader of the SDK that builds them, and the secret readers.

Importing this package loads no SDK; the SDK is touched only by
:mod:`loom.connections.aws.client`, loaded with :func:`aws_island` by :class:`AwsClients`.
:class:`AwsSecretReader` fetches a secret ``${secrets:<name>}`` names when it
is revealed, through :class:`SsmResolver` or :class:`SecretsManagerResolver`,
which read through those clients.
"""

from __future__ import annotations

from loom.connections.aws.clients import AwsClients
from loom.connections.aws.loader import AwsIsland, aws_island
from loom.connections.aws.secret import AwsSecretReader
from loom.connections.aws.secrets import SecretsManagerResolver
from loom.connections.aws.ssm import SsmResolver

__all__ = [
    "AwsClients",
    "AwsIsland",
    "AwsSecretReader",
    "SecretsManagerResolver",
    "SsmResolver",
    "aws_island",
]
