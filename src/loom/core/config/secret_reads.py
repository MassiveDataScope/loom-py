"""How a configuration reads a secret: only by its name, ``${secrets:<name>}``.

Every secret lives under ``secrets``, which writes where it is kept. Anywhere
else, a value reads a secret by its name, so the grant of a service, which
names secrets, covers every secret the service can reach. Each file is held
to this as written, before any of its values resolves.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from enum import StrEnum
from typing import Final

from loom.core.config._interpolations import ResolverCall, config_strings, resolver_calls
from loom.core.config.errors import ConfigError
from loom.core.config.keys import INTERPOLATION, ConfigSection

SECRETS_RESOLVER: Final = "secrets"
"""The resolver of ``${secrets:<name>}``, which reads a secret by its name."""

SECRET_NAME: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)
"""The shape of a secret's name: a path, as loom 11 read, never takes it."""

INCLUDES_KEY: Final = "includes"
"""The key of a file that lists the files it includes, read before any grant exists."""


class SecretOrigin(StrEnum):
    """Where a secret is kept: the one key its entry under ``secrets`` writes."""

    SSM = "ssm"
    SECRETS_MANAGER = "secretsmanager"
    VALUE = "value"


_FETCHED_BY: Final = {
    SECRETS_RESOLVER: SecretOrigin.SECRETS_MANAGER,
    SecretOrigin.SSM: SecretOrigin.SSM,
    SecretOrigin.SECRETS_MANAGER: SecretOrigin.SECRETS_MANAGER,
}
"""The resolvers that fetch by a path, as loom 11 wrote them, by where that secret is kept.

``secrets`` fetched from Secrets Manager by a path; it now reads a name.
"""


@dataclass(frozen=True, slots=True)
class SecretReads:
    """The secrets a configuration, as written, reads.

    Args:
        written: A configuration document, or a section of one, as written.
    """

    written: object

    def require_by_name(self) -> None:
        """Fail unless every secret is read by its name, and none by an ``includes`` entry.

        Raises:
            ConfigError: Naming the key of a value that fetches by a path
                (``${ssm:...}``, ``${secretsmanager:...}``, ``${secrets:/path}``)
                and how to declare it instead, of one that names its resolver
                with a placeholder, or of an ``includes`` entry that reads a
                secret.
        """
        for at, text in config_strings(self.written):
            for call in resolver_calls(text):
                self._require_by_name(".".join(at), call, at[:1] == (INCLUDES_KEY,))

    def names(self) -> Iterator[tuple[tuple[str, ...], str]]:
        """Each secret read by its name, with the key that reads it, in order of appearance."""
        for at, text in config_strings(self.written):
            for call in resolver_calls(text):
                if self._reads_a_name(call):
                    yield at, call.arguments[0]

    @classmethod
    def _require_by_name(cls, key: str, call: ResolverCall, included: bool) -> None:
        if INTERPOLATION in call.name:
            raise ConfigError(
                f"{key} names its resolver with a placeholder, which no reading as written "
                "can know: write the resolver"
            )
        if cls._reads_a_name(call):
            if included:
                raise ConfigError(
                    f"{key} reads secret {call.arguments[0]!r}, but {INCLUDES_KEY} load before "
                    "any service's secrets open: write the file's path"
                )
            return
        fetched = _FETCHED_BY.get(call.name)
        if fetched is not None:
            raise ConfigError(
                f"{key} reads ${{{call.name}:...}}, which fetches by a path and would reach "
                f"every service: declare {ConfigSection.SECRETS}.<name>: {{{fetched}: <path>}} "
                f"and read ${{{SECRETS_RESOLVER}:<name>}}"
            )

    @staticmethod
    def _reads_a_name(call: ResolverCall) -> bool:
        return (
            call.name == SECRETS_RESOLVER
            and not call.nests
            and len(call.arguments) == 1
            and SECRET_NAME.fullmatch(call.arguments[0]) is not None
        )


__all__ = ["INCLUDES_KEY", "SECRETS_RESOLVER", "SECRET_NAME", "SecretOrigin", "SecretReads"]
