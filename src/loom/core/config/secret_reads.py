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

from loom.core.config._interpolations import (
    ResolverCall,
    config_strings,
    referenced_keys,
    resolver_calls,
)
from loom.core.config.errors import ConfigError
from loom.core.config.keys import INTERPOLATION, ConfigSection
from loom.core.model.redaction import SecretRef

SECRETS_RESOLVER: Final = "secrets"
"""The resolver of ``${secrets:<name>}``, which reads a secret by its name."""

SECRET_NAME: Final = re.compile(r"[A-Za-z_]\w*", re.ASCII)
"""The shape of a secret's name: a path, as loom 11 read, never takes it."""

INCLUDES_KEY: Final = "includes"
"""The key of a file that lists the files it includes, read before any grant exists."""

_WHOLE_VALUE: Final = re.compile(
    rf"\$\{{\s*{SECRETS_RESOLVER}\s*:\s*(['\"]?){SECRET_NAME.pattern}\1\s*\}}", re.ASCII
)
"""A value that is one secret read by its name and nothing else."""

_ENV_RESOLVER: Final = "oc.env"
"""The one resolver an include entry may call: it reads a variable, never a secret."""


class SecretOrigin(StrEnum):
    """Where a secret is kept: the one key its entry under ``secrets`` writes."""

    SSM = "ssm"
    SECRETS_MANAGER = "secretsmanager"
    FILE = "file"
    VALUE = "value"


_FETCHED_BY: Final = {
    SECRETS_RESOLVER: SecretOrigin.SECRETS_MANAGER,
    SecretOrigin.SSM: SecretOrigin.SSM,
    SecretOrigin.SECRETS_MANAGER: SecretOrigin.SECRETS_MANAGER,
    SecretOrigin.FILE: SecretOrigin.FILE,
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
        """Fail unless each secret is its key's whole value, read by name, and each include a path.

        Raises:
            ConfigError: Naming the key of a value that fetches by a path
                (``${ssm:...}``, ``${secretsmanager:...}``, ``${secrets:/path}``)
                and how to declare it instead, of one that names its resolver
                with a placeholder, of one that writes ``${secrets:<name>}``
                inside a longer text, or of an ``includes`` entry that is no
                text or no path (see :meth:`_require_path`).
        """
        self._require_text_includes()
        for at, text in config_strings(self.written):
            key = ".".join(at)
            calls = list(resolver_calls(text))
            for call in calls:
                self._require_by_name(key, call)
            if at[:1] == (INCLUDES_KEY,):
                self._require_path(key, text, at)
            for call in calls:
                self._require_whole_value(key, text, call)

    def names(self) -> Iterator[tuple[tuple[str, ...], str]]:
        """Each secret read by its name, with the key that reads it, in order of appearance."""
        for at, text in config_strings(self.written):
            for call in resolver_calls(text):
                if self._reads_a_name(call):
                    yield at, call.arguments[0]

    @classmethod
    def _require_by_name(cls, key: str, call: ResolverCall) -> None:
        if INTERPOLATION in call.name:
            raise ConfigError(
                f"{key} names its resolver with a placeholder, which no reading as written "
                "can know: write the resolver"
            )
        fetched = None if cls._reads_a_name(call) else _FETCHED_BY.get(call.name)
        if fetched is not None:
            raise ConfigError(
                f"{key} reads ${{{call.name}:...}}, which fetches by a path and would reach "
                f"every service: declare {ConfigSection.SECRETS}.<name>: {{{fetched}: <path>}} "
                f"and read ${{{SECRETS_RESOLVER}:<name>}}"
            )

    @classmethod
    def _require_whole_value(cls, key: str, text: str, call: ResolverCall) -> None:
        """Fail when a secret read by its name is part of a longer text, not the whole value.

        The secret stays a reference until a driver reveals it, so no text can
        be written around it.
        """
        if not cls._reads_a_name(call):
            return
        if _WHOLE_VALUE.fullmatch(text) is None:
            raise ConfigError(
                f"{key} writes ${{{SECRETS_RESOLVER}:{call.arguments[0]}}} inside a longer "
                f"text: a secret is the whole value of its key; keep the whole text in "
                f"the secret, or split it into keys of its own"
            )

    def _require_text_includes(self) -> None:
        """Fail on an ``includes`` entry that is not text: no path is written that way."""
        includes = self.written.get(INCLUDES_KEY) if isinstance(self.written, dict) else None
        for index, entry in enumerate(includes if isinstance(includes, list) else ()):
            if not isinstance(entry, str):
                raise ConfigError(
                    f"{INCLUDES_KEY}.{index} is a {type(entry).__name__}, not a path: "
                    "write the file's path as text"
                )

    @staticmethod
    def _require_path(key: str, text: str, at: tuple[str, ...]) -> None:
        """Fail unless the include entry *text* is a path, with ``${oc.env:VAR}`` at most.

        An include resolves while the files load, before any service's secrets
        open, so it may copy no key and call no other resolver: either could
        reach a secret.
        """
        calls = {call.name for call in resolver_calls(text)}
        if calls - {_ENV_RESOLVER} or next(referenced_keys(text, at), None) is not None:
            raise ConfigError(
                f"{key} is an include entry that copies a key or calls a resolver, but "
                f"{INCLUDES_KEY} load before any service's secrets open: write the file's path, "
                f"with ${{{_ENV_RESOLVER}:VAR}} at most"
            )

    @staticmethod
    def _reads_a_name(call: ResolverCall) -> bool:
        return (
            call.name == SECRETS_RESOLVER
            and not call.nests
            and len(call.arguments) == 1
            and SECRET_NAME.fullmatch(call.arguments[0]) is not None
        )


class SecretNameResolver:
    """The resolver of ``${secrets:<name>}``: a reference to the secret, never its value.

    It reads nothing and calls nothing; the configuration context that reads a
    section binds the reference to the secrets it opens. loom registers it for
    every configuration, and no other resolver may take its name.
    """

    @property
    def name(self) -> str:
        """The placeholder prefix, ``secrets``."""
        return SECRETS_RESOLVER

    def resolve(self, key: str) -> SecretRef:
        """A reference to the secret named *key*, bound to no secrets yet."""
        return SecretRef(key)

    def register(self) -> None:
        """Register it with OmegaConf, replacing any resolver of its name; uncached."""
        from omegaconf import OmegaConf

        OmegaConf.register_resolver(self.name, self.resolve, replace=True, use_cache=False)


SECRET_NAMES: Final = SecretNameResolver()
"""The one resolver of ``${secrets:<name>}``."""


__all__ = [
    "INCLUDES_KEY",
    "SECRETS_RESOLVER",
    "SECRET_NAME",
    "SECRET_NAMES",
    "SecretNameResolver",
    "SecretOrigin",
    "SecretReads",
]
