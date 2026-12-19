"""The deployment environment: one selector, resolved once at startup.

``LOOM_ENV`` names the environment, or an explicit argument does and wins over
it. With neither, the environment is :attr:`Environment.PRODUCTION`: a
container started without the variable runs with the secure defaults, and a
developer who forgot it locally meets the deploy checks, whose failure says to
set ``LOOM_ENV=local``. An unknown value is a startup error, never a
silent fallback.

This is the only loom module that reads loom's process variables, whose
names live in :mod:`loom.core.environment_variables`: the selector, the
``LOOM__SECTION__KEY`` configuration overrides (see
:mod:`loom.core.config.overrides`) and every other ``LOOM_*`` variable, which
the rest of loom reads through :meth:`_ProcessVariables.loom_variable`. It also reads, through
:meth:`_ProcessVariables.configured_variable`, a variable a configuration names to hold a
value, and the two variables the AWS Lambda runtime sets about the function.
A containment test enforces it. Every other module receives the
resolved :class:`Environment` through configuration or the container; the
entry points resolve it once and pass it on.

The environment also picks the configuration overlay of a config directory:
``base.yaml`` first, then ``<environment>.yaml`` when it exists.
"""

from __future__ import annotations

import os
from collections.abc import Generator, MutableMapping, Sequence
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Final

from loom.core.config.errors import ConfigError
from loom.core.environment_variables import (
    CONFIG_DIR_VARIABLE,
    ENVIRONMENT_VARIABLE,
    LAMBDA_FUNCTION_VARIABLE,
    LAMBDA_LOG_FORMAT_VARIABLE,
    OVERRIDE_PREFIX,
    OWNED_VARIABLE_PREFIX,
)
from loom.core.errors import InvalidValue

_BASE_CONFIG_FILE: Final = "base.yaml"

_DEFAULT_CONFIG_DIR: Final = Path("config")


class Environment(StrEnum):
    """The environments a loom application runs in."""

    PRODUCTION = "production"
    STAGING = "staging"
    DEVELOPMENT = "development"
    LOCAL = "local"
    TEST = "test"

    @property
    def is_deployed(self) -> bool:
        """Whether this environment runs on shared infrastructure and runs the deploy checks."""
        return self not in (Environment.LOCAL, Environment.TEST)

    @classmethod
    def resolve(cls, explicit: Environment | str | None = None) -> Environment:
        """Resolve the environment from *explicit*, else ``LOOM_ENV``, else production.

        Call it once, at startup, and hand the result on.

        Args:
            explicit: Environment chosen by the caller; overrides ``LOOM_ENV``.

        Returns:
            The selected :class:`Environment`.

        Raises:
            ConfigError: When the selected value is not an :class:`Environment`,
                including an empty ``LOOM_ENV``.
        """
        if isinstance(explicit, cls):
            return explicit
        if explicit is not None:
            return cls.parse(explicit, source="the environment argument")
        raw = process_variables.loom_variable(ENVIRONMENT_VARIABLE)
        if raw is None:
            return cls.PRODUCTION
        return cls.parse(raw, source=ENVIRONMENT_VARIABLE)

    @classmethod
    def parse(cls, raw: str, *, source: str) -> Environment:
        """Parse *raw*, read from *source*, into an :class:`Environment`.

        For values that name an environment without selecting the running one,
        such as the keys of a per-environment configuration block.

        Args:
            raw: Environment name or abbreviation (``prod``, ``stg``, ``dev`` or
                ``develop``); surrounding blanks and case are ignored.
            source: Where *raw* comes from, named in the error.

        Returns:
            The matching :class:`Environment`.

        Raises:
            ConfigError: When *raw* names no environment.
        """
        name = raw.strip().lower()
        try:
            return cls(_ABBREVIATIONS.get(name, name))
        except ValueError:
            raise ConfigError(
                f"unknown environment {raw!r} from {source}. Valid values: {_VALID}."
            ) from None

    @classmethod
    def confirm(cls, declared: str | None, *, source: str) -> Environment:
        """Resolve the process environment and check that *declared* agrees with it.

        For a value that states which environment something was meant for, such
        as the ``env`` parameter of a Prefect run: it confirms the environment the
        process resolved (``LOOM_ENV``, else production) and never selects it.

        Args:
            declared: Environment *source* states, or ``None`` to state none.
            source: What declared it, named in the error.

        Returns:
            The process environment.

        Raises:
            ConfigError: When *declared* names no environment, or another one
                than the process environment.
        """
        environment = cls.resolve()
        if declared is None:
            return environment
        stated = cls.parse(declared, source=source)
        if stated is not environment:
            raise ConfigError(
                f"{source} is for the {str(stated)!r} environment, but this process runs in "
                f"{str(environment)!r} ({ENVIRONMENT_VARIABLE}, else production); run it "
                f"where {ENVIRONMENT_VARIABLE}={stated.value}."
            )
        return environment

    def config_source_paths(self, source: str | os.PathLike[str]) -> tuple[str, ...]:
        """Return the files a configuration *source* stands for, in merge order.

        A file or a cloud URI loads alone. A local directory loads its ``base.yaml``,
        then the overlay ``<environment>.yaml`` when present, so the overlay wins.

        Raises:
            ConfigError: When a directory has no ``base.yaml``, or holds an overlay
                named by an abbreviation of this environment, which would not load.
        """
        source_path = Path(source)
        if not source_path.is_dir():
            return (str(source),)
        directory = source_path
        base = directory / _BASE_CONFIG_FILE
        if not base.is_file():
            raise ConfigError(f"config directory {str(directory)!r} has no {_BASE_CONFIG_FILE}")
        overlay = directory / f"{self.value}.yaml"
        for abbreviation, name in _ABBREVIATIONS.items():
            abbreviated = directory / f"{abbreviation}.yaml"
            if name == self.value and abbreviated.is_file():
                raise ConfigError(
                    f"config directory {str(directory)!r} has {abbreviated.name}, which is not "
                    f"loaded: name the overlay {overlay.name}"
                )
        return (str(base), str(overlay)) if overlay.is_file() else (str(base),)


_ABBREVIATIONS: Final = {
    "prod": Environment.PRODUCTION.value,
    "stg": Environment.STAGING.value,
    "dev": Environment.DEVELOPMENT.value,
    "develop": Environment.DEVELOPMENT.value,
}

_VALID = ", ".join(
    [member.value for member in Environment]
    + [f"{abbreviation} ({name})" for abbreviation, name in _ABBREVIATIONS.items()]
)


class _ProcessVariables:
    """Read and scope variables in the live process environment."""

    def __init__(self, variables: MutableMapping[str, str] | None = None) -> None:
        self._own = variables

    @property
    def _variables(self) -> MutableMapping[str, str]:
        """The mapping given, or ``os.environ`` as it is at the moment of the read."""
        return os.environ if self._own is None else self._own

    def loom_variable(self, name: str) -> str | None:
        """Return the value of the ``LOOM_*`` variable *name*, or ``None`` when unset.

        Raises:
            InvalidValue: When *name* is not a ``LOOM_*`` variable.
        """
        self._require_loom_variable(name)
        return self._variables.get(name)

    def is_inside_lambda(self) -> bool:
        """Whether the process runs as an AWS Lambda function."""
        return self._variables.get(LAMBDA_FUNCTION_VARIABLE) is not None

    def lambda_writes_json_logs(self) -> bool:
        """Whether the Lambda function's log format is JSON; it is ``Text`` when unset."""
        return self._variables.get(LAMBDA_LOG_FORMAT_VARIABLE, "").upper() == "JSON"

    def configured_variable(self, name: str) -> str | None:
        """Return the value of the variable a configuration names, or ``None`` when unset.

        For a value the configuration points at instead of holding, such as a
        secret a container platform injects as a variable.

        Raises:
            ConfigError: When *name* is a ``LOOM_*`` variable: those are loom's
                own and are read through :meth:`loom_variable`.
        """
        if name.startswith(OWNED_VARIABLE_PREFIX):
            raise ConfigError(f"{name} is a loom variable and cannot hold a configured value")
        return self._variables.get(name)

    @contextmanager
    def scoped_loom_variable(self, name: str, value: str) -> Generator[None]:
        """Set the ``LOOM_*`` variable *name* to *value* inside the block, then restore it.

        Not thread-safe: the process environment is shared.

        Raises:
            InvalidValue: When *name* is not a ``LOOM_*`` variable.
        """
        self._require_loom_variable(name)
        previous = self._variables.get(name)
        self._variables[name] = value
        try:
            yield
        finally:
            if previous is None:
                self._variables.pop(name, None)
            else:
                self._variables[name] = previous

    @staticmethod
    def _require_loom_variable(name: str) -> None:
        if not name.startswith(OWNED_VARIABLE_PREFIX):
            raise InvalidValue("the name is not a loom variable")

    def override_variables(self) -> dict[str, str]:
        """Return the ``LOOM__*`` variables of the process, by name.

        Returns:
            Each variable whose name starts with ``LOOM__``, with its value.
        """
        return {
            name: value
            for name, value in self._variables.items()
            if name.startswith(OVERRIDE_PREFIX)
        }

    def resolve_config_dir(self) -> Path:
        """Return the directory an entry point loads when no path is given.

        ``LOOM_CONFIG_DIR`` when set, else ``./config``.

        Returns:
            The existing configuration directory.

        Raises:
            ConfigError: When that directory does not exist; the message names the
                path tried, and both sources when the variable is unset.
        """
        configured = self.loom_variable(CONFIG_DIR_VARIABLE)
        directory = Path(configured or _DEFAULT_CONFIG_DIR)
        if directory.is_dir():
            return directory
        if configured:
            raise ConfigError(
                f"{CONFIG_DIR_VARIABLE} names {str(directory)!r}, which is not a directory"
            )
        raise ConfigError(
            f"config directory {str(directory)!r} not found: "
            f"{CONFIG_DIR_VARIABLE} is not set and ./config does not exist"
        )


process_variables = _ProcessVariables()


def select_config_sources(
    config_paths: Sequence[str],
    config_dir: str | os.PathLike[str] | None,
    *,
    caller: str,
) -> tuple[str | os.PathLike[str], ...]:
    """Return the sources an application factory loads: its files, else its directory.

    Args:
        config_paths: Explicit files, merged left to right as given.
        config_dir: A config directory, given instead of *config_paths*.
        caller: Name of the factory, used in the error message.

    Returns:
        The sources in merge order; empty when neither is given, so the
        default directory loads.

    Raises:
        ConfigError: When both *config_paths* and *config_dir* are given, or
            *config_dir* is not an existing directory.
    """
    if config_paths and config_dir is not None:
        raise ConfigError(f"{caller} takes config files or config_dir, not both.")
    if config_dir is None:
        return tuple(config_paths)
    if not Path(config_dir).is_dir():
        raise ConfigError(f"{caller}: config_dir {str(config_dir)!r} is not a directory")
    return (config_dir,)


__all__ = ["Environment"]
