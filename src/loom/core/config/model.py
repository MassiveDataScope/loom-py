"""Configuration model — intentionally empty.

The framework does not impose any base class for application configuration.
Users define their own config structures (``msgspec.Struct``, dataclasses,
``TypedDict``, or plain dicts loaded from omegaConf).

Use :meth:`~loom.core.config.ConfigContext.from_yaml` to load YAML files and
:meth:`~loom.core.config.ConfigContext.section` to extract typed sub-sections.
"""
