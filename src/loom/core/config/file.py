"""The reader of a file that holds secret material, such as a key.

It reads what :meth:`~loom.core.config.ConfigContext.from_yaml` reads, a local path or a
cloud object (``s3://``, ``gs://``, ``abfss://``, ...), with the same reader. A
secret kept in a file is declared under ``secrets`` and read by its name; typed
as a :class:`~loom.core.model.redaction.Secret`, it stays out of reprs, logs and
dumps::

    secrets:
      jwt_signing_key: {file: /run/secrets/jwt-signing.pem}

    jwt_issuer:
      signing_key: ${secrets:jwt_signing_key}
      algorithm: EdDSA
"""

from __future__ import annotations

from loom.core.config._includes import read_text
from loom.core.config.errors import ConfigError

_CLOUD_HINT = " (a cloud URI needs: pip install 'loom-kernel[config]')"


def read_file(location: str, *, setting: str) -> str:
    """The text at *location*, a local path or cloud URI, as stored.

    The one reader behind a ``file`` entry of ``secrets`` and any setting that
    names a file, such as the JWT verifier's ``secret_path``.

    Args:
        location: Local path or cloud URI.
        setting: What the file is, named in the error message.

    Raises:
        ConfigError: When it cannot be read. The message names *setting* and
            the error type only, never the path (it says where secret material
            lives) nor the content, and the error is neither chained nor kept
            as context: a ``UnicodeDecodeError`` carries the file's bytes.
    """
    try:
        return read_text(location)
    except Exception as exc:  # noqa: BLE001
        failure = type(exc).__name__
        hint = _CLOUD_HINT if isinstance(exc, ImportError) else ""
    raise ConfigError(f"Could not read {setting}: {failure}{hint}")
