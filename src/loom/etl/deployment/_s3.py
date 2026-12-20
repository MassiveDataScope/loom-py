"""The progress of each run key as a JSON object on S3."""

from __future__ import annotations

import logging
import re
from typing import IO, cast

import fsspec
import msgspec

from loom.core.errors import InvalidValue
from loom.etl.deployment._progress import RunProgress
from loom.etl.event import EtlEvent, EtlKey

_log = logging.getLogger(__name__)

_SAFE_RUN_KEY = re.compile(r"[a-zA-Z0-9_-]{1,256}")


class S3RunProgressStore:
    """``RunProgressStore`` with one object per run key: ``s3://<bucket>/<prefix>/<run_key>.json``.

    Progress that cannot be read counts as none, and progress that cannot be
    deleted is left there; both are logged as warnings.

    Args:
        bucket: S3 bucket name.
        prefix: Key prefix of the objects.

    Example::

        store = S3RunProgressStore(bucket="acme-etl-state")
        store.load("orders-2024-01-01")
    """

    def __init__(self, bucket: str, prefix: str = "loom/run-progress") -> None:
        self._bucket = bucket
        self._prefix = prefix

    def load(self, run_key: str) -> RunProgress | None:
        """Return the stored progress, or ``None`` when there is none or it cannot be read.

        Raises:
            InvalidValue: When *run_key* has characters that are unsafe in an S3 key.
        """
        uri = self._uri(run_key)
        try:
            with fsspec.open(uri, "rb") as file:
                return msgspec.json.decode(cast(IO[bytes], file).read(), type=RunProgress)
        except FileNotFoundError:
            return None
        except Exception:
            _log.warning(
                EtlEvent.RUN_PROGRESS_LOAD_FAILED, extra={EtlKey.RUN_KEY: run_key}, exc_info=True
            )
            return None

    def save(self, progress: RunProgress) -> None:
        """Write *progress* in place of what its run key had.

        Progress that cannot be encoded leaves the stored one as it was.

        Raises:
            InvalidValue: When the run key has characters that are unsafe in an S3 key.
        """
        uri = self._uri(progress.run_key)
        encoded = msgspec.json.encode(progress)
        with fsspec.open(uri, "wb") as file:
            cast(IO[bytes], file).write(encoded)

    def delete(self, run_key: str) -> None:
        """Remove the object of *run_key*. Does nothing when there is none.

        Raises:
            InvalidValue: When *run_key* has characters that are unsafe in an S3 key.
        """
        uri = self._uri(run_key)
        try:
            fsspec.filesystem("s3").rm(uri.removeprefix("s3://"))
        except FileNotFoundError:
            return
        except Exception:
            _log.warning(
                EtlEvent.RUN_PROGRESS_DELETE_FAILED, extra={EtlKey.RUN_KEY: run_key}, exc_info=True
            )

    def _uri(self, run_key: str) -> str:
        if not _SAFE_RUN_KEY.fullmatch(run_key):
            raise InvalidValue(
                f"run key {run_key!r} cannot name an S3 object: use up to 256 letters, digits, "
                "hyphens and underscores."
            )
        return f"s3://{self._bucket}/{self._prefix}/{run_key}.json"


__all__ = ["S3RunProgressStore"]
