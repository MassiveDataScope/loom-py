"""The progress of each run key as a JSON object on S3."""

from __future__ import annotations

import re
from typing import Any, Final

import msgspec

from loom.connections.aws import AwsClients
from loom.core.connections.aws import AwsClientConfig, AwsClientSource, aws_error_code
from loom.core.errors import InvalidValue
from loom.etl.deployment._progress import RunProgress

_SAFE_RUN_KEY = re.compile(r"[a-zA-Z0-9_-]{1,256}")
_NO_OBJECT: Final = "NoSuchKey"
_SWAP_REFUSED: Final = frozenset({"PreconditionFailed", "ConditionalRequestConflict", _NO_OBJECT})


class S3RunProgressStore:
    """``RunProgressStore`` with one object per run key: ``s3://<bucket>/<prefix>/<run_key>.json``.

    It needs the ``aws`` extra, and the permissions ``s3:GetObject`` and
    ``s3:PutObject`` on the prefix and ``s3:ListBucket`` on the bucket: without the
    last one, S3 answers that access is denied for a key with no object. An error of S3 is
    raised as it is.

    Args:
        bucket: S3 bucket name.
        prefix: Key prefix of the objects.
        config: Region, endpoint, profile and bounds of the S3 client.
        clients: Where the S3 client comes from; its own by default.

    Example::

        store = S3RunProgressStore(bucket="acme-etl-state")
        store.load("orders-2024-01-01")
    """

    def __init__(
        self,
        bucket: str,
        prefix: str = "loom/run-progress",
        *,
        config: AwsClientConfig | None = None,
        clients: AwsClientSource | None = None,
    ) -> None:
        self._bucket = bucket
        self._prefix = prefix
        self._config = config or AwsClientConfig()
        self._clients = clients or AwsClients()

    def load(self, run_key: str) -> RunProgress | None:
        """Return the stored progress with its revision, or ``None`` when the key has none.

        Raises:
            InvalidValue: When *run_key* has characters that are unsafe in an S3 key, or
                its object is not a run progress.
        """
        key = self._object_key(run_key)
        try:
            found = self._s3.get_object(Bucket=self._bucket, Key=key)
        except Exception as exc:
            if aws_error_code(exc) == _NO_OBJECT:
                return None
            raise
        try:
            stored = msgspec.json.decode(found["Body"].read(), type=RunProgress)
        except msgspec.DecodeError as exc:
            raise InvalidValue(
                f"s3://{self._bucket}/{key} is not a run progress: {exc}. "
                "Delete it to start the run from its first step."
            ) from exc
        return stored.with_revision(found["ETag"])

    def save(self, progress: RunProgress) -> RunProgress | None:
        """Write *progress* in place of the object it was read from.

        Returns:
            The progress with its new revision, or ``None`` when the object is no longer
            the one it was read from.

        Raises:
            InvalidValue: When the run key has characters that are unsafe in an S3 key.
        """
        read_from = (
            {"IfNoneMatch": "*"} if progress.revision is None else {"IfMatch": progress.revision}
        )
        fields = msgspec.to_builtins(progress)
        del fields["revision"]
        try:
            stored = self._s3.put_object(
                Bucket=self._bucket,
                Key=self._object_key(progress.run_key),
                Body=msgspec.json.encode(fields),
                ContentType="application/json",
                **read_from,
            )
        except Exception as exc:
            if aws_error_code(exc) in _SWAP_REFUSED:
                return None
            raise
        return progress.with_revision(stored["ETag"])

    @property
    def _s3(self) -> Any:
        return self._clients.client("s3", self._config)

    def _object_key(self, run_key: str) -> str:
        if not _SAFE_RUN_KEY.fullmatch(run_key):
            raise InvalidValue(
                f"run key {run_key!r} cannot name an S3 object: use up to 256 letters, digits, "
                "hyphens and underscores."
            )
        return f"{self._prefix}/{run_key}.json"


__all__ = ["S3RunProgressStore"]
