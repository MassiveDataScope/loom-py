"""What runs a deployment, whoever launches it.

Public API:

- :class:`DeploymentRunCoordinator`: runs a deployment and continues a run that failed.
- :class:`DeploymentRunRequest` and :class:`DeploymentRunResult`: what a launcher asks for
  and what it gets back.
- :class:`DeploymentIdentity`: the names of a deployment and its run keys.
- :class:`RunProgress` and :class:`StepProgress`: who works on one run key and what is done.
- :class:`RunProgressStore`: where that progress is kept between attempts.
- :class:`S3RunProgressStore`: the store on S3.
- :class:`RunKeyBusy` and :class:`RunKeyTakenOver`: another attempt has the run key.
"""

from loom.etl.deployment._claim import RunKeyBusy, RunKeyTakenOver
from loom.etl.deployment._coordinator import DeploymentRunCoordinator
from loom.etl.deployment._identity import DeploymentIdentity
from loom.etl.deployment._progress import RunProgress, StepProgress
from loom.etl.deployment._request import DeploymentRunRequest, DeploymentRunResult
from loom.etl.deployment._s3 import S3RunProgressStore
from loom.etl.deployment._store import RunProgressStore

__all__ = [
    "DeploymentIdentity",
    "DeploymentRunCoordinator",
    "DeploymentRunRequest",
    "DeploymentRunResult",
    "RunKeyBusy",
    "RunKeyTakenOver",
    "RunProgress",
    "RunProgressStore",
    "S3RunProgressStore",
    "StepProgress",
]
