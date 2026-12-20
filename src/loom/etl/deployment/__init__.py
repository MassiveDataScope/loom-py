"""What runs a deployment, whoever launches it.

Public API:

- :class:`DeploymentRunCoordinator`: runs a deployment and continues a run that failed.
- :class:`DeploymentRunRequest` and :class:`DeploymentRunResult`: what a launcher asks for
  and what it gets back.
- :class:`DeploymentIdentity`: the names of a deployment and its run keys.
- :class:`RunProgress` and :class:`StepProgress`: what is done of the run of one run key.
- :class:`RunProgressStore`: where that progress is kept between attempts.
- :class:`S3RunProgressStore`: the store on S3.
- :class:`RunProgressObserver`: saves the progress as the run advances.
"""

from loom.etl.deployment._coordinator import DeploymentRunCoordinator
from loom.etl.deployment._identity import DeploymentIdentity
from loom.etl.deployment._observer import RunProgressObserver
from loom.etl.deployment._progress import RunProgress, StepProgress
from loom.etl.deployment._request import DeploymentRunRequest, DeploymentRunResult
from loom.etl.deployment._s3 import S3RunProgressStore
from loom.etl.deployment._store import RunProgressStore

__all__ = [
    "DeploymentIdentity",
    "DeploymentRunCoordinator",
    "DeploymentRunRequest",
    "DeploymentRunResult",
    "RunProgress",
    "RunProgressObserver",
    "RunProgressStore",
    "S3RunProgressStore",
    "StepProgress",
]
