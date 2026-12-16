"""Build the one-time upload diagnostic request locally, without submitting it."""

import re
from typing import Literal
from uuid import UUID

from lakehouse_lab import __version__


def build_upload_submission(
    *,
    artifact_directory: str,
    submission_id: UUID,
    api_version: Literal["v2", "v3"] = "v3",
) -> dict:
    """Use a verified workspace folder and one private UUID per approved run."""
    if api_version not in ("v2", "v3"):
        raise ValueError("Unsupported Files API version")
    v2 = api_version == "v2"
    folder = "files-api-v2-guarded-upload" if v2 else "files-api-guarded-upload"
    if not re.fullmatch(
        r"/Users/[A-Za-z0-9_+@-][A-Za-z0-9._+@-]*/lakehouse-engineering-lab/"
        rf"diagnostics/{folder}-[0-9a-f]{{7,40}}",
        artifact_directory,
    ):
        raise ValueError("Expected a dedicated guarded upload artifact directory")
    if not isinstance(submission_id, UUID) or submission_id.version != 4:
        raise ValueError("Expected a version 4 submission UUID")

    wheel = f"lakehouse_lab-{__version__}-py3-none-any.whl"
    task = {
        "task_key": "files_api_v2_upload" if v2 else "files_api_upload",
        "environment_key": "diagnostic",
        "timeout_seconds": 300,
        "max_retries": 0,
        "retry_on_timeout": False,
        "disable_auto_optimization": True,
        "notebook_task": {
            "notebook_path": f"{artifact_directory}/05_files_api_upload",
            "source": "WORKSPACE",
            "base_parameters": {
                "mode": "guarded_upload_v2" if v2 else "guarded_upload",
                "catalog": "lakehouse_lab_dev",
                "expected_version": __version__,
                "execution_count": "{{task.execution_count}}",
                "repair_count": "{{job.repair_count}}",
            },
        },
    }
    return {
        "run_name": (
            "Files API v2 create-only diagnostic"
            if v2
            else "Files API conditional upload diagnostic"
        ),
        "idempotency_token": submission_id.hex,
        "timeout_seconds": 300,
        "environments": [
            {
                "environment_key": "diagnostic",
                "spec": {
                    "environment_version": "6",
                    "dependencies": [f"/Workspace{artifact_directory}/{wheel}"],
                },
            }
        ],
        "tasks": [task],
    }
