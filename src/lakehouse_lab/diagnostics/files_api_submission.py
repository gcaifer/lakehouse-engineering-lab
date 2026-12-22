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
    return _one_time_submission(
        artifact_directory=artifact_directory,
        folder_pattern=rf"{folder}-[0-9a-f]{{7,40}}",
        submission_id=submission_id,
        task_key="files_api_v2_upload" if v2 else "files_api_upload",
        notebook="05_files_api_upload",
        parameters={"mode": "guarded_upload_v2" if v2 else "guarded_upload"},
        run_name=(
            "Files API v2 create-only diagnostic"
            if v2
            else "Files API conditional upload diagnostic"
        ),
    )


def _one_time_submission(
    *,
    artifact_directory: str,
    folder_pattern: str,
    submission_id: UUID,
    task_key: str,
    notebook: str,
    parameters: dict[str, str],
    run_name: str,
) -> dict:
    if not re.fullmatch(
        r"/Users/[A-Za-z0-9_+@-][A-Za-z0-9._+@-]*/lakehouse-engineering-lab/"
        rf"diagnostics/{folder_pattern}",
        artifact_directory,
    ):
        raise ValueError("Expected a dedicated guarded upload artifact directory")
    if not isinstance(submission_id, UUID) or submission_id.version != 4:
        raise ValueError("Expected a version 4 submission UUID")

    wheel = f"lakehouse_lab-{__version__}-py3-none-any.whl"
    task = {
        "task_key": task_key,
        "environment_key": "diagnostic",
        "timeout_seconds": 300,
        "max_retries": 0,
        "retry_on_timeout": False,
        "disable_auto_optimization": True,
        "notebook_task": {
            "notebook_path": f"{artifact_directory}/{notebook}",
            "source": "WORKSPACE",
            "base_parameters": {
                **parameters,
                "catalog": "lakehouse_lab_dev",
                "expected_version": __version__,
                "execution_count": "{{task.execution_count}}",
                "repair_count": "{{job.repair_count}}",
            },
        },
    }
    return {
        "run_name": run_name,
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
