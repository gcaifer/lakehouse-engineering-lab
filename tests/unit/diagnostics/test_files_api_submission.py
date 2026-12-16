"""Check the complete one-time request without contacting Databricks."""

import json
from uuid import UUID, uuid4

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics.files_api_submission import build_upload_submission

FOLDER = (
    "/Users/test/lakehouse-engineering-lab/diagnostics/files-api-guarded-upload-abcdef0"
)


def test_submission_pins_runtime_and_disables_both_retry_controls():
    key = uuid4()
    request = build_upload_submission(artifact_directory=FOLDER, submission_id=key)
    assert json.loads(json.dumps(request)) == build_upload_submission(
        artifact_directory=FOLDER, submission_id=key
    )
    assert request["idempotency_token"] == key.hex
    assert request["timeout_seconds"] == 300
    assert "run_as" not in request and "schedule" not in request
    (task,) = request["tasks"]
    assert task["max_retries"] == 0
    assert task["retry_on_timeout"] is False
    assert task["disable_auto_optimization"] is True
    assert task["timeout_seconds"] == 300
    (environment,) = request["environments"]
    assert task["environment_key"] == environment["environment_key"]
    assert environment["spec"] == {
        "environment_version": "6",
        "dependencies": [
            f"/Workspace{FOLDER}/lakehouse_lab-{__version__}-py3-none-any.whl"
        ],
    }
    assert task["notebook_task"] == {
        "source": "WORKSPACE",
        "notebook_path": FOLDER + "/05_files_api_upload",
        "base_parameters": {
            "mode": "guarded_upload",
            "catalog": "lakehouse_lab_dev",
            "expected_version": __version__,
            "execution_count": "{{task.execution_count}}",
            "repair_count": "{{job.repair_count}}",
        },
    }


@pytest.mark.parametrize(
    "folder",
    [
        FOLDER.replace("guarded-", ""),
        FOLDER.replace("test", ".."),
        FOLDER.replace("test", "{{job.id}}"),
        FOLDER + "/../another",
        "/Volumes/example",
        "https://private.invalid/",
    ],
)
def test_unreviewed_artifact_locations_rejected(folder):
    with pytest.raises(ValueError, match="dedicated") as error:
        build_upload_submission(artifact_directory=folder, submission_id=uuid4())
    assert folder not in str(error.value)


@pytest.mark.parametrize("key", [UUID(int=0), None, "private"])
def test_invalid_idempotency_keys_rejected(key):
    with pytest.raises(ValueError, match="UUID"):
        build_upload_submission(artifact_directory=FOLDER, submission_id=key)
