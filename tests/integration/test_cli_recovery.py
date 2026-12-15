from uuid import UUID

import pytest

from lakehouse_lab.generation import publish_batch


@pytest.fixture
def blocked_request(tmp_path, cli_run):
    cli_run("source", "init")
    key = str(UUID(int=42))
    args = ["generate", "--request-id", key, "--mode", "initial", "--trials", "1"]
    blocked = tmp_path / "data" / "published"
    blocked.write_text("simulate unavailable destination")
    cli_run(*args, code=6)
    pending = cli_run("source", "status")["pending_request"]
    assert pending["request_id"] == key and pending["status"] == "reserved"
    blocked.unlink()
    return args, pending


def test_resume_blocked_publication(cli_run, blocked_request):
    args, pending = blocked_request
    cli_run(*args, "--trials", "2", code=4)
    result = cli_run(*args)
    assert result["status"] == "resumed" and result["batch_id"] == pending["batch_id"]
    assert cli_run(*args)["status"] == "already_completed"
    assert cli_run("source", "status")["revision"] == 1


def test_pending_retry_rejects_modified_manifest_bytes(
    tmp_path, cli_run, blocked_request
):
    args, pending = blocked_request
    root = tmp_path / "data"

    # Reproduce a published delivery whose state transition never ran.
    staging = root / "staging" / pending["request_id"]
    (inventory,) = staging.rglob("manifest.json")
    path = publish_batch(inventory.parent, root).manifest_path
    altered = path.read_bytes() + b" "
    path.write_bytes(altered)
    cli_run(*args, code=5)
    assert path.read_bytes() == altered
    status = cli_run("source", "status")
    assert status["pending_request"] == pending and status["revision"] == 0
