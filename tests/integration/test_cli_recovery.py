from uuid import uuid4


def test_resume_blocked_publication(tmp_path, cli_run):
    cli_run("source", "init")
    key = str(uuid4())
    args = ["generate", "--request-id", key, "--mode", "initial", "--trials", "1"]
    blocked = tmp_path / "data" / "published"
    blocked.write_text("simulate unavailable destination")
    cli_run(*args, code=6)
    pending = cli_run("source", "status")["pending_request"]
    assert pending["request_id"] == key and pending["status"] == "reserved"
    cli_run(*args, "--trials", "2", code=4)
    blocked.unlink()
    result = cli_run(*args)
    assert result["status"] == "resumed" and result["batch_id"] == pending["batch_id"]
    assert cli_run(*args)["status"] == "already_completed"
    assert cli_run("source", "status")["revision"] == 1
