"""Behavior at the simulated Files API request and response boundary."""

import json
from hashlib import sha256
from http import HTTPStatus
from unittest.mock import Mock

import pytest

from lakehouse_lab.delivery import FileIntegrityError, PublicationConflictError
from lakehouse_lab.diagnostics import files_api as experiment
from lakehouse_lab.diagnostics import probes

DATA = "trial,location\n1,São Paulo\n".encode()
DIGEST = sha256(DATA).hexdigest()


def test_request_uses_create_only_put_with_byte_length(tmp_path):
    request = experiment._request("part.csv", DATA)
    assert request.get_method() == "PUT"
    assert request.host == "files.invalid"
    assert (
        request.selector
        == "/api/3.0/fs/files/Volumes/local/metadata/diagnostic/part.csv"
    )
    assert request.get_header("If-none-match") == "*"
    assert request.get_header("Content-length") == str(len(DATA))
    assert request.get_header("Content-type") == "application/octet-stream"
    assert request.data == DATA
    assert experiment._receive(tmp_path, request) == 200
    path = tmp_path / "part.csv"
    original = path.stat().st_ino
    for payload in (DATA, b"different"):
        duplicate = experiment._request("part.csv", payload)
        assert experiment._receive(tmp_path, duplicate) == 412
        assert path.stat().st_ino == original and path.read_bytes() == DATA


@pytest.mark.parametrize("header", ["If-none-match", "Content-length", "Content-type"])
def test_missing_header_rejected_before_write(tmp_path, header):
    request = experiment._request("part.csv", DATA)
    request.remove_header(header)
    with pytest.raises(ValueError):
        experiment._receive(tmp_path, request)
    assert not list(tmp_path.iterdir())


def test_refuse_redirection(tmp_path):
    link = tmp_path / "out"
    link.symlink_to(tmp_path, target_is_directory=True)
    for path in ("out/part.csv", "../part.csv", "/part.csv"):
        with pytest.raises(FileIntegrityError):
            experiment._receive(tmp_path, experiment._request(path, DATA))
    assert not (tmp_path / "part.csv").exists()


def test_changed_source_never_sent(tmp_path):
    send = Mock()
    with pytest.raises(FileIntegrityError, match="Source"):
        experiment._install(tmp_path, "part.csv", DATA[:-1], DIGEST, send)
    send.assert_not_called()


@pytest.mark.parametrize("status", [HTTPStatus.OK, HTTPStatus.PRECONDITION_FAILED])
@pytest.mark.parametrize("content", [None, DATA[:-1]])
def test_response_without_matching_bytes_fails(tmp_path, status, content):
    path = tmp_path / "part.csv"
    if content is not None:
        path.write_bytes(content)
    error = FileIntegrityError if status == 200 else PublicationConflictError
    send = Mock(return_value=status)
    with pytest.raises(error):
        experiment._install(tmp_path, "part.csv", DATA, DIGEST, send)
    send.assert_called_once()
    assert (path.read_bytes() if path.exists() else None) == content


@pytest.mark.parametrize("status", [401, 403, 409, 429, 500])
def test_unexpected_response_never_reuses_even_matching_bytes(tmp_path, status):
    (tmp_path / "part.csv").write_bytes(DATA)
    send = Mock(return_value=status)
    with pytest.raises(FileIntegrityError, match="Unexpected"):
        experiment._install(tmp_path, "part.csv", DATA, DIGEST, send)
    send.assert_called_once()


def test_timeout_never_blindly_retries(tmp_path):
    send = Mock(side_effect=TimeoutError)
    with pytest.raises(TimeoutError):
        experiment._install(tmp_path, "part.csv", DATA, DIGEST, send)
    send.assert_called_once()
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("content", [DATA, DATA[:-1]])
def test_timeout_reconciles_only_exact_bytes(tmp_path, content):
    path = tmp_path / "part.csv"

    def lost(request):
        with path.open("xb") as stream:
            stream.write(content)
        raise TimeoutError

    if content == DATA:
        assert (
            experiment._install(tmp_path, "part.csv", DATA, DIGEST, lost)
            == "reconciled"
        )
    else:
        with pytest.raises(PublicationConflictError):
            experiment._install(tmp_path, "part.csv", DATA, DIGEST, lost)
    assert path.read_bytes() == content


def test_expired_budget_skips_all_puts(monkeypatch):
    expired = probes.perf_counter() + 3600
    monkeypatch.setattr(probes, "perf_counter", lambda: expired)
    receive = Mock()
    monkeypatch.setattr(experiment, "_receive", receive)
    report = experiment.run_files_api_experiment()
    assert all(row["reason"] == "budget" for row in report["results"])
    receive.assert_not_called()


def test_failure_report_excludes_private_details(monkeypatch):
    monkeypatch.setattr(
        experiment, "_receive", Mock(side_effect=PermissionError("private"))
    )
    report = experiment.run_files_api_experiment()
    assert "private" not in json.dumps(report)
    assert report["results"][0]["status"] == "DENIED"
    assert report["results"][1]["status"] == "SKIPPED"


def test_invalid_receiver_policy_refused():
    with pytest.raises(ValueError, match="policy"):
        experiment.run_files_api_experiment(incomplete="unknown")
