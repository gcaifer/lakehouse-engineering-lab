"""Exercise the conditional upload sequence without sockets or credentials."""

import json
import ssl
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from lakehouse_lab.diagnostics import files_api_upload as upload


@pytest.fixture
def transport(monkeypatch):
    fake = MagicMock()
    fake.authorize.return_value = "Bearer synthetic"
    fake.connections = []
    fake.responses = []
    for code in (200, 200, 412, 200, 412, 200):
        conn = MagicMock()
        response = conn.getresponse.return_value.__enter__.return_value
        response.status = code
        response.getheader.return_value = None
        response.read.side_effect = lambda size: fake.connections[
            0
        ].request.call_args.args[2][:size]
        fake.connections.append(conn)
        fake.responses.append(response)
    fake.connect.side_effect = fake.connections
    monkeypatch.setattr(upload, "HTTPSConnection", fake.connect)
    return fake


def probe(fake):
    return upload.check_upload(
        workspace_id=17, region="us-east-1", authorize=fake.authorize
    )


def test_one_random_target_three_conditional_writes_and_fresh_reads(transport):
    result = probe(transport)
    assert result["status"] == "passed"
    assert result["verified_reads"] == 3
    assert result["http_statuses"] == {
        "create": 200,
        "verify_create": 200,
        "duplicate": 412,
        "verify_duplicate": 200,
        "conflict": 412,
        "verify_conflict": 200,
    }
    assert result["duration_ms"] >= 0
    key = UUID(result["experiment_id"])
    assert key.version == 4
    path = (
        "/api/3.0/fs/files/Volumes/lakehouse_lab_dev/metadata/generator_internal/"
        f"files-api-upload-{key}.csv"
    )
    transport.authorize.assert_called_once_with()
    assert transport.connect.call_count == 6
    bodies = []
    for i, conn in enumerate(transport.connections):
        args, options = transport.connect.call_args_list[i]
        assert args == ("17.storage.us-east-1.cloud.databricks.com",)
        assert 0 < options["timeout"] <= 10
        context = options["context"]
        assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
        conn.connect.assert_called_once_with()
        conn.request.assert_called_once()
        conn.close.assert_called_once()
        method, target, body, headers = conn.request.call_args.args
        assert target == path
        assert headers["Authorization"] == "Bearer synthetic"
        if i % 2 == 0:
            assert method == "PUT" and len(body) == 138
            assert headers["If-None-Match"] == "*"
            assert headers["Content-Length"] == "138"
            assert headers["Content-Type"] == "application/octet-stream"
            transport.responses[i].read.assert_not_called()
            bodies.append(body)
        else:
            assert method == "GET" and body is None
            assert headers["Cache-Control"] == "no-cache"
            transport.responses[i].read.assert_called_once_with(139)
    assert bodies[0] == bodies[1] != bodies[2]
    assert str(key).encode() in bodies[0]


@pytest.mark.parametrize("workspace,region", [(True, "us-east-1"), (17, "foo/bar")])
def test_invalid_target_never_connects(transport, workspace, region):
    with pytest.raises(ValueError):
        upload.check_upload(
            workspace_id=workspace, region=region, authorize=transport.authorize
        )
    transport.connect.assert_not_called()
    transport.authorize.assert_not_called()


def test_changed_fixture_stops_before_authentication(transport, monkeypatch):
    monkeypatch.setattr(upload, "_staged_bytes", lambda *args: b"CRP001," + b"x" * 131)
    result = probe(transport)
    assert result["status"] == "failed" and result["stage"] == "fixture"
    transport.connect.assert_not_called()
    transport.authorize.assert_not_called()


def test_malformed_credential_never_reaches_a_request(transport):
    transport.authorize.return_value = "Bearer private\r\nX-Test: invalid"
    report = probe(transport)
    assert report["status"] == "failed" and report["stage"] == "oauth"
    assert "private" not in json.dumps(report)
    transport.connections[0].request.assert_not_called()


@pytest.mark.parametrize(
    "index,status",
    [
        (0, 412),
        (0, 403),
        (0, 429),
        (0, 307),
        (0, 500),
        (0, "private"),
        (1, 404),
        (2, 200),
        (2, 409),
        (3, 206),
        (4, 200),
        (5, 401),
    ],
)
def test_unexpected_response_stops_immediately(transport, index, status):
    transport.responses[index].status = status
    report = probe(transport)
    assert report["status"] == "failed"
    assert report["verified_reads"] == index // 2
    assert "private" not in json.dumps(report)
    assert transport.connect.call_count == index + 1
    transport.responses[index].read.assert_not_called()
    transport.connections[index].close.assert_called_once()


@pytest.mark.parametrize("index", range(6))
def test_no_redirect_even_on_expected_status(transport, index):
    transport.responses[index].getheader.return_value = "https://private.invalid"
    result = probe(transport)
    assert result["status"] == "failed" and "private" not in json.dumps(result)
    assert transport.connect.call_count == index + 1


@pytest.mark.parametrize("index", [1, 3, 5])
@pytest.mark.parametrize("data", [b"", b"x" * 137, b"x" * 138, b"x" * 139])
def test_readback_always_requires_original_digest_and_size(transport, index, data):
    transport.responses[index].read.side_effect = None
    transport.responses[index].read.return_value = data
    report = probe(transport)
    assert report["status"] == "failed" and report["verified_reads"] == index // 2
    assert transport.connect.call_count == index + 1


def test_reject_overlarge_declared_response_before_read(transport):
    response = transport.responses[1]
    response.getheader.side_effect = {"Content-Length": "999999"}.get
    assert probe(transport)["status"] == "failed"
    response.read.assert_not_called()
    assert transport.connect.call_count == 2


@pytest.mark.parametrize("stage", ["tls", "oauth", "create", "verify_create"])
def test_no_retries_or_private_error_details(transport, stage):
    conn = transport.connections[0]
    action = {
        "tls": conn.connect,
        "oauth": transport.authorize,
        "create": conn.getresponse,
        "verify_create": transport.responses[1].read,
    }[stage]
    action.side_effect = TimeoutError("private details")
    report = probe(transport)
    assert report["status"] == "failed" and report["stage"] == stage
    assert "private" not in json.dumps(report) and "synthetic" not in json.dumps(report)
    assert transport.connect.call_count == (2 if stage == "verify_create" else 1)
    conn.close.assert_called_once()
    if stage == "tls":
        transport.authorize.assert_not_called()
    if stage in ("oauth", "tls"):
        conn.request.assert_not_called()
    else:
        conn.request.assert_called_once()


def test_expired_budget_during_oauth_prevents_write(transport, monkeypatch):
    clock = MagicMock(return_value=10)
    monkeypatch.setattr(upload, "monotonic", clock)

    def authorize():
        clock.return_value += 60
        return "Bearer synthetic"

    transport.authorize.side_effect = authorize
    report = probe(transport)
    assert report["status"] == "failed" and report["stage"] == "budget"
    transport.connections[0].request.assert_not_called()
    transport.connections[0].close.assert_called_once()


def test_expired_budget_after_first_read_stops_subsequent_writes(
    transport, monkeypatch
):
    clock = MagicMock(return_value=0)
    monkeypatch.setattr(upload, "monotonic", clock)

    def delayed_read(size):
        clock.return_value = 61
        return transport.connections[0].request.call_args.args[2][:size]

    transport.responses[1].read.side_effect = delayed_read
    result = probe(transport)
    assert result["status"] == "failed" and result["stage"] == "budget"
    assert transport.connect.call_count == 2
    transport.connections[1].close.assert_called_once()
