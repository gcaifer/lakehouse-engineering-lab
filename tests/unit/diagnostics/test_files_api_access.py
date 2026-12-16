"""Test the directory probe without a real socket, file or credential."""

import json
import ssl
from unittest.mock import MagicMock

import pytest

from lakehouse_lab.diagnostics import files_api_access as access


@pytest.fixture
def transport(monkeypatch):
    fake = MagicMock()
    monkeypatch.setattr(access, "HTTPSConnection", fake.connection)
    response = (
        fake.connection.return_value.getresponse.return_value.__enter__.return_value
    )
    response.status = 200
    response.getheader.return_value = None
    fake.authorize.return_value = "Bearer synthetic"
    return fake


def probe(transport):
    return access.check_directory(
        workspace_id=17, region="us-east-1", authorize=transport.authorize
    )


@pytest.mark.parametrize(
    "workspace_id,region",
    [
        (True, "us-east-1"),
        (0, "us-east-1"),
        (-1, "us-east-1"),
        (2**63, "us-east-1"),
        ("17", "us-east-1"),
        (17, "region.invalid"),
        (17, "us-east-1:443"),
        (17, "us-east-1/path"),
        (17, "us-east-1\n"),
        (17, None),
    ],
)
def test_invalid_metadata_never_connects(transport, workspace_id, region):
    with pytest.raises(ValueError):
        access.check_directory(
            workspace_id=workspace_id, region=region, authorize=transport.authorize
        )
    transport.connection.assert_not_called()
    transport.authorize.assert_not_called()


def test_connects_before_authorizing_and_only_sends_head(transport):
    result = probe(transport)
    assert result["status"] == "passed" and result["http_status"] == 200
    assert result["duration_ms"] >= 0
    transport.connection.assert_called_once()
    args, options = transport.connection.call_args
    assert args == ("17.storage.us-east-1.cloud.databricks.com",)
    assert options["timeout"] == 10
    context = options["context"]
    assert context.verify_mode == ssl.CERT_REQUIRED and context.check_hostname
    events = [call[0] for call in transport.mock_calls]
    assert events.index("connection().connect") < events.index("authorize")
    assert events.index("authorize") < events.index("connection().request")
    conn = transport.connection.return_value
    conn.request.assert_called_once_with(
        "HEAD",
        "/api/3.0/fs/directories/Volumes/lakehouse_lab_dev/metadata/generator_internal/",
        headers={"Authorization": "Bearer synthetic"},
    )
    conn.getresponse.return_value.__enter__.return_value.read.assert_not_called()
    conn.close.assert_called_once()
    assert "synthetic" not in json.dumps(result)


@pytest.mark.parametrize("status", [204, 301, 302, 307, 401, 403, 404, 429, 500])
def test_only_200_passes_without_retry(transport, status):
    conn = transport.connection.return_value
    conn.getresponse.return_value.__enter__.return_value.status = status
    report = probe(transport)
    assert report["status"] == "failed" and report["http_status"] == status
    conn.request.assert_called_once()
    conn.close.assert_called_once()


def test_unexpected_location_fails_even_on_200(transport):
    conn = transport.connection.return_value
    response = conn.getresponse.return_value.__enter__.return_value
    response.getheader.return_value = "https://private.invalid/"
    result = probe(transport)
    assert result["status"] == "failed" and "private" not in json.dumps(result)
    response.getheader.assert_called_once_with("Location")
    conn.request.assert_called_once()


@pytest.mark.parametrize("value", [None, "", "Basic private", "Bearer a\r\nX: b"])
def test_invalid_authentication_stops_before_request(transport, value):
    transport.authorize.return_value = value
    assert probe(transport) == {"status": "failed", "stage": "oauth"}
    transport.connection.return_value.request.assert_not_called()
    transport.connection.return_value.close.assert_called_once()


@pytest.mark.parametrize("stage", ["tls", "oauth", "head"])
def test_errors_are_sanitized_and_connection_closed(transport, stage):
    conn = transport.connection.return_value
    action = {
        "tls": conn.connect,
        "oauth": transport.authorize,
        "head": conn.getresponse,
    }
    action[stage].side_effect = TimeoutError("private details")
    assert probe(transport) == {"status": "failed", "stage": stage}
    conn.close.assert_called_once()
    if stage == "tls":
        transport.authorize.assert_not_called()
    if stage != "head":
        conn.request.assert_not_called()
