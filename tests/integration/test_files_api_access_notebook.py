"""Run the notebook offline with simulated SDK and widget responses."""

import json
import socket
import sys
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics import files_api_access as access

NOTEBOOK = (
    Path(__file__).resolve().parents[2] / "notebooks/diagnostics/04_files_api_access.py"
)
PARAMS = dict(mode="probe", catalog="lakehouse_lab_dev", expected_version=__version__)


def run(**values):
    widgets = Mock()
    widgets.dropdown.side_effect = lambda name, default, choices: values.setdefault(
        name, default
    )
    widgets.text.side_effect = values.setdefault
    widgets.get.side_effect = values.__getitem__
    run_path(str(NOTEBOOK), init_globals={"dbutils": SimpleNamespace(widgets=widgets)})


@pytest.fixture
def sdk(monkeypatch):
    def deny_network(*args, **kwargs):
        pytest.fail("Unexpected network access")

    monkeypatch.setattr(socket, "socket", deny_network)
    host = "https://fixture.cloud.databricks.com"
    runtime = SimpleNamespace(host=host, auth_type="runtime")
    scoped = SimpleNamespace(
        host=host,
        auth_type="runtime-oauth",
        get_scopes=Mock(return_value=["files"]),
        authenticate=Mock(return_value={"Authorization": "Bearer synthetic"}),
    )
    config = Mock(side_effect=[runtime, scoped])
    client = Mock()
    client.config = runtime
    client.metastores.current.return_value = SimpleNamespace(
        workspace_id=17, metastore_id="private"
    )
    client.metastores.summary.return_value = SimpleNamespace(
        cloud="AWS", region="us-east-1", metastore_id="private"
    )
    sdk = SimpleNamespace(
        WorkspaceClient=Mock(return_value=client), config=SimpleNamespace(Config=config)
    )
    monkeypatch.setitem(sys.modules, "databricks", SimpleNamespace(sdk=sdk))
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk)
    monkeypatch.setitem(sys.modules, "databricks.sdk.config", sdk.config)
    conn = MagicMock()
    response = conn.getresponse.return_value.__enter__.return_value
    response.status = 200
    response.getheader.return_value = None
    monkeypatch.setattr(access, "HTTPSConnection", Mock(return_value=conn))
    return SimpleNamespace(
        runtime=runtime,
        scoped=scoped,
        config=config,
        client=client,
        conn=conn,
        response=response,
        factory=sdk.WorkspaceClient,
    )


def failed(capsys, **values):
    with pytest.raises(RuntimeError, match="access check stopped") as error:
        run(**(PARAMS | values))
    assert error.value.__context__ is None
    captured = capsys.readouterr()
    assert not captured.err
    result = json.loads(captured.out)
    assert result["status"] == "failed"
    assert set(result) <= {"status", "stage", "duration_ms", "http_status"}
    return result


def test_disabled_without_sdk_or_credentials(monkeypatch, capsys):
    monkeypatch.setitem(sys.modules, "databricks.sdk", None)
    run()
    assert json.loads(capsys.readouterr().out) == {"status": "disabled"}


@pytest.mark.parametrize(
    "values",
    [
        {"mode": "upload"},
        {"catalog": ""},
        {"catalog": "other"},
        {"expected_version": "old"},
    ],
)
def test_bad_widgets_stop_before_sdk(sdk, capsys, values):
    assert failed(capsys, **values)["stage"] == "setup"
    sdk.config.assert_not_called()
    access.HTTPSConnection.assert_not_called()


def test_probe_uses_runtime_and_scoped_oauth_only(sdk, capsys):
    run(**PARAMS)
    result = json.loads(capsys.readouterr().out)
    assert result == dict(
        status="passed",
        stage="head",
        http_status=200,
        duration_ms=result["duration_ms"],
    )
    options = dict(
        http_timeout_seconds=10, retry_timeout_seconds=10, debug_headers=False
    )
    assert sdk.config.call_args_list == [
        call(auth_type="runtime", **options),
        call(auth_type="runtime-oauth", scopes=["files"], **options),
    ]
    sdk.factory.assert_called_once_with(config=sdk.runtime)
    assert sdk.client.method_calls == [
        call.metastores.current(),
        call.metastores.summary(),
    ]
    sdk.scoped.authenticate.assert_called_once_with()
    sdk.conn.request.assert_called_once()
    assert sdk.conn.request.call_args.args[0] == "HEAD"


@pytest.mark.parametrize(
    "field,value", [("auth_type", "pat"), ("host", "https://private.invalid")]
)
def test_wrong_runtime_refused(sdk, capsys, field, value):
    setattr(sdk.runtime, field, value)
    assert failed(capsys)["stage"] == "runtime"
    sdk.client.metastores.current.assert_not_called()
    access.HTTPSConnection.assert_not_called()


@pytest.mark.parametrize(
    "field,value", [("cloud", "azure"), ("metastore_id", "other"), ("region", "bad")]
)
def test_reject_unexpected_metadata(sdk, capsys, field, value):
    setattr(sdk.client.metastores.summary.return_value, field, value)
    assert failed(capsys)["stage"] == "metadata"
    access.HTTPSConnection.assert_not_called()
    sdk.scoped.authenticate.assert_not_called()


@pytest.mark.parametrize("fault", ["scope", "host", "provider", "exchange"])
def test_no_credential_fallback(sdk, capsys, fault):
    if fault == "scope":
        sdk.scoped.get_scopes.return_value = ["all-apis"]
    elif fault == "host":
        sdk.scoped.host = "https://different.cloud.databricks.com"
    elif fault == "provider":
        sdk.scoped.auth_type = "runtime"
    else:
        sdk.scoped.authenticate.side_effect = RuntimeError("private details")
    assert failed(capsys) == {"status": "failed", "stage": "oauth"}
    if fault != "exchange":
        sdk.scoped.authenticate.assert_not_called()
    sdk.conn.request.assert_not_called()


def test_metadata_failure_is_sanitized(sdk, capsys):
    sdk.client.metastores.current.side_effect = RuntimeError("private details")
    assert failed(capsys) == {"status": "failed", "stage": "metadata"}
    access.HTTPSConnection.assert_not_called()


def test_denied_request_fails_the_notebook(sdk, capsys):
    sdk.response.status = 403
    result = failed(capsys)
    assert result["stage"] == "head" and result["http_status"] == 403
    sdk.conn.request.assert_called_once()
