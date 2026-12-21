"""Run both Files API notebooks offline with simulated SDK and widget responses."""

import json
import socket
import sys
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, call
from uuid import uuid4

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics import files_api_access as access
from lakehouse_lab.diagnostics import files_api_upload as upload
from lakehouse_lab.diagnostics.files_api_submission import build_upload_submission

NOTEBOOK = (
    Path(__file__).resolve().parents[2] / "notebooks/diagnostics/04_files_api_access.py"
)
UPLOAD = NOTEBOOK.with_name("05_files_api_upload.py")
PARAMS = dict(mode="probe", catalog="lakehouse_lab_dev", expected_version=__version__)
FIRST = PARAMS | dict(mode="guarded_upload", execution_count="1", repair_count="0")


@pytest.fixture(params=["guarded_upload", "guarded_upload_v2"])
def first(request):
    return FIRST | {"mode": request.param}


def run(notebook=NOTEBOOK, **values):
    widgets = Mock()
    widgets.dropdown.side_effect = lambda name, default, choices: values.setdefault(
        name, default
    )
    widgets.text.side_effect = values.setdefault
    widgets.get.side_effect = values.__getitem__
    run_path(str(notebook), init_globals={"dbutils": SimpleNamespace(widgets=widgets)})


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
    client.current_user.me.return_value = SimpleNamespace(
        user_name="private-person", active=True
    )
    client.volumes.read.return_value = SimpleNamespace(
        full_name="lakehouse_lab_dev.metadata.generator_internal",
        owner="private-person",
        metastore_id="private",
        volume_type=SimpleNamespace(value="MANAGED"),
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
    monkeypatch.setattr(upload, "HTTPSConnection", Mock(return_value=conn))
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


@pytest.mark.parametrize("notebook", [NOTEBOOK, UPLOAD])
def test_disabled_without_sdk_or_credentials(monkeypatch, capsys, notebook):
    monkeypatch.setitem(sys.modules, "databricks.sdk", None)
    run(notebook)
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


@pytest.mark.parametrize(
    "values",
    [
        {"mode": "probe"},
        {"mode": "upload"},
        {"catalog": "other"},
        {"expected_version": "old"},
    ],
)
def test_upload_setup_stops_before_sdk(sdk, capsys, values, first):
    with pytest.raises(RuntimeError, match="upload check stopped"):
        run(UPLOAD, **(first | values))
    assert json.loads(capsys.readouterr().out) == {"status": "failed", "stage": "setup"}
    sdk.config.assert_not_called()
    upload.HTTPSConnection.assert_not_called()


@pytest.mark.parametrize(
    "values",
    [
        {"execution_count": val}
        for val in (
            "",
            "0",
            "2",
            "01",
            " 1",
            "1\n",
            "{{task.execution_count}}",
            True,
            1,
        )
    ]
    + [{"repair_count": val} for val in ("", "1", "00", "{{job.repair_count}}", 0)],
)
def test_invalid_or_repeated_attempt_never_reaches_sdk(sdk, capsys, values, first):
    with pytest.raises(RuntimeError, match="upload check stopped"):
        run(UPLOAD, **(first | values))
    assert json.loads(capsys.readouterr().out) == {
        "status": "failed",
        "stage": "attempt",
    }
    sdk.config.assert_not_called()
    sdk.client.current_user.me.assert_not_called()
    upload.HTTPSConnection.assert_not_called()


@pytest.mark.parametrize(
    "fault",
    [
        "mismatch",
        "blank",
        "inactive",
        "lookup",
        "volume",
        "metastore",
        "external",
        "missing_owner",
    ],
)
def test_upload_requires_active_owner_of_exact_volume(sdk, capsys, fault, first):
    user = sdk.client.current_user.me.return_value
    volume = sdk.client.volumes.read.return_value
    if fault == "mismatch":
        user.user_name = "private-other"
    elif fault == "blank":
        user.user_name = volume.owner = " "
    elif fault == "inactive":
        user.active = False
    elif fault == "lookup":
        sdk.client.current_user.me.side_effect = ValueError("private details")
    elif fault == "volume":
        volume.full_name = "private-other"
    elif fault == "metastore":
        volume.metastore_id = "private-other"
    elif fault == "external":
        volume.volume_type.value = "EXTERNAL"
    else:
        volume.owner = None
    with pytest.raises(RuntimeError, match="upload check stopped") as exc:
        run(UPLOAD, **first)
    assert exc.value.__context__ is None
    expected = {"status": "failed", "stage": "identity"}
    if fault == "mismatch":
        expected["owner_match"] = False
    captured = capsys.readouterr()
    assert json.loads(captured.out) == expected and not captured.err
    sdk.scoped.authenticate.assert_not_called()
    upload.HTTPSConnection.assert_not_called()


def test_upload_notebook_with_simulated_storage(sdk, capsys, first):
    v2 = first["mode"] == "guarded_upload_v2"
    stored = None

    def request(method, path, body, headers):
        nonlocal stored
        if method == "PUT":
            if v2:
                assert path.endswith("?overwrite=false")
                sdk.response.status = 409 if stored else 204
                sdk.response.getheader.side_effect = {
                    "Content-Type": "application/json"
                }.get
                sdk.response.read.return_value = b'{"error_code":"ALREADY_EXISTS"}'
            else:
                assert headers["If-None-Match"] == "*"
                sdk.response.status = 412 if stored else 200
            if stored is None:
                stored = body
        elif method == "GET":
            sdk.response.status = 200
            sdk.response.getheader.side_effect = {
                "Content-Length": str(len(stored))
            }.get
            sdk.response.read.return_value = stored
        else:
            pytest.fail("Unexpected operation")

    sdk.conn.request.side_effect = request
    run(UPLOAD, **first)
    captured = capsys.readouterr()
    report = json.loads(captured.out)
    assert report["api_version"] == ("v2" if v2 else "v3")
    assert report["status"] == "passed" and report["verified_reads"] == 3
    assert report["owner_match"] is True and report["error_category"] is None
    sdk.client.current_user.me.assert_called_once_with()
    sdk.client.volumes.read.assert_called_once_with(
        name="lakehouse_lab_dev.metadata.generator_internal"
    )
    assert len(stored) == 138 and sdk.conn.request.call_count == 6
    host = (
        "fixture.cloud.databricks.com"
        if v2
        else "17.storage.us-east-1.cloud.databricks.com"
    )
    assert all(c.args == (host,) for c in upload.HTTPSConnection.call_args_list)
    assert sdk.config.call_args.kwargs["scopes"] == ["files"]
    sdk.scoped.authenticate.assert_called_once_with()
    access.HTTPSConnection.assert_not_called()
    assert not captured.err
    for value in ("private", "Bearer", "cloud.databricks.com", "/Volumes/", "CRP001"):
        assert value not in captured.out


@pytest.mark.parametrize(
    "fault,stage",
    [
        ("metastore", "metadata"),
        ("region", "metadata"),
        ("scope", "oauth"),
        ("host", "oauth"),
        ("timeout", "create"),
    ],
)
def test_upload_failure_marks_task_failed_and_sanitizes_output(
    sdk, capsys, fault, stage, first
):
    if fault == "metastore":
        sdk.client.metastores.summary.return_value.metastore_id = "different"
    elif fault == "region":
        sdk.client.metastores.summary.return_value.region = "invalid"
    elif fault == "scope":
        sdk.scoped.get_scopes.return_value = ["all-apis"]
    elif fault == "host":
        sdk.scoped.host = "https://other.cloud.databricks.com"
    else:
        sdk.conn.getresponse.side_effect = TimeoutError("private details")
    with pytest.raises(RuntimeError, match="upload check stopped") as error:
        run(UPLOAD, **first)
    assert error.value.__context__ is None
    captured = capsys.readouterr()
    assert not captured.err and "private" not in captured.out
    result = json.loads(captured.out)
    assert result["status"] == "failed" and result["stage"] == stage
    assert sdk.conn.request.call_count == (1 if stage == "create" else 0)
    if stage != "create":
        sdk.scoped.authenticate.assert_not_called()


@pytest.mark.parametrize("version", ["v2", "v3"])
def test_guarded_submission_denied_then_replayed(sdk, capsys, version):
    prefix = "files-api-v2" if version == "v2" else "files-api"
    request = build_upload_submission(
        artifact_directory=(
            "/Users/test/lakehouse-engineering-lab/diagnostics/"
            f"{prefix}-guarded-upload-abcdef0"
        ),
        submission_id=uuid4(),
        api_version=version,
    )
    (task,) = request["tasks"]
    params = task["notebook_task"]["base_parameters"]
    assert params["execution_count"] == "{{task.execution_count}}"
    assert params["repair_count"] == "{{job.repair_count}}"
    sdk.response.status = 403
    sdk.response.getheader.side_effect = {"Content-Type": "application/json"}.get
    sdk.response.read.return_value = (
        b'{"error_code":"PERMISSION_DENIED","message":"private details"}'
    )
    for count in ("1", "2"):
        with pytest.raises(RuntimeError, match="upload check stopped"):
            run(UPLOAD, **(params | dict(execution_count=count, repair_count="0")))
        captured = capsys.readouterr()
        assert "private" not in captured.out and not captured.err
        report = json.loads(captured.out)
        if count == "1":
            assert report["api_version"] == version
            assert report["owner_match"] is True
            assert report["stage"] == "create" and report["verified_reads"] == 0
            assert report["http_statuses"] == {"create": 403}
            assert report["error_category"] == "permission_denied"
        else:
            assert report == {"status": "failed", "stage": "attempt"}
    sdk.conn.request.assert_called_once()
    sdk.client.current_user.me.assert_called_once()


RECOVERY = NOTEBOOK.with_name("06_files_api_v2_recovery.py")


@pytest.fixture
def recovery_params():
    from hashlib import sha256

    from lakehouse_lab.diagnostics.files_api_recovery_plan import (
        build_recovery_submission,
        prepare_recovery_plan,
    )

    plan = prepare_recovery_plan(
        revision="a" * 40, wheel_sha256="b" * 64, notebook_sha256="c" * 64
    )
    request = build_recovery_submission(
        artifact_directory=(
            "/Users/test/lakehouse-engineering-lab/diagnostics/"
            "files-api-v2-recovery-aaaaaaaaaaaa"
        ),
        plan=plan,
        expected_sha256=sha256(plan).hexdigest(),
        group="pilot",
        role="verify",
    )
    return request["tasks"][0]["notebook_task"]["base_parameters"] | {
        "execution_count": "1",
        "repair_count": "0",
    }


def test_recovery_disabled(sdk, capsys):
    run(RECOVERY)
    assert json.loads(capsys.readouterr().out) == {"status": "disabled"}
    sdk.config.assert_not_called()


@pytest.mark.parametrize(
    "change",
    [
        dict(mode="guarded_upload_v2"),
        dict(catalog="other"),
        dict(expected_version="old"),
        dict(execution_count="2"),
        dict(repair_count="1"),
        dict(execution_count=""),
        dict(repair_count="{{job.repair_count}}"),
        dict(checksum="private"),
        dict(spec="private"),
    ],
)
def test_recovery_rejects_invalid_run_before_sdk(sdk, recovery_params, change, capsys):
    with pytest.raises(RuntimeError, match="Recovery diagnostic"):
        run(RECOVERY, **(recovery_params | change))
    assert json.loads(capsys.readouterr().out)["status"] == "inconclusive"
    sdk.config.assert_not_called()


@pytest.mark.parametrize("fault", ["owner", "scope", "timeout"])
def test_recovery_runtime_stops_without_private_output(
    sdk, monkeypatch, capsys, recovery_params, fault
):
    from lakehouse_lab.diagnostics import files_api_recovery_http as http

    monkeypatch.setattr(http, "HTTPSConnection", Mock(return_value=sdk.conn))
    if fault == "owner":
        sdk.client.volumes.read.return_value.owner = "other"
    elif fault == "scope":
        sdk.scoped.get_scopes.return_value = ["all-apis"]
    else:
        sdk.conn.getresponse.side_effect = TimeoutError("private details")
    with pytest.raises(RuntimeError, match="Recovery diagnostic") as error:
        run(RECOVERY, **recovery_params)
    assert error.value.__context__ is None
    captured = capsys.readouterr()
    assert json.loads(captured.out)["status"] == "inconclusive"
    assert not captured.err and "private" not in captured.out
    assert "Bearer" not in captured.out and "cloud.databricks" not in captured.out
    assert json.loads(recovery_params["spec"])["experiment"] not in captured.out
    assert sdk.conn.request.call_count == (1 if fault == "timeout" else 0)
    if fault == "timeout":
        sdk.scoped.authenticate.assert_called_once()
        assert sdk.conn.request.call_args.args[0] == "GET"
    else:
        sdk.scoped.authenticate.assert_not_called()
