"""Exercise the v2 model without credentials, network calls or real delays."""

import json
import socket
import subprocess
from time import perf_counter
from unittest.mock import Mock

import pytest

from lakehouse_lab.delivery import FileIntegrityError, PublicationConflictError
from lakehouse_lab.diagnostics import files_api_v2_recovery as v2
from lakehouse_lab.diagnostics import probes

DATA = "trial,location\n1,São Paulo\n".encode()


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    monkeypatch.setattr(
        socket, "socket", lambda *a, **kw: pytest.fail("Network access")
    )


@pytest.fixture
def store(tmp_path):
    return v2._Receiver(tmp_path, perf_counter() + 60)


def test_wire_requests_and_exclusive_storage(store):
    put = v2._request("part.csv", DATA)
    get = v2._request("part.csv")
    path = "/api/2.0/fs/files/Volumes/local/metadata/diagnostic/part.csv"
    assert put.host == get.host == "files.invalid"
    assert put.get_method() == "PUT" and put.selector == path + "?overwrite=false"
    assert put.get_header("Content-length") == str(len(DATA))
    assert put.get_header("Content-type") == "application/octet-stream"
    assert not put.has_header("If-none-match")
    assert get.get_method() == "GET" and get.selector == path and get.data is None
    assert get.get_header("Cache-control") == "no-cache"
    assert store.get("part.csv") is None
    assert store.put("part.csv", DATA) == (204, None)
    before = v2._snapshot(store.root)
    assert list(before) == [store.root / "part.csv"]
    assert store.put("part.csv", DATA) == (409, "already_exists")
    assert store.put("part.csv", b"different") == (409, "already_exists")
    assert store.get("part.csv") == DATA and v2._snapshot(store.root) == before


@pytest.mark.parametrize(
    "suffix", ["", "?overwrite=true", "?overwrite=false?overwrite=false", "#other"]
)
def test_reject_weakened_or_ambiguous_put(store, suffix):
    request = v2._request("part.csv", DATA)
    request.full_url = request.full_url.removesuffix("?overwrite=false") + suffix
    with pytest.raises(ValueError):
        v2._destination(store.root, request)


@pytest.mark.parametrize(
    "header,value",
    [("Content-length", "1"), ("Content-type", "text/plain"), ("If-none-match", "*")],
)
def test_reject_wrong_upload_headers(store, header, value):
    request = v2._request("part.csv", DATA)
    request.add_header(header, value)
    with pytest.raises(ValueError):
        v2._destination(store.root, request)


@pytest.mark.parametrize(
    "path", ["../x", "/x", "link/x", "%2e%2e/x", "x?overwrite=true"]
)
def test_no_path_escape_or_query_on_get_or_put(store, path):
    (store.root / "link").symlink_to(store.root, target_is_directory=True)
    for data in (DATA, None):
        with pytest.raises((FileIntegrityError, ValueError)):
            v2._destination(store.root, v2._request(path, data))
    assert not (store.root / "x").exists()


@pytest.mark.parametrize(
    "response",
    [(409, None), (409, "unclassified"), (200, None), (412, None), (403, None)],
)
def test_uncertain_response_never_accepted_even_with_matching_bytes(store, response):
    store.put("part.csv", DATA)
    store.put = Mock(return_value=response)
    with pytest.raises(FileIntegrityError):
        v2._install(store, "part.csv", DATA)
    store.put.assert_called_once_with("part.csv", DATA)


def test_confirmed_conflict_requires_identical_readback(store):
    store.put("part.csv", DATA)
    v2._install(store, "part.csv", DATA)
    with pytest.raises(PublicationConflictError):
        v2._install(store, "part.csv", DATA.upper())
    assert store.get("part.csv") == DATA


@pytest.mark.parametrize("existing", [None, DATA[:-1]])
def test_no_success_based_on_acknowledgement_alone(store, existing):
    store.put = Mock(return_value=(204, None))
    store.get = Mock(return_value=existing)
    with pytest.raises(PublicationConflictError):
        v2._install(store, "part.csv", DATA)
    store.put.assert_called_once()


def test_changed_regenerated_manifest_stops_before_any_write(store):
    with pytest.raises(FileIntegrityError, match="Changed manifest"):
        v2._restart(store, "0" * 64)
    assert not store.puts


def test_expired_budget_skips_entire_matrix(monkeypatch):
    monkeypatch.setattr(probes, "perf_counter", lambda: perf_counter() + 600)
    monkeypatch.setattr(v2, "_prepare_fixture", lambda *a: pytest.fail("Staging"))
    report = v2.run_files_api_v2_recovery()
    assert len(report["results"]) == 17
    assert all(
        r["status"] == "SKIPPED" and r["reason"] == "budget" for r in report["results"]
    )


def test_expired_deadline_prevents_reader_and_storage(store, monkeypatch):
    store.deadline = 0
    spawn = Mock()
    monkeypatch.setattr(v2.subprocess, "run", spawn)
    with pytest.raises(TimeoutError):
        v2._reader(store.root, "0" * 64, store.deadline)
    with pytest.raises(TimeoutError):
        store.put("x", DATA)
    with pytest.raises(TimeoutError):
        store.get("x")
    spawn.assert_not_called()
    assert not store.puts


def test_reader_isolated_with_only_expected_inputs(store, monkeypatch):
    spawn = Mock(return_value=Mock(stderr="", stdout="accepted\n"))
    monkeypatch.setattr(v2.subprocess, "run", spawn)
    assert v2._reader(store.root, "0" * 64, perf_counter() + 2) == "accepted"
    args, opts = spawn.call_args
    assert "-I" in args[0] and str(store.root) not in args[0]
    assert opts["env"] == {} and opts["check"] is True
    assert json.loads(opts["input"]) == [str(store.root), str(v2._KEY), "0" * 64]
    assert 0 < opts["timeout"] <= 2


@pytest.mark.parametrize(
    "failure",
    [
        subprocess.TimeoutExpired("private", 1),
        subprocess.CalledProcessError(1, "private"),
    ],
)
def test_reader_failure_never_counts_as_rejection_or_success(monkeypatch, failure):
    monkeypatch.setattr(v2.subprocess, "run", Mock(side_effect=failure))
    report = v2.run_files_api_v2_recovery()
    assert all(row["status"] == "ERROR" for row in report["results"])
    assert "private" not in json.dumps(report)


def test_unexpected_reader_output_fails_closed(store, monkeypatch):
    spawn = Mock(return_value=Mock(stderr="", stdout="accepted\nprivate\n"))
    monkeypatch.setattr(v2.subprocess, "run", spawn)
    with pytest.raises(ValueError, match="Invalid reader response"):
        v2._reader(store.root, "0" * 64, store.deadline)
