"""Drive real HTTP framing against an offline, temporary volume."""

import json
import socket
import ssl
from hashlib import sha256
from http.client import HTTPSConnection
from io import BytesIO
from time import perf_counter

import pytest

from lakehouse_lab.diagnostics import files_api_managed_recovery as recovery
from lakehouse_lab.diagnostics import files_api_recovery_http as transport
from lakehouse_lab.diagnostics import files_api_recovery_plan as plans
from lakehouse_lab.diagnostics.files_api_v2_recovery import _reader


class Wire:
    """Stand in for the TLS socket. HTTPConnection still serializes each request."""

    def __init__(self, volume):
        self.volume = volume
        self.raw = b""
        self.partial = None
        self.closed = False

    def sendall(self, data):
        self.raw += data
        head, _, body = self.raw.partition(b"\r\n\r\n")
        line, *fields = head.decode().split("\r\n")
        headers = dict(field.split(": ", 1) for field in fields)
        method, url, _ = line.split()
        if int(headers.get("Content-Length", 0)) > 0 and not body:
            return
        assert headers["Authorization"] == "Bearer private"
        assert "Transfer-Encoding" not in headers
        endpoint, relative = url.split(transport._VOLUME, 1)
        assert endpoint in (transport._DIRS, transport._FILES)
        directory = endpoint == transport._DIRS
        query = "?overwrite=false" if method == "PUT" and not directory else ""
        assert url.endswith(query)
        relative = relative.removesuffix(query).lstrip("/")
        assert "?" not in relative and ".." not in relative
        path = self.volume.root / relative
        self.volume.calls.append((method, path, body))
        self.method = method
        self.path = path
        self.body = body
        if method != "PUT":
            assert method in ("HEAD", "GET") and not body
            assert headers["Cache-Control"] == "no-cache"
            return
        assert relative.startswith("diagnostics/files_api_v2_recovery/")
        if directory:
            assert not body
            return
        assert headers["Content-Type"] == "application/octet-stream"
        size = int(headers["Content-Length"])
        if len(body) != size:
            assert (len(body), size) in ((111, 222), (1268, 2536), (2535, 2536))
            self.partial = path
            self.volume.cuts.append((len(body), size))
            self.volume.paused = True
            if self.volume.policy == "expose":
                path.write_bytes(body)

    def makefile(self, *args):
        assert self.partial is None
        code, data = self.volume.reply(self.method, self.path, self.body)
        return BytesIO(
            f"HTTP/1.1 {code} test\r\nContent-Length: {len(data)}\r\n".encode()
            + b"Content-Type: application/json\r\n\r\n"
            + data
        )

    def close(self):
        self.closed = True
        if self.partial:
            self.volume.paused = False
            if self.volume.policy == "retain":
                self.path.write_bytes(self.body)


class Volume:
    def __init__(self, root):
        self.root = root
        self.calls = []
        self.cuts = []
        self.wires = []
        self.policy = "discard"
        self.paused = False
        self.missing_file_code = "RESOURCE_DOES_NOT_EXIST"

    def connection(self, host, *, timeout, context):
        assert host == "fixture.cloud.databricks.com" and 0 < timeout <= 10
        assert context.check_hostname and context.verify_mode == ssl.CERT_REQUIRED
        if self.paused:
            assert timeout <= 5
        conn = HTTPSConnection(host, timeout=timeout, context=context)
        wire = Wire(self)
        self.wires.append(wire)
        conn.connect = lambda: setattr(conn, "sock", wire)
        return conn

    def reply(self, method, path, body):
        if method == "HEAD":
            return (200 if path.is_dir() else 404), b""
        if method == "PUT":
            if body:
                if path.exists():
                    return 409, b'{"error_code":"ALREADY_EXISTS"}'
                with path.open("xb") as output:
                    output.write(body)
            else:
                path.mkdir(parents=True, exist_ok=True)
            return 204, b""
        if path.is_dir():
            entries = [
                dict(
                    name=p.name,
                    is_directory=p.is_dir(),
                    path=transport._VOLUME + "/" + str(p.relative_to(self.root)),
                )
                for p in path.iterdir()
            ]
            return 200, json.dumps(dict(contents=entries)).encode()
        if path.exists():
            return 200, path.read_bytes()
        return 404, json.dumps({"error_code": self.missing_file_code}).encode()


@pytest.fixture
def volume(tmp_path, monkeypatch):
    volume = Volume(tmp_path)
    monkeypatch.setattr(
        socket, "socket", lambda *a, **kw: pytest.fail("Network access")
    )
    monkeypatch.setattr(transport, "HTTPSConnection", volume.connection)
    return volume


@pytest.fixture(scope="module")
def requests():
    plan = plans.prepare_recovery_plan(
        revision="a" * 40, wheel_sha256="b" * 64, notebook_sha256="c" * 64
    )
    params = {}
    for group in plans.GROUPS:
        for role in plans.ROLES:
            request = plans.build_recovery_submission(
                artifact_directory=(
                    "/Users/test/lakehouse-engineering-lab/diagnostics/"
                    "files-api-v2-recovery-aaaaaaaaaaaa"
                ),
                plan=plan,
                expected_sha256=sha256(plan).hexdigest(),
                group=group,
                role=role,
            )
            params[group, role] = request["tasks"][0]["notebook_task"][
                "base_parameters"
            ]
    return params


def run(requests, role="inject", group="pilot", expected="passed"):
    params = requests[group, role]
    result = recovery._run(
        *plans.parse_run(params["spec"], params["checksum"]),
        workspace_url="https://fixture.cloud.databricks.com",
        authorize=lambda: "Bearer private",
    )
    assert result["status"] == expected, result
    public = json.dumps(result)
    for secret in (
        "fixture.cloud",
        "private",
        "/Volumes",
        "Bearer",
        "control/",
        "published/",
        json.loads(params["spec"])["experiment"],
    ):
        assert secret not in public
    return result["results"]


def snapshot(root):
    return {
        p: (p.stat().st_ino, p.read_bytes()) for p in root.rglob("*") if p.is_file()
    }


@pytest.mark.parametrize("missing_file_code", ["RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"])
def test_six_submissions_and_five_independent_readers(
    volume, requests, monkeypatch, missing_file_code
):
    volume.missing_file_code = missing_file_code
    for group in plans.GROUPS:
        injections = run(requests, "inject", group)
        assert [row["case"] for row in injections] == list(plans.GROUPS[group])
        for row in injections:
            samples = row["samples"]
            if row["case"] in plans.CUTS:
                assert [s["checkpoint"] for s in samples] == ["paused", "closed"]
                assert all(s["state"] == "absent" for s in samples)
            else:
                assert samples[0]["state"] == "complete"
                assert samples[0]["checkpoint"] == "ack_withheld"
            assert all(
                s["accepted"] == (row["case"] == "manifest_ack") for s in samples
            )
        before = snapshot(volume.root)
        resumed = run(requests, "recover", group)
        assert before.items() <= snapshot(volume.root).items()
        assert [row["counts"]["file_put"] for row in resumed] == (
            [2] if group == "pilot" else [1, 1, 1, 0]
        )
        for row in resumed:
            restart, replay = row["samples"]
            assert restart["checkpoint"] == "restart"
            assert replay["checkpoint"] == "replay" and replay["accepted"]
        previous = snapshot(volume.root)
        with monkeypatch.context() as patch:
            patch.setattr(
                recovery, "fixture", lambda *a: pytest.fail("Reader used staging")
            )
            verified = run(requests, "verify", group)
        assert previous == snapshot(volume.root)
        assert all(
            row["counts"] == dict(directory_put=0, file_put=0, get=9, head=0)
            and row["samples"][0]["accepted"]
            for row in verified
        )
        params = requests[group, "verify"]
        experiment, _, cases = plans.parse_run(params["spec"], params["checksum"])
        for case in cases:
            root = (
                volume.root
                / "diagnostics/files_api_v2_recovery"
                / str(experiment)
                / case.name
            )
            assert (
                _reader(root, case.digest, perf_counter() + 10, key=case.batch)
                == "accepted"
            )
    assert volume.cuts == [(111, 222), (1268, 2536), (2535, 2536)]
    assert (
        len(previous) == 45 and sum(len(data) for _, data in previous.values()) == 23115
    )
    assert sum(m == "PUT" and bool(b) for m, _, b in volume.calls) == 48
    assert sum(m == "PUT" and not b for m, _, b in volume.calls) == 45
    assert all(wire.closed for wire in volume.wires)


@pytest.mark.parametrize(
    "policy,checkpoint", [("retain", "closed"), ("expose", "paused")]
)
@pytest.mark.parametrize("group", ["pilot", "follow_up"])
def test_visible_prefix_stops_group_and_blocks_restart(
    volume, requests, policy, checkpoint, group
):
    volume.policy = policy
    (row,) = run(requests, group=group, expected="failed")
    sample = row["samples"][-1]
    assert sample["checkpoint"] == checkpoint
    assert sample["state"] == "prefix" and not sample["accepted"]
    assert not volume.paused and all(wire.closed for wire in volume.wires)
    before = snapshot(volume.root)
    (row,) = run(requests, "recover", group, expected="failed")
    assert row["counts"]["file_put"] == 0 and snapshot(volume.root) == before


def test_reject_missing_newline_before_reading_csv(volume, requests):
    run(requests)
    run(requests, "recover")
    (marker,) = volume.root.rglob("*.json")
    marker.write_bytes(marker.read_bytes()[:-1])
    assert json.loads(marker.read_bytes())["files"]
    (row,) = run(requests, "verify", expected="failed")
    assert row["counts"]["get"] == 1
    assert row["samples"][0]["accepted"] is False
    before = snapshot(volume.root)
    (row,) = run(requests, "recover", expected="failed")
    assert not row["counts"]["file_put"] and snapshot(volume.root) == before


def test_changed_earlier_file_prevents_all_recovery_writes(volume, requests):
    run(requests)
    (path,) = volume.root.rglob("plots*.csv")
    raw = path.read_bytes()
    path.write_bytes(b"x" + raw[1:])
    before = snapshot(volume.root)
    (row,) = run(requests, "recover", expected="failed")
    assert row["error_category"] == "changed_bytes"
    assert not row["counts"]["file_put"] and snapshot(volume.root) == before


def test_repeated_injection_stops_before_writes(volume, requests):
    run(requests)
    before = snapshot(volume.root)
    (row,) = run(requests, expected="inconclusive")
    assert row["error_category"] == "occupied_root"
    assert row["counts"]["directory_put"] == row["counts"]["file_put"] == 0
    assert before == snapshot(volume.root)


@pytest.mark.parametrize(
    "status,control_verified,parent_accessible,category,head_count",
    [
        (404, False, True, "not_found", 0),
        (404, True, False, "directory", 1),
        (403, True, True, "not_found", 0),
    ],
)
def test_not_found_requires_http_404_control_file_and_parent(
    volume, requests, status, control_verified, parent_accessible, category, head_count
):
    params = requests["pilot", "inject"]
    experiment, role, (case,) = plans.parse_run(params["spec"], params["checksum"])
    store = transport.Files(
        "https://fixture.cloud.databricks.com",
        lambda: "Bearer private",
        transport.monotonic() + 60,
        experiment,
        case,
        role,
    )

    def reply(method, path, body):
        if method == "HEAD":
            return (200 if parent_accessible else 404), b""
        return status, b'{"error_code":"NOT_FOUND","message":"private detail"}'

    volume.reply = reply
    with pytest.raises(transport.Uncertain, match=f"^{category}$"):
        store.get(case.marker, control_verified=control_verified)
    assert store.counts == dict(directory_put=0, file_put=0, get=1, head=head_count)
    assert all(wire.closed for wire in volume.wires)


@pytest.mark.parametrize(
    "fault",
    [
        "timeout",
        "pagination",
        "missing_parent",
        "unknown_404",
        "redirect",
        "denied",
        "ambiguous_conflict",
        "oversize",
    ],
)
def test_ambiguous_exchange_stops_and_closes_all_connections(volume, requests, fault):
    reply = volume.reply

    def fail(method, path, body):
        if fault == "timeout" and volume.paused:
            raise TimeoutError("private")
        if fault == "pagination":
            return 200, b'{"contents":[],"next_page_token":"private"}'
        if fault == "missing_parent" and method == "HEAD":
            return 404, b""
        if fault == "unknown_404" and volume.paused and not path.exists():
            return 404, b'{"error_code":"private"}'
        if fault == "redirect":
            return 307, b""
        if fault == "denied" and volume.paused:
            return 403, b'{"error_code":"PERMISSION_DENIED"}'
        if fault == "ambiguous_conflict" and body:
            return 409, b'{"error_code":"ABORTED"}'
        if fault == "oversize" and method == "GET" and path.is_file():
            return 200, b"x" * 4097
        return reply(method, path, body)

    volume.reply = fail
    (row,) = run(requests, expected="inconclusive")
    assert row["error_category"]
    assert not volume.paused and all(wire.closed for wire in volume.wires)
    assert not list(volume.root.rglob("*.json"))


@pytest.mark.parametrize("identical", [True, False])
def test_recognized_conflict_requires_exact_readback(volume, requests, identical):
    reply = volume.reply

    def conflict(method, path, body):
        if body and "crops_" in path.name:
            path.write_bytes(body if identical else b"x" + body[1:])
        return reply(method, path, body)

    volume.reply = conflict
    (row,) = run(requests, expected="passed" if identical else "failed")
    assert 409 in row["http_statuses"]
    if not identical:
        assert row["counts"]["file_put"] == 1


def test_deadline_before_oauth(volume, requests, monkeypatch):
    monkeypatch.setattr(transport, "monotonic", lambda: float("inf"))
    (row,) = run(requests, expected="inconclusive")
    assert row["error_category"] == "budget" and not volume.wires


def test_observation_over_five_seconds_stops_with_closed_writer(
    volume, requests, monkeypatch
):
    now = transport.monotonic()
    monkeypatch.setattr(transport, "monotonic", lambda: now)
    reply = volume.reply

    def delay(method, path, body):
        nonlocal now
        if volume.paused:
            now += 6
        return reply(method, path, body)

    volume.reply = delay
    (row,) = run(requests, expected="inconclusive")
    assert row["error_category"] == "budget"
    assert not volume.paused and all(wire.closed for wire in volume.wires)
    assert not row["samples"]


def test_verify_cannot_arm_or_create_directories(volume, requests):
    params = requests["pilot", "verify"]
    experiment, role, (case,) = plans.parse_run(params["spec"], params["checksum"])
    store = transport.Files(
        "https://fixture.cloud.databricks.com",
        lambda: "Bearer private",
        transport.monotonic() + 60,
        experiment,
        case,
        role,
    )
    with pytest.raises(transport.Uncertain, match="write_plan"):
        store.arm([case.marker])
    with pytest.raises(transport.Uncertain, match="scope"):
        store.prepare({})
    with pytest.raises(transport.Uncertain, match="write_plan"):
        store.put(case.marker, b"x")
    for path in ("../another", "control/other.json", case.marker + "?overwrite=true"):
        with pytest.raises(transport.Uncertain, match="path"):
            store.get(path)
    assert not volume.wires


def test_replay_detects_lost_manifest_without_rewriting(volume, requests):
    run(requests)
    reply = volume.reply
    reads = 0

    def lost(method, path, body):
        nonlocal reads
        if method == "GET" and path.suffix == ".json" and path.is_file():
            reads += 1
            if reads > 1:
                return 404, b'{"error_code":"RESOURCE_DOES_NOT_EXIST"}'
        return reply(method, path, body)

    volume.reply = lost
    (row,) = run(requests, "recover", expected="failed")
    assert row["error_category"] == "replay_writes"
    assert row["counts"]["file_put"] == 2


def test_manifest_appearing_before_recovery_blocks_creation(volume, requests):
    run(requests)
    reply = volume.reply

    def marker_arrives(method, path, body):
        if (
            method == "GET"
            and path.suffix == ".json"
            and list(volume.root.rglob("trials*.csv"))
        ):
            return 200, b"partial"
        return reply(method, path, body)

    volume.reply = marker_arrives
    (row,) = run(requests, "recover", expected="failed")
    assert row["error_category"] == "unexpected_marker"
    assert row["counts"]["file_put"] == 1


def test_drift_rejected_before_network(volume, requests, monkeypatch):
    fixture = recovery.fixture

    def drift(key):
        files = fixture(key)
        files[f"control/{key}.json"] += b" "
        return files

    monkeypatch.setattr(recovery, "fixture", drift)
    (row,) = run(requests, expected="inconclusive")
    assert row["error_category"] == "fixture_drift" and not volume.wires


def test_newline_prefix_stops_follow_up_before_acknowledgements(volume, requests):
    reply = volume.reply

    def retain_lf(method, path, body):
        if "manifest_lf" in path.parts:
            volume.policy = "retain"
        return reply(method, path, body)

    volume.reply = retain_lf
    first, second = run(requests, group="follow_up", expected="failed")
    assert first["case"] == "manifest_half" and second["case"] == "manifest_lf"
    assert second["samples"][-1]["state"] == "prefix"
    (marker,) = volume.root.rglob("*.json")
    assert len(marker.read_bytes()) == 2535 and json.loads(marker.read_bytes())["files"]
    assert all(wire.closed for wire in volume.wires)
