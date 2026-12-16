"""Exercise predicates and notebook flow offline. SQLite cannot validate Delta."""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics import delta_sql
from lakehouse_lab.diagnostics.delta_experiment import run_delta_experiment
from lakehouse_lab.diagnostics.delta_sql import DeltaExperimentTable
from lakehouse_lab.diagnostics.delta_state import DeltaStateRow
from lakehouse_lab.generation import GenerationConfig
from lakehouse_lab.generation.history import StateError
from lakehouse_lab.generation.state import NextIdentifiers, ReservationConfig

KEY = UUID("00000000-0000-4000-8000-000000000001")
TABLE = f"generator_state_experiment_{KEY.hex}"
NOTEBOOK = (
    Path(__file__).resolve().parents[2] / "notebooks/diagnostics/03_delta_state.py"
)
PROBE = dict(
    mode="probe",
    experiment_id=str(KEY),
    expected_version=__version__,
    catalog="lakehouse_lab_dev",
)


@pytest.fixture
def execute(tmp_path):
    """Open a fresh connection per statement so only committed changes survive."""

    def query(statement, params):
        assert "lakehouse_lab_dev.metadata." + TABLE in statement
        sql = (
            statement.replace("lakehouse_lab_dev.metadata.", "")
            .replace(" USING DELTA", "")
            .replace("<=>", "IS")
            .replace("AS STRING", "AS TEXT")
        )
        with closing(
            sqlite3.connect(tmp_path / "state.db", isolation_level=None)
        ) as db:
            db.row_factory = sqlite3.Row
            for function in ("timestamp_micros", "unix_micros"):
                db.create_function(function, 1, lambda value: value)
            return [dict(row) for row in db.execute(sql, params)]

    return query


def notebook(execute, **values):
    widgets = Mock()
    widgets.dropdown.side_effect = lambda name, default, choices: values.setdefault(
        name, default
    )
    widgets.text.side_effect = values.setdefault
    widgets.get.side_effect = values.__getitem__

    def sql(statement, *, args):
        rows = execute(statement, args)
        return SimpleNamespace(
            collect=lambda: [SimpleNamespace(asDict=row.copy) for row in rows]
        )

    run_path(
        str(NOTEBOOK),
        init_globals={
            "dbutils": SimpleNamespace(widgets=widgets),
            "spark": SimpleNamespace(sql=sql),
        },
    )


def no_sql(*args):
    pytest.fail("Unexpected SQL operation")


def test_disabled_by_default(capsys):
    notebook(no_sql)
    assert json.loads(capsys.readouterr().out) == {"status": "disabled"}


@pytest.mark.parametrize(
    "changes",
    [
        {"catalog": "production"},
        {"catalog": ""},
        {"mode": "create"},
        {"expected_version": "wrong"},
        {"experiment_id": "private; DROP TABLE"},
        {"experiment_id": KEY.hex},
        {"experiment_id": str(UUID(int=1))},
        {"checkpoint_sha256": "0" * 64},
        {"mode": "recover"},
        {"mode": "recover", "checkpoint_sha256": "X" * 64},
    ],
)
def test_invalid_settings_stop_before_sql(changes, capsys):
    with pytest.raises(RuntimeError, match="diagnostic stopped"):
        notebook(no_sql, **(PROBE | changes))
    assert not capsys.readouterr().out


def test_notebook_suppresses_private_error(capsys):
    with pytest.raises(RuntimeError) as error:
        notebook(Mock(side_effect=RuntimeError("private")), **PROBE)
    assert "private" not in str(error.value) and error.value.__suppress_context__
    assert not capsys.readouterr().out


def test_notebook_probe_recover_and_replay(execute, capsys):
    def report(**values):
        notebook(execute, **values)
        output = capsys.readouterr().out
        assert TABLE not in output and "state_json" not in output
        result = json.loads(output)
        assert result["experiment_id"] == str(KEY)
        assert result["state_bytes"] > 0 and result["reference_bytes"] > 0
        assert all(item["duration_ms"] >= 0 for item in result["sql"])
        return result

    probe = report(**PROBE)
    assert probe["passed"] == [f"DS-{n:02}" for n in [*range(1, 11), 15]]
    assert (probe["transition_version"], probe["revision"]) == (3, 1)
    table = DeltaExperimentTable(execute, KEY)
    pending = table.read()
    assert pending.pending_request_id == str(UUID(int=2))
    assert pending.state_sha256 == probe["state_sha256"]
    settings = PROBE | dict(mode="recover", checkpoint_sha256=probe["state_sha256"])
    recovery = report(**settings)
    assert recovery["passed"] == [f"DS-{n:02}" for n in range(11, 16)]
    assert (recovery["transition_version"], recovery["revision"]) == (4, 2)
    assert [call["operation"] for call in recovery["sql"]] == [
        "SELECT",
        "UPDATE",
        "SELECT",
        "SELECT",
    ]
    final = table.read()
    state, refs = final.load()
    assert refs == pending.load()[1]
    assert [item.record_count for item in state.completed_requests] == [28, 11]
    assert state.next_identifiers == NextIdentifiers(3, 5, 17)
    assert final.pending_request_id is None
    replay = report(**settings)
    assert replay["state_sha256"] == recovery["state_sha256"] == final.state_sha256
    assert all(call["operation"] == "SELECT" for call in replay["sql"])
    with pytest.raises(RuntimeError, match="diagnostic stopped"):
        notebook(execute, **(settings | {"checkpoint_sha256": final.state_sha256}))
    assert table.read() == final


def test_collision_and_wrong_checkpoint_leave_pending_row_intact(execute):
    run_delta_experiment(execute, mode="probe", experiment_id=KEY)
    table = DeltaExperimentTable(execute, KEY)
    before = table.read()
    with pytest.raises(sqlite3.OperationalError, match="already exists"):
        run_delta_experiment(execute, mode="probe", experiment_id=KEY)
    with pytest.raises(StateError):
        run_delta_experiment(
            execute, mode="recover", experiment_id=KEY, checkpoint_sha256="0" * 64
        )
    assert table.read() == before


@pytest.mark.parametrize("committed", [False, True])
def test_timeout_reconciles_once_without_reissuing_write(execute, committed):
    probe = run_delta_experiment(execute, mode="probe", experiment_id=KEY)
    calls = []

    def interrupted(statement, params):
        operation = statement.split()[0]
        calls.append(operation)
        if operation == "UPDATE":
            if committed:
                execute(statement, params)
            raise TimeoutError("no response")
        return execute(statement, params)

    settings = dict(
        mode="recover", experiment_id=KEY, checkpoint_sha256=probe["state_sha256"]
    )
    if committed:
        report = run_delta_experiment(interrupted, **settings)
        assert report["revision"] == 2
        assert report["sql"][1]["outcome"] == "timeout"
    else:
        with pytest.raises(StateError, match="Cannot confirm"):
            run_delta_experiment(interrupted, **settings)
    assert calls[:3] == ["SELECT", "UPDATE", "SELECT"]
    assert calls.count("UPDATE") == 1
    assert DeltaExperimentTable(execute, KEY).read().revision == (2 if committed else 1)
    assert run_delta_experiment(execute, **settings)["revision"] == 2


@pytest.fixture
def initialized(execute):
    table = DeltaExperimentTable(execute, KEY)
    table.create()
    with pytest.raises(StateError, match="exactly one"):
        table.read()
    stamp = datetime(2026, 1, 1, microsecond=123456, tzinfo=UTC)
    config = GenerationConfig(source_system=table.source)
    initial = DeltaStateRow.initialize(config, updated_at=stamp)
    table.initialize(initial)
    assert table.read() == initial
    reserved = initial.reserve(
        UUID(int=1), ReservationConfig(config), updated_at=stamp, expected_version=0
    )
    return table, initial, reserved


@pytest.mark.parametrize(
    "column,value",
    [
        ("source_system", "other"),
        ("transition_version", 1),
        ("revision", 1),
        ("state_version", "unknown"),
        ("pending_request_id", str(UUID(int=42))),
        ("state_sha256", "0" * 64),
        ("state_json", "{}"),
        ("reference_sha256", "0" * 64),
        ("reference_json", "{}"),
    ],
)
def test_each_precondition_independently_blocks_update(
    initialized, tmp_path, column, value
):
    table, initial, reserved = initialized
    with closing(sqlite3.connect(tmp_path / "state.db", isolation_level=None)) as db:
        db.execute(f"UPDATE {TABLE} SET {column} = ?", (value,))
        snapshot = db.execute(f"SELECT * FROM {TABLE}").fetchall()
        table.update(initial, reserved)
        assert db.execute(f"SELECT * FROM {TABLE}").fetchall() == snapshot
    with pytest.raises(StateError):
        table.read()


def test_duplicate_and_invalid_transition_rejected(initialized, tmp_path):
    table, initial, reserved = initialized
    with pytest.raises(StateError, match="Invalid diagnostic transition"):
        table.update(initial, initial)
    assert table.read() == initial
    table.update(initial, reserved)
    with closing(sqlite3.connect(tmp_path / "state.db", isolation_level=None)) as db:
        db.execute(f"INSERT INTO {TABLE} SELECT * FROM {TABLE}")
    with pytest.raises(StateError, match="exactly one"):
        table.read()


def test_sql_call_limit(initialized):
    table, _, _ = initialized
    for _ in range(24 - len(table.metrics)):
        table.read()
    with pytest.raises(TimeoutError, match="budget"):
        table.read()
    assert len(table.metrics) == 24


def test_deadline_blocks_new_queries(monkeypatch):
    monkeypatch.setattr(delta_sql, "perf_counter", Mock(side_effect=[0, 300]))
    table = DeltaExperimentTable(no_sql, KEY)
    with pytest.raises(TimeoutError, match="budget"):
        table.create()


@pytest.mark.parametrize("identity", ["untrusted", UUID(int=1)])
def test_sql_api_rejects_invalid_identity(identity):
    with pytest.raises(ValueError, match="UUID"):
        DeltaExperimentTable(no_sql, identity)


def test_completion_must_match_previous_reservation(execute):
    table = DeltaExperimentTable(execute, KEY)
    snapshots = []

    def capture(statement, params):
        result = execute(statement, params)
        if statement.startswith(("INSERT", "UPDATE")):
            snapshots.append(table.read())
        return result

    run_delta_experiment(capture, mode="probe", experiment_id=KEY)
    initial, reserved, completed = snapshots[:3]
    state, _ = reserved.load()
    other_row = initial.reserve(
        UUID(int=3),
        state.pending_request.config,
        expected_version=0,
        updated_at=reserved.updated_at,
    )
    with pytest.raises(StateError, match="differs from the reservation"):
        DeltaExperimentTable(no_sql, KEY).update(other_row, completed)
