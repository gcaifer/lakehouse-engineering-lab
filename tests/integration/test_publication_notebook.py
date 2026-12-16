"""Run the source notebook offline using widgets and a temporary volume stand-in."""

import json
from pathlib import Path
from runpy import run_path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from lakehouse_lab import __version__
from lakehouse_lab.diagnostics import managed_publication as experiment

NOTEBOOK = (
    Path(__file__).resolve().parents[2]
    / "notebooks/diagnostics/02_managed_publication.py"
)
CATALOG = "lakehouse_lab_dev"
VOLUME = Path("/Volumes") / CATALOG / "metadata" / "generator_internal"


def run(**values):
    widgets = Mock()
    widgets.dropdown.side_effect = lambda name, default, choices: values.setdefault(
        name, default
    )
    widgets.text.side_effect = values.setdefault
    widgets.get.side_effect = values.__getitem__
    run_path(str(NOTEBOOK), init_globals={"dbutils": SimpleNamespace(widgets=widgets)})


@pytest.fixture
def no_io(monkeypatch):
    def unexpected_io(*args, **kwargs):
        pytest.fail("Unexpected diagnostic call")

    for name in ("run_publication_experiment", "verify_publication_experiment"):
        monkeypatch.setattr(experiment, name, unexpected_io)


def test_disabled_by_default(no_io, capsys):
    run()
    assert json.loads(capsys.readouterr().out) == {"status": "disabled"}


def test_setup_failure_hides_private_values(monkeypatch, capsys):
    monkeypatch.setattr(
        experiment, "run_publication_experiment", Mock(side_effect=OSError("private"))
    )
    with pytest.raises(RuntimeError) as error:
        run(mode="probe", catalog=CATALOG, expected_version=__version__)
    assert "private" not in str(error.value) and error.value.__suppress_context__
    assert not capsys.readouterr().out


@pytest.mark.parametrize(
    "changes",
    [
        {"mode": "unknown"},
        {"catalog": ""},
        {"catalog": "../private"},
        {"catalog": "production"},
        {"expected_version": "wrong"},
        {"experiment_id": "previous"},
        {"report_sha256": "a" * 64},
        {"mode": "verify"},
        {"mode": "verify", "experiment_id": "private", "report_sha256": "a" * 64},
        {"mode": "verify", "experiment_id": "0" * 32, "report_sha256": "a" * 64},
        {
            "mode": "verify",
            "experiment_id": "00000000-0000-0000-0000-000000000001",
            "report_sha256": "bad",
        },
    ],
)
def test_invalid_widgets_fail_before_io(changes, no_io, capsys):
    params = dict(mode="probe", catalog=CATALOG, expected_version=__version__)
    with pytest.raises(RuntimeError, match="diagnostic inputs") as error:
        run(**(params | changes))
    assert "private" not in str(error.value)
    assert not capsys.readouterr().out


def test_probe_then_read_only_verification(tmp_path, monkeypatch, capsys):
    original = experiment._directory
    calls = []

    def route(root, key, storage):
        calls.append(storage)
        if storage == "unity_catalog_volume":
            assert root == VOLUME
            return original(tmp_path, key)
        return original(root, key, storage)

    monkeypatch.setattr(experiment, "_directory", route)
    params = dict(catalog=CATALOG, expected_version=__version__)
    run(mode="probe", **params)
    output = capsys.readouterr().out
    assert str(tmp_path) not in output and CATALOG not in output
    summary = json.loads(output)
    driver, volume = summary["driver"], summary["volume"]
    assert driver["storage_type"] == "local"
    assert volume["storage_type"] == "unity_catalog_volume"
    assert volume["experiment_id"] != driver["experiment_id"]
    assert calls == ["local", "unity_catalog_volume"]

    def snapshot():
        return {p: p.read_bytes() for p in tmp_path.rglob("*") if p.is_file()}

    before = snapshot()
    params.update(mode="verify", experiment_id=volume["experiment_id"])
    run(**params, report_sha256=volume["report_sha256"])
    check = json.loads(capsys.readouterr().out)["verification"]
    assert check["test_id"] == "PUB-12" and check["status"] == "PASS"
    with pytest.raises(RuntimeError, match="verification failed"):
        run(**params, report_sha256=driver["report_sha256"])
    assert json.loads(capsys.readouterr().out)["verification"]["status"] == "FAIL"
    assert calls[2:] == ["unity_catalog_volume"] * 2
    assert snapshot() == before
