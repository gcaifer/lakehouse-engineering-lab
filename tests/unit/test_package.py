import tomllib
from pathlib import Path

import lakehouse_lab


def test_installed_version_matches_project_metadata() -> None:
    config = Path(__file__).resolve().parents[2] / "pyproject.toml"
    project = tomllib.loads(config.read_text(encoding="utf-8"))["project"]
    assert lakehouse_lab.__version__ == project["version"]
