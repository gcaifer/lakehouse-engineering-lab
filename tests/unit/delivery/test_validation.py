import pytest

from lakehouse_lab.delivery import FileIntegrityError
from lakehouse_lab.delivery.validation import calculate_sha256, checked_path


def test_known_digest(tmp_path):
    path = tmp_path / "input"
    path.write_bytes(b"abc")
    assert (
        calculate_sha256(path)
        == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    )


@pytest.mark.parametrize("path", ["../other", "published/../other", "/outside"])
def test_path_escape(tmp_path, path):
    with pytest.raises(FileIntegrityError):
        checked_path(tmp_path, path)


def test_symlink_in_parent(tmp_path):
    (tmp_path / "redirect").symlink_to(tmp_path.parent, target_is_directory=True)
    with pytest.raises(FileIntegrityError):
        checked_path(tmp_path, "redirect/other.csv")
