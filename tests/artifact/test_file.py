from dataclasses import FrozenInstanceError, replace
from datetime import UTC, datetime

import pytest

from bssir.artifact import File, Fingerprint, fingerprint_file
from bssir.artifact import file as file_module


@pytest.mark.parametrize("data", [b"", b"abc"])
def test_observation_is_independent_of_path(tmp_path, data):
    path = tmp_path / "داده.bin"
    path.write_bytes(data)
    observed = File.from_path(path)
    expected = File(len(data), path.stat().st_mtime_ns, fingerprint_file(path))
    renamed = path.rename(tmp_path / "renamed")
    assert File.from_path(str(renamed)) == expected
    renamed.unlink()
    assert observed == expected
    assert len({observed, expected}) == 1
    with pytest.raises(FrozenInstanceError):
        observed.size = 10


def test_timestamp_and_content_equality():
    file = File(1, 1_123_456_999, Fingerprint("sha256", "a" * 64))
    assert file.modified_at == datetime(1970, 1, 1, 0, 0, 1, 123456, tzinfo=UTC)
    earlier = replace(file, modified_ns=file.modified_ns - 1)
    assert earlier != file
    assert earlier.same_content_as(file)
    assert not file.same_content_as(replace(file, size=2))
    different = replace(file, fingerprint=Fingerprint("sha256", "b" * 64))
    assert not file.same_content_as(different)


def test_required_fields():
    fp = Fingerprint("sha256", "a" * 64)
    with pytest.raises(ValueError):
        File(-1, 0, fp)
    with pytest.raises(TypeError):
        File(True, 0, fp)
    with pytest.raises(TypeError):
        File(0, 1.5, fp)
    with pytest.raises(TypeError):
        File(0, 0, None)


def test_invalid_paths(tmp_path):
    with pytest.raises(FileNotFoundError):
        File.from_path(tmp_path / "missing")
    with pytest.raises(IsADirectoryError):
        File.from_path(tmp_path)


def test_symlink(tmp_path):
    target = tmp_path / "target"
    target.touch()
    link = tmp_path / "link"
    try:
        link.symlink_to(target)
    except OSError as error:
        pytest.skip(f"Symlinks unavailable: {error}")
    with pytest.raises(ValueError, match="regular file"):
        File.from_path(link)


def test_change_during_read(tmp_path, monkeypatch):
    path = tmp_path / "data"
    path.write_bytes(b"original")
    fingerprint_stream = file_module.fingerprint_stream

    def read_then_append(stream):
        result = fingerprint_stream(stream)
        with path.open("ab") as writer:
            writer.write(b"more")
        return result

    monkeypatch.setattr(file_module, "fingerprint_stream", read_then_append)
    with pytest.raises(OSError, match="changed"):
        File.from_path(path)
