import os
from dataclasses import FrozenInstanceError, replace
from pathlib import Path

import pytest

from bssir.artifact import CollectionDiff, File, FileCollection, Fingerprint


def test_empty_file_and_empty_collection_are_distinct(tmp_path):
    path = tmp_path / "empty"
    path.touch()
    file = File.from_path(path)
    collection = FileCollection({})
    assert file.size == collection.size
    assert file.fingerprint == collection.fingerprint
    assert not file.same_content_as(collection)
    assert not collection.same_content_as(file)


def test_verification_distinguishes_content_from_metadata(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    file = File.from_path(path)
    assert file.verify(str(path))
    assert file.metadata_matches(str(path))

    earlier = file.modified_ns - 10_000_000_000
    os.utime(path, ns=(earlier, earlier))
    assert not file.metadata_matches(path)
    assert file.verify(path)

    path.write_bytes(b"xyz")
    os.utime(path, ns=(file.modified_ns, file.modified_ns))
    assert file.metadata_matches(path)
    assert not file.verify(path)

    path.write_bytes(b"longer")
    os.utime(path, ns=(file.modified_ns, file.modified_ns))
    assert not file.metadata_matches(path)
    assert not file.verify(path)


def test_metadata_only_does_not_open_file(tmp_path, monkeypatch):
    path = tmp_path / "data"
    path.touch()
    file = File.from_path(path)
    monkeypatch.setattr(Path, "open", lambda *args: pytest.fail("unexpected open"))
    assert file.metadata_matches(path)


@pytest.mark.parametrize("check", [File.verify, File.metadata_matches])
def test_missing_and_unreadable_files(tmp_path, monkeypatch, check):
    path = tmp_path / "data"
    path.touch()
    file = File.from_path(path)
    path.unlink()
    assert check(file, path) is False
    with pytest.raises(IsADirectoryError):
        check(file, tmp_path)

    def denied(path):
        raise PermissionError(path)

    monkeypatch.setattr(Path, "lstat", denied)
    with pytest.raises(PermissionError):
        check(file, path)


def test_diff_partitions_paths_and_keeps_observations(tmp_path):
    path = tmp_path / "data"
    path.write_bytes(b"abc")
    old = File.from_path(path)
    path.write_bytes(b"xyz")
    new = replace(File.from_path(path), modified_ns=old.modified_ns + 1)
    path.unlink()
    before = FileCollection(dict.fromkeys(["gone", "a/b", "touched", "same"], old))
    after = FileCollection(
        {
            "added": old,
            "a/b": new,
            "touched": replace(old, modified_ns=123),
            "same": old,
        }
    )
    diff = before.compare(after)
    assert isinstance(diff, CollectionDiff)
    assert diff.before is before and diff.after is after
    assert diff.added == {"added"}
    assert diff.removed == {"gone"}
    assert diff.modified == {"a/b"}
    assert diff.metadata_changed == {"touched"}
    assert diff.unchanged == {"same"}
    assert diff.content_changed and diff.has_changes
    assert after.compare(before).added == diff.removed
    assert isinstance(diff.modified, frozenset)
    with pytest.raises(FrozenInstanceError):
        diff.added = frozenset()


def test_diff_flags():
    file = File(1, 10, Fingerprint("sha256", "a" * 64))
    original = FileCollection({"a": file})
    empty = FileCollection({})
    for collection in (original, empty):
        identical = collection.compare(collection)
        assert not identical.has_changes
        assert not identical.content_changed
    assert empty.compare(original).content_changed
    assert original.compare(empty).content_changed

    touched = original.compare(FileCollection({"a": replace(file, modified_ns=11)}))
    assert touched.has_changes and not touched.content_changed
    changed = replace(file, fingerprint=Fingerprint("sha256", "b" * 64))
    modified = original.compare(FileCollection({"a": changed}))
    assert modified.modified == {"a"}
    assert modified.content_changed and modified.has_changes
