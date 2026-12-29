from dataclasses import replace

import pytest

from bssir.artifact import File, FileCollection, Fingerprint, fingerprint_manifest

FILE = File(3, 10, Fingerprint("sha256", "a" * 64))


@pytest.mark.parametrize("key", ["sub/a:b", "outer/sub/C:/file", "sub/d:"])
def test_nested_drive_prefixes_are_invalid(key):
    with pytest.raises(ValueError):
        FileCollection({key: FILE})
    with pytest.raises(ValueError):
        fingerprint_manifest({key: FILE.fingerprint})


def test_rebasing_preserves_other_colons():
    tree = FileCollection({"sub/data:2026": FILE})
    assert tree.subtree("sub") == FileCollection({"data:2026": FILE})


def test_manifest_rejects_file_as_parent():
    with pytest.raises(ValueError, match="both a file and a directory"):
        fingerprint_manifest({"a/b/c": FILE.fingerprint, "a": FILE.fingerprint})


def test_derived_values_belong_to_one_observation():
    collection = FileCollection({"one/a": FILE, "two/b": FILE})
    assert collection.fingerprint is collection.fingerprint
    selected = collection.subtree("one")
    assert selected.fingerprint != collection.fingerprint
    assert selected.directory_count == 0
    assert selected.size == FILE.size
    assert collection.size == 2 * FILE.size
    with pytest.raises(TypeError):
        hash(collection)


def test_logical_paths_preserve_case_and_unicode_without_host_rules():
    keys = ["A", "a", "CON.txt", "e\u0301", "é", "غذا"]
    collection = FileCollection(dict.fromkeys(keys, FILE))
    assert list(collection) == sorted(keys)
    assert FileCollection.from_dict(collection.to_dict()) == collection
    with pytest.raises(ValueError):
        FileCollection({"\udcff": FILE})


def test_collection_is_a_sorted_read_only_mapping():
    files = {"z": FILE, "a/b/c": FILE, "a/b/d": FILE, "a/x": FILE}
    collection = FileCollection(files)
    files.clear()
    assert list(collection) == ["a/b/c", "a/b/d", "a/x", "z"]
    assert len(collection) == 4
    assert collection.size == 12
    assert collection.directory_count == 2
    assert collection["z"] is FILE
    assert collection.get("missing") is None
    with pytest.raises(KeyError):
        collection["missing"]
    with pytest.raises(TypeError):
        collection["z"] = FILE
    with pytest.raises(AttributeError):
        collection._files = {}


def test_empty_collection():
    collection = FileCollection({})
    assert not collection
    assert collection.size == collection.directory_count == 0
    assert collection.fingerprint == fingerprint_manifest({})
    assert collection.same_content_as(FileCollection.from_paths({}))


def test_logical_paths_survive_removal_of_physical_files(tmp_path):
    path = tmp_path / "original.csv"
    path.write_bytes(b"abc")
    other = tmp_path / "other.csv"
    other.write_bytes(b"xyz")
    collection = FileCollection.from_paths({"urban/غذا": path, "rural": str(other)})
    first, second = File.from_path(path), File.from_path(other)
    path.unlink()
    other.unlink()
    expected = FileCollection({"rural": second, "urban/غذا": first})
    assert collection == expected
    assert collection.same_content_as(expected)
    assert collection.fingerprint == fingerprint_manifest(
        {"urban/غذا": first.fingerprint, "rural": second.fingerprint}
    )


def test_comparison_ignores_only_timestamps():
    original = FileCollection({"a": FILE})
    touched = FileCollection({"a": replace(FILE, modified_ns=11)})
    assert touched != original
    assert touched.same_content_as(original)
    assert touched.fingerprint == original.fingerprint
    changed = replace(FILE, fingerprint=Fingerprint("sha256", "b" * 64))
    for files in ({"b": FILE}, {"a": changed}, {"a": FILE, "b": FILE}, {}):
        other = FileCollection(files)
        assert not original.same_content_as(other)
        assert original.fingerprint != other.fingerprint


@pytest.mark.parametrize("key", ["", "/a", ".", "../a", "a//b", "a\\b", "C:/a", "a/"])
def test_invalid_path(key):
    with pytest.raises(ValueError):
        FileCollection({key: FILE})


def test_invalid_mapping_entries():
    with pytest.raises(TypeError):
        FileCollection({1: FILE})
    with pytest.raises(TypeError):
        FileCollection({"a": FILE.fingerprint})
    with pytest.raises(ValueError):
        FileCollection({"a/b/c": FILE, "a": FILE})


def test_paths_validated_before_opening_files(tmp_path):
    missing = tmp_path / "missing"
    with pytest.raises(ValueError):
        FileCollection.from_paths({"a": missing, "a/b": missing})
    with pytest.raises(FileNotFoundError):
        FileCollection.from_paths({"a": missing})
