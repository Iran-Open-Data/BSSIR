import json
import os
from pathlib import Path

import pytest

from bssir import artifact
from bssir.artifact import File, FileCollection, Fingerprint

FILE = File(42, 123456789, Fingerprint("sha256", "a" * 64))
COLLECTION = FileCollection({"شهر/غذا.csv": FILE, "a": FILE})


@pytest.mark.parametrize(
    ("ns", "stamp"),
    [
        (-62135596800000000000, "0001-01-01T00:00:00.000000000Z"),
        (253402300799999999999, "9999-12-31T23:59:59.999999999Z"),
        (-1_000_000_001, "1969-12-31T23:59:58.999999999Z"),
        (-1, "1969-12-31T23:59:59.999999999Z"),
        (0, "1970-01-01T00:00:00.000000000Z"),
        (1, "1970-01-01T00:00:00.000000001Z"),
        (1798542273133529600, "2026-12-29T11:04:33.133529600Z"),
    ],
)
def test_exact_utc_timestamp(ns, stamp):
    file = File(42, ns, FILE.fingerprint)
    data = {"size": 42, "modified_at": stamp, "fingerprint": str(FILE.fingerprint)}
    assert file.to_dict() == data
    assert File.from_dict(data) == file
    assert json.loads(artifact.dumps(file)) == {"version": 1, "type": "file", **data}


@pytest.mark.parametrize("ns", [-62135596800000000001, 253402300800000000000])
def test_timestamp_outside_calendar_rejected_at_construction(ns):
    with pytest.raises(ValueError, match="modified_ns"):
        File(0, ns, FILE.fingerprint)


@pytest.mark.parametrize("time", ["24:00:00", "25:00:00", "00:60:00", "23:59:60"])
def test_invalid_clock_fields(time):
    data = json.loads(artifact.dumps(FILE))
    data["modified_at"] = f"2024-02-29T{time}.500000000Z"
    with pytest.raises(ValueError):
        artifact.loads(json.dumps(data))


def test_embedded_collection_and_stable_order():
    data = COLLECTION.to_dict()
    assert data == {
        "fingerprint": str(COLLECTION.fingerprint),
        "files": {key: FILE.to_dict() for key in COLLECTION},
    }
    assert FileCollection.from_dict(data) == COLLECTION
    text = artifact.dumps(COLLECTION)
    assert json.loads(text) == {"version": 1, "type": "collection", **data}
    assert "شهر/غذا.csv" in text
    assert text == artifact.dumps(
        FileCollection(dict(reversed(list(COLLECTION.items()))))
    )


@pytest.mark.parametrize("item", [FILE, COLLECTION, FileCollection({})])
def test_json_and_disk_round_trip(tmp_path, item):
    path = tmp_path / "nested" / "مشاهده.json"
    artifact.save(item, str(path))
    assert path.read_bytes() == artifact.dumps(item).encode()
    assert artifact.load(path) == item
    assert artifact.loads(artifact.dumps(item)) == item
    artifact.save(FILE, path)
    assert artifact.load(str(path)) == FILE
    assert list(path.parent.iterdir()) == [path]


def test_load_after_source_removal(tmp_path):
    source = tmp_path / "source"
    source.write_bytes(b"abc")
    observed = FileCollection.from_directory(tmp_path)
    artifact.save(observed, tmp_path / "record.json")
    source.unlink()
    assert artifact.load(tmp_path / "record.json") == observed


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("version", True),
        ("version", 1.0),
        ("version", 2),
        ("type", "unknown"),
        ("extra", None),
        ("size", True),
        ("size", -1),
        ("size", 1.2),
        ("fingerprint", None),
        ("fingerprint", "sha256:abc"),
        ("modified_at", 0),
        ("modified_at", "2026-02-30T00:00:00.000000000Z"),
        ("modified_at", "2026-01-01T00:00:00.000000Z"),
        ("modified_at", "2026-01-01T00:00:00.000000000+00:00"),
    ],
)
def test_invalid_document_fields(key, value):
    data = json.loads(artifact.dumps(FILE))
    data[key] = value
    with pytest.raises(ValueError):
        artifact.loads(json.dumps(data))


def test_required_fields_and_document_shape():
    for item in (FILE, COLLECTION):
        data = json.loads(artifact.dumps(item))
        for key in data:
            incomplete = data.copy()
            del incomplete[key]
            with pytest.raises(ValueError):
                artifact.loads(json.dumps(incomplete))
    with pytest.raises(ValueError):
        artifact.loads("[]")
    with pytest.raises(TypeError):
        artifact.dumps(FILE.fingerprint)


def test_nested_duplicate_keys():
    text = artifact.dumps(COLLECTION).replace('"size": 42', '"size": 0, "size": 42')
    with pytest.raises(ValueError, match="Duplicate"):
        artifact.loads(text)


def test_changed_member_digest_rejected():
    data = COLLECTION.to_dict()
    data["files"]["a"]["fingerprint"] = "sha256:" + "f" * 64
    with pytest.raises(ValueError, match="manifest"):
        FileCollection.from_dict(data)


@pytest.mark.parametrize("files", [[], {"a": None}, {"a": {}}])
def test_invalid_embedded_files(files):
    data = COLLECTION.to_dict()
    data["files"] = files
    with pytest.raises(ValueError):
        FileCollection.from_dict(data)


@pytest.mark.parametrize("key", ["../invalid", "a/child"])
def test_invalid_member_paths(key):
    data = COLLECTION.to_dict()
    data["files"][key] = FILE.to_dict()
    with pytest.raises(ValueError, match="relative POSIX|both a file"):
        FileCollection.from_dict(data)


def test_failed_replacement_preserves_previous_document(tmp_path, monkeypatch):
    path = tmp_path / "record.json"
    artifact.save(FILE, path)

    def fail(source, destination):
        assert Path(source).parent == path.parent
        assert artifact.load(source) == COLLECTION
        raise PermissionError(destination)

    monkeypatch.setattr(os, "replace", fail)
    with pytest.raises(PermissionError):
        artifact.save(COLLECTION, path)
    assert artifact.load(path) == FILE
    assert list(tmp_path.iterdir()) == [path]
