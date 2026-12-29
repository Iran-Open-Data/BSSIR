import os
import stat
from pathlib import Path
from types import SimpleNamespace

import pytest

from bssir.artifact import File, FileCollection, scan_directory


@pytest.fixture
def tree(tmp_path):
    for key in (
        ".hidden.csv",
        "Food.csv",
        "Other.CSV",
        "Urban/Food.csv",
        "Urban/sub/غذا.csv",
        "Urban/sub/deep/Food.csv",
        "Rural/Food.csv",
        "Rural/Income.csv",
        "Urban2/Food.csv",
    ):
        path = tmp_path / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(key, encoding="utf-8")
    (tmp_path / "empty").mkdir()
    return tmp_path


@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        ("Food.csv", ["Food.csv"]),
        ("*.csv", [".hidden.csv", "Food.csv"]),
        ("*.CSV", ["Other.CSV"]),
        ("[UR]*/Foo?.csv", ["Rural/Food.csv", "Urban/Food.csv", "Urban2/Food.csv"]),
        ("Urban/**/Food.csv", ["Urban/Food.csv", "Urban/sub/deep/Food.csv"]),
        ("**/sub/**/Food.csv", ["Urban/sub/deep/Food.csv"]),
        ("**/غذا.csv", ["Urban/sub/غذا.csv"]),
        ("**/missing", []),
    ],
)
def test_globs_on_disk_and_in_memory(tree, pattern, expected):
    all_files = FileCollection.from_directory(tree)
    assert list(all_files.select(pattern)) == expected
    assert list(scan_directory(tree, include=pattern)) == expected
    assert all_files.select(pattern) == FileCollection.from_directory(
        tree, include=pattern
    )


def test_discovery_and_filtered_reads(tree, monkeypatch):
    reads = []
    original = File.from_path

    def observe(path):
        reads.append(path)
        return original(path)

    monkeypatch.setattr(File, "from_path", observe)
    include = ["**/Food.csv", "Urban/**"]
    exclude = ["Urban/sub/**", "Rural/**"]
    paths = scan_directory(str(tree), include=include, exclude=exclude)
    assert list(paths) == ["Food.csv", "Urban/Food.csv", "Urban2/Food.csv"]
    assert reads == []
    assert all(path == tree / key for key, path in paths.items())
    result = FileCollection.from_directory(
        tree, include=iter(include), exclude=iter(exclude)
    )
    assert reads == list(paths.values())
    full = FileCollection.from_directory(tree)
    assert result == full.select(*include).exclude(*exclude)
    assert full.select("**") == full.exclude() == full
    assert not full.select()
    assert scan_directory(tree, include=[]) == {}


def test_discovery_does_not_open_files(tree, monkeypatch):
    monkeypatch.setattr(Path, "open", lambda *args: pytest.fail("unexpected open"))
    assert len(scan_directory(tree)) == 9


def test_subtree_rebases_existing_files(tree):
    collection = FileCollection.from_directory(tree)
    urban = collection.subtree("Urban")
    assert urban == FileCollection.from_directory(tree / "Urban")
    assert urban["Food.csv"] is collection["Urban/Food.csv"]
    assert urban.subtree("sub") == collection.subtree("Urban/sub")
    for key in ("empty", "Food.csv", "missing", "Urb"):
        with pytest.raises(KeyError):
            collection.subtree(key)


def test_empty_and_invalid_roots(tmp_path):
    assert not FileCollection.from_directory(tmp_path)
    assert scan_directory(tmp_path) == {}
    path = tmp_path / "file"
    with pytest.raises(FileNotFoundError):
        scan_directory(path)
    path.touch()
    with pytest.raises(NotADirectoryError):
        FileCollection.from_directory(path)


@pytest.mark.parametrize("pattern", ["", "/data/*", "../*.csv", "x/./y", "a//b"])
def test_invalid_patterns_on_empty_collections(tmp_path, pattern):
    with pytest.raises(ValueError):
        scan_directory(tmp_path, include=pattern)
    with pytest.raises(ValueError):
        FileCollection({}).exclude(pattern)
    with pytest.raises(ValueError):
        FileCollection({}).subtree(pattern)


def test_link_rejected_even_when_excluded(tree):
    link = tree / "link"
    try:
        link.symlink_to(tree / "Urban", target_is_directory=True)
    except OSError as error:
        pytest.skip(f"Symlinks unavailable: {error}")
    with pytest.raises(ValueError):
        scan_directory(tree, exclude="link/**")
    with pytest.raises(ValueError):
        FileCollection.from_directory(link)


@pytest.mark.skipif(os.name != "nt", reason="Windows junction metadata")
def test_junction_rejected(tree, monkeypatch):
    original = Path.lstat

    def metadata(path):
        if path.name == "Urban":
            return SimpleNamespace(
                st_mode=stat.S_IFDIR, st_reparse_tag=stat.IO_REPARSE_TAG_MOUNT_POINT
            )
        return original(path)

    monkeypatch.setattr(Path, "lstat", metadata)
    with pytest.raises(ValueError, match="junction"):
        scan_directory(tree)


@pytest.mark.skipif(not hasattr(os, "mkfifo"), reason="Requires a FIFO")
def test_special_file(tmp_path):
    os.mkfifo(tmp_path / "pipe")
    with pytest.raises(ValueError):
        scan_directory(tmp_path)


def test_unreadable_directory(tree, monkeypatch):
    original = Path.iterdir

    def listing(path):
        if path.name == "Urban":
            raise PermissionError(path)
        return original(path)

    monkeypatch.setattr(Path, "iterdir", listing)
    with pytest.raises(PermissionError):
        scan_directory(tree)


@pytest.mark.parametrize("changed", ["new.csv", "Food.csv"])
def test_changes_during_scan(tree, monkeypatch, changed):
    original = File.from_path

    def observe(path):
        file = original(path)
        (tree / changed).write_bytes(b"changed during collection")
        return file

    monkeypatch.setattr(File, "from_path", observe)
    with pytest.raises(OSError, match="changed while scanning"):
        FileCollection.from_directory(tree, include=["Food.csv", "new.csv"])
