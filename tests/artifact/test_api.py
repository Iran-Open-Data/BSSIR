import pytest

from bssir import artifact


def test_inspect(tmp_path):
    path = tmp_path / "input"
    with pytest.raises(FileNotFoundError):
        artifact.inspect(path)
    path.write_bytes(b"abc")
    file = artifact.inspect(str(path))
    tree = artifact.inspect(tmp_path)
    assert isinstance(file, artifact.Artifact)
    assert isinstance(tree, artifact.Artifact)
    assert file == artifact.File.from_path(path)
    assert tree == artifact.FileCollection({"input": file})


def test_repr_summarizes_without_hashing(tmp_path, monkeypatch):
    path = tmp_path / "input"
    path.write_bytes(b"abc")
    file = artifact.inspect(path)
    tree = artifact.inspect(tmp_path)
    monkeypatch.setattr(
        artifact.FileCollection, "fingerprint", property(lambda self: pytest.fail())
    )
    assert "sha256:ba7816bf8f01..." in repr(file)
    assert repr(tree) == "FileCollection(files=1, size=3)"
    assert repr(tree.compare(tree)) == (
        "CollectionDiff(added=0, removed=0, modified=0, metadata_changed=0, unchanged=1)"
    )
