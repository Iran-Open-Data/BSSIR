import hashlib

import pytest

from bssir.storage import (
    ConflictError,
    FileInfo,
    IntegrityError,
    LocalStorage,
    NotFoundError,
    StorageError,
    UnavailableError,
    describe_file,
)

from .helpers import compare, pull, push

MB = 1024 * 1024


def write(folder, files):
    for key, text in files.items():
        path = folder / key
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    return folder


def read(folder):
    """All files, including any temporary file left behind."""
    return {
        path.relative_to(folder).as_posix(): path.read_text()
        for path in folder.rglob("*")
        if path.is_file()
    }


@pytest.fixture
def local(tmp_path):
    folder = tmp_path / "local"
    folder.mkdir()
    return folder


@pytest.fixture
def remote(tmp_path):
    folder = tmp_path / "remote"
    folder.mkdir()
    return folder


@pytest.fixture
def storage(remote):
    return LocalStorage(remote)


class TestFileInfo:
    def test_equal_size_without_common_hash_is_unknown(self):
        assert FileInfo(3, sha256="a").matches(FileInfo(3, md5="b")) is None

    def test_different_size_is_different(self):
        assert FileInfo(3).matches(FileInfo(4)) is False

    def test_hash_decides_when_sizes_are_equal(self):
        assert FileInfo(3, md5="AB").matches(FileInfo(3, md5="ab")) is True
        assert FileInfo(3, md5="aa").matches(FileInfo(3, md5="bb")) is False


    def test_parts_are_compared_only_for_the_same_part_size(self):
        info = FileInfo(9, parts_md5="aa-2", part_size=5)
        assert info.matches(FileInfo(9, parts_md5="aa-2", part_size=5)) is True
        assert info.matches(FileInfo(9, parts_md5="cc-2", part_size=5)) is False
        assert info.matches(FileInfo(9, parts_md5="cc-2", part_size=8)) is None

    @pytest.mark.parametrize("part_size", [3, 7, MB, MB + 1, 5 * MB])
    @pytest.mark.parametrize("size", [1, 21, 2 * MB, 3 * MB + 5])
    def test_hash_of_parts(self, tmp_path, size, part_size):
        if size // part_size > 1000:
            pytest.skip("needlessly slow")
        content = (bytes(range(251)) * (size // 251 + 1))[:size]
        (tmp_path / "a").write_bytes(content)
        parts = [
            hashlib.md5(content[start : start + part_size]).digest()
            for start in range(0, size, part_size)
        ]
        info = describe_file(tmp_path / "a", part_size)
        whole = hashlib.md5(b"".join(parts)).hexdigest()
        assert info.parts_md5 == f"{whole}-{len(parts)}"
        assert info.size == size
        assert info.md5 == hashlib.md5(content).hexdigest()


class TestSingleFiles:
    def test_write_then_read(self, storage, remote):
        storage.write("x/a.txt", b"one")
        assert storage.read("x/a.txt") == b"one"
        assert (storage / "x").read("a.txt") == b"one"
        assert read(remote) == {"x/a.txt": "one"}

    def test_stat(self, storage, remote):
        write(remote, {"a.txt": "one"})
        info = storage.stat("a.txt")
        assert info.size == 3
        assert info.sha256 == hashlib.sha256(b"one").hexdigest()
        assert storage.stat("b.txt") is None

    def test_path(self, storage, remote):
        assert (storage / "x").path("y/a.txt") == remote / "x/y/a.txt"
        with pytest.raises(ValueError, match="Invalid key"):
            storage.path("../a.txt")

    def test_missing_file(self, storage, local):
        with pytest.raises(NotFoundError):
            storage.read("a.txt")
        for action in (push, pull):
            with pytest.raises(NotFoundError):
                action(storage, local, ["a.txt"])
        assert read(local) == {}

    def test_conflict_policies(self, storage, remote):
        write(remote, {"a.txt": "old"})
        with pytest.raises(ConflictError):
            storage.write("a.txt", b"new")
        storage.write("a.txt", b"new", on_conflict="skip")
        assert read(remote) == {"a.txt": "old"}
        storage.write("a.txt", b"new", on_conflict="replace")
        assert read(remote) == {"a.txt": "new"}
        storage.write("a.txt", b"new")

    def test_expected_content(self, storage, local, remote):
        write(local, {"a.txt": "old"})
        write(remote, {"a.txt": "bad"})
        expected = FileInfo(3, sha256=hashlib.sha256(b"new").hexdigest())
        with pytest.raises(IntegrityError):
            storage.read("a.txt", expected=expected)
        data = LocalStorage(local)
        with pytest.raises(IntegrityError):
            data.pull(storage, expected={"a.txt": expected}, on_conflict="replace")
        assert read(local) == {"a.txt": "old"}
        write(remote, {"a.txt": "new", "b.txt": "b"})
        data.pull(storage, expected={"a.txt": expected}, on_conflict="replace")
        assert read(local) == {"a.txt": "new"}

    def test_invalid_policy(self, storage, local, remote):
        write(remote, {"a.txt": "one"})
        with pytest.raises(ValueError, match="on_conflict"):
            storage.write("b.txt", b"", on_conflict="overwrite")
        with pytest.raises(ValueError, match="on_conflict"):
            pull(storage, local, on_conflict="overwrite")
        assert read(local) == {}


TREE = {"x/a.txt": "one", "x/y/b.txt": "two", "z.txt": "three"}


class TestCreate:
    def test_file_appears_when_complete(self, storage, remote):
        write(remote, {"x/a.txt": "old"})
        with (storage / "x").create("a.txt") as path:
            assert path.suffix == ".txt"
            path.write_text("new")
            assert storage.read("x/a.txt") == b"old"
            assert storage.list() == ["x/a.txt"]
        assert read(remote) == {"x/a.txt": "new"}

    def test_folders_are_created(self, storage, remote):
        with storage.create("new/deep/a.txt") as path:
            path.write_text("a")
        assert read(remote) == {"new/deep/a.txt": "a"}

    @pytest.mark.parametrize(
        "error", [ValueError("x"), FileNotFoundError("x"), KeyboardInterrupt()]
    )
    def test_error_keeps_the_old_file(self, storage, remote, error):
        write(remote, {"a": "old"})
        with pytest.raises(type(error)) as caught, storage.create("a") as path:
            path.write_text("half")
            raise error
        assert caught.value is error
        assert read(remote) == {"a": "old"}

    def test_nothing_written(self, storage, remote):
        write(remote, {"a": "old"})
        with pytest.raises(ValueError, match="No file"), storage.create("a"):
            pass
        assert read(remote) == {"a": "old"}

    def test_folder_in_the_way(self, storage, remote):
        write(remote, {"a/b": "b"})
        with pytest.raises(StorageError), storage.create("a") as path:
            path.write_text("a")
        assert read(remote) == {"a/b": "b"}


def test_exists_does_not_read_the_file(storage, remote, monkeypatch):
    write(remote, {"x/a": "a"})
    monkeypatch.setattr("bssir.storage.local.describe_file", None)
    assert storage.exists("x/a")
    assert (storage / "x").exists("a")
    assert not storage.exists("x")  # a folder
    assert not storage.exists("b")
    assert not storage.exists("x/a/b")
    with pytest.raises(ValueError):
        storage.exists("../a")


class TestSameKeyOnBothSides:
    def test_subfolder_moves_both_sides(self, storage, local, remote):
        write(local, TREE)
        data = LocalStorage(local)
        assert (data / "x").push(storage).transferred == ["a.txt", "y/b.txt"]
        assert read(remote) == {"x/a.txt": "one", "x/y/b.txt": "two"}
        assert (data / "x").compare(storage).same == ["a.txt", "y/b.txt"]
        assert data.compare(storage).only_local == ["z.txt"]
        (local / "x" / "a.txt").unlink()
        assert (data / "x").pull(storage).transferred == ["a.txt"]
        assert read(local) == TREE

    def test_remote_can_start_in_a_folder(self, storage, local, remote):
        write(local, TREE)
        (LocalStorage(local) / "x").push(storage / "backup")
        assert sorted(read(remote)) == ["backup/x/a.txt", "backup/x/y/b.txt"]

    def test_everything_is_never_moved_by_mistake(self, storage, local, remote):
        write(local, TREE)
        write(remote, {"other.txt": "1"})
        for action in (LocalStorage(local).push, LocalStorage(local).pull):
            with pytest.raises(ValueError, match="Give keys"):
                action(storage)
        assert (read(local), read(remote)) == (TREE, {"other.txt": "1"})

    def test_wrong_folder_name_is_reported(self, storage, local):
        with pytest.raises(NotFoundError, match="typo"):
            (LocalStorage(local) / "typo").push(storage)


class TestFolders:
    def test_push_and_pull(self, storage, local, remote, tmp_path):
        files = {"a.txt": "one", "x/b.txt": "two"}
        write(local, files)
        assert push(storage, local).transferred == ["a.txt", "x/b.txt"]
        assert read(remote) == files
        pull(storage, tmp_path / "other")
        assert read(tmp_path / "other") == files

    def test_only_selected_keys(self, storage, local, remote):
        write(local, {"a.txt": "one", "b.txt": "two"})
        push(storage, local, keys=["b.txt"])
        assert read(remote) == {"b.txt": "two"}

    def test_repeating_transfers_nothing(self, storage, local):
        write(local, {"a.txt": "one"})
        push(storage, local)
        report = push(storage, local)
        assert (report.transferred, report.unchanged) == ([], ["a.txt"])

    @pytest.mark.parametrize("action", [push, pull])
    def test_conflict_stops_before_any_transfer(self, storage, local, remote, action):
        write(local, {"a.txt": "1", "same_size.txt": "one"})
        write(remote, {"b.txt": "2", "same_size.txt": "two"})
        before = read(local), read(remote)
        with pytest.raises(ConflictError, match="same_size.txt"):
            action(storage, local)
        assert (read(local), read(remote)) == before

    def test_skip_and_replace(self, storage, local, remote):
        write(local, {"a.txt": "new", "b.txt": "b"})
        write(remote, {"a.txt": "old"})
        report = push(storage, local, on_conflict="skip")
        assert (report.transferred, report.skipped) == (["b.txt"], ["a.txt"])
        assert read(remote)["a.txt"] == "old"
        report = push(storage, local, on_conflict="replace")
        assert (report.transferred, report.skipped) == (["a.txt"], [])
        assert read(remote)["a.txt"] == "new"

    def test_dry_run_changes_nothing(self, storage, local, remote):
        write(local, {"a.txt": "one"})
        assert push(storage, local, dry_run=True).transferred == ["a.txt"]
        assert read(remote) == {}

    @pytest.mark.parametrize("action", [push, pull])
    def test_missing_key_stops_before_any_transfer(
        self, storage, local, remote, action
    ):
        write(local, {"a.txt": "one"})
        write(remote, {"b.txt": "two"})
        with pytest.raises(NotFoundError):
            action(storage, local, ["a.txt", "b.txt"])
        with pytest.raises(NotFoundError):
            action(storage, local, ["nowhere.txt"])
        assert (read(local), read(remote)) == ({"a.txt": "one"}, {"b.txt": "two"})

    def test_compare(self, storage, local, remote):
        write(local, {"same": "1", "changed": "1", "mine": "1"})
        write(remote, {"same": "1", "changed": "2", "theirs": "1"})
        result = compare(storage, local)
        assert result.same == ["same"]
        assert result.different == result.conflicts == ["changed"]
        assert result.only_local == ["mine"]
        assert result.only_remote == ["theirs"]

    def test_unprovable_equality_is_a_conflict(self, local, remote):
        class NoHashes(LocalStorage):
            def _stat(self, key):
                info = super()._stat(key)
                return info and FileInfo(info.size)

        write(local, {"a.txt": "one"})
        write(remote, {"a.txt": "two"})
        storage = NoHashes(remote)
        assert compare(storage, local).unknown == ["a.txt"]
        with pytest.raises(ConflictError):
            pull(storage, local)

    def test_interrupted_pull_keeps_old_file_and_can_be_repeated(self, local, remote):
        class Breaking(LocalStorage):
            broken = True

            def _download(self, key, path, report):
                if self.broken and key == "b.txt":
                    path.write_text("par")
                    raise UnavailableError("connection lost")
                super()._download(key, path, report)

        write(local, {"b.txt": "old"})
        write(remote, {"a.txt": "one", "b.txt": "two"})
        storage = Breaking(remote)
        with pytest.raises(UnavailableError):
            pull(storage, local, on_conflict="replace")
        assert read(local)["b.txt"] == "old"
        assert not [key for key in read(local) if key.endswith(".part")]
        storage.broken = False
        pull(storage, local, on_conflict="replace")
        assert read(local) == {"a.txt": "one", "b.txt": "two"}

    def test_damaged_upload_is_reported(self, local, remote):
        class Damaging(LocalStorage):
            def _upload(self, path, key, info, report):
                (self.root / key).write_text("bad")

        write(local, {"a.txt": "one"})
        with pytest.raises(IntegrityError):
            push(Damaging(remote), local)


class TestPrefix:
    def test_folder_view(self, storage, local, remote):
        write(remote, {"x/y/a.txt": "one", "xy/b.txt": "two"})
        assert (storage / "x").list() == ["y/a.txt"]
        assert (storage / "x" / "y").list() == (storage / "x/y").list() == ["a.txt"]
        assert storage.list() == ["x/y/a.txt", "xy/b.txt"]
        pull(storage / "x/y", local)
        assert read(local) == {"a.txt": "one"}

    def test_new_folder_is_empty(self, storage):
        assert (storage / "new").list() == []

    @pytest.mark.parametrize(
        "key", ["", "../a", "x/../../a", "/a", "x//a", "./a", "C:/a", "x\\a"]
    )
    def test_keys_cannot_leave_the_folder(self, storage, local, key):
        with pytest.raises(ValueError, match="Invalid key"):
            storage.stat(key)
        with pytest.raises(ValueError, match="Invalid key"):
            pull(storage, local, keys=[key])


def test_disconnected_disk_is_not_reported_as_missing_files(tmp_path, local):
    storage = LocalStorage(tmp_path / "gone")
    write(local, {"a.txt": "one"})
    for action in (storage.list, lambda: storage.stat("a"), lambda: push(storage, local)):
        with pytest.raises(UnavailableError):
            action()
    assert not (tmp_path / "gone").exists()


def test_disconnected_disk_when_looking_for_or_creating_a_file(tmp_path):
    storage = LocalStorage(tmp_path / "unplugged")
    with pytest.raises(UnavailableError):
        storage.exists("a")
    with pytest.raises(UnavailableError), storage.create("a"):
        pass
    assert list(tmp_path.iterdir()) == []
