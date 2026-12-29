"""Situations that once broke a promise of the package, one test for each."""
import logging
import os
import threading
import time
from pathlib import Path

import pytest

from bssir.storage import (
    AccessDeniedError,
    Fallback,
    FileInfo,
    HttpStorage,
    IntegrityError,
    LocalStorage,
    NotFoundError,
    StorageError,
    UnavailableError,
    describe_file,
)

from .test_http import server  # noqa: F401


@pytest.fixture
def local(tmp_path):
    (tmp_path / "local").mkdir()
    return LocalStorage(tmp_path / "local")


@pytest.fixture
def remote(tmp_path):
    (tmp_path / "remote").mkdir()
    return LocalStorage(tmp_path / "remote")


class Reports(LocalStorage):
    """Reports what it is told to about its files."""

    report = staticmethod(lambda info: info)

    def _stat(self, key):
        info = super()._stat(key)
        return info and self.report(info)


# Content that is not what it should be


def test_every_hash_in_common_must_agree():
    good = FileInfo(9, sha256="a", md5="b", parts_md5="c-2", part_size=5)
    assert good.matches(FileInfo(9, sha256="a", md5="B")) is True
    assert good.matches(FileInfo(9, sha256="a", md5="x")) is False
    assert good.matches(FileInfo(9, "a", parts_md5="x-2", part_size=5)) is False


@pytest.mark.parametrize("part_size", [None, 2])
def test_upload_is_checked_by_what_arrived(local, remote, part_size):
    """The storage repeats the SHA-256 it was given, but has other content."""
    local.write("x", b"aaa")

    class Damaging(Reports):
        def _upload(self, path, key, info, report):
            path = self.root / key
            path.write_bytes(b"bbb")
            real = describe_file(path, part_size)
            self.report = lambda _: FileInfo(
                3,
                sha256=info.sha256,
                md5=None if part_size else real.md5,
                parts_md5=real.parts_md5,
                part_size=part_size,
            )

    damaging = Damaging(remote.root)
    with pytest.raises(IntegrityError):
        local.push(damaging, ["x"])
    assert local.compare(damaging, ["x"]).conflicts == ["x"]


def test_file_that_changes_during_an_upload(local, remote):
    """Else the new content would be stored with the SHA-256 of the old one."""
    local.write("x", b"old")

    class Changing(Reports):
        def _upload(self, path, key, info, report):
            path.write_bytes(b"new")
            super()._upload(path, key, info, report)
            self.report = lambda real: FileInfo(3, sha256=info.sha256)

    with pytest.raises(IntegrityError):
        local.push(Changing(remote.root), ["x"])


def test_download_is_checked_by_the_hash_of_parts(local, remote):
    remote.write("good", b"aaaaa")
    good = describe_file(remote.path("good"), 2)
    damaged = Reports(remote.root)
    damaged.report = lambda _: FileInfo(5, parts_md5=good.parts_md5, part_size=2)
    remote.write("x", b"bbbbb")
    with pytest.raises(IntegrityError):
        local.pull(damaged, ["x"])
    assert local.list() == []
    remote.write("x", b"aaaaa", on_conflict="replace")
    local.pull(damaged, ["x"])
    assert local.compare(damaged, ["x"]).same == ["x"]


def test_empty_or_partial_expected_does_not_turn_checks_off(local, remote):
    remote.write("x/a", b"1")
    remote.write("x/b", b"2")
    folder = local / "x"
    assert folder.pull(remote, expected={}).transferred == []
    with pytest.raises(ValueError, match="expected"):
        folder.pull(remote, ["a", "b"], expected={"a": remote.stat("x/a")})
    assert local.list() == []


# Files that exist but cannot be read


def deny(monkeypatch, name, *where):
    """Make reading `name` fail like a file or folder without permission."""

    def wrap(function):
        def denied(path, *args, **kwargs):
            if Path(path).name == name:
                raise PermissionError(13, "Permission denied", str(path))
            return function(path, *args, **kwargs)

        return denied

    for owner, attribute in where:
        monkeypatch.setattr(owner, attribute, wrap(getattr(owner, attribute)))


def test_file_without_permission_is_not_missing(remote, monkeypatch):
    remote.write("a", b"1")
    deny(monkeypatch, "a", (Path, "stat"), (os, "stat"))
    with pytest.raises(AccessDeniedError):
        remote.stat("a")


def test_disk_that_disappears_is_not_a_missing_file(remote, monkeypatch):
    remote.write("a", b"1")
    find = LocalStorage._path

    def disappear(self, key):
        path = find(self, key)
        if self.root.exists():
            self.root.rename(self.root.with_name("gone"))
        return path

    monkeypatch.setattr(LocalStorage, "_path", disappear)
    with pytest.raises(UnavailableError):
        remote.stat("a")


def test_folder_without_permission_is_not_left_out(remote, monkeypatch):
    remote.write("a", b"1")
    remote.write("secret/b", b"1")
    deny(monkeypatch, "secret", (os, "scandir"), (os, "listdir"))
    with pytest.raises(AccessDeniedError):
        remote.list()


def test_locked_file_leads_to_the_next_storage(local, remote, tmp_path, monkeypatch):
    remote.write("a", b"1")
    (tmp_path / "locked").mkdir()
    (tmp_path / "locked" / "a").write_bytes(b"1")
    locked = LocalStorage(tmp_path / "locked")
    real_open = Path.open

    def fail(path, *args, **kwargs):
        if path.parent.name == "locked":
            raise PermissionError("locked")
        return real_open(path, *args, **kwargs)

    monkeypatch.setattr(Path, "open", fail)
    local.pull(Fallback([locked, remote]), ["a"])
    assert local.path("a").read_bytes() == b"1"


# Names


@pytest.mark.parametrize(
    "key", ["a.", "a ", "x /a", "NUL", "x/nul", "aux.txt", "COM1", "a?", "a*b", "a\n"]
)
def test_names_that_windows_changes_are_refused(remote, key):
    with pytest.raises(ValueError, match="Invalid key"):
        remote.stat(key)


def test_keys_that_differ_only_by_case_are_refused(local, remote):
    info = FileInfo(1)
    with pytest.raises(ValueError, match="same file"):
        local.pull(remote, expected={"Food.csv": info, "food.csv": info})


def test_one_string_is_not_a_list_of_keys(local, remote):
    with pytest.raises(TypeError, match="list"):
        local.push(remote, "abc")


def test_wrong_folder_name_in_pull(local, remote):
    with pytest.raises(NotFoundError, match="typo"):
        (local / "typo").pull(remote)


# Web addresses


def test_file_stored_compressed(server, local):  # noqa: F811
    import gzip

    server.files = {"a.gz": gzip.compress(b"one")}
    server.headers = {"Content-Encoding": "gzip"}
    local.pull(HttpStorage(server.url, attempts=1), ["a.gz"])
    assert local.path("a.gz").read_bytes() == server.files["a.gz"]


def test_netrc_is_not_used(server, tmp_path, monkeypatch):  # noqa: F811
    (tmp_path / "netrc").write_text("machine 127.0.0.1 login me password hunter2")
    monkeypatch.setenv("NETRC", str(tmp_path / "netrc"))
    sent = []
    handle = server.RequestHandlerClass.answer

    def answer(handler):
        sent.append(handler.headers.get("Authorization"))
        handle(handler)

    monkeypatch.setattr(server.RequestHandlerClass, "do_HEAD", answer)
    assert HttpStorage(server.url).stat("a") is None
    assert sent == [None]


def test_password_in_an_address_is_refused_and_not_shown():
    with pytest.raises(ValueError, match="password") as caught:
        HttpStorage("https://user:hunter2@example.test")
    assert "hunter2" not in str(caught.value)


# Stopping


def test_first_error_is_raised_without_waiting_for_slow_answers(local, remote):
    release = threading.Event()

    class Slow(LocalStorage):
        def _stat(self, key):
            if key == "b":
                raise UnavailableError("no connection")
            release.wait(10)

    start = time.monotonic()
    try:
        with pytest.raises(UnavailableError):
            local.compare(Slow(remote.root), ["a", "b"])
        assert time.monotonic() - start < 3
    finally:
        release.set()


# S3


@pytest.fixture
def s3_module():
    pytest.importorskip("boto3")
    from bssir.storage import s3

    return s3


def test_s3_download_that_breaks_off(
    server,  # noqa: F811
    local,
    remote,
    s3_module,
    caplog,
):
    server.files = {"a": b"x" * 1000}
    server.failures = [None, *["cut"] * 20]
    storage = s3_module.S3Storage(
        "bucket",
        access_key="a",
        secret_key="b",
        endpoint=server.url.removesuffix("/bucket"),
        region="us-east-1",
        attempts=1,
    )
    server.headers = {"ETag": '"x"', "Last-Modified": "Mon, 01 Jan 2024 00:00:00 GMT"}
    with pytest.raises(UnavailableError):
        storage.read("a")
    server.failures = [None, *["cut"] * 20]
    remote.write("a", b"x" * 1000)
    with caplog.at_level(logging.INFO):
        local.pull(Fallback([storage, remote]), ["a"])
    assert local.path("a").read_bytes() == b"x" * 1000


def test_s3_ignores_settings_of_this_computer(s3_module, monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://elsewhere.test")
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "http://elsewhere.test")
    monkeypatch.setenv("AWS_PROFILE", "no-such-profile")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "eu-west-1")
    storage = s3_module.S3Storage("bucket", access_key="a", secret_key="b")
    assert "amazonaws.com" in storage._client.meta.endpoint_url
    assert storage._client.meta.region_name != "eu-west-1"


def test_error_on_the_own_disk_is_not_blamed_on_a_storage(local, remote, monkeypatch):
    """Else Fallback would try the others, which cannot help."""
    remote.write("a", b"1")

    def full(*args):
        raise OSError(28, "No space left on device")

    monkeypatch.setattr(Path, "replace", full)
    with pytest.raises(OSError, match="No space") as caught:
        local.pull(Fallback([remote, remote]), ["a"])
    assert not isinstance(caught.value, StorageError)
    monkeypatch.undo()
    assert local.list() == []
