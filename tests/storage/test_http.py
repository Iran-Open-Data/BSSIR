"""HttpStorage, tested against a real web server on this computer."""
import hashlib
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit

import pytest
import requests

from bssir.storage import (
    AccessDeniedError,
    ConflictError,
    FileInfo,
    HttpStorage,
    IntegrityError,
    NotFoundError,
    StorageError,
    UnavailableError,
    UnsupportedError,
)

from .helpers import compare, pull, push


class Server(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.files = {}
        self.headers = {}
        self.missing_status = 404
        #: Answered to questions about the first part of a file
        self.part_size = None
        #: Failures used up one by one: a status, or "cut" to end an answer early
        self.failures = []
        self.requests = []

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_port}/bucket"


class Handler(BaseHTTPRequestHandler):
    def answer(self):
        server = self.server
        server.requests.append(self.command)
        content = server.files.get(
            unquote(urlsplit(self.path).path).removeprefix("/bucket/")
        )
        failure = server.failures.pop(0) if server.failures else None
        status = failure if isinstance(failure, int) else 200
        if status == 200 and content is None:
            status = server.missing_status
        self.send_response(status)
        if status == 200:
            headers = {"Content-Length": str(len(content)), **server.headers}
            if "partNumber=" in self.path and server.part_size:
                headers["Content-Length"] = str(server.part_size)
                headers["ETag"] = '"of this part"'  # as Arvan does
            for name, value in headers.items():
                if value is not None:
                    self.send_header(name, value)
        self.end_headers()
        if status == 200 and self.command == "GET":
            self.wfile.write(content[:-1] if failure == "cut" else content)

    do_GET = do_HEAD = answer

    def log_message(self, *args):
        pass


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    server = Server()
    threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def storage(server):
    return HttpStorage(server.url, name="web", retry_delay=0)


def test_pull_and_repeat(server, storage, tmp_path):
    server.files = {"x/a.txt": b"one", "x/نام فایل #1.txt": b"two"}
    keys = ["a.txt", "نام فایل #1.txt"]
    report = pull(storage / "x", tmp_path, keys)
    assert report.transferred == sorted(keys)
    assert (tmp_path / keys[0]).read_bytes() == b"one"
    assert (tmp_path / keys[1]).read_bytes() == b"two"


def test_missing_file(storage, tmp_path):
    assert storage.stat("a.txt") is None
    with pytest.raises(NotFoundError):
        pull(storage, tmp_path, ["a.txt"])


def test_forbidden_is_not_silently_missing(server, storage):
    server.missing_status = 403
    with pytest.raises(AccessDeniedError, match="may not exist"):
        storage.stat("a.txt")
    assert HttpStorage(server.url, forbidden_is_missing=True).stat("a.txt") is None


@pytest.mark.parametrize("status", [429, 500, 503])
def test_server_failure_is_not_missing(server, storage, status):
    server.failures = [status] * 3
    with pytest.raises(UnavailableError, match=f"3 attempts: HTTP {status}"):
        storage.stat("a.txt")
    assert len(server.requests) == 3


def test_temporary_failures_are_repeated(server, storage):
    server.files = {"a.txt": b"one"}
    server.failures = [503, 503, None, 503, "cut"]
    assert storage.read("a.txt") == b"one"
    assert server.requests == ["HEAD"] * 3 + ["GET"] * 3


def test_other_errors_are_not_repeated(server, storage):
    server.failures = [400]
    with pytest.raises(StorageError, match="HTTP 400"):
        storage.stat("a.txt")
    assert len(server.requests) == 1


def test_cut_download_keeps_old_file(server, storage, tmp_path):
    server.files = {"a.txt": b"new"}
    server.failures = [None, "cut", "cut", "cut"]
    path = tmp_path / "a.txt"
    path.write_bytes(b"old!")
    with pytest.raises(UnavailableError):
        pull(storage, tmp_path, ["a.txt"], on_conflict="replace")
    assert [file.name for file in tmp_path.iterdir()] == ["a.txt"]
    assert path.read_bytes() == b"old!"


def test_unreachable_server(server, storage, monkeypatch):
    calls = []

    def fail(error):
        def request(*args, **kwargs):
            calls.append(error)
            raise error

        monkeypatch.setattr(requests.Session, "request", request)

    fail(requests.ConnectionError("offline"))
    with pytest.raises(UnavailableError, match="offline"):
        storage.stat("a.txt")
    assert len(calls) == 3

    calls.clear()
    fail(requests.exceptions.SSLError("bad certificate"))
    with pytest.raises(UnavailableError, match="secure connection"):
        storage.stat("a.txt")
    assert len(calls) == 1


def test_expected_content_is_checked(server, storage, tmp_path):
    server.files = {"a.txt": b"bad"}
    good = FileInfo(3, sha256=hashlib.sha256(b"one").hexdigest())
    with pytest.raises(IntegrityError):
        pull(storage, tmp_path, ["a.txt"], expected={"a.txt": good})
    assert list(tmp_path.iterdir()) == []


class TestHashes:
    md5 = hashlib.md5(b"one").hexdigest()

    @pytest.fixture(autouse=True)
    def file(self, server):
        server.files = {"a.txt": b"one"}

    def test_s3_etag(self, server, storage):
        server.headers = {"ETag": f'"{self.md5}"', "x-amz-request-id": "1"}
        assert storage.stat("a.txt") == FileInfo(3, md5=self.md5)

    def test_s3_etag_of_a_file_sent_in_parts(self, server, storage, tmp_path):
        parts = hashlib.md5(b"on").digest() + hashlib.md5(b"e").digest()
        etag = f"{hashlib.md5(parts).hexdigest()}-2"
        server.headers = {"ETag": f'"{etag}"', "x-amz-request-id": "1"}
        # A server that does not know about parts
        assert storage.stat("a.txt") == FileInfo(3)
        server.part_size = 2
        assert storage.stat("a.txt") == FileInfo(3, parts_md5=etag, part_size=2)
        pull(storage, tmp_path, ["a.txt"])
        assert compare(storage, tmp_path, ["a.txt"]).same == ["a.txt"]
        (tmp_path / "a.txt").write_bytes(b"two")
        assert compare(storage, tmp_path, ["a.txt"]).different == ["a.txt"]

    def test_sha256_stored_with_the_file(self, server, storage):
        server.headers = {"x-amz-meta-sha256": "abc"}
        assert storage.stat("a.txt") == FileInfo(3, sha256="abc")

    @pytest.mark.parametrize(
        "headers",
        [
            {"ETag": f'"{md5}"'},
            {
                "ETag": f'"{md5}"',
                "x-amz-request-id": "1",
                "x-amz-server-side-encryption": "aws:kms",
            },
        ],
        ids=["not s3", "own encryption key"],
    )
    def test_other_etags_are_not_trusted(self, server, storage, headers, tmp_path):
        server.headers = headers
        assert storage.stat("a.txt") == FileInfo(3)
        (tmp_path / "a.txt").write_bytes(b"two")
        assert compare(storage, tmp_path, ["a.txt"]).unknown == ["a.txt"]
        with pytest.raises(ConflictError):
            pull(storage, tmp_path, ["a.txt"])

    def test_size_not_reported(self, server, storage):
        server.headers = {"Content-Length": None}
        with pytest.raises(StorageError, match="size"):
            storage.stat("a.txt")


def test_unsupported_actions(server, storage, tmp_path):
    (tmp_path / "a.txt").write_bytes(b"one")
    for action in (
        storage.list,
        lambda: pull(storage, tmp_path),
        lambda: push(storage, tmp_path, ["a.txt"]),
        lambda: storage.write("a.txt", b"one"),
    ):
        with pytest.raises(UnsupportedError):
            action()
    assert server.requests == []


def test_only_web_addresses():
    with pytest.raises(ValueError, match="web address"):
        HttpStorage("ftp://example.test")
