"""S3Storage, tested against a simulated S3 server on this computer."""
import hashlib

import pytest

pytest.importorskip("boto3")
moto_server = pytest.importorskip("moto.server")

from boto3.s3.transfer import TransferConfig
from botocore.awsrequest import AWSResponse
from botocore.exceptions import EndpointConnectionError

from bssir.storage import (
    AccessDeniedError,
    ConflictError,
    FileInfo,
    HttpStorage,
    NotFoundError,
    S3Storage,
    StorageError,
    UnavailableError,
)

from .helpers import compare, pull, push

MB = 1024 * 1024
KEYS = {"access_key": "key", "secret_key": "very-secret"}


@pytest.fixture(scope="module")
def endpoint():
    server = moto_server.ThreadedMotoServer(ip_address="127.0.0.1", port=0)
    server.start()
    host, port = server.get_host_and_port()
    yield f"http://{host}:{port}"
    server.stop()


@pytest.fixture(scope="module")
def admin(endpoint):
    return S3Storage("any", endpoint=endpoint, region="us-east-1", **KEYS)._client


@pytest.fixture
def connect(endpoint, admin, monkeypatch, request):
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    bucket = "bucket-" + hashlib.md5(request.node.name.encode()).hexdigest()

    def connect(bucket=bucket, **options):
        options = {"endpoint": endpoint, "region": "us-east-1", **KEYS, **options}
        return S3Storage(bucket, attempts=1, **options)

    admin.create_bucket(Bucket=bucket)
    return connect


@pytest.fixture
def storage(connect):
    return connect()


def fail(storage, status=None, code="", error=None):
    """Make every request of this storage fail without reaching the server."""

    def answer(request, **kwargs):
        if error is not None:
            raise error
        body = f"<Error><Code>{code}</Code></Error>".encode()

        class Raw:
            def stream(self, *args, **kwargs):
                yield body

        return AWSResponse(request.url, status, {}, Raw())

    storage._client.meta.events.register("before-send.s3", answer)


def test_push_list_and_pull(storage, tmp_path):
    source = tmp_path / "source"
    (source / "x").mkdir(parents=True)
    (source / "a.txt").write_bytes(b"one")
    (source / "x" / "نام فایل #1.txt").write_bytes(b"two")
    folder = storage / "HBSIR"
    keys = ["a.txt", "x/نام فایل #1.txt"]

    assert push(folder, source).transferred == keys
    assert folder.list() == keys
    assert storage.list() == [f"HBSIR/{key}" for key in keys]
    assert push(folder, source).unchanged == keys

    pull(folder, tmp_path / "copy")
    assert (tmp_path / "copy" / keys[1]).read_bytes() == b"two"
    assert compare(folder, tmp_path / "copy").same == keys


def test_stat(storage):
    storage.write("a.txt", b"one")
    assert storage.stat("a.txt") == FileInfo(
        3,
        sha256=hashlib.sha256(b"one").hexdigest(),
        md5=hashlib.md5(b"one").hexdigest(),
    )
    assert storage.stat("b.txt") is None
    with pytest.raises(NotFoundError):
        storage.read("b.txt")


def test_conflict(storage, tmp_path):
    path = tmp_path / "a.txt"
    path.write_bytes(b"one")
    storage.write("a.txt", b"one")
    path.write_bytes(b"two")
    with pytest.raises(ConflictError):
        push(storage, tmp_path)
    push(storage, tmp_path, on_conflict="replace")
    assert storage.stat("a.txt").sha256 == hashlib.sha256(b"two").hexdigest()


def test_large_file_sent_in_parts_is_still_comparable(storage, tmp_path):
    content = b"0123456789abcdef" * (9 * 1024 * 1024 // 16)
    (tmp_path / "large.bin").write_bytes(content)
    push(storage, tmp_path)
    info = storage.stat("large.bin")
    assert info.md5 is None
    assert info.part_size == 8 * MB
    assert info.sha256 == hashlib.sha256(content).hexdigest()
    assert compare(storage, tmp_path).same == ["large.bin"]


def upload_like_another_program(storage, path, key, part_size):
    storage._client.upload_file(
        str(path),
        storage.bucket,
        key,
        Config=TransferConfig(multipart_chunksize=int(part_size * MB)),
    )


@pytest.mark.parametrize(
    ("size", "part_size"),
    [(8 * MB - 1, 8), (8 * MB, 8), (8 * MB + 1, 8), (16 * MB, 8), (17 * MB, 8.5)],
)
def test_file_sent_in_parts_by_another_program(storage, tmp_path, size, part_size):
    path = tmp_path / "large.bin"
    path.write_bytes(b"0" * size)
    upload_like_another_program(storage, path, "large.bin", part_size)
    assert storage.stat("large.bin").sha256 is None
    assert compare(storage, tmp_path).same == ["large.bin"]
    path.write_bytes(b"0" * (size - 1) + b"1")
    assert compare(storage, tmp_path).different == ["large.bin"]


def test_more_files_than_one_page_and_folder_markers(storage):
    for number in range(5):
        storage._client.put_object(Bucket=storage.bucket, Key=f"x/{number}", Body=b"")
    storage._client.put_object(Bucket=storage.bucket, Key="x/", Body=b"")
    storage._client.meta.events.register(
        "provide-client-params.s3.ListObjectsV2",
        lambda params, **kwargs: {**params, "MaxKeys": 2},
    )
    assert (storage / "x").list() == ["0", "1", "2", "3", "4"]


def test_only_public_files_can_be_read_without_keys(connect, endpoint):
    connect(public=True).write("public.txt", b"one")
    connect(public=False).write("private.txt", b"one")

    def readers(key):
        storage = connect()
        grants = storage._client.get_object_acl(Bucket=storage.bucket, Key=key)
        return [grant["Grantee"].get("URI", "") for grant in grants["Grants"]]

    assert any("AllUsers" in uri for uri in readers("public.txt"))
    assert not any("AllUsers" in uri for uri in readers("private.txt"))
    web = HttpStorage(f"{endpoint}/{connect().bucket}", attempts=1)
    assert web.stat("public.txt").sha256 == hashlib.sha256(b"one").hexdigest()


def test_missing_bucket_is_not_a_missing_file(connect, tmp_path):
    storage = connect(bucket="no-such-bucket")
    (tmp_path / "a.txt").write_bytes(b"one")
    for action in (
        storage.list,
        lambda: storage.stat("a.txt"),
        lambda: push(storage, tmp_path),
        lambda: storage._upload(tmp_path / "a.txt", "a.txt", FileInfo(3, "abc"), print),
    ):
        with pytest.raises(UnavailableError, match="no-such-bucket"):
            action()


@pytest.mark.parametrize(
    ("status", "code", "expected"),
    [
        (403, "AccessDenied", AccessDeniedError),
        (403, "InvalidAccessKeyId", AccessDeniedError),
        (503, "SlowDown", UnavailableError),
        (500, "InternalError", UnavailableError),
        (400, "InvalidRequest", StorageError),
    ],
)
def test_server_errors(storage, tmp_path, status, code, expected):
    fail(storage, status, code)
    (tmp_path / "a.txt").write_bytes(b"one")
    for action in (
        storage.list,
        lambda: storage.stat("a.txt"),
        lambda: storage._download("a.txt", tmp_path / "b.txt", print),
        lambda: storage._upload(tmp_path / "a.txt", "a.txt", FileInfo(3, "abc"), print),
    ):
        with pytest.raises(expected) as caught:
            action()
        assert caught.type is expected


def test_no_connection(storage):
    fail(storage, error=EndpointConnectionError(endpoint_url="http://x"))
    with pytest.raises(UnavailableError):
        storage.stat("a.txt")


def test_keys_are_required_and_not_shown(connect):
    assert "very-secret" not in repr(connect())
    with pytest.raises(ValueError, match="required"):
        connect(secret_key="")
