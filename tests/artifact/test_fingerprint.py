import hashlib
from dataclasses import FrozenInstanceError
from io import BytesIO

import pytest

from bssir.artifact import (
    Fingerprint,
    fingerprint_file,
    fingerprint_manifest,
    fingerprint_stream,
)

ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"


def test_compact_fingerprint():
    fp = Fingerprint("sha256", ABC)
    assert str(fp) == f"sha256:{ABC}"
    assert Fingerprint.parse(str(fp)) == fp
    assert len({fp, Fingerprint.parse(str(fp))}) == 1
    with pytest.raises(FrozenInstanceError):
        fp.value = "0" * 64


@pytest.mark.parametrize(
    "text",
    [
        ABC,
        f"md5:{ABC}",
        f"sha256:{ABC.upper()}",
        f"sha256:{ABC}\n",
        f"sha256:{ABC[:-1]}",
        f"sha256:{ABC[1:]}g",
        f"sha256:sha256:{ABC}",
    ],
)
def test_invalid_fingerprint(text):
    with pytest.raises(ValueError):
        Fingerprint.parse(text)


def test_stream_starts_at_current_position():
    stream = BytesIO(b"prefixabc")
    stream.seek(6)
    assert fingerprint_stream(stream) == Fingerprint("sha256", ABC)
    assert stream.read() == b""


def test_incomplete_stream_is_not_hashed_as_empty():
    class Blocked(BytesIO):
        def read(self, size):
            return None

    with pytest.raises(BlockingIOError):
        fingerprint_stream(Blocked())


@pytest.mark.parametrize(
    "data", [b"", b"abc", bytes(range(256)) * 8193], ids=["empty", "abc", "multi_chunk"]
)
def test_file_and_stream_match(tmp_path, data):
    path = tmp_path / "داده.bin"
    path.write_bytes(data)
    expected = Fingerprint("sha256", hashlib.sha256(data).hexdigest())
    assert fingerprint_file(path) == fingerprint_stream(BytesIO(data)) == expected
    assert fingerprint_file(str(path.rename(tmp_path / "other.bin"))) == expected


def test_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        fingerprint_file(tmp_path / "missing")


def test_manifest_encoding_and_order():
    a = Fingerprint("sha256", "a" * 64)
    z = Fingerprint("sha256", "1" * 64)
    files = {"z.txt": z, "sub/café%\r\n.txt": a}
    manifest = "a" * 64 + "  sub/café%25%0D%0A.txt\n" + "1" * 64 + "  z.txt\n"
    expected = fingerprint_stream(BytesIO(manifest.encode("utf-8")))
    assert fingerprint_manifest(files) == expected
    assert fingerprint_manifest(dict(reversed(list(files.items())))) == expected
    assert fingerprint_manifest({"a": a}) != fingerprint_manifest({"b": a})
    assert fingerprint_manifest({"a": a}) != fingerprint_manifest({"a": z})
    assert fingerprint_manifest({}) == fingerprint_stream(BytesIO())


@pytest.mark.parametrize(
    "path",
    ["", ".", "..", "/a", "a/../b", "a/./b", "a//b", "a/", "a\\b", "C:/a", "a\0"],
)
def test_invalid_manifest_paths(path):
    with pytest.raises(ValueError):
        fingerprint_manifest({path: Fingerprint("sha256", ABC)})
