"""Descriptions of files, and helpers for files on this computer."""
from __future__ import annotations

import hashlib
import os
import re
from collections.abc import Callable, Generator, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

_CHUNK_SIZE = 1024 * 1024
_MD5 = re.compile(r"[0-9a-fA-F]{32}")
_PARTS_MD5 = re.compile(r"[0-9a-fA-F]{32}-([0-9]+)")
_TEMPORARY_NAME = re.compile(r"\.[0-9a-f]{32}\.part(\..*)?")
# Windows cannot store these names, or stores them under another one
_FORBIDDEN = re.compile(r'[\\:<>"|?*\x00-\x1f]')
_RESERVED = re.compile(r"(con|prn|aux|nul|com[0-9]|lpt[0-9])(\..*)?", re.IGNORECASE)


@dataclass(frozen=True)
class FileInfo:
    """What is known about the content of a file.

    A hash is None when the storage does not report it.
    """

    size: int
    sha256: str | None = None
    md5: str | None = None
    #: MD5 of the MD5s of all parts, which S3 reports for a file sent in parts of
    #: `part_size` bytes. It can only be compared for the same part size.
    parts_md5: str | None = None
    part_size: int | None = None

    def matches(self, other: FileInfo) -> bool | None:
        """Tell whether both describe the same content.

        Returns None when the sizes are equal but there is no hash in common,
        because equal sizes alone do not prove equal content. Every hash in
        common must agree: a storage repeats the SHA-256 it was once given, even
        if other content arrived.
        """
        if self.size != other.size:
            return False
        names = ["sha256", "md5"]
        if self.part_size == other.part_size:
            names.append("parts_md5")
        pairs = [(getattr(self, name), getattr(other, name)) for name in names]
        common = [pair for pair in pairs if None not in pair]
        if not common:
            return None
        return all(mine.lower() == theirs.lower() for mine, theirs in common)


def describe_file(path: str | Path, part_size: int | None = None) -> FileInfo:
    """Read a local file and return its size and hashes.

    Give `part_size` to also calculate `parts_md5`.
    """
    sha256 = hashlib.sha256()
    md5 = hashlib.md5(usedforsecurity=False)
    parts = []
    size = 0
    with Path(path).open("rb") as file:
        while chunk := file.read(_CHUNK_SIZE):
            sha256.update(chunk)
            md5.update(chunk)
            while chunk and part_size:
                if size % part_size == 0:
                    parts.append(hashlib.md5(usedforsecurity=False))
                piece = chunk[: part_size - size % part_size]
                parts[-1].update(piece)
                size += len(piece)
                chunk = chunk[len(piece) :]
            size += len(chunk)
    parts_md5 = None
    if part_size:
        digests = b"".join(part.digest() for part in parts)
        whole = hashlib.md5(digests, usedforsecurity=False)
        parts_md5 = f"{whole.hexdigest()}-{len(parts)}"
    return FileInfo(size, sha256.hexdigest(), md5.hexdigest(), parts_md5, part_size)


def compare_file(path: Path, info: FileInfo) -> bool | None:
    """Tell whether a local file has the described content, None if unknown."""
    return describe_file(path, info.part_size).matches(info)


def write_chunks(
    chunks: Iterable[bytes], path: Path, report: Callable[[int], None]
) -> int:
    """Write a file, calling `report` with its size so far. Return the size."""
    size = 0
    with path.open("wb") as file:
        for chunk in chunks:
            file.write(chunk)
            size += len(chunk)
            report(size)
    return size


def read_chunks(path: Path) -> Iterator[bytes]:
    """Yield the content of a file in parts."""
    with path.open("rb") as file:
        while chunk := file.read(_CHUNK_SIZE):
            yield chunk


def info_from_s3(
    size: int,
    etag: str,
    get_part_size: Callable[[], int],
    *,
    sha256: str | None = None,
    encryption: str | None = None,
    customer_key: bool = False,
) -> FileInfo:
    """Describe a file from what S3 reports about it.

    The ETag is the MD5 of the file, or of the MD5s of its parts. It is neither
    for files encrypted with anything but the default key of the service.
    """
    etag = etag.strip('"')
    if customer_key or encryption not in (None, "AES256"):
        return FileInfo(size, sha256)
    if _MD5.fullmatch(etag):
        return FileInfo(size, sha256, md5=etag)
    if parts := _PARTS_MD5.fullmatch(etag):
        part_size = get_part_size()
        # Some services ignore the question, and give the size of the file. The
        # ETag of the answer is no help: it can be that of the file or of the part.
        if part_size and -(-size // part_size) == int(parts[1]):
            return FileInfo(size, sha256, parts_md5=etag, part_size=part_size)
    return FileInfo(size, sha256)


def check_key(key: str) -> str:
    """Return the key if it is a plain relative path, else raise ValueError.

    Keys may come from a downloaded list, and they are joined to local folders.
    Refusing "..", drive letters and the like keeps files inside the folder.
    Names that Windows cannot store are refused everywhere, because a key must
    mean the same file on every computer.
    """
    if _FORBIDDEN.search(key) or any(
        part == "" or part[-1] in ". " or _RESERVED.fullmatch(part)
        for part in key.split("/")
    ):
        raise ValueError(f"Invalid key: {key!r}")
    return key


def list_files(folder: str | Path) -> Iterator[str]:
    """Yield the keys of all files in a local folder and its subfolders.

    Temporary files left by an interrupted `replace_when_done` are left out. A
    folder that cannot be read raises an `OSError`.
    """

    def fail(error: OSError) -> None:
        raise error

    keys = []
    for parent, _, names in os.walk(folder, onerror=fail):
        for name in names:
            path = Path(parent, name)
            if path.is_file() and not _TEMPORARY_NAME.fullmatch(name):
                keys.append(path.relative_to(folder).as_posix())
    yield from sorted(keys)


@contextmanager
def replace_when_done(path: str | Path) -> Generator[Path]:
    """Write a file so that nobody ever sees it half-written.

    Yields a temporary path in the same folder, which is created if needed. It
    takes the place of `path` at the end, or is removed if an error occurs.

        with replace_when_done("manifest.json") as temporary:
            temporary.write_text(content, encoding="utf-8")
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Some programs choose the format by the extension
    temporary = path.with_name(f".{uuid4().hex}.part{path.suffix}")
    try:
        yield temporary
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)
