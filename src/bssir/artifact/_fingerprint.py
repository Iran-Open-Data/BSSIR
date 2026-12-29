"""SHA-256 fingerprints for byte streams and file manifests."""

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from os import PathLike
from typing import BinaryIO, Self


@dataclass(frozen=True, slots=True)
class Fingerprint:
    """Content identity independent of location, timestamps and artifact kind."""

    algorithm: str
    value: str

    def __post_init__(self) -> None:
        if self.algorithm != "sha256":
            raise ValueError(f"Unsupported fingerprint algorithm: {self.algorithm!r}")
        if not re.fullmatch(r"[0-9a-f]{64}", self.value):
            raise ValueError("Expected 64 lowercase hexadecimal digits for SHA-256")

    def __str__(self) -> str:
        return f"{self.algorithm}:{self.value}"

    @classmethod
    def parse(cls, text: str) -> Self:
        """Read the compact algorithm:digest representation."""
        algorithm, separator, value = text.partition(":")
        if not separator:
            raise ValueError("Expected a fingerprint in algorithm:digest form")
        return cls(algorithm, value)


def fingerprint_stream(stream: BinaryIO) -> Fingerprint:
    """Read a blocking binary stream from its current position to EOF. Leave it open."""
    digest = hashlib.sha256()
    while True:
        chunk = stream.read(1024 * 1024)
        if chunk is None:
            raise BlockingIOError("Reading the stream would block")
        if chunk == b"":
            return Fingerprint("sha256", digest.hexdigest())
        digest.update(chunk)


def fingerprint_file(path: str | PathLike[str]) -> Fingerprint:
    """Hash the bytes of a file. Its contents must remain stable during the read."""
    with open(path, "rb") as stream:
        return fingerprint_stream(stream)


def _validate_path(path: str) -> None:
    if not isinstance(path, str):
        raise TypeError("Expected a string for the relative file path")
    # Unix filenames decoded with surrogateescape cannot form UTF-8 manifests.
    path.encode("utf-8", errors="strict")
    if (
        "\\" in path
        or "\0" in path
        or re.match(r"^[A-Za-z]:", path)
        or any(part in {"", ".", ".."} for part in path.split("/"))
    ):
        raise ValueError(f"Expected a relative POSIX file path, got {path!r}")


def fingerprint_manifest(files: Mapping[str, Fingerprint]) -> Fingerprint:
    """Hash a manifest of relative paths and fingerprints without reading files.

    Sort by unescaped relative POSIX path. Each UTF-8 line contains the file's
    hex digest, two spaces, the escaped path and LF. Encode %, CR and LF
    as %25, %0D and %0A respectively.
    The caller supplies the artifact kind, since a manifest and a file holding
    those exact bytes have the same fingerprint.
    """
    digest = hashlib.sha256()
    for path, fp in sorted(files.items()):
        _validate_path(path)
        escaped = path.replace("%", "%25").replace("\r", "%0D").replace("\n", "%0A")
        digest.update(f"{fp.value}  {escaped}\n".encode())
    return Fingerprint("sha256", digest.hexdigest())
