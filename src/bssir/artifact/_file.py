"""Immutable observations of local files."""

import os
import re
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Self

from ._fingerprint import Fingerprint, fingerprint_stream

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_MIN_NS = -62_135_596_800_000_000_000  # 0001-01-01T00:00:00Z
_MAX_NS = 253_402_300_799_999_999_999  # Last nanosecond of 9999
_TIMESTAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T(?:[01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9])"
    r"\.([0-9]{9})Z"
)


def _parse_time(value: object) -> int:
    match = _TIMESTAMP.fullmatch(value) if isinstance(value, str) else None
    if not match:
        raise ValueError(
            "Expected modified_at in YYYY-MM-DDTHH:MM:SS.nnnnnnnnnZ format"
        )
    seconds, fraction = match.groups()
    delta = datetime.fromisoformat(seconds).replace(tzinfo=UTC) - _EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000_000 + int(fraction)


def _regular_file_stat(path: Path) -> os.stat_result:
    info = path.lstat()
    if stat.S_ISDIR(info.st_mode):
        raise IsADirectoryError(path)
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"Expected a regular file: {path}")
    return info


@dataclass(frozen=True, slots=True)
class File:
    """A regular file's size in bytes, modification time and content identity."""

    size: int
    modified_ns: int
    fingerprint: Fingerprint

    def __post_init__(self) -> None:
        if type(self.size) is not int or type(self.modified_ns) is not int:
            raise TypeError("size and modified_ns must be integers")
        if self.size < 0:
            raise ValueError("size cannot be negative")
        if not _MIN_NS <= self.modified_ns <= _MAX_NS:
            raise ValueError("modified_ns must fall within UTC years 0001 through 9999")
        if not isinstance(self.fingerprint, Fingerprint):
            raise TypeError("fingerprint must be a Fingerprint")

    def __repr__(self) -> str:
        return (
            f"File(size={self.size}, modified_ns={self.modified_ns}, "
            f"fingerprint='{self.fingerprint.algorithm}:{self.fingerprint.value[:12]}...')"
        )

    @property
    def modified_at(self) -> datetime:
        """UTC modification time truncated to microsecond precision."""
        return _EPOCH + timedelta(microseconds=self.modified_ns // 1000)

    def to_dict(self) -> dict[str, object]:
        """Return an embedded observation with an exact UTC nanosecond timestamp."""
        seconds = self.modified_at.replace(tzinfo=None).isoformat(timespec="seconds")
        return {
            "size": self.size,
            "modified_at": f"{seconds}.{self.modified_ns % 1_000_000_000:09d}Z",
            "fingerprint": str(self.fingerprint),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> Self:
        """Validate an embedded observation without accessing its source file."""
        if not isinstance(data, Mapping) or data.keys() != {
            "size",
            "modified_at",
            "fingerprint",
        }:
            raise ValueError("Expected exactly size, modified_at and fingerprint")
        size, fingerprint = data["size"], data["fingerprint"]
        if type(size) is not int or not isinstance(fingerprint, str):
            raise ValueError("Expected an integer size and a string fingerprint")
        return cls(
            size, _parse_time(data["modified_at"]), Fingerprint.parse(fingerprint)
        )

    @classmethod
    def from_path(cls, path: str | os.PathLike[str]) -> Self:
        """Read a regular file once, rejecting symlinks and detectable changes.

        Keep the file stable while reading. Changes that preserve size and
        modification time can go undetected.
        """
        path = Path(path)
        before = _regular_file_stat(path)

        with path.open("rb") as stream:
            fingerprint = fingerprint_stream(stream)
            after = os.fstat(stream.fileno())
            current = path.lstat()

        for observed in (after, current):
            if (
                not os.path.samestat(before, observed)
                or before.st_size != observed.st_size
                or before.st_mtime_ns != observed.st_mtime_ns
            ):
                raise OSError(f"File changed while reading: {path}")
        return cls(after.st_size, after.st_mtime_ns, fingerprint)

    def same_content_as(self, other: object) -> bool:
        """Compare size and fingerprint, ignoring modification time."""
        return (
            isinstance(other, File)
            and self.size == other.size
            and self.fingerprint == other.fingerprint
        )

    def metadata_matches(self, path: str | os.PathLike[str]) -> bool:
        """Check size and modification time without reading bytes. Missing files fail."""
        try:
            info = _regular_file_stat(Path(path))
        except FileNotFoundError:
            return False
        return self.size == info.st_size and self.modified_ns == info.st_mtime_ns

    def verify(self, path: str | os.PathLike[str]) -> bool:
        """Read and compare content. Missing files return False. Other errors propagate."""
        try:
            current = File.from_path(path)
        except FileNotFoundError:
            return False
        return self.same_content_as(current)
