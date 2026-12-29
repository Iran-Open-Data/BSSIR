"""Immutable observations of local files."""

import os
import stat
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Self

from ._fingerprint import Fingerprint, fingerprint_stream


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
        if not isinstance(self.fingerprint, Fingerprint):
            raise TypeError("fingerprint must be a Fingerprint")

    @property
    def modified_at(self) -> datetime:
        """UTC modification time truncated to microsecond precision."""
        return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(
            microseconds=self.modified_ns // 1000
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

    def same_content_as(self, other: "File") -> bool:
        """Compare size and fingerprint, ignoring modification time."""
        return self.size == other.size and self.fingerprint == other.fingerprint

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
