"""The storage interface and the actions shared by all storages."""
from __future__ import annotations

import copy
import tempfile
from abc import ABC, abstractmethod
from collections.abc import Iterable
from pathlib import Path
from typing import Literal, TypeVar

from .errors import (
    ConflictError,
    IntegrityError,
    NotFoundError,
    UnsupportedError,
)
from .files import FileInfo, check_key, compare_file, describe_file, replace_when_done
from .progress import Report

#: What to do when the destination already has a different file.
OnConflict = Literal["error", "skip", "replace"]
_Keys = list[str]  # inside Storage, "list" is a method
_S = TypeVar("_S", bound="Storage")


class Storage(ABC):
    """A place that holds files under keys such as ``"cleaned/food.parquet"``.

    A key is a relative path with forward slashes. It is all a storage needs to
    find a file. ``storage / "folder"`` is the same storage, seen from inside a
    folder, so keys no longer include it.

    Use `LocalStorage.push` and `LocalStorage.pull` to move files.

    To add a backend, implement `_stat`, `_list`, `_download` and `_upload`. These
    receive full keys. They must raise `UnavailableError` when they cannot
    tell whether a file exists, and never report such a file as missing.
    `_download` and `_upload` must call ``report(size)`` after each part of a
    file, with the number of bytes transferred so far. Errors raised by `report`
    must not be caught: they stop the transfer.
    """

    #: Number of files transferred at the same time with this storage.
    workers: int = 6
    #: False for storages that only allow reading.
    writable: bool = True

    def __init__(self, name: str) -> None:
        self.name = name
        self.prefix = ""

    # Implemented by each backend

    @abstractmethod
    def _stat(self, key: str) -> FileInfo | None:
        """Return the size and known hashes, or None if there is no such file."""

    @abstractmethod
    def _list(self, prefix: str) -> Iterable[str]:
        """Return all full keys starting with prefix: "" or "folder/"."""

    @abstractmethod
    def _download(self, key: str, path: Path, report: Report) -> None:
        """Write the file to path. The caller handles checks and clean-up."""

    @abstractmethod
    def _upload(
        self, path: Path, key: str, info: FileInfo, report: Report
    ) -> None:
        """Store the file, replacing any other. An error must keep the old one."""

    # Single files

    def __truediv__(self: _S, folder: str) -> _S:  # noqa: PYI019 (Python 3.10)
        """Return this storage as seen from inside a folder."""
        inner = copy.copy(self)
        inner.prefix = self._full(folder.strip("/")) + "/"
        return inner

    def __repr__(self) -> str:
        return f"{type(self).__name__}({self.name!r}, prefix={self.prefix!r})"

    def _full(self, key: str) -> str:
        return self.prefix + check_key(key)

    def stat(self, key: str) -> FileInfo | None:
        """Return the size and known hashes, or None if the file is missing.

        None is a certain answer. If the storage cannot tell, this raises
        `UnavailableError` or `AccessDeniedError`.
        """
        return self._stat(self._full(key))

    def list(self) -> _Keys:
        """Return the keys of all files, including those in subfolders."""
        return sorted(key[len(self.prefix):] for key in self._list(self.prefix))

    def read(self, key: str, *, expected: FileInfo | None = None) -> bytes:
        """Return the content of a small file, such as a list of files.

        The content is checked against `expected`, or against what the storage
        reports. `IntegrityError` is raised if it is not that file.
        """
        info = expected or self._require(key)
        with tempfile.TemporaryDirectory(prefix="storage-") as folder:
            path = Path(folder, "file")
            self._download_checked(key, path, info, lambda size: None)
            return path.read_bytes()

    def write(
        self, key: str, content: bytes, *, on_conflict: OnConflict = "error"
    ) -> None:
        """Store the content of a small file, and check that it was stored.

        If the storage has a file with other content, `on_conflict` decides:
        ``"error"`` raises `ConflictError`, ``"skip"`` keeps that file, and
        ``"replace"`` replaces it.
        """
        self._require_writable()
        check_policy(on_conflict)
        stored = self.stat(key)
        with tempfile.TemporaryDirectory(prefix="storage-") as folder:
            path = Path(folder, "file")
            path.write_bytes(content)
            if stored is not None:
                if compare_file(path, stored) or on_conflict == "skip":
                    return
                if on_conflict == "error":
                    raise ConflictError(
                        f"{key!r} already exists on {self.name!r} with other content. "
                        'Use on_conflict="replace" or "skip" to continue.'
                    )
            self._upload_checked(path, key, lambda size: None)

    # Shared steps

    def _require_writable(self) -> None:
        if not self.writable:
            raise UnsupportedError(f"{self.name!r} is read-only")

    def _require(self, key: str) -> FileInfo:
        info = self.stat(key)
        if info is None:
            raise NotFoundError(f"{key!r} does not exist on {self.name!r}")
        return info

    def _download_checked(
        self, key: str, path: Path, expected: FileInfo, report: Report
    ) -> None:
        report(0)  # it may have been tried with another storage before
        with replace_when_done(path) as temporary:
            self._download(self._full(key), temporary, report)
            if compare_file(temporary, expected) is False:
                raise IntegrityError(
                    f"{key!r} from {self.name!r} is not the expected file"
                )

    def _upload_checked(self, path: Path, key: str, report: Report) -> None:
        info = describe_file(path)
        self._upload(path, self._full(key), info, report)
        stored = self.stat(key)
        # The storage repeats the SHA-256 it was given, but its other hashes are
        # of what arrived. Reading the file again shows if it changed meanwhile.
        if stored is None or compare_file(path, stored) is False:
            raise IntegrityError(f"{key!r} was not stored correctly on {self.name!r}")


def check_policy(on_conflict: str) -> None:
    if on_conflict not in ("error", "skip", "replace"):
        raise ValueError(f"Invalid on_conflict: {on_conflict!r}")
