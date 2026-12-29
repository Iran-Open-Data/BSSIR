"""Several storages that hold the same files, read as if they were one."""
from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import NoReturn, TypeVar

from .base import Storage
from .errors import (
    IntegrityError,
    NotFoundError,
    StorageError,
    UnavailableError,
    UnsupportedError,
)
from .files import FileInfo
from .progress import Report

_logger = logging.getLogger(__name__)
_T = TypeVar("_T")


class Fallback(Storage):
    """Read each file from the first storage that can give it.

    The next storage is tried when one cannot be reached, refuses access, does
    not have the file, or gives a file with the wrong content.

    Without `expected`, the first storage that knows a file decides what its
    right content is. A file is reported as missing only when every storage
    answered that it does not have it.

    Parameters
    ----------
    storages : iterable of Storage
        The storages, in the order they should be tried.
    name : str, optional
        Name used in messages. The names of the storages are used by default.
    retry_after : float, default 60
        A storage that could not be reached is tried last for this many
        seconds, so that not every file has to wait for it.
    """

    writable = False

    def __init__(
        self,
        storages: Iterable[Storage],
        name: str | None = None,
        *,
        retry_after: float = 60,
    ) -> None:
        self.storages = tuple(storages)
        if not self.storages:
            raise ValueError("At least one storage is required")
        super().__init__(name or ", ".join(storage.name for storage in self.storages))
        self.retry_after = retry_after
        # Position of a storage and when it failed. Shared with `self / "folder"`.
        self._failed_at: dict[int, float] = {}

    def _stat(self, key: str) -> FileInfo | None:
        try:
            return self._first(key, lambda storage: storage._require(key))
        except NotFoundError:
            return None

    def _list(self, prefix: str) -> Iterable[str]:
        """List the first storage that has any files under prefix."""

        def list_one(storage: Storage) -> list[str]:
            keys = (storage / prefix if prefix else storage).list()
            if not keys:
                raise NotFoundError(f"No files on {storage.name!r}")
            return [prefix + key for key in keys]

        try:
            return self._first(prefix or "The list of files", list_one)
        except NotFoundError:
            return ()

    def _download(self, key: str, path: Path, report: Report) -> None:
        self._first(
            key, lambda storage: storage._download(storage._full(key), path, report)
        )

    def _download_checked(
        self, key: str, path: Path, expected: FileInfo, report: Report
    ) -> None:
        # Checked for each storage, so that a damaged file leads to the next one
        key = self._full(key)
        self._first(
            key,
            lambda storage: storage._download_checked(key, path, expected, report),
        )

    def _upload(
        self, path: Path, key: str, info: FileInfo, report: Report
    ) -> NoReturn:
        raise UnsupportedError(f"{self.name!r} is read-only")

    def _first(self, what: str, action: Callable[[Storage], _T]) -> _T:
        """Return the first result, or raise an error that gives all reasons."""
        errors: list[tuple[str, StorageError]] = []
        for position in self._order():
            storage = self.storages[position]
            try:
                result = action(storage)
            except StorageError as error:
                if isinstance(error, UnavailableError):
                    self._failed_at[position] = time.monotonic()
                damaged = isinstance(error, IntegrityError)
                _logger.log(logging.WARNING if damaged else logging.INFO, "%s", error)
                errors.append((storage.name, error))
            else:
                if errors:
                    _logger.info("%s: used %r", what, storage.name)
                return result

        reasons = "".join(f"\n  {name}: {error}" for name, error in errors)
        raise _summary_type([error for _, error in errors])(
            f"{what!r} is not available from any storage:{reasons}"
        ) from errors[-1][1]

    def _order(self) -> list[int]:
        """Positions of the storages, those that failed recently at the end."""
        now = time.monotonic()

        def failed_recently(position: int) -> bool:
            failed_at = self._failed_at.get(position)
            return failed_at is not None and now - failed_at < self.retry_after

        return sorted(range(len(self.storages)), key=failed_recently)


def _summary_type(errors: list[StorageError]) -> type[StorageError]:
    """Choose one error type for the failures of all storages.

    "Not found" is only true if every storage said so.
    """
    types = {type(error) for error in errors}
    if len(types) > 1:
        types.discard(NotFoundError)
    return types.pop() if len(types) == 1 else UnavailableError
