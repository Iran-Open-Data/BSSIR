"""Storage in a folder of this computer, which can exchange files with others."""
from __future__ import annotations

import os
import stat
from collections.abc import Callable, Generator, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path

from .base import OnConflict, Storage, check_policy
from .errors import (
    AccessDeniedError,
    ConflictError,
    NotFoundError,
    StorageError,
    UnavailableError,
)
from .files import (
    FileInfo,
    check_key,
    compare_file,
    describe_file,
    list_files,
    read_chunks,
    replace_when_done,
    write_chunks,
)
from .progress import OnProgress, Report, run_in_parallel, run_transfers

_Keys = list[str]  # inside LocalStorage, "list" is a method


@dataclass(frozen=True)
class Comparison:
    """Keys of a local folder and a remote storage, grouped by how they compare."""

    same: list[str] = field(default_factory=list)
    different: list[str] = field(default_factory=list)
    #: Equal sizes, but the remote reports no hash that could prove equality.
    unknown: list[str] = field(default_factory=list)
    only_local: list[str] = field(default_factory=list)
    only_remote: list[str] = field(default_factory=list)

    @property
    def conflicts(self) -> list[str]:
        """Keys on both sides that are not known to be the same."""
        return sorted(self.different + self.unknown)


@dataclass(frozen=True)
class TransferReport:
    """Result of a push or pull. In a dry run, what would have happened."""

    transferred: list[str]
    #: Already the same on both sides.
    unchanged: list[str]
    #: Conflicts left as they were because of ``on_conflict="skip"``.
    skipped: list[str]


class LocalStorage(Storage):
    """Files in an existing folder, and the side from which files are moved.

    Every other storage can be its remote, also another `LocalStorage` such as
    a USB disk. A key means the same file on both sides::

        data = LocalStorage("Data")
        data.push(remote, ["HBSIR/4_cleaned/1403_food.parquet"])
        (data / "HBSIR/4_cleaned").push(remote)  # all files in this folder

    The folder itself is never created. If it is gone, for example because a
    disk is not connected, actions raise `UnavailableError` instead of
    reporting every file as missing.

    Parameters
    ----------
    root : str or Path
        An existing folder.
    name : str, optional
        Name used in messages. The path is used by default.
    """

    def __init__(self, root: str | Path, name: str | None = None) -> None:
        self.root = Path(root).absolute()
        super().__init__(name or str(root))

    def path(self, key: str) -> Path:
        """Return where the file with this key is, or would be."""
        return self._path(self._full(key))

    def exists(self, key: str) -> bool:
        """Tell whether there is a file with this key, without reading it."""
        return self._find(self._full(key)) is not None

    @contextmanager
    def create(self, key: str) -> Generator[Path]:
        """Let other code write a file, which appears only when it is complete.

        Yields a temporary path with the same extension. At the end it takes the
        place of the file with this key, if there is one. If an error occurs, it
        is removed and the old file stays::

            with data.create("HBSIR/4_cleaned/1403_food.parquet") as path:
                table.to_parquet(path)
        """
        own_error = None  # of the code that writes the file, passed on unchanged
        try:
            with self._errors(), replace_when_done(self.path(key)) as temporary:
                try:
                    yield temporary
                except OSError as error:
                    own_error = error
                    raise
                if not temporary.is_file():
                    raise ValueError(f"No file was written for {key!r}")
        except StorageError:
            if own_error is not None:
                raise own_error
            raise

    # Moving files

    def compare(self, remote: Storage, keys: Iterable[str] | None = None) -> Comparison:
        """Compare with a remote, by content.

        Without `keys`, all files on both sides are compared. Files are not
        downloaded: the hashes reported by the remote are used. A given key
        that is on neither side raises `NotFoundError`.
        """
        remote = self._same_folder(remote)
        if keys is None:
            keys = {*self.list(), *remote.list()}
        return self._compare(remote, keys, {})[0]

    def push(
        self,
        remote: Storage,
        keys: Iterable[str] | None = None,
        *,
        on_conflict: OnConflict = "error",
        dry_run: bool = False,
        on_progress: OnProgress | None = None,
    ) -> TransferReport:
        """Send files to a remote.

        Files that are already the same are not sent again, so an interrupted
        push can simply be repeated.

        Parameters
        ----------
        remote : Storage
            Where to send the files.
        keys : iterable of str, optional
            The files to send. Without it, all files in this folder are sent.
            Required at the top of the storage, to not send everything by mistake.
        on_conflict : "error", "skip" or "replace"
            What to do if the remote has a file with other content, or with
            content that cannot be compared. "error" raises `ConflictError`
            before anything is sent.
        dry_run : bool
            Only report what would happen.
        on_progress : callable, optional
            Called with a `Progress` after each file, and a few times per second
            during large ones. An error raised in it stops the push.
        """
        remote._require_writable()
        remote = self._same_folder(remote)
        if keys is None:
            self._require_subfolder()
            keys = self.list()
            if not keys:
                raise NotFoundError(f"No files in {self._path(self.prefix)}")
        comparison, _ = self._compare(remote, keys, {})
        _require_all(comparison.only_remote, self.name)
        return self._transfer(
            comparison,
            new=comparison.only_local,
            action=lambda key, report: remote._upload_checked(
                self.path(key), key, report
            ),
            size=lambda key: self.path(key).stat().st_size,
            workers=remote.workers,
            on_conflict=on_conflict,
            dry_run=dry_run,
            on_progress=on_progress,
        )

    def pull(
        self,
        remote: Storage,
        keys: Iterable[str] | None = None,
        *,
        expected: Mapping[str, FileInfo] | None = None,
        on_conflict: OnConflict = "error",
        dry_run: bool = False,
        on_progress: OnProgress | None = None,
    ) -> TransferReport:
        """Get files from a remote. Works like `push` in the other direction.

        Local files that are not on the remote are left alone, and an error
        never damages a file that is already here.

        Pass `expected` when the content of files is known from a trusted list.
        They are then checked against it instead of what the remote reports, and
        `IntegrityError` is raised for any other content. Without `keys`, all
        files in `expected` are pulled. A key that is not in it is refused.
        """
        remote = self._same_folder(remote)
        if keys is None and expected is not None:
            keys = expected
        if keys is None:
            self._require_subfolder()
            keys = remote.list()
            if not keys:
                raise NotFoundError(
                    f"No files on {remote.name!r} in {remote.prefix!r}"
                )
        keys = _as_list(keys)
        unknown = [key for key in keys if expected is not None and key not in expected]
        if unknown:
            raise ValueError(f"Not in expected: {_shorten(unknown)}")
        _require_different_files(keys)
        expected = expected or {}
        comparison, infos = self._compare(remote, keys, expected)
        _require_all(comparison.only_local, remote.name)
        return self._transfer(
            comparison,
            new=comparison.only_remote,
            action=lambda key, report: remote._download_checked(
                key, self.path(key), infos[key], report
            ),
            size=lambda key: infos[key].size,
            workers=remote.workers,
            on_conflict=on_conflict,
            dry_run=dry_run,
            on_progress=on_progress,
        )

    # Steps of moving files

    def _same_folder(self, remote: Storage) -> Storage:
        return remote / self.prefix if self.prefix else remote

    def _require_subfolder(self) -> None:
        if not self.prefix:
            raise ValueError(
                f"Give keys, or choose a folder with storage / 'folder': without "
                f"them, everything in {self.name!r} would be moved."
            )

    def _compare(
        self, remote: Storage, keys: Iterable[str], expected: Mapping[str, FileInfo]
    ) -> tuple[Comparison, dict[str, FileInfo]]:
        self._path("")  # fail now if this folder is not available
        keys = sorted({check_key(key) for key in _as_list(keys)})

        def look_up(key: str) -> tuple[str, FileInfo | None]:
            info = expected.get(key) or remote.stat(key)
            path = self.path(key)
            if info is not None:
                return _compare_file(path, info), info
            if self._find(self._full(key)) is not None:
                return "only_local", None
            raise NotFoundError(
                f"{key!r} is neither on {self.name!r} nor on {remote.name!r}"
            )

        comparison = Comparison()
        infos = {}
        found = run_in_parallel(look_up, keys, remote.workers)
        for key in keys:
            state, info = found[key]
            getattr(comparison, state).append(key)
            if info is not None:
                infos[key] = info
        return comparison, infos

    def _transfer(
        self,
        comparison: Comparison,
        new: _Keys,
        action: Callable[[str, Report], None],
        size: Callable[[str], int],
        workers: int,
        on_conflict: OnConflict,
        dry_run: bool,
        on_progress: OnProgress | None,
    ) -> TransferReport:
        check_policy(on_conflict)
        conflicts = comparison.conflicts
        if conflicts and on_conflict == "error":
            raise ConflictError(
                f"Nothing was transferred: {_shorten(conflicts)} would be replaced. "
                'Use on_conflict="replace" or "skip" to continue.'
            )
        replace = on_conflict == "replace"
        transferred = sorted(new + conflicts) if replace else new
        if not dry_run:
            sizes = {key: size(key) for key in transferred}
            run_transfers(action, sizes, workers, on_progress)
        return TransferReport(
            transferred=transferred,
            unchanged=comparison.same,
            skipped=[] if replace else conflicts,
        )

    # Backend

    def _path(self, key: str) -> Path:
        if not self.root.is_dir():
            raise UnavailableError(f"Folder is not available: {self.root}")
        return self.root / key

    def _find(self, key: str) -> Path | None:
        """Return the path of a file, or None if it certainly does not exist."""
        path = self._path(key)
        with self._errors():
            try:
                mode = os.stat(path).st_mode
            except (FileNotFoundError, NotADirectoryError):
                self._path(key)  # is the whole folder gone?
                return None
        return path if stat.S_ISREG(mode) else None

    def _stat(self, key: str) -> FileInfo | None:
        path = self._find(key)
        if path is None:
            return None
        with self._errors():
            return describe_file(path)

    def _list(self, prefix: str) -> Iterable[str]:
        folder = self._path(prefix)
        with self._errors():
            try:
                return [prefix + key for key in list_files(folder)]
            except (FileNotFoundError, NotADirectoryError):
                if self._path(prefix).exists():
                    raise  # changed while it was being read
                return []

    def _download(self, key: str, path: Path, report: Report) -> None:
        source = self._find(key)
        if source is None:
            raise NotFoundError(f"{key!r} does not exist on {self.name!r}")
        write_chunks(self._read_chunks(source), path, report)

    def _read_chunks(self, path: Path) -> Iterator[bytes]:
        # Only errors of reading come from this storage, those of writing do not
        with self._errors():
            yield from read_chunks(path)

    def _upload(
        self, path: Path, key: str, info: FileInfo, report: Report
    ) -> None:
        with self._errors(), replace_when_done(self._path(key)) as temporary:
            write_chunks(read_chunks(path), temporary, report)

    @contextmanager
    def _errors(self) -> Generator[None]:
        """Turn the errors of files into the errors of this package."""
        try:
            yield
        except StorageError:
            raise
        except PermissionError as error:
            raise AccessDeniedError(f"{self.name!r} refused access: {error}") from error
        except OSError as error:
            raise UnavailableError(f"{self.name!r} failed: {error}") from error


def _compare_file(path: Path, info: FileInfo) -> str:
    """Return the name of the Comparison group a file belongs to."""
    try:
        size = os.stat(path).st_size
    except (FileNotFoundError, NotADirectoryError):
        return "only_remote"
    if size != info.size:
        return "different"
    result = compare_file(path, info)
    return {True: "same", False: "different", None: "unknown"}[result]


def _as_list(keys: Iterable[str]) -> _Keys:
    if isinstance(keys, str):
        raise TypeError(f"Give a list of keys, not one string: [{keys!r}]")
    return [*keys]


def _require_different_files(keys: _Keys) -> None:
    """Refuse keys that Windows and macOS would store in the same file."""
    seen: dict[str, str] = {}
    for key in keys:
        other = seen.setdefault(key.casefold(), key)
        if other != key:
            raise ValueError(f"{other!r} and {key!r} would be the same file")


def _require_all(missing: list[str], name: str) -> None:
    if missing:
        raise NotFoundError(f"Not found on {name!r}: {_shorten(missing)}")


def _shorten(keys: list[str], limit: int = 5) -> str:
    text = ", ".join(keys[:limit])
    return text if len(keys) <= limit else f"{text} and {len(keys) - limit} more"
