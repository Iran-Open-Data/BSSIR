"""Local directory traversal and checks for changes during observation."""

import os
import stat
from collections.abc import Callable, Iterable
from pathlib import Path

from ._file import File
from ._fingerprint import _validate_path
from ._patterns import matcher


def _mode(path: Path, info: os.stat_result) -> int:
    if stat.S_ISLNK(info.st_mode) or (
        os.name == "nt" and info.st_reparse_tag == stat.IO_REPARSE_TAG_MOUNT_POINT
    ):
        raise ValueError(f"Symbolic links and junctions are unsupported: {path}")
    return info.st_mode


def _scan(root: Path, selected: Callable[[str], bool]) -> dict[str, os.stat_result]:
    if not stat.S_ISDIR(_mode(root, root.lstat())):
        raise NotADirectoryError(root)
    files = {}
    pending = [root]
    while pending:
        for path in pending.pop().iterdir():
            info = path.lstat()
            mode = _mode(path, info)
            if stat.S_ISDIR(mode):
                pending.append(path)
            elif stat.S_ISREG(mode):
                key = path.relative_to(root).as_posix()
                _validate_path(key)
                if selected(key):
                    files[key] = info
            else:
                raise ValueError(f"Expected a regular file or directory: {path}")
    return files


def scan_directory(
    path: str | os.PathLike[str],
    *,
    include: str | Iterable[str] | None = None,
    exclude: str | Iterable[str] | None = None,
) -> dict[str, Path]:
    """Map sorted relative POSIX keys to local paths without reading contents.

    Patterns match the entire key, case-sensitively. * and ? stay within one
    component, ** spans directory levels, and exclusions take precedence.
    Hidden files participate. All directories are traversed, even when filtering.
    Links, junctions, special files and traversal errors fail the scan.
    """
    root = Path(path)
    files = _scan(root, matcher(include, exclude))
    return {key: root / key for key in sorted(files)}


def observe_directory(root: Path, selected: Callable[[str], bool]) -> dict[str, File]:
    """Hash selected files once and check their membership and metadata again."""
    before = _scan(root, selected)
    files = {key: File.from_path(root / key) for key in sorted(before)}
    after = _scan(root, selected)
    if before.keys() != after.keys():
        raise OSError(f"Selected files changed while scanning: {root}")
    for key, file in files.items():
        start, end = before[key], after[key]
        if (
            not os.path.samestat(start, end)
            or not start.st_size == file.size == end.st_size
            or not start.st_mtime_ns == file.modified_ns == end.st_mtime_ns
        ):
            raise OSError(f"File changed while scanning: {root / key}")
    return files
