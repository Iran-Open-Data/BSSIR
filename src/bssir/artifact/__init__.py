"""Local file observations and portable content fingerprints."""

import stat
from os import PathLike
from pathlib import Path
from typing import TypeAlias

from ._scan import scan_directory
from .collection import CollectionDiff, FileCollection
from .file import File
from .fingerprint import (
    Fingerprint,
    fingerprint_file,
    fingerprint_manifest,
    fingerprint_stream,
)
from .persistence import load, save
from .serialization import dumps, loads

__all__ = [
    "Artifact",
    "CollectionDiff",
    "File",
    "FileCollection",
    "Fingerprint",
    "dumps",
    "fingerprint_file",
    "fingerprint_manifest",
    "fingerprint_stream",
    "inspect",
    "load",
    "loads",
    "save",
    "scan_directory",
]

Artifact: TypeAlias = File | FileCollection


def inspect(path: str | PathLike[str]) -> Artifact:
    """Observe a single file or a complete directory tree."""
    path = Path(path)
    if stat.S_ISDIR(path.lstat().st_mode):
        return FileCollection.from_directory(path)
    return File.from_path(path)
