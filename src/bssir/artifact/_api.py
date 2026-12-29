"""Common interface for local observations."""

import stat
from os import PathLike
from pathlib import Path
from typing import TypeAlias

from ._collection import FileCollection
from ._file import File

Artifact: TypeAlias = File | FileCollection


def inspect(path: str | PathLike[str]) -> Artifact:
    """Observe a single file or a complete directory tree."""
    path = Path(path)
    if stat.S_ISDIR(path.lstat().st_mode):
        return FileCollection.from_directory(path)
    return File.from_path(path)
