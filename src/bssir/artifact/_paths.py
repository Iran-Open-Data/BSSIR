"""Logical path rules shared by manifests, observations and selections."""

import re
from collections.abc import Mapping


def validate_path(path: str) -> None:
    if not isinstance(path, str):
        raise TypeError("Expected a string for the relative file path")
    # Unix filenames decoded with surrogateescape cannot form UTF-8 manifests.
    path.encode("utf-8", errors="strict")
    # Any component may become the first component after subtree selection.
    if (
        "\\" in path
        or "\0" in path
        or re.search(r"(?:^|/)[A-Za-z]:", path)
        or any(part in {"", ".", ".."} for part in path.split("/"))
    ):
        raise ValueError(f"Expected a relative POSIX file path, got {path!r}")


def validate_tree(files: Mapping[str, object]) -> int:
    """Validate logical paths and return the number of distinct parent directories."""
    directories = set()
    for path in files:
        validate_path(path)
        parent = path.rpartition("/")[0]
        while parent and parent not in directories:
            if parent in files:
                raise ValueError(f"{parent!r} cannot be both a file and a directory")
            directories.add(parent)
            parent = parent.rpartition("/")[0]
    return len(directories)
